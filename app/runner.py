"""Job runners: Dataproc (cloud) and a local Spark subprocess runner (development/testing)."""

import os
import subprocess
import sys
import threading
import zipfile
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from typing import Protocol

TERMINAL = {"completed", "failed"}

DATAPROC_STATE_MAP = {
    "PENDING": "queued",
    "SETUP_DONE": "queued",
    "STATE_UNSPECIFIED": "queued",
    "RUNNING": "running",
    "CANCEL_PENDING": "running",
    "CANCEL_STARTED": "running",
    "DONE": "completed",
    "ERROR": "failed",
    "CANCELLED": "failed",
    "ATTEMPT_FAILURE": "failed",
}


def map_dataproc_state(state: str) -> str:
    return DATAPROC_STATE_MAP.get(state, "queued")


def now_iso() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


def _ts(value) -> str | None:
    if not value:
        return None
    if hasattr(value, "isoformat"):
        return value.astimezone(UTC).isoformat(timespec="seconds")
    return str(value)


class Runner(Protocol):
    def submit(self, job_id: str, args: list[str]) -> dict: ...
    def refresh(self, job: dict) -> dict: ...
    def cancel(self, job: dict) -> None: ...


class DataprocRunner:
    def __init__(
        self, project_id: str, region: str, cluster_name: str, bucket: str, code_prefix: str = "code", client=None
    ):
        if client is None:
            from google.cloud import dataproc_v1

            client = dataproc_v1.JobControllerClient(
                client_options={"api_endpoint": f"{region}-dataproc.googleapis.com:443"}
            )
        self.client = client
        self.project_id = project_id
        self.region = region
        self.cluster_name = cluster_name
        self.code_uri = f"gs://{bucket}/{code_prefix.strip('/')}"

    def build_job(self, job_id: str, args: list[str]) -> dict:
        return {
            "reference": {"job_id": f"sparkpulse-{job_id}"},
            "placement": {"cluster_name": self.cluster_name},
            "labels": {"app": "sparkpulse", "sparkpulse-job": job_id},
            "pyspark_job": {
                "main_python_file_uri": f"{self.code_uri}/main.py",
                "python_file_uris": [f"{self.code_uri}/spark_jobs.zip"],
                "args": args,
                "properties": {"spark.sql.adaptive.enabled": "true"},
            },
        }

    def submit(self, job_id: str, args: list[str]) -> dict:
        job = self.client.submit_job(
            request={"project_id": self.project_id, "region": self.region, "job": self.build_job(job_id, args)}
        )
        state = job.status.state.name if job.status else "PENDING"
        return {
            "external_id": job.reference.job_id,
            "external_state": state,
            "status": map_dataproc_state(state),
            "cluster": self.cluster_name,
            "driver_output_uri": job.driver_output_resource_uri or None,
        }

    def refresh(self, job: dict) -> dict:
        dp = self.client.get_job(
            request={"project_id": self.project_id, "region": self.region, "job_id": job["external_id"]}
        )
        state = dp.status.state.name
        status = map_dataproc_state(state)
        update = {
            "external_state": state,
            "status": status,
            "driver_output_uri": dp.driver_output_resource_uri or job.get("driver_output_uri"),
        }
        history = list(dp.status_history) + [dp.status]
        running = next((h for h in history if h.state.name == "RUNNING"), None)
        if running and not job.get("started_at"):
            update["started_at"] = _ts(running.state_start_time)
        if status in TERMINAL:
            update["finished_at"] = _ts(dp.status.state_start_time) or now_iso()
            if status == "failed":
                update["error"] = dp.status.details or f"Dataproc job {state}"
        return update

    def cancel(self, job: dict) -> None:
        self.client.cancel_job(
            request={"project_id": self.project_id, "region": self.region, "job_id": job["external_id"]}
        )


class LocalRunner:
    """Runs `python -m spark_jobs.main` in a bounded worker pool, so extra jobs really wait in a queue."""

    def __init__(self, repo_root: str | Path, log_dir: str | Path, max_concurrent: int = 1):
        self.repo_root = str(repo_root)
        self.log_dir = Path(log_dir)
        self.log_dir.mkdir(parents=True, exist_ok=True)
        self.pool = ThreadPoolExecutor(max_workers=max_concurrent, thread_name_prefix="sparkpulse-job")
        self.states: dict[str, dict] = {}
        self.procs: dict[str, subprocess.Popen] = {}
        self.lock = threading.Lock()

    cluster_label = "local"

    def build_command(self, job_id: str, args: list[str]) -> list[str]:
        return [sys.executable, "-m", "spark_jobs.main", *args]

    def _set(self, job_id: str, **fields):
        with self.lock:
            self.states.setdefault(job_id, {}).update(fields)

    def _run(self, job_id: str, args: list[str]):
        if self.states.get(job_id, {}).get("external_state") == "CANCELLED":
            return
        log_path = self.log_dir / f"{job_id}.log"
        self._set(job_id, external_state="RUNNING", started_at=now_iso())
        env = {**os.environ, "PYSPARK_PYTHON": os.environ.get("PYSPARK_PYTHON", sys.executable)}
        cmd = self.build_command(job_id, args)
        with log_path.open("w") as log:
            log.write("$ " + " ".join(cmd) + "\n")
            log.flush()
            proc = subprocess.Popen(
                cmd,
                cwd=self.repo_root,
                stdout=log,
                stderr=subprocess.STDOUT,
                env=env,
            )
            self.procs[job_id] = proc
            code = proc.wait()
        self.procs.pop(job_id, None)
        if self.states[job_id].get("external_state") == "CANCELLED":
            return
        error = None
        if code != 0:
            tail = log_path.read_text(errors="replace").strip().splitlines()[-15:]
            error = next(
                (line for line in reversed(tail) if "Error" in line or "Exception" in line),
                f"Process exited with code {code}",
            )
        self._set(job_id, external_state="DONE" if code == 0 else "ERROR", finished_at=now_iso(), error=error)

    def submit(self, job_id: str, args: list[str]) -> dict:
        self._set(job_id, external_state="PENDING")
        self.pool.submit(self._run, job_id, args)
        return {
            "external_id": job_id,
            "external_state": "PENDING",
            "status": "queued",
            "cluster": self.cluster_label,
            "driver_output_uri": str(self.log_dir / f"{job_id}.log"),
        }

    def refresh(self, job: dict) -> dict:
        state = dict(self.states.get(job["external_id"], {}))
        if not state:  # e.g. server restarted while job was running
            return {
                "status": "failed",
                "external_state": "LOST",
                "error": "Job state lost (server restart)",
                "finished_at": now_iso(),
            }
        update = {k: v for k, v in state.items() if v is not None}
        update["status"] = map_dataproc_state(state["external_state"])
        return update

    def cancel(self, job: dict) -> None:
        job_id = job["external_id"]
        self._set(job_id, external_state="CANCELLED", finished_at=now_iso(), error="Cancelled by user")
        proc = self.procs.get(job_id)
        if proc:
            proc.terminate()


def build_code_zip(repo_root: str | Path, target: str | Path) -> Path:
    """Zip the spark_jobs package (shipped to executors with --py-files)."""
    target = Path(target)
    target.parent.mkdir(parents=True, exist_ok=True)
    src = Path(repo_root) / "spark_jobs"
    with zipfile.ZipFile(target, "w", zipfile.ZIP_DEFLATED) as zf:
        for f in sorted(src.rglob("*.py")):
            zf.write(f, f.relative_to(src.parent))
    return target


class SparkSubmitRunner(LocalRunner):
    """Submits the pipeline with `spark-submit` (client mode) to any Spark master:
    a Spark standalone cluster (spark://host:7077), local[*], YARN or Kubernetes."""

    def __init__(
        self,
        repo_root: str | Path,
        log_dir: str | Path,
        master_url: str,
        conf: dict | None = None,
        spark_submit: str = "spark-submit",
        max_concurrent: int = 2,
    ):
        super().__init__(repo_root, log_dir, max_concurrent)
        self.master_url = master_url
        self.conf = dict(conf or {})
        self.spark_submit = spark_submit
        self.cluster_label = master_url
        work = Path(log_dir).parent / "dist"
        self.code_zip = build_code_zip(repo_root, work / "spark_jobs.zip")
        # conf (incl. S3 credentials) goes into a private properties file, never onto the command line / logs
        self.properties_file = work / "sparkpulse-spark.conf"
        self.properties_file.write_text("".join(f"{k} {v}\n" for k, v in self.conf.items()))
        self.properties_file.chmod(0o600)

    def build_command(self, job_id: str, args: list[str]) -> list[str]:
        return [
            self.spark_submit,
            "--master",
            self.master_url,
            "--name",
            f"sparkpulse-{job_id}",
            "--properties-file",
            str(self.properties_file),
            "--py-files",
            str(self.code_zip),
            str(Path(self.repo_root) / "spark_jobs" / "main.py"),
            *args,
        ]
