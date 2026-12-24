"""Run SparkPulse benchmark tasks across worker configurations.

Modes
  clusters   one Dataproc cluster per config: 1 = single-node, 2/4/8 = standard clusters (deleted afterwards)
  executors  one Dataproc cluster with max(configs) workers, scaling spark.executor.instances (low-quota fallback)
  standalone open-source stack (docker-compose): scale Spark standalone workers to n, submit via the app
             container, read/write the S3-compatible store (SeaweedFS/MinIO) - free, no cloud account needed
  local      local[n] Spark on this machine (pipeline check / demo, not a cloud result)

Each job runs the task `warmup + repeats` times inside one Spark application and writes
<output>/<config>/<task>.json. Use benchmark/analyze.py to compute speedup and efficiency.

Examples
  python benchmark/run_benchmark.py --mode clusters --project P --region europe-west1 --bucket B \
      --input gs://B/raw/nyc-taxi/ --format parquet
  python benchmark/run_benchmark.py --mode standalone --upload-input data/bench/sample_taxi.csv
  python benchmark/run_benchmark.py --mode local --input data/bench/taxi_big.csv --configs 1,2,4,8
"""

import argparse
import os
import shlex
import subprocess
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


@dataclass
class Step:
    description: str
    cmd: list[str]
    env: dict = field(default_factory=dict)
    cleanup: bool = False  # always run (cluster deletion)
    allow_fail: bool = False
    func: Callable[[], bool] | None = None  # python step instead of a command


def parse_args(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--mode", choices=["clusters", "executors", "standalone", "local"], default="clusters")
    p.add_argument("--project", default=os.environ.get("PROJECT_ID", ""))
    p.add_argument("--region", default=os.environ.get("REGION", "europe-west1"))
    p.add_argument("--bucket", default=os.environ.get("BUCKET", ""))
    p.add_argument("--input", default="", help="Input path (gs:// for Dataproc, s3a:// for standalone)")
    p.add_argument("--upload-input", default="", help="standalone: local file to upload to s3a://BUCKET/bench/")
    p.add_argument(
        "--worker-cores",
        type=int,
        default=int(os.environ.get("SPARK_WORKER_CORES", "1")),
        help="standalone: cores per Spark worker container",
    )
    p.add_argument(
        "--executor-memory",
        default="512m",
        help="standalone: memory per executor (same for every config; keep 8 x this within Docker RAM)",
    )
    p.add_argument("--restore-workers", type=int, default=int(os.environ.get("SPARK_WORKERS", "2")))
    p.add_argument("--spark-ui", default="http://localhost:8080", help="standalone: Spark master UI URL")
    p.add_argument("--format", default="", help="csv|json|parquet (default: from extension)")
    p.add_argument("--configs", default="1,2,4,8", help="Comma list of node counts")
    p.add_argument("--tasks", default="kmeans,aggregate", help="Comma list: kmeans,aggregate,supervised,clean")
    p.add_argument("--repeats", type=int, default=3)
    p.add_argument("--warmup", type=int, default=1)
    p.add_argument("--k", type=int, default=5)
    p.add_argument("--run-id", default=datetime.now(UTC).strftime("%Y%m%d-%H%M%S"))
    p.add_argument(
        "--output",
        default="",
        help="Results root (default gs://BUCKET/benchmarks/<run-id> or benchmark/results/raw/<run-id> in local mode)",
    )
    p.add_argument("--image-version", default="2.2-debian12")
    p.add_argument("--master-machine", default="e2-standard-4")
    p.add_argument("--worker-machine", default="e2-standard-2")
    p.add_argument("--worker-vcpus", type=int, default=2, help="vCPUs per worker machine")
    p.add_argument("--cluster-prefix", default="sparkpulse-bench")
    p.add_argument("--keep-clusters", action="store_true")
    p.add_argument("--dry-run", action="store_true", help="Print commands without running them")
    args = p.parse_args(argv)
    args.config_list = sorted({int(c) for c in args.configs.split(",") if c.strip()})
    args.task_list = [t.strip() for t in args.tasks.split(",") if t.strip()]
    if args.mode in ("clusters", "executors") and not (args.project and args.bucket):
        p.error("--project and --bucket (or PROJECT_ID/BUCKET env) are required for cloud modes")
    if args.mode == "standalone":
        args.bucket = args.bucket or "sparkpulse"
        if args.upload_input:
            args.input = args.input or f"s3a://{args.bucket}/bench/{Path(args.upload_input).name}"
    if not args.input:
        p.error("--input is required (or --upload-input in standalone mode)")
    if not args.output:
        args.output = {
            "local": str(ROOT / "benchmark/results/raw" / args.run_id),
            "standalone": f"s3a://{args.bucket}/benchmarks/{args.run_id}",
        }.get(args.mode, f"gs://{args.bucket}/benchmarks/{args.run_id}")
    return args


def s3_client():
    import boto3

    return boto3.client(
        "s3",
        endpoint_url=os.environ.get("S3_PUBLIC_ENDPOINT_URL", "http://localhost:8333"),
        aws_access_key_id=os.environ.get("S3_ACCESS_KEY", "sparkpulse"),
        aws_secret_access_key=os.environ.get("S3_SECRET_KEY", "sparkpulse-secret"),
        region_name=os.environ.get("S3_REGION", "us-east-1"),
    )


def upload_input(args) -> bool:
    key = args.input.split("/", 3)[3]
    print(f"  uploading {args.upload_input} -> s3://{args.bucket}/{key}", flush=True)
    s3_client().upload_file(args.upload_input, args.bucket, key)
    return True


def wait_for_workers(spark_ui: str, n: int, timeout: int = 180) -> bool:
    import json
    import urllib.request

    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(f"{spark_ui.rstrip('/')}/json/", timeout=5) as resp:
                alive = json.load(resp)["aliveworkers"]
            print(f"  alive workers: {alive}/{n}", flush=True)
            if alive == n:
                return True
        except OSError as exc:
            print(f"  waiting for Spark master: {exc}", flush=True)
        time.sleep(5)
    return False


def job_args(args, nodes: int, task: str, label: str) -> list[str]:
    out = [
        "--input",
        args.input,
        "--output",
        f"{args.output.rstrip('/')}/{label}",
        "--benchmark-task",
        task,
        "--repeats",
        str(args.repeats),
        "--warmup",
        str(args.warmup),
        "--config-label",
        label,
        "--nodes",
        str(nodes),
        "--k",
        str(args.k),
        "--job-id",
        f"bench-{label}-{task}",
    ]
    if args.format:
        out += ["--format", args.format]
    return out


def standalone_submit(args, nodes: int, task: str, label: str) -> list[str]:
    cores = nodes * args.worker_cores
    conf = {
        "spark.cores.max": cores,
        "spark.executor.cores": args.worker_cores,
        "spark.executor.memory": args.executor_memory,
        "spark.sql.shuffle.partitions": max(8, 3 * cores),
    }
    cmd = [
        "docker",
        "compose",
        "exec",
        "-T",
        "app",
        "spark-submit",
        "--master",
        "spark://spark-master:7077",
        "--name",
        f"sparkpulse-bench-{label}-{task}",
        "--properties-file",
        "/srv/local_data/dist/sparkpulse-spark.conf",
    ]
    for key, value in conf.items():
        cmd += ["--conf", f"{key}={value}"]
    return [
        *cmd,
        "--py-files",
        "/srv/local_data/dist/spark_jobs.zip",
        "/srv/spark_jobs/main.py",
        *job_args(args, nodes, task, label),
    ]


def cluster_create(args, name: str, nodes: int) -> list[str]:
    cmd = [
        "gcloud",
        "dataproc",
        "clusters",
        "create",
        name,
        f"--project={args.project}",
        f"--region={args.region}",
        f"--image-version={args.image_version}",
        "--max-idle=30m",
        "--labels=app=sparkpulse,purpose=benchmark",
    ]
    if nodes == 1:
        cmd += ["--single-node", f"--master-machine-type={args.worker_machine}", "--master-boot-disk-size=50GB"]
    else:
        cmd += [
            f"--master-machine-type={args.master_machine}",
            f"--worker-machine-type={args.worker_machine}",
            f"--num-workers={nodes}",
            "--master-boot-disk-size=50GB",
            "--worker-boot-disk-size=50GB",
        ]
    return cmd


def submit(args, cluster: str, nodes: int, task: str, label: str, properties: dict) -> list[str]:
    code = f"gs://{args.bucket}/code"
    props = ",".join(f"{k}={v}" for k, v in properties.items())
    return [
        "gcloud",
        "dataproc",
        "jobs",
        "submit",
        "pyspark",
        f"{code}/main.py",
        f"--cluster={cluster}",
        f"--project={args.project}",
        f"--region={args.region}",
        f"--py-files={code}/spark_jobs.zip",
        f"--properties={props}",
        "--",
        *job_args(args, nodes, task, label),
    ]


def cluster_delete(args, name: str) -> list[str]:
    return [
        "gcloud",
        "dataproc",
        "clusters",
        "delete",
        name,
        f"--project={args.project}",
        f"--region={args.region}",
        "--quiet",
    ]


def build_plan(args) -> list[list[Step]]:
    """Return groups of steps; each group ends with its cleanup step(s)."""
    groups: list[list[Step]] = []
    if args.mode == "local":
        for n in args.config_list:
            label = f"local{n}"
            group = []
            for task in args.task_list:
                env = {
                    "PYSPARK_SUBMIT_ARGS": f"--master local[{n}] --driver-memory 4g "
                    f"--conf spark.sql.shuffle.partitions={max(4, 3 * n)} "
                    "--conf spark.ui.showConsoleProgress=false pyspark-shell"
                }
                group.append(
                    Step(
                        f"{label} {task}",
                        [sys.executable, "-m", "spark_jobs.main", *job_args(args, n, task, label)],
                        env=env,
                    )
                )
            groups.append(group)
        return groups

    if args.mode == "standalone":
        if args.upload_input:
            groups.append([Step(f"upload {args.upload_input}", [], func=lambda: upload_input(args))])
        for n in args.config_list:
            label = f"{n}w"
            scale = ["docker", "compose", "up", "-d", "--no-recreate", "--scale", f"spark-worker={n}", "spark-worker"]
            group = [
                Step(f"scale spark-worker={n}", scale),
                Step(f"wait for {n} workers", [], func=lambda n=n: wait_for_workers(args.spark_ui, n)),
            ]
            group += [
                Step(f"{label} {t}", standalone_submit(args, n, t, label), allow_fail=True) for t in args.task_list
            ]
            groups.append(group)
        restore = [
            "docker",
            "compose",
            "up",
            "-d",
            "--no-recreate",
            "--scale",
            f"spark-worker={args.restore_workers}",
            "spark-worker",
        ]
        groups.append([Step(f"restore spark-worker={args.restore_workers}", restore, cleanup=True)])
        return groups

    if args.mode == "clusters":
        for n in args.config_list:
            name = f"{args.cluster_prefix}-{n}n-{args.run_id[-6:]}".lower()
            label = f"{n}n"
            cores = n * args.worker_vcpus
            props = {"spark.sql.shuffle.partitions": max(8, 3 * cores)}
            group = [Step(f"create {name}", cluster_create(args, name, n))]
            group += [
                Step(f"{label} {t}", submit(args, name, n, t, label, props), allow_fail=True) for t in args.task_list
            ]
            if not args.keep_clusters:
                group.append(Step(f"delete {name}", cluster_delete(args, name), cleanup=True))
            groups.append(group)
        return groups

    # executors mode: one cluster sized for the largest config
    top = max(args.config_list)
    name = f"{args.cluster_prefix}-exec-{args.run_id[-6:]}".lower()
    group = [Step(f"create {name}", cluster_create(args, name, max(2, top)))]
    for n in args.config_list:
        label = f"{n}e"
        props = {
            "spark.dynamicAllocation.enabled": "false",
            "spark.executor.instances": n,
            "spark.executor.cores": args.worker_vcpus,
            "spark.sql.shuffle.partitions": max(8, 3 * n * args.worker_vcpus),
        }
        group += [Step(f"{label} {t}", submit(args, name, n, t, label, props), allow_fail=True) for t in args.task_list]
    if not args.keep_clusters:
        group.append(Step(f"delete {name}", cluster_delete(args, name), cleanup=True))
    return [group]


def run_step(step: Step, dry_run: bool) -> bool:
    if step.func:
        print(f"\n[{datetime.now():%H:%M:%S}] {step.description}", flush=True)
        return True if dry_run else bool(step.func())
    printable = " ".join(shlex.quote(c) for c in step.cmd)
    env_note = " ".join(f"{k}={shlex.quote(v)}" for k, v in step.env.items())
    print(
        f"\n[{datetime.now():%H:%M:%S}] {step.description}\n  $ {env_note + ' ' if env_note else ''}{printable}",
        flush=True,
    )
    if dry_run:
        return True
    start = time.time()
    code = subprocess.run(step.cmd, cwd=ROOT, env={**os.environ, **step.env}).returncode
    print(f"  -> exit {code} in {time.time() - start:.0f}s", flush=True)
    return code == 0


def main(argv=None) -> int:
    args = parse_args(argv)
    print(
        f"Benchmark run {args.run_id}: mode={args.mode} configs={args.config_list} tasks={args.task_list} "
        f"repeats={args.repeats} -> {args.output}"
    )
    failures = 0
    for group in build_plan(args):
        main_steps = [s for s in group if not s.cleanup]
        try:
            for step in main_steps:
                if not run_step(step, args.dry_run):
                    failures += 1
                    if not step.allow_fail:
                        break
        finally:
            for step in (s for s in group if s.cleanup):
                run_step(step, args.dry_run)
    print(f"\nDone. Results in {args.output}. Next: python benchmark/analyze.py --input {args.output}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
