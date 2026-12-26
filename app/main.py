"""SparkPulse FastAPI application: upload datasets, trigger Spark jobs, monitor status, download outputs."""

import hmac
import logging
import re
import uuid
from datetime import datetime
from pathlib import Path
from typing import Literal

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from pydantic import BaseModel, Field

from app.config import get_settings
from app.runner import TERMINAL, now_iso
from app.services import Services, build_services
from app.storage import LocalStorage
from app.validation import CONTENT_TYPES, SNIFF_BYTES, ValidationError, sniff_dataset, validate_filename, validate_size

log = logging.getLogger("sparkpulse")
BASE_DIR = Path(__file__).resolve().parent
ALL_TASKS = ["profile", "clean", "supervised", "kmeans", "features", "aggregate"]
TASK_LABELS = {
    "profile": "Profiling (dataset metrics)",
    "clean": "Cleaning (duplicates, nulls, invalid rows)",
    "supervised": "Supervised learning (regression / classification)",
    "kmeans": "Unsupervised learning (K-Means)",
    "features": "Feature analysis (correlations)",
    "aggregate": "Aggregations (group-by KPIs)",
}
FOLDER_OUTPUTS = ("cleaned", "supervised/model")


class SignRequest(BaseModel):
    filename: str
    size: int
    content_type: str | None = None


class RegisterRequest(BaseModel):
    key: str
    name: str | None = None


class JobRequest(BaseModel):
    dataset_id: str
    tasks: list[Literal["profile", "clean", "supervised", "kmeans", "features", "aggregate"]] = Field(
        default_factory=lambda: list(ALL_TASKS)
    )
    target: str | None = None
    k: int = Field(5, ge=2, le=20)
    group_by: str = ""
    sample_fraction: float = Field(1.0, gt=0, le=1)
    num_trees: int = Field(30, ge=5, le=200)
    elbow: bool = False
    save_model: bool = False


def spark_column_name(name: str) -> str:
    """Mirror of spark_jobs.ingest.sanitize_columns for a single name."""
    clean = re.sub(r"[^0-9a-zA-Z_]+", "_", str(name).strip()).strip("_") or "col"
    return f"c_{clean}" if clean[0].isdigit() else clean


def _duration(start: str | None, end: str | None) -> float | None:
    if not start or not end:
        return None
    return round((datetime.fromisoformat(end) - datetime.fromisoformat(start)).total_seconds(), 1)


def build_pipeline_args(job: dict, dataset: dict, services: Services) -> list[str]:
    p = job["params"]
    args = [
        "--input",
        services.storage.uri(dataset["key"]),
        "--format",
        dataset["format"],
        "--output",
        services.storage.uri(job["output_key"]),
        "--tasks",
        ",".join(job["tasks"]),
        "--job-id",
        job["id"],
        "--k",
        str(p["k"]),
        "--num-trees",
        str(p["num_trees"]),
    ]
    if p.get("target"):
        args += ["--target", p["target"]]
    if p.get("group_by"):
        args += ["--group-by", p["group_by"]]
    if p.get("sample_fraction", 1.0) < 1.0:
        args += ["--sample-fraction", str(p["sample_fraction"])]
    if p.get("elbow"):
        args.append("--elbow")
    if p.get("save_model"):
        args.append("--save-model")
    return args


def summarize_outputs(objects: list[dict], prefix: str, services: Services) -> list[dict]:
    files, folders = [], {}
    for obj in objects:
        rel = obj["key"][len(prefix) :].lstrip("/")
        name = rel.rsplit("/", 1)[-1]
        if not rel or name.startswith(".") or name.endswith(".crc") or name.startswith("_"):
            continue
        folder = next((f for f in FOLDER_OUTPUTS if rel.startswith(f + "/")), None)
        if folder:
            entry = folders.setdefault(
                folder,
                {
                    "path": f"{folder}/",
                    "size": 0,
                    "files": 0,
                    "url": None,
                    "uri": services.storage.uri(f"{prefix}/{folder}"),
                    "kind": "folder",
                },
            )
            entry["size"] += obj["size"] or 0
            entry["files"] += 1
        else:
            files.append(
                {
                    "path": rel,
                    "size": obj["size"],
                    "url": services.storage.download_url(obj["key"]),
                    "uri": services.storage.uri(obj["key"]),
                    "kind": "file",
                }
            )
    return sorted(files, key=lambda f: (f["path"].count("/"), f["path"])) + list(folders.values())


def create_app(services: Services | None = None) -> FastAPI:
    """App factory: `uvicorn app.main:create_app --factory`."""
    if services is None:
        logging.basicConfig(level=logging.INFO)
        services = build_services(get_settings())
    settings = services.settings
    app = FastAPI(title="SparkPulse", description="Cloud PySpark Data Analytics & ML Pipeline", version="1.0.0")
    app.state.services = services
    app.mount("/static", StaticFiles(directory=BASE_DIR / "static"), name="static")
    templates = Jinja2Templates(directory=BASE_DIR / "templates")
    store, storage, runner = services.store, services.storage, services.runner

    # ---------- auth (optional shared token) ----------
    @app.middleware("http")
    async def token_auth(request: Request, call_next):
        token = settings.app_access_token
        path = request.url.path
        if not token or path == "/healthz" or path.startswith("/static"):
            return await call_next(request)
        supplied = (
            request.headers.get("x-access-token")
            or request.query_params.get("token")
            or request.cookies.get("sp_token")
            or ""
        )
        if not hmac.compare_digest(supplied, token):
            if path.startswith("/api"):
                return JSONResponse({"detail": "Access token required"}, status_code=401)
            return templates.TemplateResponse(
                request,
                "login.html",
                {"page": "login", "settings": settings, "error": bool(request.query_params.get("token"))},
                status_code=401,
            )
        response = await call_next(request)
        if request.query_params.get("token"):
            response.set_cookie(
                "sp_token",
                token,
                httponly=True,
                samesite="lax",
                secure=request.url.scheme == "https",
                max_age=7 * 24 * 3600,
            )
        return response

    # ---------- helpers ----------
    def get_dataset_or_404(dataset_id: str) -> dict:
        ds = store.get("datasets", dataset_id)
        if not ds:
            raise HTTPException(404, "Dataset not found")
        return ds

    def get_job_or_404(job_id: str) -> dict:
        job = store.get("jobs", job_id)
        if not job:
            raise HTTPException(404, "Job not found")
        return job

    def refresh_job(job: dict) -> dict:
        if job["status"] in TERMINAL:
            return job
        try:
            update = runner.refresh(job)
        except Exception as exc:
            log.warning("Status refresh failed for %s: %s", job["id"], exc)
            return job
        if update.get("status") in TERMINAL:
            update["duration_s"] = _duration(
                update.get("started_at") or job.get("started_at"), update.get("finished_at")
            )
            if update["status"] == "failed":
                err = storage.read_json(f"{job['output_key']}/error.json")
                update["error"] = (err or {}).get("error") or update.get("error") or "Job failed"
        changed = {k: v for k, v in update.items() if job.get(k) != v}
        if changed:
            job = store.update("jobs", job["id"], changed) or {**job, **changed}
        return job

    def run_validation(ds: dict) -> dict:
        key = ds["key"]
        size = storage.size(key)
        try:
            if size is None:
                raise ValidationError("Uploaded file not found in storage")
            validate_size(size, settings.max_upload_bytes)
            head = storage.read_bytes(key, 0, min(size, SNIFF_BYTES))
            tail = storage.read_bytes(key, max(0, size - 8), size) if ds["format"] == "parquet" else b""
            result = sniff_dataset(ds["format"], head, size, tail)
            columns = result.get("columns")
            fields = {
                "status": "valid",
                "size_bytes": size,
                "validation": {
                    **result,
                    "error": None,
                    "spark_columns": [spark_column_name(c) for c in columns] if columns else None,
                },
            }
        except ValidationError as exc:
            fields = {"status": "invalid", "size_bytes": size, "validation": {"error": str(exc)}}
        fields["validated_at"] = now_iso()
        return store.update("datasets", ds["id"], fields)

    # ---------- pages ----------
    def page(name: str, request: Request, **ctx):
        return templates.TemplateResponse(
            request, f"{name}.html", {"page": name, "settings": settings, "task_labels": TASK_LABELS, **ctx}
        )

    @app.get("/", response_class=HTMLResponse)
    def index(request: Request):
        return page("index", request)

    @app.get("/datasets", response_class=HTMLResponse)
    def datasets_page(request: Request):
        return page("datasets", request)

    @app.get("/jobs", response_class=HTMLResponse)
    def jobs_page(request: Request):
        return page("jobs", request)

    @app.get("/jobs/{job_id}", response_class=HTMLResponse)
    def job_page(request: Request, job_id: str):
        get_job_or_404(job_id)
        return page("job_detail", request, job_id=job_id)

    @app.get("/benchmarks", response_class=HTMLResponse)
    def benchmarks_page(request: Request):
        return page("benchmarks", request)

    # ---------- API ----------
    @app.get("/healthz")
    def healthz():
        return {"status": "ok", "backend": settings.backend, **settings.components}

    @app.get("/api/config")
    def config():
        return {
            "backend": settings.backend,
            "components": settings.components,
            "project_id": settings.project_id,
            "region": settings.region,
            "bucket": settings.bucket,
            "cluster": {"dataproc": settings.cluster_name, "spark_submit": settings.spark_master_url}.get(
                settings.runner, "local"
            ),
            "max_upload_mb": settings.max_upload_mb,
            "spark_history_url": settings.spark_history_url,
            "spark_live_ui_url": settings.spark_live_ui_url,
            "poll_interval_s": settings.poll_interval_s,
            "tasks": TASK_LABELS,
        }

    @app.get("/api/stats")
    def stats():
        jobs = [refresh_job(j) for j in store.list("jobs", limit=200)]
        by_status = {s: sum(1 for j in jobs if j["status"] == s) for s in ("queued", "running", "completed", "failed")}
        datasets = store.list("datasets", limit=500)
        return {
            "datasets": len(datasets),
            "valid_datasets": sum(1 for d in datasets if d["status"] == "valid"),
            "jobs": len(jobs),
            "by_status": by_status,
        }

    @app.post("/api/uploads/sign")
    def sign_upload(req: SignRequest):
        try:
            safe_name, fmt = validate_filename(req.filename)
            validate_size(req.size, settings.max_upload_bytes)
        except ValidationError as exc:
            raise HTTPException(400, str(exc)) from exc
        dataset_id = uuid.uuid4().hex[:12]
        key = f"raw/{dataset_id}/{safe_name}"
        content_type = CONTENT_TYPES[fmt]
        ds = {
            "id": dataset_id,
            "name": safe_name,
            "original_filename": req.filename,
            "format": fmt,
            "key": key,
            "uri": storage.uri(key),
            "size_bytes": req.size,
            "status": "pending_upload",
            "source": "upload",
            "validation": None,
            "created_at": now_iso(),
        }
        store.put("datasets", dataset_id, ds)
        return {
            "dataset_id": dataset_id,
            "key": key,
            "uri": ds["uri"],
            "upload": storage.upload_target(key, content_type),
        }

    @app.post("/api/datasets/{dataset_id}/validate")
    def validate_dataset(dataset_id: str):
        return run_validation(get_dataset_or_404(dataset_id))

    @app.post("/api/datasets/register")
    def register_dataset(req: RegisterRequest):
        key = req.key.removeprefix(f"gs://{settings.bucket}/").lstrip("/")
        if not key.startswith(("raw/", "samples/")):
            raise HTTPException(400, "Only objects under raw/ or samples/ can be registered")
        try:
            safe_name, fmt = validate_filename(req.name or key)
        except ValidationError as exc:
            raise HTTPException(400, str(exc)) from exc
        if not storage.exists(key):
            raise HTTPException(404, f"Object not found: {key}")
        dataset_id = uuid.uuid4().hex[:12]
        ds = {
            "id": dataset_id,
            "name": safe_name,
            "original_filename": key.rsplit("/", 1)[-1],
            "format": fmt,
            "key": key,
            "uri": storage.uri(key),
            "size_bytes": storage.size(key),
            "status": "uploaded",
            "source": "registered",
            "validation": None,
            "created_at": now_iso(),
        }
        store.put("datasets", dataset_id, ds)
        return run_validation(ds)

    @app.get("/api/samples")
    def samples():
        return [
            {"key": o["key"], "name": o["key"].rsplit("/", 1)[-1], "size": o["size"]}
            for o in storage.list("samples/")
            if o["key"].rsplit(".", 1)[-1] in ("csv", "json", "parquet")
        ]

    @app.get("/api/datasets")
    def list_datasets():
        return store.list("datasets")

    @app.get("/api/datasets/{dataset_id}")
    def get_dataset(dataset_id: str):
        return get_dataset_or_404(dataset_id)

    @app.post("/api/jobs", status_code=201)
    def create_job(req: JobRequest):
        ds = get_dataset_or_404(req.dataset_id)
        if ds["status"] != "valid":
            raise HTTPException(400, f"Dataset is not valid (status: {ds['status']})")
        if not req.tasks:
            raise HTTPException(400, "Select at least one task")
        cols = (ds.get("validation") or {}).get("spark_columns")
        target = (req.target or "").strip() or None
        if target and cols and target not in cols:
            raise HTTPException(400, f"Target '{target}' is not a column. Available: {', '.join(cols)}")
        job_id = uuid.uuid4().hex[:12]
        tasks = [t for t in ALL_TASKS if t in req.tasks]
        job = {
            "id": job_id,
            "dataset_id": ds["id"],
            "dataset_name": ds["name"],
            "tasks": tasks,
            "params": {
                "target": target,
                "k": req.k,
                "group_by": req.group_by.strip(),
                "sample_fraction": req.sample_fraction,
                "num_trees": req.num_trees,
                "elbow": req.elbow,
                "save_model": req.save_model,
            },
            "status": "queued",
            "created_at": now_iso(),
            "submitted_at": now_iso(),
            "started_at": None,
            "finished_at": None,
            "duration_s": None,
            "error": None,
            "output_key": f"outputs/{job_id}",
            "output_uri": storage.uri(f"outputs/{job_id}"),
            "backend": settings.backend,
            "runner": settings.runner,
        }
        try:
            job.update(runner.submit(job_id, build_pipeline_args(job, ds, services)))
        except Exception as exc:
            log.exception("Job submission failed")
            job.update({"status": "failed", "error": f"Submission failed: {exc}", "finished_at": now_iso()})
        store.put("jobs", job_id, job)
        return job

    @app.get("/api/jobs")
    def list_jobs(limit: int = 100):
        return [refresh_job(j) for j in store.list("jobs", limit=min(limit, 500))]

    @app.get("/api/jobs/{job_id}")
    def get_job(job_id: str):
        job = refresh_job(get_job_or_404(job_id))
        summary = storage.read_json(f"{job['output_key']}/summary.json") if job["status"] in TERMINAL else None
        return {"job": job, "summary": summary}

    @app.get("/api/jobs/{job_id}/outputs")
    def job_outputs(job_id: str):
        job = get_job_or_404(job_id)
        return summarize_outputs(storage.list(job["output_key"] + "/"), job["output_key"], services)

    @app.post("/api/jobs/{job_id}/cancel")
    def cancel_job(job_id: str):
        job = get_job_or_404(job_id)
        if job["status"] in TERMINAL:
            raise HTTPException(400, f"Job already {job['status']}")
        runner.cancel(job)
        return refresh_job(job)

    @app.get("/api/benchmarks")
    def benchmarks():
        data = storage.read_json("benchmarks/summary.json")
        return data or {"available": False, "results": []}

    # ---------- local backend only: direct upload/download through the API ----------
    if isinstance(storage, LocalStorage):

        @app.put("/api/local/upload/{key:path}")
        async def local_upload(key: str, request: Request):
            if not key.startswith("raw/"):
                raise HTTPException(400, "Uploads must target raw/")
            path = storage.path(key)
            path.parent.mkdir(parents=True, exist_ok=True)
            written = 0
            with path.open("wb") as f:
                async for chunk in request.stream():
                    written += len(chunk)
                    if written > settings.max_upload_bytes:
                        f.close()
                        path.unlink(missing_ok=True)
                        raise HTTPException(413, "File too large")
                    f.write(chunk)
            return {"key": key, "size": written}

        @app.get("/api/local/files/{key:path}")
        def local_file(key: str):
            try:
                path = storage.path(key)
            except ValueError as exc:
                raise HTTPException(400, "Invalid path") from exc
            if not path.is_file():
                raise HTTPException(404, "File not found")
            return FileResponse(path, filename=path.name)

    return app
