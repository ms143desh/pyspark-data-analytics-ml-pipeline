"""API tests using the local storage/store backends and a controllable fake runner."""

from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.main import build_pipeline_args, create_app, spark_column_name
from app.runner import map_dataproc_state
from app.services import Services
from app.storage import LocalStorage
from app.store import JsonFileStore

ROOT = Path(__file__).resolve().parents[1]


class FakeRunner:
    def __init__(self):
        self.submitted: dict[str, list[str]] = {}
        self.states: dict[str, dict] = {}
        self.cancelled: list[str] = []
        self.fail_submit = False

    def submit(self, job_id, args):
        if self.fail_submit:
            raise RuntimeError("cluster not found")
        self.submitted[job_id] = args
        self.states[job_id] = {"external_state": "PENDING"}
        return {"external_id": job_id, "external_state": "PENDING", "status": "queued", "cluster": "fake"}

    def set(self, job_id, state, **extra):
        self.states[job_id] = {"external_state": state, **extra}

    def refresh(self, job):
        st = self.states[job["external_id"]]
        return {**st, "status": map_dataproc_state(st["external_state"])}

    def cancel(self, job):
        self.cancelled.append(job["id"])
        self.set(job["id"], "CANCELLED", finished_at="2026-01-01T00:00:10+00:00")


@pytest.fixture
def env(tmp_path):
    settings = Settings(backend="local", local_data_dir=str(tmp_path), max_upload_mb=1, _env_file=None)
    storage = LocalStorage(tmp_path / "storage")
    storage.copy_in(ROOT / "data/sample/customer_churn.csv", "samples/customer_churn.csv")
    runner = FakeRunner()
    services = Services(settings=settings, storage=storage, runner=runner, store=JsonFileStore(tmp_path / "db.json"))
    client = TestClient(create_app(services))
    return client, runner, storage


def upload(client, name: str, content: bytes):
    r = client.post("/api/uploads/sign", json={"filename": name, "size": len(content)})
    assert r.status_code == 200, r.text
    signed = r.json()
    put = client.put(signed["upload"]["url"], content=content, headers=signed["upload"]["headers"])
    assert put.status_code == 200
    return client.post(f"/api/datasets/{signed['dataset_id']}/validate").json()


CSV = b"Age,Monthly Charges,churn\n30,10.5,yes\n40,20.0,no\n50,30.0,yes\n"


def test_health_and_config(env):
    client, _, _ = env
    assert client.get("/healthz").json() == {
        "status": "ok",
        "backend": "local",
        "storage": "local",
        "runner": "local",
        "store": "json",
    }
    cfg = client.get("/api/config").json()
    assert cfg["backend"] == "local" and "kmeans" in cfg["tasks"]


@pytest.mark.parametrize("path", ["/", "/datasets", "/jobs", "/benchmarks"])
def test_pages_render(env, path):
    r = env[0].get(path)
    assert r.status_code == 200
    assert "SparkPulse" in r.text


def test_upload_and_validate_csv(env):
    client, _, storage = env
    ds = upload(client, "customers.csv", CSV)
    assert ds["status"] == "valid"
    assert ds["validation"]["columns"] == ["Age", "Monthly Charges", "churn"]
    assert ds["validation"]["spark_columns"] == ["Age", "Monthly_Charges", "churn"]
    assert storage.exists(ds["key"])
    assert client.get("/api/datasets").json()[0]["id"] == ds["id"]


def test_upload_invalid_content_marked_invalid(env):
    ds = upload(env[0], "bad.csv", b"onlyone\n1\n")
    assert ds["status"] == "invalid"
    assert "at least 2 columns" in ds["validation"]["error"]


@pytest.mark.parametrize(
    "payload,msg",
    [
        ({"filename": "x.exe", "size": 10}, "Unsupported"),
        ({"filename": "x.csv", "size": 0}, "empty"),
        ({"filename": "x.csv", "size": 5 * 1024 * 1024}, "too large"),
    ],
)
def test_sign_rejects(env, payload, msg):
    r = env[0].post("/api/uploads/sign", json=payload)
    assert r.status_code == 400 and msg in r.json()["detail"]


def test_validate_before_upload_is_invalid(env):
    client = env[0]
    signed = client.post("/api/uploads/sign", json={"filename": "a.csv", "size": 10}).json()
    ds = client.post(f"/api/datasets/{signed['dataset_id']}/validate").json()
    assert ds["status"] == "invalid" and "not found" in ds["validation"]["error"]


def test_local_upload_path_traversal_blocked(env):
    client = env[0]
    assert client.put("/api/local/upload/samples/x.csv", content=b"a").status_code == 400
    assert client.get("/api/local/files/..%2F..%2Fetc%2Fpasswd").status_code in (400, 404)


def test_samples_and_register(env):
    client = env[0]
    samples = client.get("/api/samples").json()
    assert samples[0]["name"] == "customer_churn.csv"
    ds = client.post("/api/datasets/register", json={"key": samples[0]["key"]}).json()
    assert ds["status"] == "valid" and "churn" in ds["validation"]["columns"]
    assert client.post("/api/datasets/register", json={"key": "outputs/x.csv"}).status_code == 400
    assert client.post("/api/datasets/register", json={"key": "raw/missing.csv"}).status_code == 404


def test_job_lifecycle(env):
    client, runner, storage = env
    ds = upload(client, "customers.csv", CSV)
    r = client.post(
        "/api/jobs", json={"dataset_id": ds["id"], "target": "churn", "k": 3, "tasks": ["kmeans", "profile"]}
    )
    assert r.status_code == 201, r.text
    job = r.json()
    assert job["status"] == "queued"
    assert job["tasks"] == ["profile", "kmeans"]
    args = runner.submitted[job["id"]]
    assert args[args.index("--target") + 1] == "churn"
    assert args[args.index("--tasks") + 1] == "profile,kmeans"
    assert args[args.index("--output") + 1].endswith(f"outputs/{job['id']}")

    runner.set(job["id"], "RUNNING", started_at="2026-01-01T00:00:00+00:00")
    assert client.get(f"/api/jobs/{job['id']}").json()["job"]["status"] == "running"
    assert client.get("/api/stats").json()["by_status"]["running"] == 1

    key = f"outputs/{job['id']}"
    storage.write_bytes(f"{key}/summary.json", b'{"status": "completed", "task_status": {}}')
    storage.write_bytes(f"{key}/kmeans/metrics.json", b"{}")
    storage.write_bytes(f"{key}/cleaned/part-0000.parquet", b"x" * 10)
    storage.write_bytes(f"{key}/cleaned/_SUCCESS", b"")
    storage.write_bytes(f"{key}/.summary.json.crc", b"")
    runner.set(job["id"], "DONE", started_at="2026-01-01T00:00:00+00:00", finished_at="2026-01-01T00:01:30+00:00")

    detail = client.get(f"/api/jobs/{job['id']}").json()
    assert detail["job"]["status"] == "completed"
    assert detail["job"]["duration_s"] == 90.0
    assert detail["summary"]["status"] == "completed"

    outputs = client.get(f"/api/jobs/{job['id']}/outputs").json()
    paths = [o["path"] for o in outputs]
    assert paths == ["summary.json", "kmeans/metrics.json", "cleaned/"]
    folder = outputs[-1]
    assert folder["kind"] == "folder" and folder["files"] == 1 and folder["url"] is None
    dl = client.get(outputs[0]["url"])
    assert dl.status_code == 200 and dl.json()["status"] == "completed"

    history = client.get("/api/jobs").json()
    assert history[0]["id"] == job["id"] and history[0]["status"] == "completed"
    assert client.get(f"/jobs/{job['id']}").status_code == 200


def test_failed_job_reads_error_json(env):
    client, runner, storage = env
    ds = upload(client, "c.csv", CSV)
    job = client.post("/api/jobs", json={"dataset_id": ds["id"]}).json()
    storage.write_bytes(f"outputs/{job['id']}/error.json", b'{"error": "DataValidationError: boom"}')
    runner.set(job["id"], "ERROR", finished_at="2026-01-01T00:00:05+00:00")
    j = client.get(f"/api/jobs/{job['id']}").json()["job"]
    assert j["status"] == "failed" and "boom" in j["error"]


def test_job_validation_errors(env):
    client, runner, _ = env
    bad = upload(client, "bad.csv", b"x\n1\n")
    assert client.post("/api/jobs", json={"dataset_id": bad["id"]}).status_code == 400
    assert client.post("/api/jobs", json={"dataset_id": "nope"}).status_code == 404
    ds = upload(client, "c.csv", CSV)
    assert client.post("/api/jobs", json={"dataset_id": ds["id"], "target": "Monthly Charges"}).status_code == 400
    assert client.post("/api/jobs", json={"dataset_id": ds["id"], "k": 1}).status_code == 422
    assert client.post("/api/jobs", json={"dataset_id": ds["id"], "tasks": ["bogus"]}).status_code == 422
    assert client.post("/api/jobs", json={"dataset_id": ds["id"], "tasks": []}).status_code == 400
    assert client.post("/api/jobs", json={"dataset_id": ds["id"], "sample_fraction": 0}).status_code == 422


def test_submission_failure_marks_failed(env):
    client, runner, _ = env
    ds = upload(client, "c.csv", CSV)
    runner.fail_submit = True
    job = client.post("/api/jobs", json={"dataset_id": ds["id"]}).json()
    assert job["status"] == "failed" and "cluster not found" in job["error"]


def test_cancel(env):
    client, runner, _ = env
    ds = upload(client, "c.csv", CSV)
    job = client.post("/api/jobs", json={"dataset_id": ds["id"]}).json()
    r = client.post(f"/api/jobs/{job['id']}/cancel")
    assert r.json()["status"] == "failed" and runner.cancelled == [job["id"]]
    assert client.post(f"/api/jobs/{job['id']}/cancel").status_code == 400


def test_unknown_job_404(env):
    assert env[0].get("/api/jobs/nope").status_code == 404
    assert env[0].get("/jobs/nope").status_code == 404


def test_benchmarks_endpoint(env):
    client, _, storage = env
    assert client.get("/api/benchmarks").json()["available"] is False
    storage.write_bytes("benchmarks/summary.json", b'{"available": true, "results": [{"task": "kmeans"}]}')
    assert client.get("/api/benchmarks").json()["results"][0]["task"] == "kmeans"


def test_access_token(tmp_path):
    settings = Settings(backend="local", local_data_dir=str(tmp_path), app_access_token="s3cret", _env_file=None)
    services = Services(
        settings=settings, storage=LocalStorage(tmp_path / "s"), runner=FakeRunner(), store=JsonFileStore(None)
    )
    client = TestClient(create_app(services))
    assert client.get("/healthz").status_code == 200
    assert client.get("/api/datasets").status_code == 401
    assert client.get("/").status_code == 401
    assert client.get("/api/datasets", headers={"X-Access-Token": "s3cret"}).status_code == 200
    r = client.get("/?token=s3cret")
    assert r.status_code == 200 and "sp_token" in r.cookies
    assert client.get("/api/datasets").status_code == 200  # cookie now set


def test_build_pipeline_args_options():
    class S:
        storage = LocalStorage("/tmp/sparkpulse-test-storage")

    job = {
        "id": "j1",
        "tasks": ["profile"],
        "output_key": "outputs/j1",
        "params": {
            "k": 4,
            "num_trees": 10,
            "target": None,
            "group_by": "a,b",
            "sample_fraction": 0.5,
            "elbow": True,
            "save_model": True,
        },
    }
    args = build_pipeline_args(job, {"key": "raw/x/d.csv", "format": "csv"}, S)
    assert "--target" not in args
    assert args[args.index("--group-by") + 1] == "a,b"
    assert args[args.index("--sample-fraction") + 1] == "0.5"
    assert "--elbow" in args and "--save-model" in args


def test_spark_column_name_matches_spark_sanitizer():
    assert spark_column_name("Monthly Charges") == "Monthly_Charges"
    assert spark_column_name("1st") == "c_1st"
    assert spark_column_name("a.b") == "a_b"
