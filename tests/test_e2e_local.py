"""Full-stack test: HTTP API -> LocalRunner -> real PySpark job subprocess -> outputs via API."""

import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app
from app.runner import LocalRunner
from app.services import REPO_ROOT, Services
from app.storage import LocalStorage
from app.store import JsonFileStore

pytestmark = pytest.mark.slow


def wait_for(client, job_id, statuses, timeout=300):
    deadline = time.time() + timeout
    seen = []
    while time.time() < deadline:
        body = client.get(f"/api/jobs/{job_id}").json()
        status = body["job"]["status"]
        if not seen or seen[-1] != status:
            seen.append(status)
        if status in statuses:
            return body, seen
        time.sleep(1)
    raise TimeoutError(f"job {job_id} stuck, statuses seen: {seen}")


def test_upload_run_download_real_spark(tmp_path):
    settings = Settings(backend="local", local_data_dir=str(tmp_path), _env_file=None)
    services = Services(
        settings=settings,
        storage=LocalStorage(tmp_path / "storage"),
        runner=LocalRunner(REPO_ROOT, tmp_path / "logs", max_concurrent=1),
        store=JsonFileStore(tmp_path / "db.json"),
    )
    client = TestClient(create_app(services))

    content = Path(REPO_ROOT, "data/sample/sample_taxi.csv").read_bytes()
    signed = client.post("/api/uploads/sign", json={"filename": "taxi.csv", "size": len(content)}).json()
    assert client.put(signed["upload"]["url"], content=content, headers=signed["upload"]["headers"]).status_code == 200
    ds = client.post(f"/api/datasets/{signed['dataset_id']}/validate").json()
    assert ds["status"] == "valid"

    job = client.post("/api/jobs", json={"dataset_id": ds["id"], "num_trees": 10, "k": 4}).json()
    # second job waits in the queue because max_concurrent=1
    bad = client.post(
        "/api/jobs", json={"dataset_id": ds["id"], "target": "fare_amount", "tasks": ["profile"], "group_by": "x"}
    ).json()
    assert client.get(f"/api/jobs/{bad['id']}").json()["job"]["status"] == "queued"

    body, seen = wait_for(client, job["id"], {"completed", "failed"})
    assert body["job"]["status"] == "completed", body["job"].get("error")
    assert "running" in seen
    summary = body["summary"]
    assert summary["status"] == "completed"
    assert all(s == "completed" for s in summary["task_status"].values())
    assert body["job"]["duration_s"] > 0

    outputs = client.get(f"/api/jobs/{job['id']}/outputs").json()
    paths = {o["path"] for o in outputs}
    assert {
        "summary.json",
        "profile.json",
        "supervised/metrics.json",
        "kmeans/cluster_sizes.csv",
        "features/correlations.json",
        "aggregation/by_hour.csv",
        "cleaned/",
    } <= paths
    csv_file = next(o for o in outputs if o["path"] == "kmeans/cluster_sizes.csv")
    r = client.get(csv_file["url"])
    assert r.status_code == 200 and r.text.startswith("cluster,size,pct")

    body2, _ = wait_for(client, bad["id"], {"completed", "failed"})
    assert body2["job"]["status"] == "completed"

    # invalid target at runtime -> failed status with error
    fail = client.post("/api/jobs", json={"dataset_id": ds["id"], "target": "no_such_column", "tasks": ["profile"]})
    assert fail.status_code == 400  # caught early by API column check


def test_spark_failure_surfaces_as_failed(tmp_path):
    settings = Settings(backend="local", local_data_dir=str(tmp_path), _env_file=None)
    services = Services(
        settings=settings,
        storage=LocalStorage(tmp_path / "storage"),
        runner=LocalRunner(REPO_ROOT, tmp_path / "logs"),
        store=JsonFileStore(None),
    )
    client = TestClient(create_app(services))
    content = b"a,b\n,\n,\n"  # structurally valid CSV, but every value is null
    signed = client.post("/api/uploads/sign", json={"filename": "nulls.csv", "size": len(content)}).json()
    client.put(signed["upload"]["url"], content=content, headers=signed["upload"]["headers"])
    ds = client.post(f"/api/datasets/{signed['dataset_id']}/validate").json()
    assert ds["status"] == "valid"
    job = client.post("/api/jobs", json={"dataset_id": ds["id"], "tasks": ["profile"]}).json()
    body, _ = wait_for(client, job["id"], {"completed", "failed"}, timeout=180)
    assert body["job"]["status"] == "failed"
    assert "All columns are null" in body["job"]["error"]
    assert body["summary"]["status"] == "failed"
