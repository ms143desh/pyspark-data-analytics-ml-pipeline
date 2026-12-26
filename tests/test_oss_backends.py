"""Open-source backends: settings presets, S3/MinIO storage (moto), SQL store, spark-submit runner."""

import json
import time
from pathlib import Path

import boto3
import pytest
import requests
from fastapi.testclient import TestClient
from moto.server import ThreadedMotoServer

from app.config import Settings
from app.main import create_app
from app.runner import SparkSubmitRunner, build_code_zip
from app.services import REPO_ROOT, Services, build_runner, build_services, s3a_conf
from app.storage import S3Storage
from app.store import JsonFileStore, SqlStore


def settings(**kw) -> Settings:
    return Settings(_env_file=None, **kw)


# ---------- configuration ----------
@pytest.mark.parametrize(
    "backend,expected",
    [
        ("gcp", {"storage": "gcs", "runner": "dataproc", "store": "firestore"}),
        ("oss", {"storage": "s3", "runner": "spark_submit", "store": "sql"}),
        ("local", {"storage": "local", "runner": "local", "store": "json"}),
    ],
)
def test_presets(backend, expected):
    assert settings(backend=backend).components == expected


def test_component_overrides_and_extra_conf():
    s = settings(
        backend="gcp",
        storage_backend="s3",
        runner_backend="spark_submit",
        store_backend="sql",
        spark_conf="spark.executor.cores=2, spark.sql.adaptive.enabled=true",
    )
    assert s.components == {"storage": "s3", "runner": "spark_submit", "store": "sql"}
    assert s.extra_spark_conf == {"spark.executor.cores": "2", "spark.sql.adaptive.enabled": "true"}


def test_env_variables_drive_settings(monkeypatch):
    monkeypatch.setenv("BACKEND", "oss")
    monkeypatch.setenv("STORE_BACKEND", "json")
    monkeypatch.setenv("SPARK_MASTER_URL", "spark://spark-master:7077")
    s = Settings(_env_file=None)
    assert s.components == {"storage": "s3", "runner": "spark_submit", "store": "json"}
    assert s.spark_master_url == "spark://spark-master:7077"


def test_invalid_combinations(tmp_path):
    with pytest.raises(RuntimeError, match="requires STORAGE_BACKEND=gcs"):
        build_runner(settings(runner_backend="dataproc", storage_backend="local"), tmp_path)
    with pytest.raises(RuntimeError, match="requires STORAGE_BACKEND=local"):
        build_runner(settings(runner_backend="local", storage_backend="s3"), tmp_path)


def test_s3a_conf():
    conf = s3a_conf(settings(s3_endpoint_url="http://minio:9000", s3_access_key="k", s3_secret_key="s"))
    assert conf["spark.hadoop.fs.s3a.endpoint"] == "http://minio:9000"
    assert conf["spark.hadoop.fs.s3a.path.style.access"] == "true"
    assert conf["spark.hadoop.fs.s3a.connection.ssl.enabled"] == "false"
    assert conf["spark.hadoop.fs.s3a.access.key"] == "k"
    spark_ep = s3a_conf(settings(s3_endpoint_url="http://a:9000", s3_spark_endpoint_url="https://b"))
    assert spark_ep["spark.hadoop.fs.s3a.endpoint"] == "https://b"
    assert "spark.hadoop.fs.s3a.access.key" not in spark_ep


# ---------- S3 / MinIO storage (moto S3 server) ----------
@pytest.fixture(scope="module")
def s3_server():
    server = ThreadedMotoServer(ip_address="127.0.0.1", port=0)
    server.start()
    host, port = server.get_host_and_port()
    yield f"http://{host}:{port}"
    server.stop()


@pytest.fixture
def s3(s3_server):
    bucket = f"b{time.time_ns()}"
    storage = S3Storage(
        bucket, endpoint_url=s3_server, public_endpoint_url=s3_server, access_key="test", secret_key="test"
    )
    storage.ensure_bucket()
    return storage


def test_s3_object_ops(s3):
    assert s3.uri("raw/x/a.csv").startswith("s3a://") and not s3.exists("raw/x/a.csv")
    s3.write_bytes("raw/x/a.csv", b"a,b\n1,2\n", "text/csv")
    s3.write_bytes("outputs/j/summary.json", json.dumps({"status": "completed"}).encode())
    s3.write_bytes("outputs/j/cleaned/", b"")  # s3a directory marker is ignored
    assert s3.exists("raw/x/a.csv") and s3.size("raw/x/a.csv") == 8
    assert s3.read_bytes("raw/x/a.csv", 0, 3) == b"a,b"
    assert s3.read_bytes("raw/x/a.csv", 4) == b"1,2\n"
    assert s3.read_json("outputs/j/summary.json") == {"status": "completed"}
    assert s3.read_json("outputs/j/missing.json") is None
    assert [o["key"] for o in s3.list("outputs/j/")] == ["outputs/j/summary.json"]


def test_s3_presigned_upload_and_download(s3):
    target = s3.upload_target("raw/y/data.csv", "text/csv")
    put = requests.put(target["url"], data=b"x,y\n1,2\n", headers=target["headers"], timeout=10)
    assert put.status_code == 200
    got = requests.get(s3.download_url("raw/y/data.csv"), timeout=10)
    assert got.content == b"x,y\n1,2\n"
    assert 'filename="data.csv"' in got.headers.get("Content-Disposition", "")


def test_public_endpoint_used_for_signing(s3_server):
    s = S3Storage(
        "bkt", endpoint_url=s3_server, public_endpoint_url="http://localhost:19000", access_key="k", secret_key="s"
    )
    assert s.upload_target("raw/a.csv", "text/csv")["url"].startswith("http://localhost:19000/bkt/raw/a.csv")


def test_api_with_s3_storage(s3, tmp_path):
    """Upload flow through the API against S3 presigned URLs (browser path)."""
    from tests.test_api import CSV, FakeRunner

    services = Services(
        settings=settings(backend="oss", bucket=s3.bucket_name, local_data_dir=str(tmp_path)),
        storage=s3,
        runner=FakeRunner(),
        store=SqlStore("sqlite:///:memory:"),
    )
    client = TestClient(create_app(services))
    signed = client.post("/api/uploads/sign", json={"filename": "c.csv", "size": len(CSV)}).json()
    assert signed["uri"].startswith(f"s3a://{s3.bucket_name}/raw/")
    assert requests.put(signed["upload"]["url"], data=CSV, headers=signed["upload"]["headers"], timeout=10).ok
    ds = client.post(f"/api/datasets/{signed['dataset_id']}/validate").json()
    assert ds["status"] == "valid" and ds["validation"]["columns"] == ["Age", "Monthly Charges", "churn"]
    job = client.post("/api/jobs", json={"dataset_id": ds["id"]}).json()
    s3.write_bytes(f"outputs/{job['id']}/kmeans/metrics.json", b"{}")
    outputs = client.get(f"/api/jobs/{job['id']}/outputs").json()
    assert outputs[0]["path"] == "kmeans/metrics.json" and outputs[0]["url"].startswith("http")


def test_build_services_oss_preset(s3_server, tmp_path):
    s = settings(
        backend="oss",
        bucket="svc-bucket",
        s3_endpoint_url=s3_server,
        s3_access_key="t",
        s3_secret_key="t",
        spark_master_url="spark://spark-master:7077",
        spark_driver_host="app",
        database_url=f"sqlite:///{tmp_path}/db.sqlite",
        local_data_dir=str(tmp_path),
    )
    services = build_services(s)
    assert isinstance(services.storage, S3Storage) and isinstance(services.store, SqlStore)
    assert isinstance(services.runner, SparkSubmitRunner)
    boto3.client(
        "s3", endpoint_url=s3_server, aws_access_key_id="t", aws_secret_access_key="t", region_name="us-east-1"
    ).head_bucket(Bucket="svc-bucket")  # bucket auto-created
    props = services.runner.properties_file.read_text()
    assert "spark.driver.host app" in props and "spark.hadoop.fs.s3a.secret.key t" in props
    assert oct(services.runner.properties_file.stat().st_mode)[-3:] == "600"
    cmd = services.runner.build_command("j1", ["--input", "s3a://b/x.csv"])
    assert cmd[:3] == ["spark-submit", "--master", "spark://spark-master:7077"]
    assert "secret" not in " ".join(cmd)


def test_event_log_and_ui_links(tmp_path):
    s = settings(
        backend="local",
        runner_backend="spark_submit",
        local_data_dir=str(tmp_path),
        spark_event_log_dir="file:///spark-events",
        spark_history_url="http://localhost:18080",
        spark_live_ui_url="http://localhost:4040",
    )
    props = build_runner(s, tmp_path).properties_file.read_text()
    assert "spark.eventLog.enabled true" in props and "spark.eventLog.dir file:///spark-events" in props
    no_log = build_runner(settings(runner_backend="spark_submit", local_data_dir=str(tmp_path / "b")), tmp_path / "b")
    assert "eventLog" not in no_log.properties_file.read_text()
    from tests.test_api import FakeRunner

    client = TestClient(
        create_app(
            Services(
                settings=s,
                storage=__import__("app.storage", fromlist=["x"]).LocalStorage(tmp_path / "st"),
                runner=FakeRunner(),
                store=JsonFileStore(None),
            )
        )
    )
    cfg = client.get("/api/config").json()
    assert cfg["spark_history_url"] == "http://localhost:18080" and cfg["spark_live_ui_url"] == "http://localhost:4040"
    assert 'data-history-url="http://localhost:18080"' in client.get("/").text


# ---------- SQL store ----------
@pytest.mark.parametrize("url_kind", ["memory", "file"])
def test_sql_store(tmp_path, url_kind):
    url = "sqlite:///:memory:" if url_kind == "memory" else f"sqlite:///{tmp_path}/sub/db.sqlite"
    store = SqlStore(url)
    store.put("jobs", "a", {"id": "a", "created_at": "2026-01-01T00:00:00", "status": "queued"})
    store.put("jobs", "b", {"id": "b", "created_at": "2026-01-02T00:00:00", "status": "queued"})
    store.put("datasets", "a", {"id": "a", "created_at": "2026-01-03T00:00:00"})
    assert [d["id"] for d in store.list("jobs")] == ["b", "a"]
    assert store.update("jobs", "a", {"status": "running"})["status"] == "running"
    assert store.get("jobs", "a")["status"] == "running"
    assert store.update("jobs", "zzz", {"x": 1}) is None and store.get("jobs", "zzz") is None
    store.put("jobs", "a", {"id": "a", "created_at": "2026-01-01T00:00:00", "status": "completed"})  # upsert
    assert store.get("jobs", "a")["status"] == "completed" and len(store.list("jobs", limit=1)) == 1
    if url_kind == "file":
        assert SqlStore(url).get("jobs", "b")["id"] == "b"  # persisted


def test_sql_store_rejects_unknown_url():
    with pytest.raises(ValueError):
        SqlStore("mysql://x")


@pytest.mark.skipif("not __import__('os').environ.get('TEST_POSTGRES_URL')", reason="set TEST_POSTGRES_URL")
def test_postgres_store():
    import os

    store = SqlStore(os.environ["TEST_POSTGRES_URL"])
    doc_id = f"t{time.time_ns()}"
    store.put("jobs", doc_id, {"id": doc_id, "created_at": "2099-01-01", "status": "queued"})
    assert store.update("jobs", doc_id, {"status": "done"})["status"] == "done"
    assert store.list("jobs", limit=1)[0]["id"] == doc_id


# ---------- spark-submit runner (real Spark via the pip-installed spark-submit, master local[2]) ----------
def test_code_zip_contains_package(tmp_path):
    import zipfile

    names = zipfile.ZipFile(build_code_zip(REPO_ROOT, tmp_path / "x.zip")).namelist()
    assert "spark_jobs/main.py" in names and "spark_jobs/__init__.py" in names


@pytest.mark.slow
def test_spark_submit_runner_end_to_end(tmp_path):
    import shutil
    import sys

    spark_submit = shutil.which("spark-submit") or str(Path(sys.executable).parent / "spark-submit")
    runner = SparkSubmitRunner(
        REPO_ROOT, tmp_path / "logs", "local[2]", {"spark.ui.showConsoleProgress": "false"}, spark_submit
    )
    services = Services(
        settings=settings(backend="local", runner_backend="spark_submit", local_data_dir=str(tmp_path)),
        storage=__import__("app.storage", fromlist=["LocalStorage"]).LocalStorage(tmp_path / "st"),
        runner=runner,
        store=JsonFileStore(None),
    )
    client = TestClient(create_app(services))
    content = Path(REPO_ROOT, "data/sample/customer_churn.csv").read_bytes()
    signed = client.post("/api/uploads/sign", json={"filename": "churn.csv", "size": len(content)}).json()
    client.put(signed["upload"]["url"], content=content, headers=signed["upload"]["headers"])
    ds = client.post(f"/api/datasets/{signed['dataset_id']}/validate").json()
    job = client.post("/api/jobs", json={"dataset_id": ds["id"], "target": "churn", "num_trees": 10}).json()
    deadline = time.time() + 300
    while time.time() < deadline:
        body = client.get(f"/api/jobs/{job['id']}").json()
        if body["job"]["status"] in ("completed", "failed"):
            break
        time.sleep(1)
    log = (tmp_path / "logs" / f"{job['id']}.log").read_text()
    assert body["job"]["status"] == "completed", log[-3000:]
    assert body["job"]["cluster"] == "local[2]"
    assert "spark-submit" in log.splitlines()[0] and "--properties-file" in log.splitlines()[0]
    assert body["summary"]["supervised"]["problem_type"] == "classification"
