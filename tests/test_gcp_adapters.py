"""Cloud adapters tested with mocked Google clients (no network)."""

from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from app.runner import DataprocRunner, map_dataproc_state
from app.storage import GCSStorage
from app.store import FirestoreStore


def status(state, ts=None, details=""):
    return SimpleNamespace(state=SimpleNamespace(name=state), state_start_time=ts, details=details)


@pytest.mark.parametrize(
    "state,expected",
    [
        ("PENDING", "queued"),
        ("SETUP_DONE", "queued"),
        ("RUNNING", "running"),
        ("DONE", "completed"),
        ("ERROR", "failed"),
        ("CANCELLED", "failed"),
        ("ATTEMPT_FAILURE", "failed"),
        ("WHATEVER", "queued"),
    ],
)
def test_state_mapping(state, expected):
    assert map_dataproc_state(state) == expected


def test_dataproc_submit_builds_job():
    client = MagicMock()
    client.submit_job.return_value = SimpleNamespace(
        reference=SimpleNamespace(job_id="sparkpulse-abc"),
        status=status("PENDING"),
        driver_output_resource_uri="gs://b/driver",
    )
    runner = DataprocRunner("proj", "europe-west1", "sparkpulse-main", "bkt", client=client)
    res = runner.submit("abc", ["--input", "gs://bkt/raw/x.csv"])
    req = client.submit_job.call_args.kwargs["request"]
    assert req["project_id"] == "proj" and req["region"] == "europe-west1"
    job = req["job"]
    assert job["placement"]["cluster_name"] == "sparkpulse-main"
    assert job["pyspark_job"]["main_python_file_uri"] == "gs://bkt/code/main.py"
    assert job["pyspark_job"]["python_file_uris"] == ["gs://bkt/code/spark_jobs.zip"]
    assert job["pyspark_job"]["args"] == ["--input", "gs://bkt/raw/x.csv"]
    assert job["reference"]["job_id"] == "sparkpulse-abc"
    assert res == {
        "external_id": "sparkpulse-abc",
        "external_state": "PENDING",
        "status": "queued",
        "cluster": "sparkpulse-main",
        "driver_output_uri": "gs://b/driver",
    }


def test_dataproc_refresh_running_and_done():
    t0 = datetime(2026, 1, 1, 10, 0, tzinfo=UTC)
    t1 = datetime(2026, 1, 1, 10, 3, tzinfo=UTC)
    client = MagicMock()
    runner = DataprocRunner("p", "r", "c", "b", client=client)
    client.get_job.return_value = SimpleNamespace(
        status=status("RUNNING", t0), status_history=[status("PENDING")], driver_output_resource_uri=""
    )
    upd = runner.refresh({"external_id": "x"})
    assert upd["status"] == "running" and upd["started_at"] == "2026-01-01T10:00:00+00:00"

    client.get_job.return_value = SimpleNamespace(
        status=status("ERROR", t1, details="Google Cloud Dataproc Agent reports job failure"),
        status_history=[status("PENDING"), status("RUNNING", t0)],
        driver_output_resource_uri="gs://d",
    )
    upd = runner.refresh({"external_id": "x", "started_at": "2026-01-01T10:00:00+00:00"})
    assert upd["status"] == "failed"
    assert upd["finished_at"] == "2026-01-01T10:03:00+00:00"
    assert "job failure" in upd["error"]
    assert "started_at" not in upd


def test_dataproc_cancel():
    client = MagicMock()
    DataprocRunner("p", "r", "c", "b", client=client).cancel({"external_id": "sparkpulse-x"})
    assert client.cancel_job.call_args.kwargs["request"]["job_id"] == "sparkpulse-x"


def make_gcs(credentials=None):
    client = MagicMock()
    bucket = client.bucket.return_value
    return GCSStorage("bkt", client=client, credentials=credentials), client, bucket


def test_gcs_basic_ops():
    gcs, client, bucket = make_gcs()
    assert gcs.uri("raw/a.csv") == "gs://bkt/raw/a.csv"
    bucket.blob.return_value.download_as_bytes.return_value = b'{"a": 1}'
    assert gcs.read_json("x.json") == {"a": 1}
    gcs.read_bytes("x", 0, 100)
    bucket.blob.return_value.download_as_bytes.assert_called_with(start=0, end=99)
    client.list_blobs.return_value = [SimpleNamespace(name="outputs/j/a.json", size=3, updated=None)]
    assert gcs.list("outputs/j/") == [{"key": "outputs/j/a.json", "size": 3, "updated": None}]
    with pytest.raises(ValueError):
        gcs.uri("../secret")


def test_gcs_read_json_missing_returns_none():
    gcs, _, bucket = make_gcs()

    class NotFound(Exception):
        pass

    bucket.blob.return_value.download_as_bytes.side_effect = NotFound("nope")
    assert gcs.read_json("missing.json") is None


def test_gcs_signed_url_with_token_credentials():
    creds = SimpleNamespace(valid=True, token="tok", service_account_email="sa@p.iam.gserviceaccount.com")
    gcs, _, bucket = make_gcs(credentials=creds)
    bucket.blob.return_value.generate_signed_url.return_value = "https://signed"
    target = gcs.upload_target("raw/x/a.csv", "text/csv")
    assert target == {"url": "https://signed", "method": "PUT", "headers": {"Content-Type": "text/csv"}}
    kwargs = bucket.blob.return_value.generate_signed_url.call_args.kwargs
    assert kwargs["method"] == "PUT" and kwargs["version"] == "v4" and kwargs["content_type"] == "text/csv"
    assert kwargs["service_account_email"] == "sa@p.iam.gserviceaccount.com" and kwargs["access_token"] == "tok"
    gcs.download_url("outputs/j/summary.json")
    kwargs = bucket.blob.return_value.generate_signed_url.call_args.kwargs
    assert kwargs["method"] == "GET" and 'filename="summary.json"' in kwargs["response_disposition"]


def test_gcs_signed_url_user_credentials_error():
    creds = SimpleNamespace(valid=True, token="tok")
    gcs, _, _ = make_gcs(credentials=creds)
    with pytest.raises(RuntimeError, match="service account"):
        gcs.upload_target("raw/a.csv", "text/csv")


def test_firestore_store():
    client = MagicMock()
    store = FirestoreStore(client=client)
    store.put("jobs", "j1", {"id": "j1"})
    client.collection.assert_called_with("jobs")
    client.collection.return_value.document.assert_called_with("j1")
    client.collection.return_value.document.return_value.set.assert_called_with({"id": "j1"})
    snap = SimpleNamespace(exists=True, to_dict=lambda: {"id": "j1", "status": "running"})
    client.collection.return_value.document.return_value.get.return_value = snap
    assert store.update("jobs", "j1", {"status": "running"})["status"] == "running"
    client.collection.return_value.document.return_value.set.assert_called_with({"status": "running"}, merge=True)
    assert store.get("jobs", "j1")["id"] == "j1"
