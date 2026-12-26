"""Wire storage, runner and store implementations from settings (see app/config.py for presets)."""

import logging
import time
from dataclasses import dataclass
from pathlib import Path

from app.config import Settings
from app.runner import DataprocRunner, LocalRunner, Runner, SparkSubmitRunner
from app.storage import GCSStorage, LocalStorage, S3Storage, Storage
from app.store import FirestoreStore, JsonFileStore, SqlStore, Store

REPO_ROOT = Path(__file__).resolve().parents[1]
SAMPLE_DIR = REPO_ROOT / "data" / "sample"
log = logging.getLogger("sparkpulse")


@dataclass
class Services:
    settings: Settings
    storage: Storage
    runner: Runner
    store: Store


def seed_samples(storage: Storage) -> None:
    """Copy bundled demo datasets into samples/ (local or S3 storage) so the UI offers one-click samples."""
    if not SAMPLE_DIR.exists():
        return
    for f in sorted(SAMPLE_DIR.iterdir()):
        if f.suffix in (".csv", ".json", ".parquet") and not storage.exists(f"samples/{f.name}"):
            storage.write_bytes(f"samples/{f.name}", f.read_bytes())


def s3a_conf(settings: Settings) -> dict[str, str]:
    """Spark/Hadoop settings so executors can read/write the same S3/MinIO bucket via s3a://."""
    endpoint = settings.s3_spark_endpoint_url or settings.s3_endpoint_url
    conf = {
        "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
        "spark.hadoop.fs.s3a.fast.upload": "true",
    }
    if settings.s3_access_key:
        conf |= {
            "spark.hadoop.fs.s3a.access.key": settings.s3_access_key,
            "spark.hadoop.fs.s3a.secret.key": settings.s3_secret_key,
            "spark.hadoop.fs.s3a.aws.credentials.provider": "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        }
    if endpoint:
        conf |= {
            "spark.hadoop.fs.s3a.endpoint": endpoint,
            "spark.hadoop.fs.s3a.path.style.access": "true",
            "spark.hadoop.fs.s3a.connection.ssl.enabled": str(endpoint.startswith("https")).lower(),
        }
    return conf


def build_storage(settings: Settings, root: Path) -> Storage:
    if settings.storage == "gcs":
        if not settings.bucket:
            raise RuntimeError("BUCKET must be set for STORAGE_BACKEND=gcs")
        return GCSStorage(settings.bucket, settings.project_id or None, settings.signed_url_minutes)
    if settings.storage == "s3":
        if not settings.bucket:
            raise RuntimeError("BUCKET must be set for STORAGE_BACKEND=s3")
        storage = S3Storage(
            settings.bucket,
            settings.s3_endpoint_url,
            settings.s3_public_endpoint_url,
            settings.s3_access_key,
            settings.s3_secret_key,
            settings.s3_region,
            settings.signed_url_minutes,
            settings.s3_uri_scheme,
        )
        for attempt in range(30):  # object storage container may still be starting
            try:
                storage.ensure_bucket()
                break
            except Exception as exc:
                if attempt == 29:
                    raise
                log.info("Waiting for S3 endpoint %s (%s)", settings.s3_endpoint_url, exc)
                time.sleep(2)
        seed_samples(storage)
        return storage
    storage = LocalStorage(root / "storage")
    seed_samples(storage)
    return storage


def build_runner(settings: Settings, root: Path) -> Runner:
    if settings.runner == "dataproc":
        if settings.storage != "gcs":
            raise RuntimeError("RUNNER_BACKEND=dataproc requires STORAGE_BACKEND=gcs")
        return DataprocRunner(
            settings.project_id, settings.region, settings.cluster_name, settings.bucket, settings.code_prefix
        )
    if settings.runner == "spark_submit":
        conf = {
            "spark.executor.memory": settings.spark_executor_memory,
            "spark.driver.memory": settings.spark_driver_memory,
            "spark.ui.showConsoleProgress": "false",
        }
        if settings.spark_driver_host:
            conf |= {"spark.driver.host": settings.spark_driver_host, "spark.driver.bindAddress": "0.0.0.0"}
        if settings.storage == "s3":
            conf |= s3a_conf(settings)
        if settings.spark_event_log_dir:  # replayed by the Spark History Server after the job ends
            conf |= {"spark.eventLog.enabled": "true", "spark.eventLog.dir": settings.spark_event_log_dir}
        conf |= settings.extra_spark_conf
        return SparkSubmitRunner(
            REPO_ROOT,
            root / "logs",
            settings.spark_master_url,
            conf,
            settings.spark_submit_bin,
            settings.local_max_concurrent_jobs,
        )
    if settings.storage not in ("local",):
        raise RuntimeError("RUNNER_BACKEND=local requires STORAGE_BACKEND=local (use spark_submit for s3)")
    return LocalRunner(REPO_ROOT, root / "logs", settings.local_max_concurrent_jobs)


def build_store(settings: Settings, root: Path) -> Store:
    if settings.store == "firestore":
        return FirestoreStore(settings.project_id or None)
    if settings.store == "sql":
        return SqlStore(settings.database_url)
    return JsonFileStore(root / "db.json")


def build_services(settings: Settings) -> Services:
    root = Path(settings.local_data_dir).resolve()
    services = Services(
        settings=settings,
        storage=build_storage(settings, root),
        runner=build_runner(settings, root),
        store=build_store(settings, root),
    )
    log.info("SparkPulse backends: %s", settings.components)
    return services
