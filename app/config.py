"""Application settings loaded from environment variables (or a .env file).

BACKEND picks a preset; each component can be overridden individually:

| preset | STORAGE_BACKEND | RUNNER_BACKEND | STORE_BACKEND | stack                                      |
|--------|-----------------|----------------|---------------|--------------------------------------------|
| gcp    | gcs             | dataproc       | firestore     | Google Cloud (Dataproc, GCS, Firestore)    |
| oss    | s3              | spark_submit   | sql           | MinIO + Spark standalone + PostgreSQL      |
| local  | local           | local          | json          | filesystem + local Spark + JSON file       |
"""

from functools import lru_cache
from typing import Literal

from pydantic_settings import BaseSettings, SettingsConfigDict

StorageBackend = Literal["gcs", "s3", "local"]
RunnerBackend = Literal["dataproc", "spark_submit", "local"]
StoreBackend = Literal["firestore", "sql", "json"]

PRESETS: dict[str, tuple[str, str, str]] = {
    "gcp": ("gcs", "dataproc", "firestore"),
    "oss": ("s3", "spark_submit", "sql"),
    "local": ("local", "local", "json"),
}


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    backend: Literal["gcp", "oss", "local"] = "local"
    storage_backend: StorageBackend | None = None
    runner_backend: RunnerBackend | None = None
    store_backend: StoreBackend | None = None

    # Shared
    bucket: str = ""
    app_access_token: str = ""
    max_upload_mb: int = 2048
    signed_url_minutes: int = 30
    poll_interval_s: int = 5

    # Google Cloud
    project_id: str = ""
    region: str = "europe-west1"
    cluster_name: str = "sparkpulse-main"
    code_prefix: str = "code"

    # S3-compatible storage (MinIO, AWS S3, Ceph, ...)
    s3_endpoint_url: str = ""  # used by the app, e.g. http://minio:9000 (empty = AWS)
    s3_public_endpoint_url: str = ""  # used in presigned URLs for the browser, e.g. http://localhost:9000
    s3_spark_endpoint_url: str = ""  # used by Spark (s3a); defaults to s3_endpoint_url
    s3_access_key: str = ""
    s3_secret_key: str = ""
    s3_region: str = "us-east-1"
    s3_uri_scheme: str = "s3a"

    # spark-submit runner (Spark standalone master, local[*], YARN, k8s://...)
    spark_master_url: str = "local[*]"
    spark_submit_bin: str = "spark-submit"
    spark_driver_host: str = ""  # hostname executors use to reach the driver (client mode in containers)
    spark_conf: str = ""  # extra Spark conf, comma separated k=v
    spark_executor_memory: str = "1g"
    spark_driver_memory: str = "1g"
    spark_event_log_dir: str = ""  # e.g. file:///spark-events or s3a://bucket/spark-events -> Spark History Server
    # Browser links shown on job pages (optional)
    spark_history_url: str = ""  # e.g. http://localhost:18080 (finished jobs: jobs/stages/executors)
    spark_live_ui_url: str = ""  # e.g. http://localhost:4040 (only while a job runs)

    # SQL store (SQLite file or PostgreSQL)
    database_url: str = "sqlite:///./local_data/sparkpulse.db"

    # local runner / storage
    local_data_dir: str = "./local_data"
    local_max_concurrent_jobs: int = 1

    @property
    def max_upload_bytes(self) -> int:
        return self.max_upload_mb * 1024 * 1024

    @property
    def storage(self) -> str:
        return self.storage_backend or PRESETS[self.backend][0]

    @property
    def runner(self) -> str:
        return self.runner_backend or PRESETS[self.backend][1]

    @property
    def store(self) -> str:
        return self.store_backend or PRESETS[self.backend][2]

    @property
    def components(self) -> dict[str, str]:
        return {"storage": self.storage, "runner": self.runner, "store": self.store}

    @property
    def extra_spark_conf(self) -> dict[str, str]:
        pairs = [p.split("=", 1) for p in self.spark_conf.split(",") if "=" in p]
        return {k.strip(): v.strip() for k, v in pairs}


@lru_cache
def get_settings() -> Settings:
    return Settings()
