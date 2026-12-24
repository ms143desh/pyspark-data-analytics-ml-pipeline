"""Wire storage, runner and store implementations for the configured backend."""

import logging
from dataclasses import dataclass
from pathlib import Path

from app.config import Settings
from app.runner import DataprocRunner, LocalRunner, Runner
from app.storage import GCSStorage, LocalStorage, Storage
from app.store import FirestoreStore, JsonFileStore, Store

REPO_ROOT = Path(__file__).resolve().parents[1]
SAMPLE_DIR = REPO_ROOT / "data" / "sample"
log = logging.getLogger("sparkpulse")


@dataclass
class Services:
    settings: Settings
    storage: Storage
    runner: Runner
    store: Store


def seed_local_samples(storage: LocalStorage) -> None:
    if not SAMPLE_DIR.exists():
        return
    for f in SAMPLE_DIR.iterdir():
        if f.suffix in (".csv", ".json", ".parquet") and not storage.exists(f"samples/{f.name}"):
            storage.copy_in(f, f"samples/{f.name}")


def build_services(settings: Settings) -> Services:
    if settings.backend == "gcp":
        if not settings.bucket:
            raise RuntimeError("BUCKET must be set when BACKEND=gcp")
        return Services(
            settings=settings,
            storage=GCSStorage(settings.bucket, settings.project_id or None, settings.signed_url_minutes),
            runner=DataprocRunner(
                settings.project_id, settings.region, settings.cluster_name, settings.bucket, settings.code_prefix
            ),
            store=FirestoreStore(settings.project_id or None),
        )
    root = Path(settings.local_data_dir).resolve()
    storage = LocalStorage(root / "storage")
    seed_local_samples(storage)
    log.info("Local backend: data in %s", root)
    return Services(
        settings=settings,
        storage=storage,
        runner=LocalRunner(REPO_ROOT, root / "logs", settings.local_max_concurrent_jobs),
        store=JsonFileStore(root / "db.json"),
    )
