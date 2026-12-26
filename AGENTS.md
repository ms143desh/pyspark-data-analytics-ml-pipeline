# AGENTS.md — SparkPulse

Source of truth for design: `PROJECT_PLAN.md`, `docs/ARCHITECTURE.md`.

## Stack
- GCP: Dataproc `2.2-debian12` (Spark 3.5, Python 3.11), GCS, Cloud Run, Firestore. Region `europe-west1`.
- App: FastAPI + Jinja2 + vanilla JS + Chart.js in `app/` (factory: `app.main:create_app`).
- Spark jobs: `spark_jobs/` (zipped to `gs://$BUCKET/code/spark_jobs.zip`, entry `code/main.py`).
- Backends (env, see `.env.example`, `app/config.py`): `BACKEND=gcp|oss|local` preset, overridable per component with
  `STORAGE_BACKEND=gcs|s3|local`, `RUNNER_BACKEND=dataproc|spark_submit|local`, `STORE_BACKEND=firestore|sql|json`.
- Open-source stack: `docker-compose.yml` + `Dockerfile.oss` (SeaweedFS S3 :8333, PostgreSQL, Spark standalone master :8080
  + scalable workers, app :8000). MinIO Docker images are no longer published, so SeaweedFS is used; any S3 endpoint works.

## Local environment
- Python 3.11 venv in `.venv` (`make setup`); system Python 3.7 is too old.
- Spark needs Java 17: Makefile exports `JAVA_HOME=$(/usr/libexec/java_home -v 17)`; tests/conftest.py does the same.
- Config via env vars / `.env` (see `.env.example`); never commit `.env` or keys.

## Commands
- Tests: `make test` (~190 tests, ~4 min; Postgres test runs only with TEST_POSTGRES_URL) or `make test-fast` (skip slow full-stack tests)
- Lint/format: `make lint`, `make format` (ruff, line length 120)
- Run app locally: `make run-local` → http://localhost:8000
- Cloud: `make gcp-setup cluster upload-code upload-data smoke deploy`; benchmark: `make bench-data benchmark analyze`
- OSS stack: `./start.sh [--no-build] [--workers N] [--demo] [--logs]`, `./stop.sh [--purge --yes]`
  (start.sh checks ports 8000/8080/8333/8888/4040 first; override with APP_PORT/SPARK_UI_PORT/S3_PORT/S3_BROWSER_PORT/
  SPARK_APP_UI_PORT). :8333 is the S3 API (signed requests only -> AccessDenied in a browser is expected);
  :8888/buckets/sparkpulse/ is the SeaweedFS filer browser, bound to 127.0.0.1 because it has no auth.
  :18080 Spark History Server (event logs in the shared `spark-events` volume; app writes them via SPARK_EVENT_LOG_DIR);
  :4040 is only the live driver UI. summary.json/error.json record spark.application_id for history links.
  Make wrappers: `make oss-up`, `make oss-scale OSS_WORKERS=4`, `make benchmark-oss`, `make oss-down`
- Docker Desktop here has 8 GB: keep 8 workers x executor memory small (benchmark default 512m).
- Local benchmark pipeline check: `make benchmark-local` then `make analyze RUN=benchmark/results/raw/local`

## Sample data
- `data/sample/`: 12 synthetic datasets (taxi, churn + 8 industries from `scripts/domain_datasets.py`, each with its
  own seeded RNG). After changing a generator run `make sample-data`; `tests/test_sample_datasets.py` fails if files
  drift from the generators. Expected auto-targets live in that test (`EXPECTED`); `choose_default_target` uses
  `TARGET_HINTS` (exact, then substring), then the last column if it is a label.

## Conventions
- PySpark: `from pyspark.sql import functions as F`; no `toPandas()`; cache the cleaned DataFrame; seed=42.
- Small outputs via `spark_jobs/io_utils.py` (Hadoop FS → works for local and gs://).
- UI statuses only: `queued`, `running`, `completed`, `failed` (mapping in `app/runner.py`).
- Re-run `scripts/upload_code.sh` after changing `spark_jobs/` (Dataproc uses the zipped copy).
- Ask before running gcloud commands that create billable resources or delete anything.
