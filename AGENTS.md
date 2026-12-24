# AGENTS.md — SparkPulse

Source of truth for design: `PROJECT_PLAN.md`, `docs/ARCHITECTURE.md`.

## Stack
- GCP: Dataproc `2.2-debian12` (Spark 3.5, Python 3.11), GCS, Cloud Run, Firestore. Region `europe-west1`.
- App: FastAPI + Jinja2 + vanilla JS + Chart.js in `app/` (factory: `app.main:create_app`).
- Spark jobs: `spark_jobs/` (zipped to `gs://$BUCKET/code/spark_jobs.zip`, entry `code/main.py`).
- Backends: `BACKEND=gcp` (GCS/Dataproc/Firestore) or `BACKEND=local` (filesystem/local Spark subprocess/JSON store).

## Local environment
- Python 3.11 venv in `.venv` (`make setup`); system Python 3.7 is too old.
- Spark needs Java 17: Makefile exports `JAVA_HOME=$(/usr/libexec/java_home -v 17)`; tests/conftest.py does the same.
- Config via env vars / `.env` (see `.env.example`); never commit `.env` or keys.

## Commands
- Tests: `make test` (all 128, ~3-4 min) or `make test-fast` (skip slow full-stack tests)
- Lint/format: `make lint`, `make format` (ruff, line length 120)
- Run app locally: `make run-local` → http://localhost:8000
- Cloud: `make gcp-setup cluster upload-code upload-data smoke deploy`; benchmark: `make bench-data benchmark analyze`
- Local benchmark pipeline check: `make benchmark-local` then `make analyze RUN=benchmark/results/raw/local`

## Conventions
- PySpark: `from pyspark.sql import functions as F`; no `toPandas()`; cache the cleaned DataFrame; seed=42.
- Small outputs via `spark_jobs/io_utils.py` (Hadoop FS → works for local and gs://).
- UI statuses only: `queued`, `running`, `completed`, `failed` (mapping in `app/runner.py`).
- Re-run `scripts/upload_code.sh` after changing `spark_jobs/` (Dataproc uses the zipped copy).
- Ask before running gcloud commands that create billable resources or delete anything.
