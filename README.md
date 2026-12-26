# SparkPulse: Cloud PySpark Data Analytics & ML Pipeline

SparkPulse is a cloud-deployed MVP for distributed data processing. You upload a CSV, JSON or Parquet dataset to
cloud storage, start a PySpark job on **Google Cloud Dataproc**, follow its status live, and download the outputs.
The outputs include dataset metrics, a cleaned dataset, MLlib models (supervised + K-Means) and analytics tables.

| | |
|---|---|
| **Live app** | `https://<cloud-run-url>` *(fill in after `make deploy`)* |
| **Stack (cloud)** | PySpark 3.5 / MLlib on Dataproc 2.2 · Cloud Storage · FastAPI on Cloud Run · Firestore · Chart.js |
| **Stack (free / open source)** | Apache Spark standalone cluster · SeaweedFS (S3-compatible) · PostgreSQL · same app. One `docker compose up` |
| **Docs** | [Architecture](docs/ARCHITECTURE.md) · [Benchmark results](docs/benchmark_results.md) · [Manual testing & demo guide](Manual_Testing.md) · [Build plan](PROJECT_PLAN.md) |

![Job detail](docs/screenshots/job_detail.png)

## Requirements coverage

| # | Requirement | Implementation |
|---|---|---|
| 1 | Cloud storage & ingestion with validation | Browser uploads go straight to GCS through V4 signed URLs. The API validates extension, size, CSV header/columns, JSON records and Parquet magic bytes (`app/validation.py`). Spark re-validates (non-empty, ≥2 columns, target exists, not all null) in `spark_jobs/ingest.py` |
| 2 | ≥5 metrics + ≥2 cleaning ops | `spark_jobs/profiling.py`: rows, columns, data types, missing values (null + NaN), distinct, min/max/mean/std/median, duplicate rows. `spark_jobs/cleaning.py`: remove duplicates, drop >50%-null columns, drop null-target rows, filter invalid rows (taxi rules), impute medians/"unknown" |
| 3 | ≥4 Spark tasks, outputs to cloud | **Supervised**: RandomForest + Linear/Logistic regression, auto regression vs classification (`supervised.py`). **Unsupervised**: K-Means + silhouette + optional elbow (`clustering.py`). **Analytics 1**: Pearson correlation matrix + feature importance (`feature_analysis.py`). **Analytics 2**: group-by KPIs (`aggregation.py`). Everything is written to `gs://<bucket>/outputs/<job_id>/` |
| 4 | Web UI: upload, trigger, status, history, download | FastAPI + Jinja2 + vanilla JS. Pages: dashboard, datasets, jobs/history, job detail (charts, tables, downloads), benchmarks. Status mapping: Dataproc `PENDING/SETUP_DONE` → **queued**, `RUNNING` → **running**, `DONE` → **completed**, `ERROR/CANCELLED` → **failed** |
| 5 | Benchmark on 1/2/4/8 nodes | `benchmark/run_benchmark.py` (Dataproc cluster per config, warm-up + 3 timed runs) and `benchmark/analyze.py` (avg, std, speedup, efficiency, chart, Markdown table, UI JSON) |

## Repository layout

```
app/            FastAPI web app (Cloud Run): API, storage/runner/store adapters, templates, static JS/CSS
spark_jobs/     PySpark pipeline (zipped to GCS, run by Dataproc): ingest, profiling, cleaning, ML, analytics
benchmark/      run_benchmark.py (1/2/4/8 node runs) + analyze.py (speedup/efficiency/chart)
docker-compose.yml, Dockerfile.oss   free open-source stack (SeaweedFS S3, PostgreSQL, Spark standalone, app)
scripts/        GCP setup, cluster, code/data upload, deploy, smoke test, teardown, sample data generator
tests/          pytest suite: Spark unit tests, pipeline e2e, API, cloud adapters (mocked), full-stack e2e
data/sample/    small datasets with nulls, duplicates and invalid rows (taxi trips, customer churn)
docs/           architecture, benchmark results, screenshots
```

## Deployment modes (configured by environment variables)

`BACKEND` selects a preset. `STORAGE_BACKEND`, `RUNNER_BACKEND` and `STORE_BACKEND` override single components, so any
combination works, for example Dataproc + GCS with job history in PostgreSQL. All variables are listed in [.env.example](.env.example).

| `BACKEND` | Storage | Spark execution | Job metadata | Cost |
|---|---|---|---|---|
| `gcp` | Google Cloud Storage (`gcs`) | Dataproc cluster (`dataproc`) | Firestore (`firestore`) | pay-as-you-go / free-trial credit |
| `oss` | S3-compatible (`s3`): SeaweedFS, MinIO, Garage, Ceph, AWS S3 | `spark-submit` to Spark standalone / YARN / k8s / `local[*]` (`spark_submit`) | PostgreSQL or SQLite (`sql`) | **free** |
| `local` | filesystem (`local`) | local Spark subprocess (`local`) | JSON file (`json`) | **free** |

The Spark code (`spark_jobs/`), the UI and the API are the same in every mode. Only the adapters in
`app/storage.py`, `app/runner.py` and `app/store.py` differ.

## Free open-source stack (Docker)

```bash
./start.sh                       # build + start everything, wait until healthy, print all URLs
./start.sh --demo                # ...and run a full pipeline job on the bundled taxi sample
./start.sh --no-build --workers 4   # restart / rescale without rebuilding
APP_PORT=8010 ./start.sh         # other ports if 8000/8080/8333/8888/4040/18080 are taken (checked before starting)
./stop.sh                        # stop (data kept)   ·   ./stop.sh --purge  also deletes datasets/outputs/history
```

Equivalent make targets:

```bash
make oss-up                      # builds one image; starts SeaweedFS, PostgreSQL, Spark master + 2 workers, app
open http://localhost:8000       # app  ·  :8080 Spark master UI  ·  :18080 Spark History Server (finished jobs, executors)
                                 #      ·  :4040 live job UI  ·  :8888/buckets/sparkpulse/ storage browser  ·  :8333 S3 API
make oss-scale OSS_WORKERS=4     # scale Spark workers
make benchmark-oss               # 1/2/4/8 standalone workers -> speedup/efficiency -> /benchmarks page
make oss-down                    # stop (ARGS=-v also deletes the data volumes)
```

How it maps to the cloud design:
- **SeaweedFS (Apache-2.0) replaces GCS.**
  - Browsers upload and download through S3 presigned URLs, with bucket CORS set automatically.
  - Spark reads and writes `s3a://` through the bundled `hadoop-aws` connector.
  - MinIO no longer publishes Docker images, so the compose file uses SeaweedFS. Any S3 endpoint works via `S3_ENDPOINT_URL`.
- **Spark standalone replaces Dataproc.**
  - The app container runs `spark-submit` in client mode against `spark://spark-master:7077`.
  - Executors run on the `spark-worker` containers.
  - All containers share one image (Python 3.11 + Java 17 + PySpark 3.5.3), so driver and executor versions always match.
- **Spark History Server** (`spark-history`, :18080) replays the event logs that every job writes to a shared
  volume. You can inspect the jobs, stages, SQL plans and executors of finished jobs after the live UI (:4040) is gone.
  Job pages link to it directly (`SPARK_EVENT_LOG_DIR`, `SPARK_HISTORY_URL`, `SPARK_LIVE_UI_URL`).
- **PostgreSQL replaces Firestore.** Jobs and datasets are stored as JSON documents in one table.
- **Credentials:** the defaults are dev values. Override `S3_ACCESS_KEY`, `S3_SECRET_KEY` and `POSTGRES_PASSWORD` in `.env`.
  The Spark conf, including S3 keys, is passed through a `chmod 600` properties file, never on the command line or in job logs.
- **Hosting:** the stack is plain Docker Compose, so it also runs on any free-tier VM or home server.

Without Docker, `make run-local-oss` runs the app with the `spark_submit` runner on `local[*]` and a SQLite store.

## Run locally (no cloud needed)

Prerequisites: Python 3.11, Java 17 (`brew install openjdk@17`), [uv](https://github.com/astral-sh/uv).

```bash
make setup          # .venv + dependencies
make test           # full test suite (about 3-4 min, starts local Spark)
make run-local      # http://localhost:8000 with BACKEND=local (local Spark, filesystem storage)
```

The local backend uses the same API and the same `spark_jobs.main` entrypoint as Dataproc. It runs the jobs as
`python -m spark_jobs.main` subprocesses in a bounded queue.

## Deploy to Google Cloud

```bash
cp .env.example .env              # set PROJECT_ID, REGION, BUCKET, BACKEND=gcp
gcloud auth login && gcloud auth application-default login
make gcp-setup                    # APIs, bucket + CORS, Firestore, service account + IAM
make cluster                      # Dataproc cluster sparkpulse-main (1 master + 2 workers)
make upload-code                  # dist/spark_jobs.zip + main.py -> gs://$BUCKET/code/
make upload-data MONTHS="2024-01" # sample files + NYC TLC taxi month(s)
make smoke                        # one pipeline job directly on Dataproc
make deploy                       # Cloud Run service "sparkpulse"; prints the public URL
```

Optional: set `APP_ACCESS_TOKEN` in `.env` before deploying to protect the UI with a shared token
(open `https://<url>/?token=<token>` once; a cookie is set).

## Benchmark

```bash
make upload-data MONTHS="2024-01 2024-02 2024-03"
make bench-data                   # schema-consistent gs://$BUCKET/bench/taxi
make benchmark                    # MODE=clusters (default): 1 (single-node), 2, 4, 8 workers
make analyze RUN=gs://$BUCKET/benchmarks/<run_id> UPLOAD=gs://$BUCKET/benchmarks/summary.json
```

If the CPU quota is too low for 8 workers, use `MODE=executors`. This runs one cluster and scales
`spark.executor.instances` 1/2/4/8. `make benchmark-local` runs the same chain with `local[n]` to check the pipeline.
Results go to [docs/benchmark_results.md](docs/benchmark_results.md) and appear on the `/benchmarks` page.

## Pipeline outputs (`outputs/<job_id>/`)

| File | Content |
|---|---|
| `summary.json` | everything below in one document (used by the UI), task status, timings |
| `profile.json` | dataset metrics per column |
| `cleaning_report.json`, `cleaned/` | cleaning steps with row counts, cleaned Parquet dataset |
| `supervised/metrics.json`, `predictions_sample.csv`, `feature_importance.csv`, `model/` | model comparison (RMSE/MAE/R² or accuracy/F1/AUC), sample predictions, importances, optional saved model |
| `kmeans/metrics.json`, `cluster_sizes.csv`, `cluster_profiles.csv` | silhouette, WSSSE, cluster sizes and feature means, optional elbow curve |
| `features/correlations.json`, `correlation_matrix.csv` | Pearson matrix, top pairs, target correlations |
| `aggregation/*.csv`, `results.json` | KPIs by hour / weekday / payment type / top zones (taxi), or by categorical column |
| `timings.json`, `error.json` | per-task seconds; error and traceback on failure |

## Testing

```bash
make test        # full suite
make test-fast   # skip the slow full-stack subprocess tests
make lint        # ruff
```

| Suite | What it covers |
|---|---|
| `test_ingest`, `test_profiling`, `test_cleaning`, `test_ml`, `test_aggregation`, `test_io_utils` | Spark logic on small DataFrames with known answers (exact metrics, cleaning counts, R² / AUC / silhouette thresholds) |
| `test_pipeline_e2e` | the real `spark_jobs.main` entrypoint: all output files, CSV/JSON/Parquet inputs, task subsets, isolated task failures, `error.json`, benchmark mode |
| `test_validation`, `test_api` | upload validation rules, the whole REST API with a controllable fake runner: lifecycle queued → running → completed/failed, downloads, cancel, auth token, path traversal |
| `test_gcp_adapters` | Dataproc job spec, state mapping and timestamps, GCS signed URLs, Firestore calls (mocked clients) |
| `test_e2e_local` | HTTP upload → validate → submit → real Spark subprocess → queued/running/completed → download; Spark-side failure shown as `failed` |
| `test_oss_backends` | env presets and overrides, S3 storage + presigned upload/download against a moto S3 server, API on S3, SQL store (SQLite; PostgreSQL with `TEST_POSTGRES_URL`), Spark conf secrecy, a real `spark-submit` job through the API |
| `test_benchmark` | speedup/efficiency maths, chart/table outputs, benchmark command plans (clusters / executors / standalone / local), S3 result loading |
