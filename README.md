# SparkPulse: Cloud PySpark Data Analytics & ML Pipeline

SparkPulse is an MVP for distributed data processing:
1. Upload a **CSV, JSON or Parquet** dataset to cloud object storage.
2. Run a **PySpark job** on a Spark cluster. It profiles and cleans the data, trains **MLlib** models (supervised +
   K-Means) and computes analytics.
3. Follow the job's status live, browse the results in the dashboard and download every output file.
4. Benchmark Spark tasks on **1 / 2 / 4 / 8 worker nodes** and report speedup and efficiency.

It runs in two ways, chosen by environment variables:
- **Google Cloud**: Dataproc + Cloud Storage + Firestore + Cloud Run.
- **A free open-source stack**: Apache Spark standalone + SeaweedFS (S3) + PostgreSQL in Docker.

| | |
|---|---|
| **Live app (GCP)** | `https://<cloud-run-url>`. *Fill in after `make deploy` (see [Deploy to Google Cloud](#option-c-google-cloud-dataproc--cloud-run))* |
| **Run it for free** | `./start.sh` → http://localhost:8000 (see [Quick start](#quick-start)) |
| **Docs** | [Architecture](docs/ARCHITECTURE.md) · [Benchmark results](docs/benchmark_results.md) · [Manual testing & demo guide](Manual_Testing.md) · [Build plan](PROJECT_PLAN.md) · [Agent notes](AGENTS.md) |

![Job detail](docs/screenshots/job_detail.png)

<table>
<tr>
<td><img src="docs/screenshots/dashboard.png" alt="Dashboard" width="400"><br><sub>Dashboard: upload, KPIs, recent jobs</sub></td>
<td><img src="docs/screenshots/jobs.png" alt="Jobs" width="400"><br><sub>Jobs & history with status filters</sub></td>
</tr>
<tr>
<td><img src="docs/screenshots/benchmarks.png" alt="Benchmarks" width="400"><br><sub>Benchmarks: time, speedup, efficiency</sub></td>
<td><img src="docs/screenshots/spark_history_executors.png" alt="Spark History Server" width="400"><br><sub>Spark History Server: executors of a finished job</sub></td>
</tr>
</table>

---

## Contents
- [Features](#features)
- [Requirements coverage](#requirements-coverage)
- [Architecture](#architecture)
- [Tech stack](#tech-stack)
- [Quick start](#quick-start)
- [Configuration](#configuration)
- [Using the application](#using-the-application)
- [Spark pipeline](#spark-pipeline)
- [REST API](#rest-api)
- [Performance evaluation (benchmark)](#performance-evaluation-benchmark)
- [Testing](#testing)
- [Project structure](#project-structure)
- [Operations](#operations)
- [Security](#security)
- [Cost](#cost)
- [Known limitations](#known-limitations)

---

## Features

- **Ingestion with two-stage validation**
  - Files go straight from the browser to object storage through presigned URLs.
  - The API checks type, size, CSV header/columns, JSON records and Parquet magic bytes.
  - Spark re-validates the content: non-empty, ≥ 2 columns, target exists, not all null.
- **Data preparation:** 5+ metric groups, and a 5-step cleaning pipeline that reports row counts for every step.
- **MLlib**
  - Supervised: automatic regression or classification with Random Forest vs Linear/Logistic Regression.
  - Unsupervised: K-Means with silhouette score and optional elbow analysis.
  - Correlation analysis and group-by KPIs.
- **Job monitoring**
  - Statuses: *queued → running → completed / failed*, with live updates, cancel, history with filters, and per-job driver logs.
  - The live Spark UI while a job runs, and the **Spark History Server** (jobs, stages, executors) after it ends.
- **Downloads:** every output (JSON, CSV, Parquet folders) is stored in object storage and downloadable from the UI.
- **Benchmarking:** 1/2/4/8-node runs on Dataproc or Spark standalone, plus warm-up and repeated runs. It reports
  average time ± std, speedup and efficiency, with a chart, a Markdown table and a UI page.
- **Pluggable backends:** storage, Spark runner and metadata store are each chosen by an environment variable
  (GCP, open source or local).
- **Ops-ready**
  - `start.sh` / `stop.sh` with port-conflict checks.
  - Health endpoint and optional access token.
  - Least-privilege GCP IAM.
  - 192 automated tests, plus a manual test and demo guide.

## Requirements coverage

| # | Requirement | Where / how |
|---|---|---|
| 1 | **Cloud storage & ingestion**: upload and validate CSV/JSON/Parquet in cloud storage; cloud execution | Browser → presigned PUT to **GCS** (or S3/SeaweedFS). API validation in `app/validation.py`. Spark validation in `spark_jobs/ingest.py`. Jobs execute on **Dataproc** (or a Spark standalone cluster) |
| 2 | **Data preparation**: ≥ 5 metrics + ≥ 2 cleaning ops | `spark_jobs/profiling.py`: rows, columns, data types, missing values (null + NaN, count and %), distinct counts, min/max/mean/std/median, duplicate rows. `spark_jobs/cleaning.py`: remove duplicates, drop >50%-null columns, drop null-target rows, filter invalid rows (taxi rules) + derive features, impute medians/"unknown" |
| 3 | **Analytics & MLlib**: 1 supervised, 1 unsupervised, 2 analytics; outputs saved to cloud | `supervised.py` (RF + Linear/Logistic, auto problem type), `clustering.py` (K-Means), `feature_analysis.py` (Pearson correlation + RF importance), `aggregation.py` (group-by KPIs, window ranking). All results go to `outputs/<job_id>/` in the bucket |
| 4 | **Job monitoring & simple UI**: upload, trigger, status, history, download | FastAPI + Jinja2 + vanilla JS + Chart.js: dashboard, datasets, jobs/history, job detail (metrics, charts, downloads, Spark UI links), benchmarks |
| 5 | **Performance evaluation**: ≥ 2 tasks on 1/2/4/8 nodes, avg time, speedup, efficiency, chart/table | `benchmark/run_benchmark.py` (modes `clusters`, `executors`, `standalone`, `local`) + `benchmark/analyze.py`. Results: [docs/benchmark_results.md](docs/benchmark_results.md) and the `/benchmarks` page |
| D | **Deliverables** | Deployed link (above, after `make deploy`), this repository, [technical documentation](docs/ARCHITECTURE.md) and [benchmark results](docs/benchmark_results.md) |

## Architecture

```
                         ┌──────────────────────── Browser ─────────────────────────┐
                         │ Dashboard · Datasets · Jobs · Job detail · Benchmarks      │
                         └──────┬─────────────────────────────▲────────────┬─────────┘
                    REST / HTML │                  presigned   │ PUT / GET  │ Spark UI links
                                ▼                     URLs     │            ▼
        ┌──────────────────────────────────┐          ┌───────┴──────────────────────┐
        │ Web app: FastAPI (app/)          │          │ Object storage               │
        │  Storage ─ GCS | S3 | local      │◄────────►│  GCS | SeaweedFS/MinIO/S3    │
        │  Runner  ─ Dataproc | spark-submit│          │  raw/ samples/ outputs/      │
        │  Store   ─ Firestore | SQL | JSON │          │  benchmarks/ code/           │
        └───────────┬──────────────────────┘          └───────▲──────────────────────┘
                    │ submit job / poll status                  │ read input, write outputs
                    ▼                                           │ (gs:// or s3a://)
        ┌─────────────────────────────────────────────────────────┴──────┐
        │ Spark cluster running spark_jobs/main.py                         │
        │  GCP: Dataproc 2.2 (1 master + N workers)                        │
        │  OSS: Spark standalone master + N worker containers              │
        │  → event logs → Spark History Server (finished jobs, executors)  │
        └──────────────────────────────────────────────────────────────────┘
```

**Job lifecycle**
1. `POST /api/uploads/sign` creates a dataset record and returns a presigned PUT URL. The browser uploads the file
   directly to the bucket and shows progress. This avoids request-size limits on the web tier.
2. `POST /api/datasets/{id}/validate` reads the first 64 KB (and the Parquet footer) from storage and marks the dataset
   `valid` or `invalid`, storing the column list.
3. `POST /api/jobs` checks the parameters and submits the pipeline:
   - **Dataproc** Jobs API on GCP, or
   - `spark-submit` against the standalone master in the open-source stack.
4. The UI polls `GET /api/jobs/{id}` every 5 s. The API refreshes the state from the engine and maps it:

   | Engine state (Dataproc / spark-submit runner) | UI status |
   |---|---|
   | `PENDING`, `SETUP_DONE` | **queued** |
   | `RUNNING` | **running** |
   | `DONE` | **completed** |
   | `ERROR`, `CANCELLED`, `ATTEMPT_FAILURE` | **failed** (message taken from the job's own `error.json`) |

5. When the job finishes, the UI renders `outputs/<job_id>/summary.json`. The files are listed with presigned download
   links, and the page links to the Spark History Server for the job's Spark jobs, stages and executors.

More detail: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## Tech stack

| Layer | Google Cloud mode | Open-source mode | Version |
|---|---|---|---|
| Spark / ML | Dataproc image `2.2-debian12` | Apache Spark standalone (pip `pyspark`, one image for master/workers/driver) | Spark 3.5 (PySpark 3.5.3), MLlib |
| Object storage | Google Cloud Storage | SeaweedFS (S3 API); any S3 endpoint works | SeaweedFS 4.57 |
| Job metadata | Firestore (Native) | PostgreSQL (or SQLite) | PostgreSQL 16 |
| Web app | FastAPI on **Cloud Run** | FastAPI container | FastAPI 0.168, Uvicorn 0.58, Python 3.11 |
| Frontend | Jinja2 + vanilla JS + Chart.js + Pico.css (CDN) | same | Chart.js 4.4.1, Pico 2.0.6 |
| Spark UI for finished jobs | Dataproc Component Gateway → Spark History Server | Spark History Server container | Spark 3.5 |
| Runtime | Java 11 (Dataproc) | Java 17 | |
| Tooling | pytest, ruff, moto (S3 tests), Docker, gcloud, uv | | |

## Quick start

| Option | Needs | Best for |
|---|---|---|
| **A. Docker open-source stack** | Docker Desktop (~6 GB RAM) | Demo and manual testing, free, closest to the cloud setup |
| **B. Local Python** | Python 3.11 + Java 17 | Development, unit tests |
| **C. Google Cloud** | GCP project with billing | The deployed cloud deliverable |

### Option A: Docker open-source stack (free)

```bash
git clone <repo-url> pyspark-data-analytics-ml-pipeline && cd pyspark-data-analytics-ml-pipeline
./start.sh            # first run builds the image (~5 min); later runs ~20 s
```

`start.sh` does the following:
- checks Docker and that the required ports are free
- starts **SeaweedFS (S3), PostgreSQL, a Spark master, 2 Spark workers, the Spark History Server and the app**
- waits until the app is healthy and the workers have registered
- prints the URLs:

| URL | What |
|---|---|
| http://localhost:8000 | SparkPulse web app |
| http://localhost:8000/docs | Swagger / OpenAPI |
| http://localhost:8080 | Spark master UI (workers, applications) |
| http://localhost:4040 | Live Spark UI of the running job (exists only while a job runs) |
| http://localhost:18080 | Spark History Server: jobs, stages, SQL, executors of finished jobs |
| http://localhost:8888/buckets/sparkpulse/ | Storage file browser (bound to localhost only) |
| http://localhost:8333 | S3 API (signed requests only, so opening it in a browser shows *AccessDenied*. That's expected) |

```bash
./start.sh --demo                   # also run a full pipeline job on the bundled taxi sample
./start.sh --no-build --workers 4   # restart / rescale without rebuilding
./start.sh --logs                   # follow the app logs after starting
APP_PORT=8010 SPARK_UI_PORT=8090 ./start.sh   # other ports (8000/8080/8333/8888/4040/18080 are checked first)
./stop.sh                           # stop, data is kept in Docker volumes
./stop.sh --purge [--yes]           # stop and delete all datasets, outputs, history, logs
```

### Option B: Local Python (no Docker, no cloud)

Prerequisites: Python 3.11, Java 17 (`brew install openjdk@17`), [uv](https://github.com/astral-sh/uv).

```bash
make setup          # .venv + all dependencies (requirements-dev.txt)
make test           # 192 tests, ~4 min (starts local Spark)
make run-local      # http://localhost:8000: BACKEND=local (filesystem storage, local Spark, JSON store)
make run-local-oss  # same, but with the spark-submit runner on local[*] and a SQLite store
```

### Option C: Google Cloud (Dataproc + Cloud Run)

You need a GCP project with billing. The free-trial $300 credit covers this project. The 8-node benchmark needs
about 20 vCPUs of regional quota.

```bash
cp .env.example .env              # set BACKEND=gcp, PROJECT_ID, REGION, BUCKET
gcloud auth login && gcloud auth application-default login
make gcp-setup                    # enable APIs, bucket + CORS, Firestore, service account + IAM (idempotent)
make cluster                      # Dataproc cluster sparkpulse-main (1 master + 2 workers, Component Gateway)
make upload-code                  # dist/spark_jobs.zip + main.py -> gs://$BUCKET/code/  (re-run after code changes)
make upload-data MONTHS="2024-01" # bundled samples + NYC TLC yellow-taxi month(s)
make smoke                        # one full pipeline job directly on Dataproc
make deploy                       # Cloud Run service "sparkpulse"; prints the public URL
```

Optional:
- Set `APP_ACCESS_TOKEN` in `.env` before `make deploy` to protect the public URL.
- Run `APP_URL=<cloud-run-url> scripts/setup_gcp.sh` to restrict bucket CORS to the app origin.
- Run `make teardown` after grading to delete the cluster and service.

## Configuration

All settings are environment variables (or `.env`, see [.env.example](.env.example)), read by `app/config.py`.

### Backend presets

`BACKEND` picks a preset. Each component can be overridden on its own, e.g. Dataproc + GCS with job history in
PostgreSQL:

| `BACKEND` | `STORAGE_BACKEND` | `RUNNER_BACKEND` | `STORE_BACKEND` | Stack | Cost |
|---|---|---|---|---|---|
| `gcp` | `gcs` | `dataproc` | `firestore` | Google Cloud | pay-as-you-go / credits |
| `oss` | `s3` | `spark_submit` | `sql` | SeaweedFS/MinIO/AWS S3 + Spark standalone/YARN/k8s + PostgreSQL/SQLite | free |
| `local` | `local` | `local` | `json` | filesystem + local Spark subprocess + JSON file | free |

Invalid combinations are rejected at startup, e.g. `RUNNER_BACKEND=dataproc` without GCS storage.

### Main variables

| Group | Variable | Default | Purpose |
|---|---|---|---|
| General | `BUCKET` | | Bucket name (GCS or S3) |
| | `APP_ACCESS_TOKEN` | empty | Shared token protecting UI and API (empty = open) |
| | `MAX_UPLOAD_MB` | `2048` | Upload size limit |
| GCP | `PROJECT_ID`, `REGION`, `CLUSTER_NAME` | `europe-west1`, `sparkpulse-main` | Dataproc / Firestore / GCS |
| S3 | `S3_ENDPOINT_URL` | | Endpoint used by the app (empty = AWS) |
| | `S3_PUBLIC_ENDPOINT_URL` | | Endpoint written into presigned URLs (what the browser can reach) |
| | `S3_SPARK_ENDPOINT_URL` | = `S3_ENDPOINT_URL` | Endpoint used by Spark executors (`s3a://`) |
| | `S3_ACCESS_KEY`, `S3_SECRET_KEY`, `S3_REGION` | | Credentials |
| Spark (`spark_submit`) | `SPARK_MASTER_URL` | `local[*]` | `spark://host:7077`, `local[n]`, `yarn`, `k8s://…` |
| | `SPARK_DRIVER_HOST` | | Hostname executors use to reach the driver (containers) |
| | `SPARK_EXECUTOR_MEMORY`, `SPARK_DRIVER_MEMORY` | `1g` | Memory |
| | `SPARK_CONF` | | Extra Spark conf `k=v,k=v` |
| | `SPARK_EVENT_LOG_DIR` | | Event-log dir for the History Server (e.g. `file:///spark-events`) |
| | `SPARK_HISTORY_URL`, `SPARK_LIVE_UI_URL` | | Links shown on job pages |
| SQL store | `DATABASE_URL` | `sqlite:///./local_data/sparkpulse.db` | or `postgresql://user:pass@host:5432/db` |
| Local | `LOCAL_DATA_DIR`, `LOCAL_MAX_CONCURRENT_JOBS` | `./local_data`, `1` | Local/spark-submit runner workspace and parallel jobs |
| Docker stack | `SPARK_WORKERS`, `SPARK_WORKER_CORES`, `SPARK_WORKER_MEMORY` | `2`, `1`, `1g` | Worker containers |
| | `APP_PORT`, `SPARK_UI_PORT`, `S3_PORT`, `S3_BROWSER_PORT`, `SPARK_APP_UI_PORT`, `SPARK_HISTORY_PORT` | 8000, 8080, 8333, 8888, 4040, 18080 | Published ports |
| | `POSTGRES_USER/PASSWORD/DB`, `MAX_CONCURRENT_JOBS` | `sparkpulse`, `1` | Database and job concurrency |

## Using the application

| Page | What you can do |
|---|---|
| **Dashboard** `/` | KPI cards (datasets; jobs by status), upload a file with a progress bar, or one-click **sample datasets**; recent jobs |
| **Datasets** `/datasets` | All datasets with format, size, validation status/error, column count, storage URI; **Run job** / **Re-validate** |
| **Run job dialog** | Choose tasks (any subset of the 6), target column (dropdown or *Auto-detect*), K-Means *k* (2–20), group-by columns, sample fraction, number of random-forest trees, K-Means elbow analysis, save trained model |
| **Jobs** `/jobs` | History table (newest first) with status badges, timestamps and durations; filters *All / Queued / Running / Completed / Failed*; auto-refresh every 5 s |
| **Job detail** `/jobs/<id>` | Live status and timeline, cancel, error box. Then sections: Overview (task timings), Profile, Cleaning, Supervised, K-Means, Feature analysis, Aggregations. Plus **Output files** with download links, and **Live Spark UI** / **History: jobs & stages / executors** links |
| **Benchmarks** `/benchmarks` | Benchmark table + charts for average time, speedup (vs ideal) and efficiency |

**Sample datasets**: 12 files from 9 industries in all supported formats (`data/sample/`, also offered as
one-click buttons in the UI):

| File | Industry | Format | Rows × cols | Auto target → task | Typical result | Data-quality issues |
|---|---|---|---|---|---|---|
| `sample_taxi.csv` | Transport (NYC-taxi-like) | CSV | 3,075 × 18 | `fare_amount` → regression | R² ≈ 0.94 | 75 duplicates, 384 missing cells, negative fares, zero distances (taxi cleaning rules) |
| `customer_churn.csv` / `.parquet` | Telecom | CSV / Parquet | 1,530 × 9 | `churn` (yes/no) → classification | AUC ≈ 0.80 | 30 duplicates, 99 missing cells |
| `customer_churn.json` | Telecom | JSON lines | 500 × 9 | `churn` → classification | | JSON-lines ingestion |
| `retail_sales.csv` | Retail / e-commerce | CSV | 4,080 × 12 | `revenue` → regression | R² ≈ 0.90 | 80 duplicates, 326 missing, bulk-order outliers, high-cardinality `order_date` |
| `hospital_readmissions.csv` | Healthcare | CSV | 3,045 × 12 | `readmitted` (yes/no) → classification | AUC ≈ 0.73 | 45 duplicates, 307 missing (e.g. `hba1c_result`) |
| `loan_applications.csv` | Finance / credit risk | CSV | 4,040 × 12 | `defaulted` (0/1) → classification | AUC ≈ 0.78 | 40 duplicates, 360 missing, negative incomes (entry errors) |
| `house_prices.csv` | Real estate | CSV | 2,550 × 12 | `price` → regression | R² ≈ 0.92 | 50 duplicates, 1,423 missing (`lot_size_sqft` empty for apartments/townhouses) |
| `employee_attrition.csv` | HR / people analytics | CSV | 2,030 × 12 | `attrition` (yes/no) → classification | AUC ≈ 0.76 | 30 duplicates, 122 missing |
| `energy_consumption.json` | Energy / utilities | JSON lines | 5,050 × 12 | `energy_kwh` → regression | R² ≈ 0.89 | 50 duplicates, 454 missing, zero-reading meter glitches |
| `crop_yield.json` | Agriculture | JSON array | 1,827 × 11 | `yield_t_ha` → regression | R² ≈ 0.89 | 27 duplicates, 109 missing |
| `machine_sensors.parquet` | Manufacturing / IoT | Parquet | 5,050 × 11 | `machine_failure` (0/1) → classification | AUC ≈ 0.85 | 50 duplicates, 251 missing sensor readings |

All datasets are synthetic and deterministic, with no real people or companies. Regenerate them with
`make sample-data` (generators in `scripts/make_sample_data.py` and `scripts/domain_datasets.py`). When no target is
chosen, the job picks a typical label name (`churn`, `default…`, `failure`, `readmit…`, `price`, `revenue`, `yield`,
`kwh`, …), otherwise the last column. Problem type follows: text or ≤ 10 integer classes → classification, else
regression. Typical results come from local runs; values vary slightly by environment.

Edge-case files for testing (invalid CSV/JSON/Parquet, all-null data, a single numeric column, a JSON array) are in
`data/manual_tests/`. The [manual testing guide](Manual_Testing.md) lists the expected result for each.

Example results on `sample_taxi.csv`:
- 3,075 rows → 2,925 after cleaning.
- Random Forest / Linear Regression R² ≈ 0.94–0.95.
- Strongest correlations with fare: `trip_distance` and `trip_duration_min` (≈ 0.77).

## Spark pipeline

Entry point `spark_jobs/main.py`. The same file runs on Dataproc, with `spark-submit`, and locally
(`python -m spark_jobs.main`).

| Step | Module | Details |
|---|---|---|
| Ingest & validate | `ingest.py` | CSV (header, schema inference), JSON lines or multi-line/array, Parquet; column names sanitized for MLlib |
| Profiling | `profiling.py` | One aggregation pass for nulls/NaN and approx-distinct per column; numeric min/max/mean/std/median; duplicate rows |
| Cleaning | `cleaning.py` | ① drop duplicates ② drop columns with >50 % nulls ③ drop rows with a null target ④ taxi: derive `trip_duration_min`, `pickup_hour`, `pickup_dow`, `is_weekend`, `speed_mph` and filter invalid trips ⑤ impute median / `"unknown"` |
| Supervised | `supervised.py` | Auto problem type. StringIndexer (+ one-hot and scaling for linear models) → **RandomForest** vs **Linear/Logistic Regression**, 80/20 split, seed 42. RMSE/MAE/R² or accuracy/F1/precision/recall/AUC; feature importance; sample predictions |
| Unsupervised | `clustering.py` | VectorAssembler → StandardScaler → **K-Means**; silhouette, WSSSE, cluster sizes and profiles; optional elbow for k = 2…8 |
| Analytics 1 | `feature_analysis.py` | Pearson correlation matrix (MLlib), strongest pairs, target correlations |
| Analytics 2 | `aggregation.py` | Taxi: trips/fare/distance/duration/tip %/revenue by hour, weekday, payment type, plus top-10 pickup zones (window rank). Generic: count/avg/min/max by categorical columns |

Design points:
- The cleaned data is cached once and reused by all analytics tasks.
- Shuffle partitions are set to 3 × parallelism, and AQE is on.
- Each analytics task is isolated: if one fails, it is reported in `task_status`/`errors` and the others still run.
- An ingestion or validation failure fails the whole job and writes `error.json`.

**Outputs** (`outputs/<job_id>/` in the bucket):

| File | Content |
|---|---|
| `summary.json` | Everything below in one document (used by the UI): task status, timings, Spark application id |
| `profile.json` | Dataset metrics per column |
| `cleaning_report.json`, `cleaned/` | Cleaning steps with row counts; cleaned dataset (Parquet) |
| `supervised/metrics.json`, `predictions_sample.csv`, `feature_importance.csv`, `model/` | Model comparison, sample predictions, importances, optional saved model |
| `kmeans/metrics.json`, `cluster_sizes.csv`, `cluster_profiles.csv` | Silhouette, WSSSE, sizes, feature means, elbow curve |
| `features/correlations.json`, `correlation_matrix.csv` | Pearson matrix, top pairs, target correlations |
| `aggregation/*.csv`, `results.json` | KPI tables |
| `timings.json`, `error.json` | Seconds per task; error message and traceback on failure |

**Command line** (useful for smoke tests and benchmarks):
```bash
python -m spark_jobs.main --input data/sample/sample_taxi.csv --output /tmp/out \
  [--format csv|json|parquet] [--tasks profile,clean,supervised,kmeans,features,aggregate] [--target COL] [--k 5] \
  [--group-by a,b] [--features a,b] [--exclude c] [--sample-fraction 0.5] [--num-trees 30] [--elbow] [--save-model] \
  [--no-save-cleaned] [--shuffle-partitions N] \
  [--benchmark-task kmeans|aggregate|supervised|clean --repeats 3 --warmup 1 --config-label 4w --nodes 4]
```

## REST API

Interactive docs: `/docs` (Swagger) and `/redoc`.

| Method | Path | Description |
|---|---|---|
| GET | `/healthz` | Health and active backends |
| GET | `/api/config` | Backend, components, cluster, limits, task list, Spark UI URLs |
| GET | `/api/stats` | Counts of datasets and jobs by status |
| POST | `/api/uploads/sign` | `{filename, size}` → dataset id + presigned upload target (rejects bad types/sizes) |
| POST | `/api/datasets/{id}/validate` | Validate the uploaded object → `valid` / `invalid` with columns or an error |
| POST | `/api/datasets/register` | Register an existing object under `raw/` or `samples/` |
| GET | `/api/samples` | Bundled sample datasets in storage |
| GET | `/api/datasets`, `/api/datasets/{id}` | List / get datasets |
| POST | `/api/jobs` | `{dataset_id, tasks, target, k, group_by, sample_fraction, num_trees, elbow, save_model}` → job (201) |
| GET | `/api/jobs`, `/api/jobs/{id}` | History / one job (status refreshed from the engine; includes `summary.json` when finished) |
| GET | `/api/jobs/{id}/outputs` | Output files with download URLs (Parquet folders grouped) |
| POST | `/api/jobs/{id}/cancel` | Cancel a queued or running job |
| GET | `/api/benchmarks` | Published benchmark summary |

```bash
B=http://localhost:8000
DS=$(curl -s -X POST $B/api/datasets/register -H 'Content-Type: application/json' \
      -d '{"key":"samples/sample_taxi.csv"}' | python3 -c 'import json,sys;print(json.load(sys.stdin)["id"])')
curl -s -X POST $B/api/jobs -H 'Content-Type: application/json' -d "{\"dataset_id\":\"$DS\",\"k\":4}"
```
With `APP_ACCESS_TOKEN` set, add `-H "X-Access-Token: <token>"`.

## Performance evaluation (benchmark)

**Method**
- **Tasks:** K-Means training (iterative, CPU-heavy) and aggregation (shuffle-heavy).
- **Configurations:** 1 / 2 / 4 / 8 worker nodes.
- **Runs:** 1 warm-up + 3 timed runs inside one Spark application. The input is cleaned, repartitioned and cached
  first, so cluster start-up and I/O are not measured.
- **Metrics:** average time ± std; speedup S(n) = T(1)/T(n); efficiency E(n) = S(n)/n.
- **Outputs:** a CSV table, a Markdown table, a 3-panel chart, and `summary.json` for the UI.

| Mode | Command | What scales |
|---|---|---|
| Dataproc clusters | `make bench-data && make benchmark` | One cluster per config: single-node, then 2/4/8 `e2-standard-2` workers (deleted afterwards) |
| Dataproc executors (low quota) | `MODE=executors make benchmark` | One cluster; `spark.executor.instances` 1/2/4/8 |
| Spark standalone (Docker) | `make benchmark-oss` | `spark-worker` containers 1/2/4/8 |
| Local | `make benchmark-local` | `local[n]` threads (pipeline check) |

Analyse and publish:
```bash
make analyze RUN=gs://$BUCKET/benchmarks/<run_id> UPLOAD=gs://$BUCKET/benchmarks/summary.json
# Docker stack: benchmark/analyze.py --input s3a://sparkpulse/benchmarks/<run_id> --upload s3://sparkpulse/benchmarks/summary.json
```

**Current results:** see [docs/benchmark_results.md](docs/benchmark_results.md).
- **Local check** with `local[n]`, 1M rows: K-Means reached 1.93× speedup on 2 threads (96 % efficiency) and about
  2.5× on 4–8.
- **Docker standalone** on one 8 GB laptop: no speedup, because all workers share the same machine. It is documented
  as a functional test only.
- **Dataproc results** come from `make benchmark` on GCP (that table is pending until the cloud run).

## Testing

```bash
make test        # 192 tests (1 PostgreSQL test runs only when TEST_POSTGRES_URL is set)
make test-fast   # skip the slow full-stack tests
make lint        # ruff (also: make format)
```

| Suite | Covers |
|---|---|
| `test_ingest`, `test_profiling`, `test_cleaning`, `test_ml`, `test_aggregation`, `test_io_utils` | Spark logic on small DataFrames with known answers: exact metrics and cleaning counts, R² / AUC / silhouette thresholds |
| `test_pipeline_e2e` | The real `spark_jobs.main` entry point: all outputs, CSV/JSON/Parquet, task subsets, isolated task failures, `error.json`, benchmark mode |
| `test_validation`, `test_api` | Upload validation rules; the whole REST API with a fake runner: lifecycle, downloads, cancel, auth token, path traversal |
| `test_gcp_adapters` | Dataproc job spec, state mapping and timestamps; GCS signed URLs; Firestore (mocked clients) |
| `test_oss_backends` | Env presets and overrides; S3 storage + presigned upload/download (moto S3 server); SQL store; Spark conf secrecy; event-log config; a real `spark-submit` job through the API |
| `test_e2e_local` | HTTP upload → validate → submit → real Spark subprocess → queued/running/completed → download; Spark-side failure shown as failed |
| `test_sample_datasets` | Every bundled sample: in sync with its generator, deterministic, has nulls and duplicates, passes upload validation, gets the expected auto-target and problem type in Spark |
| `test_benchmark` | Speedup/efficiency maths, chart/table outputs, command plans for all modes, S3 result loading |

Manual and demo testing: **[Manual_Testing.md](Manual_Testing.md)** contains a 15-minute demo script and about 75 test cases
with expected values.

## Project structure

```
├── app/                      FastAPI web app
│   ├── main.py               routes, job orchestration, auth middleware
│   ├── config.py             settings + backend presets
│   ├── services.py           wires Storage / Runner / Store from settings
│   ├── storage.py            GCSStorage, S3Storage, LocalStorage
│   ├── runner.py             DataprocRunner, SparkSubmitRunner, LocalRunner, state mapping
│   ├── store.py              FirestoreStore, SqlStore (PostgreSQL/SQLite), JsonFileStore
│   ├── validation.py         upload validation (type, size, CSV/JSON/Parquet sniffing)
│   ├── templates/, static/   Jinja2 pages, app.js (vanilla JS + Chart.js), style.css
│   └── requirements.txt      runtime dependencies
├── spark_jobs/               PySpark pipeline (zipped and shipped to the cluster)
│   ├── main.py               entry point (pipeline + benchmark mode)
│   ├── ingest.py, profiling.py, cleaning.py, features.py, schema_utils.py
│   ├── supervised.py, clustering.py, feature_analysis.py, aggregation.py
│   ├── io_utils.py, timing.py
│   └── prepare_data.py       builds a schema-consistent NYC taxi benchmark dataset
├── benchmark/                run_benchmark.py, analyze.py, results/
├── scripts/                  GCP setup, cluster, upload code/data, smoke test, deploy, teardown,
│                             sample data generators (make_sample_data.py, domain_datasets.py)
├── tests/                    pytest suite (186 tests)
├── data/sample/              12 demo datasets (9 industries)   data/manual_tests/  edge-case files
├── docs/                     ARCHITECTURE.md, benchmark_results.md, screenshots/
├── Dockerfile                slim web-app image (Cloud Run)
├── Dockerfile.oss            app + Spark master/worker/history image (Python 3.11, Java 17, PySpark, hadoop-aws)
├── docker-compose.yml        open-source stack
├── start.sh, stop.sh         start/stop the Docker stack
├── Makefile                  all common commands (see Operations)
├── .env.example              all configuration variables
├── Manual_Testing.md         manual test & demo guide
└── PROJECT_PLAN.md           original build plan
```

## Operations

**Make targets**

| Target | Action |
|---|---|
| `setup`, `test`, `test-fast`, `lint`, `format` | Development |
| `run-local`, `run-local-oss` | Run the app locally (local Spark / spark-submit + SQLite) |
| `oss-up`, `oss-scale OSS_WORKERS=4`, `oss-ps`, `oss-logs`, `oss-down [ARGS=--purge]` | Docker stack (wrappers around `start.sh` / `stop.sh`) |
| `gcp-setup`, `cluster`, `upload-code`, `upload-data`, `smoke`, `deploy`, `teardown` | Google Cloud |
| `bench-data`, `benchmark`, `benchmark-oss`, `benchmark-local`, `analyze` | Benchmarks |
| `sample-data`, `docker-build`, `docker-run` | Misc |

**Data and logs (Docker stack)**
- Volumes `seaweedfs-data` (bucket), `postgres-data` (history), `app-data` (driver logs) and `spark-events` (History
  Server) survive `./stop.sh`. `./stop.sh --purge` deletes them.
- Per-job driver log: `docker compose exec app cat /srv/local_data/logs/<job_id>.log`.
- Service logs: `docker compose logs -f app` (or `spark-master`, `spark-worker`, `spark-history`, `seaweedfs`, `postgres`).

**Troubleshooting**

| Symptom | Fix |
|---|---|
| `start.sh`: port already in use | Stop the other application, or use different ports, e.g. `APP_PORT=8010 ./start.sh` |
| `http://localhost:8333` shows AccessDenied | Expected: S3 API. Browse files at http://localhost:8888/buckets/sparkpulse/ |
| `http://localhost:4040` doesn't load | Only exists while a job runs; finished jobs are at http://localhost:18080 |
| Job stays *queued* | One job runs at a time by default; wait, cancel, or set `MAX_CONCURRENT_JOBS=2` |
| Upload fails with a network/CORS error | The S3 endpoint is not reachable from the browser; check `docker compose ps seaweedfs` and `S3_PUBLIC_ENDPOINT_URL` |
| Out-of-memory with many workers | Raise Docker Desktop memory or use fewer workers |

More in [Manual_Testing.md § Troubleshooting](Manual_Testing.md#8-troubleshooting).

## Security

- Uploads and downloads use short-lived (30 min) presigned URLs. Buckets stay private.
- On Cloud Run, GCS URLs are signed through IAM `signBlob`, so no key files are needed.
- GCP service account roles are least-privilege: `dataproc.editor`, `datastore.user`, `storage.objectAdmin`,
  `iam.serviceAccountUser` on the Dataproc VM account, and TokenCreator on itself.
- Optional shared access token (`APP_ACCESS_TOKEN`): compared in constant time and kept in an HttpOnly cookie.
  `/healthz` stays open for health checks.
- Upload hardening: extension allow-list, size limit, sanitized filenames, uuid-prefixed object keys,
  path-traversal protection on local file routes.
- Spark conf containing S3 credentials goes into a `chmod 600` properties file, never onto the command line or into
  job logs.
- The SeaweedFS file browser has no authentication, so it is bound to `127.0.0.1`.
- The Docker stack's default credentials are for local use only. Override `S3_ACCESS_KEY`, `S3_SECRET_KEY` and
  `POSTGRES_PASSWORD` in `.env`.
- No secrets in the repository; `.env` is git-ignored.

## Cost

- **Open-source / local modes:** free.
- **Google Cloud:** no subscription, pay-as-you-go. A new account's $300 free-trial credit covers it.
  - Main Dataproc cluster: about $0.4–0.6 per hour while running.
  - Benchmark clusters: about $3–6 in total.
  - Cloud Run, Firestore, GCS: within or near the free tier.
  - Free-trial accounts have a low concurrent-vCPU cap. The 8-node benchmark (about 20 vCPUs) needs an upgraded
    billing account (remaining credit is kept) or the `executors` mode. Check quotas in IAM & Admin → Quotas.
  - Use `make teardown` when done.

## Known limitations

- The GCP adapters (Dataproc, GCS, Firestore, Cloud Run) are covered by tests with mocked Google clients and come with
  deployment scripts. The live cloud link and the Dataproc benchmark table appear after `make deploy` / `make benchmark`.
- On a single machine, the Docker "nodes" share CPU and RAM, so standalone benchmarks there show overhead, not speedup.
  Use Dataproc or workers on separate hosts for real scaling numbers.
- Supervised training samples down to `--max-train-rows` (default 1M) to keep interactive jobs fast.
- Jobs started by the local or `spark-submit` runners are tracked in memory. If the app restarts mid-job, that job is
  marked *failed (state lost)*. Dataproc jobs are not affected.
- The Spark History Server only shows jobs that ran with event logging enabled. Jobs from before it was added don't
  appear.
