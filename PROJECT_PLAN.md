# SparkPulse — Cloud PySpark Data Analytics & ML Pipeline

> Build plan, tech stack, architecture, step-by-step process and AI-agent prompts.
> **Deadline:** Friday 11:00 PM EET. **Scope:** working MVP deployed on the cloud.

---

## 0. TL;DR

| Item | Decision |
|---|---|
| Cloud | **Google Cloud Platform** (`gcloud` is already installed locally) |
| Spark execution | **GCP Dataproc** (image `2.2-debian12` → Spark 3.5, Python 3.11, Java 11) |
| Storage | **Google Cloud Storage** bucket `gs://<PROJECT_ID>-sparkpulse` |
| Web app / API | **FastAPI** + Jinja2 templates + vanilla JS/HTMX + **Chart.js** |
| App hosting | **Cloud Run** (container built with Cloud Build / Docker) |
| Job history DB | **Firestore** (Native mode), collection `jobs` |
| Default dataset | **NYC TLC Yellow Taxi trips** (Parquet, ~3M rows/month), works with any uploaded CSV/JSON/Parquet too |
| Supervised ML | Regression `fare_amount` (RandomForestRegressor / LinearRegression) or classification (auto-detected) |
| Unsupervised ML | **K-Means** (+ silhouette score) |
| Analytics tasks | (1) Feature analysis: correlation matrix + feature importance; (2) Aggregation: group-by KPIs (e.g. by hour / weekday / payment type) |
| Benchmark | Tasks **K-Means training** and **Aggregation** on 1 / 2 / 4 / 8 worker configs, 3 runs each → avg time, speedup, efficiency, chart |
| Repo | GitHub: `pyspark-data-analytics-ml-pipeline` |

---

## 1. Requirements → Implementation Map

| # | Requirement | Where it is implemented |
|---|---|---|
| 1 | Upload + validate CSV/JSON/Parquet in cloud storage | UI upload → signed URL → `gs://…/raw/`; validation in `api/validation.py` (extension, size, header/schema sniff) + Spark-side validation in `spark_jobs/ingest.py` |
| 2 | ≥5 metrics + ≥2 cleaning ops | `spark_jobs/profiling.py` (rows, columns, dtypes, nulls per column, distinct, min/max/mean/stddev) + `spark_jobs/cleaning.py` (drop duplicates, fill/drop nulls, filter invalid rows, cast types) |
| 3 | ≥4 Spark tasks (1 supervised, 1 unsupervised, 2 analytics), outputs to cloud | `spark_jobs/supervised.py`, `spark_jobs/clustering.py`, `spark_jobs/feature_analysis.py`, `spark_jobs/aggregation.py` → `gs://…/outputs/<job_id>/` |
| 4 | UI: upload, trigger, status, history, download | FastAPI app on Cloud Run; Dataproc Jobs API; Firestore history; signed download URLs |
| 5 | Benchmark ≥2 tasks on 1/2/4/8 nodes; speedup & efficiency; chart/table | `benchmark/run_benchmark.py` + `benchmark/analyze.py` → `docs/benchmark_results.md`, `docs/benchmark_chart.png`, also shown on `/benchmarks` page |
| D | Deployed link, GitHub repo, docs + benchmarks | Cloud Run URL, `README.md`, `docs/ARCHITECTURE.md`, `docs/benchmark_results.md` |

---

## 2. Architecture

```
            ┌──────────────────────────── Browser ────────────────────────────┐
            │  Dashboard: Upload | Datasets | Run Job | Jobs/History | Results │
            │             | Benchmarks (Chart.js)                              │
            └───────┬───────────────────────────────▲─────────────────────────┘
                    │ HTTPS                          │ JSON / HTML
                    ▼                                │
        ┌──────────────────────────────┐   status poll (every 5s)
        │  Cloud Run: FastAPI app      │───────────────────────┐
        │  - /api/uploads/sign         │                       │
        │  - /api/datasets/validate    │        ┌──────────────▼─────────┐
        │  - /api/jobs (POST/GET)      │◄──────►│ Firestore: jobs, datasets│
        │  - /api/jobs/{id}/outputs    │        └────────────────────────┘
        └──────┬───────────────┬───────┘
   signed PUT/ │               │ google-cloud-dataproc: submit_job / get_job
   GET URLs    │               ▼
               │     ┌───────────────────────────────┐
               │     │ Dataproc cluster              │
               │     │ sparkpulse-main (1M + 2W)     │
               │     │ runs spark_jobs/main.py       │
               │     └──────────────┬────────────────┘
               ▼                    │ read raw / write outputs
        ┌─────────────────────────────────────────────────────────┐
        │ GCS bucket gs://<PROJECT_ID>-sparkpulse                   │
        │  raw/<dataset_id>/<file>        (uploads)                 │
        │  code/main.py, code/spark_jobs.zip (job code)             │
        │  outputs/<job_id>/…              (metrics, models, CSVs)  │
        │  benchmarks/<run_id>/…           (timings JSON)           │
        └─────────────────────────────────────────────────────────┘

   Benchmark (offline, CLI): benchmark/run_benchmark.py creates clusters with
   1 (single-node), 2, 4, 8 workers → submits the same tasks 3× → collects timings
   → deletes clusters → analyze.py computes speedup/efficiency + chart.
```

### Job status mapping (Dataproc → UI)

| Dataproc `status.state` | UI status |
|---|---|
| `PENDING`, `SETUP_DONE` | **queued** |
| `RUNNING` | **running** |
| `DONE` | **completed** |
| `ERROR`, `CANCELLED`, `ATTEMPT_FAILURE` | **failed** |

The API refreshes status lazily: when the UI polls `GET /api/jobs/{id}` and the job is not terminal, the backend calls `JobControllerClient.get_job()` and updates Firestore.

### Why these choices
- **Dataproc cluster (not Serverless) for the app**: job starts in seconds, Spark UI via Component Gateway, the same tech is used for benchmarking. *(Option: Dataproc Serverless Batches to avoid idle cost, see §11.)*
- **Signed URLs for upload/download**: Cloud Run limits request bodies to 32 MB, so the browser uploads straight to GCS.
- **Firestore**: no schema, no server to run, free tier covers the MVP.
- **Cloud Run**: one command to deploy, HTTPS URL, scales to zero.

---

## 3. Tech Stack (pin these versions)

| Layer | Tech | Version |
|---|---|---|
| Spark runtime | Dataproc image | `2.2-debian12` (Spark 3.5.x, Python 3.11) |
| Local Spark (dev/test) | `pyspark` | `3.5.1` + **Java 11 or 17** (`brew install openjdk@17`) |
| Python (local) | **3.11** (local system has 3.7.9, which is too old; use `uv` or `pyenv`) | 3.11.x |
| API | `fastapi`, `uvicorn[standard]`, `jinja2`, `python-multipart`, `pydantic-settings` | latest stable (≥7 days old) |
| GCP SDKs | `google-cloud-storage`, `google-cloud-dataproc`, `google-cloud-firestore`, `google-auth` | latest stable |
| Frontend | Jinja2 + vanilla JS (or HTMX) + **Chart.js** (CDN) + **Pico.css** or Bootstrap (CDN) | — |
| Benchmark analysis | `pandas`, `matplotlib` | — |
| Testing | `pytest`, `httpx` (FastAPI TestClient) | — |
| Lint/format | `ruff` | — |
| Container | Docker, `python:3.11-slim` | — |
| CI (optional) | GitHub Actions: ruff + pytest | — |

---

## 4. Repository Structure

```
pyspark-data-analytics-ml-pipeline/
├── README.md                      # overview, live link, quickstart, screenshots
├── PROJECT_PLAN.md                # this file
├── AGENTS.md                      # rules for AI coding agents
├── .gitignore
├── .env.example                   # PROJECT_ID, REGION, BUCKET, CLUSTER_NAME, ...
├── Makefile                       # common commands (see §8)
├── pyproject.toml                 # ruff + pytest config
│
├── app/                           # FastAPI web app (deployed to Cloud Run)
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── main.py                    # FastAPI app, routes, template mounting
│   ├── config.py                  # pydantic-settings from env vars
│   ├── gcs.py                     # signed URLs, list outputs, read JSON
│   ├── dataproc.py                # submit_job, get_job, status mapping
│   ├── store.py                   # Firestore CRUD for datasets & jobs
│   ├── validation.py              # extension/size/header/schema checks
│   ├── templates/
│   │   ├── base.html
│   │   ├── index.html             # dashboard + upload
│   │   ├── datasets.html
│   │   ├── jobs.html              # history table, live status badges
│   │   ├── job_detail.html        # metrics, ML results, downloads
│   │   └── benchmarks.html        # table + Chart.js charts
│   └── static/
│       ├── app.js
│       └── style.css
│
├── spark_jobs/                    # PySpark code (zipped + uploaded to GCS)
│   ├── __init__.py
│   ├── main.py                    # entrypoint: --input --format --output --tasks --target ...
│   ├── ingest.py                  # read CSV/JSON/Parquet, validate schema
│   ├── profiling.py               # ≥5 metrics
│   ├── cleaning.py                # ≥2 cleaning ops + cleaning report
│   ├── supervised.py              # regression/classification + metrics
│   ├── clustering.py              # K-Means + silhouette
│   ├── feature_analysis.py        # correlation matrix, feature importance
│   ├── aggregation.py             # group-by KPIs
│   ├── io_utils.py                # write JSON/CSV results to GCS
│   └── timing.py                  # @timed decorator → timings.json
│
├── benchmark/
│   ├── run_benchmark.py           # create clusters 1/2/4/8, submit, collect, delete
│   ├── analyze.py                 # avg, speedup, efficiency, chart, markdown table
│   └── results/                   # benchmark_raw.csv, summary.csv, chart.png
│
├── scripts/
│   ├── setup_gcp.sh               # enable APIs, bucket, CORS, SA, IAM, Firestore
│   ├── create_cluster.sh          # sparkpulse-main
│   ├── upload_code.sh             # zip spark_jobs → gs://…/code/
│   ├── download_sample_data.sh    # NYC taxi parquet → gs://…/raw/
│   ├── deploy_app.sh              # build & deploy Cloud Run
│   └── teardown.sh                # delete clusters/services (after grading)
│
├── data/sample/                   # tiny CSV for local tests (≤1 MB)
├── tests/
│   ├── conftest.py                # local SparkSession fixture
│   ├── test_profiling.py
│   ├── test_cleaning.py
│   ├── test_ml.py
│   └── test_api.py
└── docs/
    ├── ARCHITECTURE.md
    ├── benchmark_results.md
    ├── benchmark_chart.png
    └── screenshots/
```

---

## 5. Dataset Strategy

**Default demo dataset: NYC TLC Yellow Taxi Trip Records (Parquet)**
- Source: NYC TLC "Trip Record Data" page (monthly files `yellow_tripdata_YYYY-MM.parquet`).
- Why: real nulls (`passenger_count`, `RatecodeID`, `congestion_surcharge`), invalid rows (negative fares, zero distance, trips that end before they start), numeric + categorical columns, and it scales (1 month ≈ 3M rows, 12 months ≈ 38M rows), which you need for a meaningful benchmark.
- Demo job: 1 month. Benchmark: 6–12 months (or the 1-month file duplicated/unioned to ~30–40M rows).

**Engineered features (taxi):** `trip_duration_min`, `pickup_hour`, `pickup_dow`, `speed_mph`, `is_weekend`.

**Generic mode (any uploaded file):** the job auto-detects numeric vs. categorical columns. The user chooses (or the job auto-picks) the `target` column for supervised learning, and optionally `group_by` columns for aggregation and `k` for K-Means.

**Small backup dataset** (for quick tests / if taxi is too heavy): Bank Marketing or Adult Census (classification), as a CSV in `data/sample/`.

---

## 6. Spark Job Specification (`spark_jobs/main.py`)

### CLI contract
```
main.py --input gs://bucket/raw/<id>/file.parquet
        --format parquet|csv|json
        --output gs://bucket/outputs/<job_id>
        --tasks profile,clean,supervised,kmeans,features,aggregate   (default: all)
        --target fare_amount            (optional; auto-detect if absent)
        --k 5                           (K-Means clusters)
        --group-by pickup_hour          (optional)
        --sample-fraction 1.0           (optional, for quick runs)
        --benchmark-task kmeans|aggregate (benchmark mode: run only that task, timed)
```

### Pipeline steps
1. **Ingest & validate** (`ingest.py`)
   - CSV: `header=true, inferSchema=true` (or `samplingRatio`); JSON: `multiLine` auto-retry; Parquet: native.
   - Fail fast (and write `error.json`) if: file missing, 0 rows, <2 columns, all columns null, target column not found.
2. **Profiling, ≥5 metrics** (`profiling.py`) → `profile.json`
   - Row count, column count, data types (`df.dtypes`)
   - Missing values per column (count + %), all in one aggregation pass: `F.sum(F.col(c).isNull().cast("int"))`
   - Distinct count per column (`F.approx_count_distinct` for speed)
   - Numeric summary: min, max, mean, stddev, (approx) median via `df.summary()` or `percentile_approx`
   - Duplicate row count
3. **Cleaning, ≥2 ops** (`cleaning.py`) → `cleaning_report.json` + `cleaned/` (Parquet)
   - Remove exact duplicates: `dropDuplicates()`
   - Handle nulls: drop columns with >50% nulls; fill numeric nulls with median, categorical with `"unknown"`; drop rows where the target is null
   - Filter invalid rows (taxi: `fare_amount > 0`, `0 < trip_distance < 100`, `0 < duration < 180 min`, `passenger_count between 1 and 6`); generic: IQR outlier filter on the target (optional)
   - Report rows before/after for each step
4. **Supervised learning** (`supervised.py`) → `supervised/metrics.json`, `supervised/predictions_sample.csv`, `supervised/model/`
   - Pipeline: `StringIndexer` (categoricals, `handleInvalid="keep"`) → `VectorAssembler` → (`StandardScaler`) → model
   - Numeric target with >20 distinct values → **regression**: `RandomForestRegressor` (numTrees=50, maxDepth=8) + `LinearRegression` baseline; metrics RMSE, MAE, R²
   - Otherwise → **classification**: `RandomForestClassifier` + `LogisticRegression`; metrics accuracy, F1, AUC
   - 80/20 split with `seed=42`; save feature importances
5. **Unsupervised: K-Means** (`clustering.py`) → `kmeans/metrics.json`, `kmeans/centers.csv`, `kmeans/cluster_sizes.csv`
   - Numeric features → `VectorAssembler` → `StandardScaler` → `KMeans(k, seed=42)`
   - Optional elbow: k ∈ {2..8} on a sample → silhouette per k
   - Cluster profile: mean of the original features per cluster
6. **Analytics 1, Feature analysis** (`feature_analysis.py`) → `features/correlation.csv`, `features/top_correlations.json`
   - Pearson correlation matrix (`pyspark.ml.stat.Correlation`) on numeric columns
   - Top-N correlations with the target + RF feature importance (from step 4)
7. **Analytics 2, Aggregation** (`aggregation.py`) → `aggregation/*.csv`
   - Taxi: trips, avg fare, avg distance, avg tip %, total revenue by `pickup_hour`, `pickup_dow`, `payment_type`; top-10 pickup zones by revenue
   - Generic: count/avg/min/max of numeric columns grouped by the chosen categorical column(s)
8. **Summary** → `summary.json` (status, task list, durations per task, row counts, links to output files). The UI reads this file.

### Output conventions
- Small results: collect on the driver and write JSON/CSV with `google-cloud-storage` (available on Dataproc 2.2 images; check with the smoke job). Fallback: `df.coalesce(1).write.mode("overwrite").option("header", True).csv(path)`.
- Large results (cleaned data, predictions): Parquet folders.
- Every task is wrapped by `@timed("task_name")` → `timings.json` (used by the benchmark).

### Performance hygiene
- `df.cache()` the cleaned DataFrame (reused by 4 tasks); `unpersist()` at the end.
- `spark.sql.shuffle.partitions` = 2–3 × total executor cores (set per cluster size).
- Avoid `toPandas()` on large data; sample with `limit()` for preview CSVs.
- For benchmarks, run an action (`count()`) after load so I/O is not counted inside the measured task (or measure end-to-end, but be consistent).

---

## 7. Web App Specification (FastAPI on Cloud Run)

### Pages
| Route | Purpose |
|---|---|
| `/` | Dashboard: KPI cards (datasets, jobs by status), upload widget, recent jobs |
| `/datasets` | Uploaded datasets with validation status, size, format, detected schema, "Run job" button |
| `/jobs` | History table: id, dataset, tasks, status badge (queued/running/completed/failed), submitted/started/finished, duration; auto-refreshes every 5 s |
| `/jobs/{id}` | Detail: status timeline, profile metrics table, cleaning report, ML metrics, K-Means cluster sizes chart, aggregation chart, **download links**, link to Dataproc job / driver log |
| `/benchmarks` | Benchmark table + speedup and efficiency charts (reads `benchmarks/summary.json` from GCS) |

### API endpoints
| Method | Path | Description |
|---|---|---|
| POST | `/api/uploads/sign` | body `{filename, content_type, size}` → validates extension (`.csv/.json/.parquet`) and size (≤ 2 GB) → returns `{dataset_id, upload_url (v4 signed PUT), gcs_uri}` |
| POST | `/api/datasets/{id}/validate` | after upload: checks the object exists, reads the first 64 KB (CSV header / JSON parse / Parquet magic bytes `PAR1`), saves schema preview + status `valid`/`invalid` |
| GET | `/api/datasets` | list datasets |
| POST | `/api/jobs` | body `{dataset_id, tasks[], target?, k?, group_by?}` → submits a Dataproc job → Firestore record status `queued` |
| GET | `/api/jobs` | history (sorted desc) |
| GET | `/api/jobs/{id}` | refreshes status from Dataproc if not terminal; returns record + `summary.json` when completed |
| GET | `/api/jobs/{id}/outputs` | lists output files with signed GET URLs (15 min expiry) |
| POST | `/api/jobs/{id}/cancel` | optional |
| GET | `/api/benchmarks` | benchmark summary JSON |
| GET | `/healthz` | health check |

### Firestore documents
```json
// datasets/{dataset_id}
{ "id": "...", "filename": "trips.parquet", "format": "parquet", "gcs_uri": "gs://.../raw/<id>/trips.parquet",
  "size_bytes": 47000000, "status": "uploaded|valid|invalid", "validation": {"columns": [...], "error": null},
  "created_at": "..." }

// jobs/{job_id}
{ "id": "...", "dataset_id": "...", "dataproc_job_id": "sparkpulse-<uuid8>", "cluster": "sparkpulse-main",
  "tasks": ["profile","clean","supervised","kmeans","features","aggregate"], "params": {"target": "fare_amount", "k": 5},
  "status": "queued|running|completed|failed", "dataproc_state": "RUNNING",
  "submitted_at": "...", "started_at": "...", "finished_at": "...", "duration_s": 182.4,
  "output_uri": "gs://.../outputs/<job_id>", "error": null, "driver_output_uri": "gs://..." }
```

### Dataproc job submission (reference)
```python
from google.cloud import dataproc_v1

client = dataproc_v1.JobControllerClient(client_options={"api_endpoint": f"{REGION}-dataproc.googleapis.com:443"})
job = {
    "reference": {"job_id": f"sparkpulse-{job_id}"},
    "placement": {"cluster_name": CLUSTER_NAME},
    "labels": {"app": "sparkpulse", "job": job_id},
    "pyspark_job": {
        "main_python_file_uri": f"gs://{BUCKET}/code/main.py",
        "python_file_uris": [f"gs://{BUCKET}/code/spark_jobs.zip"],
        "args": ["--input", gcs_uri, "--format", fmt, "--output", out_uri, "--tasks", ",".join(tasks)],
        "properties": {"spark.sql.shuffle.partitions": "48"},
    },
}
client.submit_job(project_id=PROJECT_ID, region=REGION, job=job)
```

### Signed URLs on Cloud Run (gotcha)
Cloud Run credentials have no private key. Use IAM signBlob:
```python
import google.auth, google.auth.transport.requests

creds, _ = google.auth.default()
creds.refresh(google.auth.transport.requests.Request())
blob.generate_signed_url(
    version="v4",
    expiration=timedelta(minutes=15),
    method="PUT",
    content_type=ct,
    service_account_email=creds.service_account_email,
    access_token=creds.token,
)
```
The runtime service account needs `roles/iam.serviceAccountTokenCreator` **on itself**, and the bucket needs **CORS** for PUT/GET from the Cloud Run origin.

### Security (MVP level)
- Optional shared access token (`APP_ACCESS_TOKEN` env), checked by middleware/cookie, so the public URL can't be abused.
- Allow only `.csv/.json/.parquet`; cap the size; sanitize filenames; uuid prefixes for object names.
- Least-privilege service account; no keys committed (`.env` in `.gitignore`).

---

## 8. Step-by-Step Build Process

### Phase 0: Local setup (30 min)
```bash
cd /Users/deshaggarwal/work/my-code-work/pyspark-data-analytics-ml-pipeline
git init && git branch -M main
brew install uv openjdk@17           # Python 3.11 + Java for local Spark
uv python install 3.11
uv venv --python 3.11 && source .venv/bin/activate
uv pip install pyspark==3.5.1 fastapi "uvicorn[standard]" jinja2 python-multipart pydantic-settings \
  google-cloud-storage google-cloud-dataproc google-cloud-firestore pandas matplotlib pytest httpx ruff
export JAVA_HOME="$(brew --prefix openjdk@17)"
gcloud auth login && gcloud auth application-default login
```
Create the GitHub repo (`gh repo create pyspark-data-analytics-ml-pipeline --public --source=. --remote=origin`).

### Phase 1: GCP infrastructure (45 min) → `scripts/setup_gcp.sh`
```bash
export PROJECT_ID=<your-project> REGION=europe-west1 BUCKET=${PROJECT_ID}-sparkpulse
gcloud config set project $PROJECT_ID
gcloud services enable dataproc.googleapis.com compute.googleapis.com storage.googleapis.com \
  run.googleapis.com cloudbuild.googleapis.com artifactregistry.googleapis.com \
  firestore.googleapis.com iamcredentials.googleapis.com

gcloud storage buckets create gs://$BUCKET --location=$REGION --uniform-bucket-level-access
gcloud storage buckets update gs://$BUCKET --cors-file=scripts/cors.json   # PUT/GET, Content-Type header

gcloud firestore databases create --location=$REGION

# Service account used by Cloud Run
gcloud iam service-accounts create sparkpulse-app
SA=sparkpulse-app@$PROJECT_ID.iam.gserviceaccount.com
for r in roles/dataproc.editor roles/datastore.user roles/storage.objectAdmin; do
  gcloud projects add-iam-policy-binding $PROJECT_ID --member=serviceAccount:$SA --role=$r; done
gcloud iam service-accounts add-iam-policy-binding $SA --member=serviceAccount:$SA \
  --role=roles/iam.serviceAccountTokenCreator
# Dataproc job submission "acts as" the cluster VM SA:
gcloud iam service-accounts add-iam-policy-binding \
  $(gcloud projects describe $PROJECT_ID --format='value(projectNumber)')-compute@developer.gserviceaccount.com \
  --member=serviceAccount:$SA --role=roles/iam.serviceAccountUser
```
**Check the CPU quota now** (IAM & Admin → Quotas → "CPUs" in the region, and "CPUS_ALL_REGIONS"). The 8-worker benchmark with `e2-standard-2` needs ≈18 vCPUs. Free-trial accounts are capped at 8 vCPUs, so upgrade the billing account or request more quota **early** (it can take hours).

### Phase 2: Main Dataproc cluster (15 min, runs in the background) → `scripts/create_cluster.sh`
```bash
gcloud dataproc clusters create sparkpulse-main --region=$REGION \
  --image-version=2.2-debian12 --master-machine-type=e2-standard-4 \
  --worker-machine-type=e2-standard-4 --num-workers=2 \
  --master-boot-disk-size=50GB --worker-boot-disk-size=50GB \
  --enable-component-gateway --bucket=$BUCKET
```
Upload the sample data: `scripts/download_sample_data.sh` (curl the parquet files → `gcloud storage cp` to `gs://$BUCKET/raw/nyc-taxi/`).

### Phase 3: PySpark jobs (3–4 h)
1. Write `ingest.py`, `profiling.py`, `cleaning.py` and test locally on `data/sample/` with pytest.
2. Write `supervised.py`, `clustering.py`, `feature_analysis.py`, `aggregation.py` with unit tests on a tiny DataFrame.
3. Write `main.py` (argparse, SparkSession, task orchestration, timings, summary, error.json on failure).
4. Run the whole thing locally: `python -m spark_jobs.main --input data/sample/x.csv --format csv --output /tmp/out`.
5. `scripts/upload_code.sh`: `zip -r dist/spark_jobs.zip spark_jobs -x "*/__pycache__/*"` (zip the package folder so `import spark_jobs.x` works) + copy `main.py` → `gs://$BUCKET/code/`.
6. Smoke test on Dataproc:
   ```bash
   gcloud dataproc jobs submit pyspark gs://$BUCKET/code/main.py --cluster=sparkpulse-main --region=$REGION \
     --py-files=gs://$BUCKET/code/spark_jobs.zip -- --input gs://$BUCKET/raw/nyc-taxi/yellow_tripdata_2024-01.parquet \
     --format parquet --output gs://$BUCKET/outputs/smoke --target fare_amount --k 5
   ```
7. Check that every output file exists in GCS.

### Phase 4: Web app (3–4 h)
1. `config.py`, `gcs.py`, `dataproc.py`, `store.py`, `validation.py`
2. Routes + templates (dashboard, datasets, jobs, job detail, benchmarks)
3. Upload flow in JS: `POST /api/uploads/sign` → `fetch(upload_url, {method:"PUT", body:file, headers:{"Content-Type":ct}})` with a progress bar (XHR) → `POST /api/datasets/{id}/validate`
4. Jobs page polling + status badges; job detail renders `summary.json` and charts
5. Run locally with ADC: `uvicorn app.main:app --reload` (env from `.env`)
6. `tests/test_api.py` with mocked GCS/Dataproc/Firestore

### Phase 5: Deploy to Cloud Run (45 min) → `scripts/deploy_app.sh`
```bash
gcloud run deploy sparkpulse --source=app --region=$REGION --allow-unauthenticated \
  --service-account=$SA --memory=1Gi --cpu=1 --min-instances=0 --max-instances=3 \
  --set-env-vars=PROJECT_ID=$PROJECT_ID,REGION=$REGION,BUCKET=$BUCKET,CLUSTER_NAME=sparkpulse-main
```
Add the Cloud Run URL to bucket CORS `origin`, then test end to end in the browser: upload → validate → run → completed → download.

### Phase 6: Benchmark (2–3 h, mostly waiting; start it as early as possible)
See §9.

### Phase 7: Docs, polish, submit (1.5 h)
README (live link, screenshots, how to run), `docs/ARCHITECTURE.md`, `docs/benchmark_results.md`, tidy code (`ruff check --fix`, `ruff format`), final push, tag `v1.0`.

### Makefile targets
```
make setup        # local venv + deps
make test         # pytest
make lint         # ruff
make upload-code  # zip + gcloud storage cp
make smoke        # submit smoke job
make run-local    # uvicorn
make deploy       # Cloud Run
make benchmark    # run_benchmark.py
make analyze      # analyze.py → docs/
```

---

## 9. Performance Evaluation Plan

### Configurations
| Config | Cluster | Machine | Total worker vCPU |
|---|---|---|---|
| **1 node** | `--single-node` (master = worker) | e2-standard-4 | 4 (shared with driver) |
| **2 workers** | 1 master + 2 workers | e2-standard-2 workers | 4 |
| **4 workers** | 1 master + 4 workers | e2-standard-2 workers | 8 |
| **8 workers** | 1 master + 8 workers | e2-standard-2 workers | 16 |

> Dataproc standard clusters need ≥2 workers, so "1 node" = single-node cluster. Use the **same worker machine type** for 2/4/8. Note in the report that the 1-node baseline differs slightly.
> **Lower-quota fallback ("closest available"):** keep one 8-worker cluster and scale executors with `spark.dynamicAllocation.enabled=false`, `spark.executor.instances=1|2|4|8`, `spark.executor.cores=2`. Or **resize** one cluster in place: `gcloud dataproc clusters update bench --num-workers=4`.

### Tasks benchmarked (≥2)
1. **K-Means training** (CPU and iteration heavy, MLlib)
2. **Aggregation** (shuffle heavy: group-by + joins/window)
3. *(optional)* Full cleaning + profiling, or RandomForest training

### Method
- Dataset: 6–12 months of taxi data (~20–40M rows) so parallelism matters; the same input for every config.
- Each task runs **3 times** per config (plus 1 warm-up run, discarded); time measured **inside** the Spark job with `time.perf_counter()` around the task's action(s); cluster startup is excluded.
- `spark.sql.shuffle.partitions = 3 × total cores`; cache the input before timing; same seed.
- `run_benchmark.py`: for each config → create cluster (or resize) → submit jobs with `--benchmark-task X --run-id R` → job writes `gs://…/benchmarks/<run_id>/<config>/<task>/<rep>.json` → delete the cluster.
- `analyze.py` reads all JSON files and computes:
  - **Average time** `T̄(n)` (and std dev)
  - **Speedup** `S(n) = T̄(1) / T̄(n)`
  - **Efficiency** `E(n) = S(n) / n` (n = number of worker nodes; also report per-vCPU efficiency)
- Outputs: `benchmark/results/benchmark_raw.csv`, `summary.csv`, `docs/benchmark_chart.png` (3 panels: time, speedup vs. ideal line, efficiency), `docs/benchmark_results.md`, and `gs://…/benchmarks/summary.json` for the UI page.

### Results table template
| Task | Nodes | Avg time (s) | Std (s) | Speedup | Efficiency |
|---|---|---|---|---|---|
| K-Means | 1 | … | … | 1.00 | 1.00 |
| K-Means | 2 | … | … | … | … |
| K-Means | 4 | … | … | … | … |
| K-Means | 8 | … | … | … | … |
| Aggregation | 1…8 | … | … | … | … |

Discussion points: Amdahl's law (serial driver work, iteration sync in K-Means), shuffle and network overhead, small-data overhead, GCS I/O limits, the single-node baseline caveat.

---

## 10. Timeline (now → Friday 23:00 EET)

| When | Work |
|---|---|
| **Thu evening** (3–4 h) | Phase 0 + 1 (GCP setup, **quota request**), create the cluster, upload data, write ingest/profiling/cleaning + tests |
| **Fri 09:00–12:00** | ML + analytics tasks, `main.py`, smoke test on Dataproc |
| **Fri 12:00–13:00** | Start the benchmark script (runs while you build the UI) |
| **Fri 13:00–17:00** | FastAPI app + templates + upload/jobs/downloads |
| **Fri 17:00–18:30** | Deploy to Cloud Run, end-to-end test, fix CORS/IAM issues |
| **Fri 18:30–20:00** | Analyze the benchmark, charts, `/benchmarks` page |
| **Fri 20:00–22:00** | README, ARCHITECTURE, screenshots, cleanup, final push |
| **Fri 22:00–23:00** | Buffer + submission (link + repo + docs) |

**Cut list if behind (in this order):** cancel endpoint → elbow method → access-token auth → GitHub Actions → second supervised model. **Never cut:** cloud execution, the 4 ML/analytics tasks, status/history/download, the benchmark table/chart.

---

## 11. Risks & Mitigations

| Risk | Mitigation |
|---|---|
| CPU quota too low for 8 workers | Request the increase Thursday; fallback: executor-instance scaling or smaller machines (§9) |
| Signed URL errors on Cloud Run | `iamcredentials` API enabled + TokenCreator on the SA itself + `access_token` signing |
| CORS blocks the browser upload | `cors.json` with the Cloud Run origin, methods `PUT, GET`, header `Content-Type` |
| `ModuleNotFoundError` on Dataproc | Zip the **package folder** so `spark_jobs/` is at the zip root; pass `--py-files` |
| Cluster idle cost / cluster deleted before grading | Keep `sparkpulse-main` up until grading (~$0.5/h); alternative: Dataproc Serverless batches (`BatchControllerClient`, states PENDING/RUNNING/SUCCEEDED/FAILED; needs Private Google Access on the subnet) |
| Job too slow for the demo | `--sample-fraction`, 1-month dataset, fewer RF trees |
| Benchmark noise | 3 reps + warm-up, same data, cached input, report std dev |

**Estimated cost:** cluster ~$0.4–0.6/h, benchmark clusters ~$3–6 total, Cloud Run/Firestore/GCS ≈ free tier. After grading, run `scripts/teardown.sh`.

---

## 12. Definition of Done (submission checklist)

- [ ] Cloud Run URL loads the dashboard (HTTPS)
- [ ] Upload CSV, JSON and Parquet → each validated (invalid file rejected with a message)
- [ ] Trigger a job → status goes queued → running → completed (and a failing job shows **failed** + error)
- [ ] Job detail shows ≥5 metrics, cleaning report (≥2 ops), supervised metrics, K-Means results, correlation + aggregation results
- [ ] All outputs are in `gs://…/outputs/<job_id>/` and downloadable from the UI
- [ ] History page lists past jobs with timestamps and durations
- [ ] Benchmark: 2 tasks × 4 configs × 3 runs; table + chart with avg time, speedup, efficiency (in docs and on the UI)
- [ ] GitHub repo: clean structure, README with live link, setup and deploy steps, screenshots; no secrets
- [ ] `docs/ARCHITECTURE.md` and `docs/benchmark_results.md`
- [ ] Tests pass (`pytest`), lint clean (`ruff`)

---

## 13. AI Agent Prompts

Use these prompts one after another with a coding agent (Devin, etc.) in this folder. Each one ends with a verification step.

### Master prompt (paste first)
```
You are building "SparkPulse", a Cloud PySpark Data Analytics & ML Pipeline MVP, in this repository.
Read PROJECT_PLAN.md and AGENTS.md fully. They are the source of truth for architecture, tech stack,
folder structure, CLI contracts, API endpoints, Firestore schema, output layout and benchmark method.
Cloud: GCP (Dataproc 2.2 / Spark 3.5 / Python 3.11, GCS, Cloud Run, Firestore), region europe-west1.
Deadline is tight: prefer simple, working, well-structured code over extra features. Do not commit secrets.
Work phase by phase, run tests after each phase, and commit with clear messages. Ask me before running any
gcloud command that creates billable resources or deletes anything.
```

### Phase prompts
1. **Scaffold:** "Create the repo structure from PROJECT_PLAN.md §4: pyproject.toml (ruff, pytest), .gitignore, .env.example, Makefile with the §8 targets, empty modules with docstrings, and a tiny sample CSV in data/sample with nulls, duplicates and invalid rows. Verify: `ruff check .` passes."
2. **GCP scripts:** "Write scripts/setup_gcp.sh, cors.json, create_cluster.sh, upload_code.sh, download_sample_data.sh, deploy_app.sh, teardown.sh exactly per §8. Use env vars from .env, set -euo pipefail, make them safe to re-run. Don't run them; show me what they will create."
3. **Spark ingest/profiling/cleaning:** "Implement spark_jobs/ingest.py, profiling.py, cleaning.py, timing.py, io_utils.py per §6 steps 1–3 with pytest tests using a local SparkSession fixture. Verify: pytest passes."
4. **Spark ML & analytics:** "Implement supervised.py (auto regression/classification), clustering.py (K-Means + silhouette), feature_analysis.py (correlation + importance), aggregation.py (taxi-specific + generic) per §6 steps 4–7, plus tests on small data."
5. **Entrypoint:** "Implement spark_jobs/main.py with the §6 CLI contract, orchestration, caching, timings.json, summary.json, error.json on failure, and benchmark mode. Verify locally with data/sample, then give me the gcloud smoke-test command."
6. **Web backend:** "Implement app/config.py, gcs.py (v4 signed URLs that work on Cloud Run via access_token), dataproc.py (submit/get + state mapping §2), store.py (Firestore), validation.py, and all §7 API endpoints in app/main.py. Add tests with mocks."
7. **Web frontend:** "Build the Jinja2 templates and static JS for /, /datasets, /jobs, /jobs/{id}, /benchmarks per §7: direct-to-GCS upload with a progress bar, 5 s status polling, colored status badges, metrics tables, Chart.js charts, download links. Keep it clean and responsive (Pico.css)."
8. **Docker & deploy:** "Write app/Dockerfile (python:3.11-slim, uvicorn on $PORT) and finish deploy_app.sh. After I deploy, help me debug CORS/IAM until the full upload→run→download flow works."
9. **Benchmark:** "Implement benchmark/run_benchmark.py (configs 1/2/4/8 per §9, warm-up + 3 reps, tasks kmeans and aggregate, results JSON in GCS, cluster cleanup in finally) and benchmark/analyze.py (avg, std, speedup, efficiency, 3-panel matplotlib chart, markdown table, summary.json to GCS)."
10. **Docs:** "Write README.md (overview, live link placeholder, architecture diagram, features vs. requirements table, setup and deploy steps, screenshots section, benchmark summary) and docs/ARCHITECTURE.md + docs/benchmark_results.md from the real results. Final ruff + pytest run."

---

## 14. Final Deliverables Template (for submission)

```
Project: SparkPulse — Cloud PySpark Data Analytics & ML Pipeline
Live app:      https://sparkpulse-<hash>-ew.a.run.app
Repository:    https://github.com/<user>/pyspark-data-analytics-ml-pipeline
Docs:          README.md, docs/ARCHITECTURE.md
Benchmarks:    docs/benchmark_results.md (+ /benchmarks page in the app)
Cloud stack:   GCP Dataproc 2.2 (Spark 3.5), GCS, Cloud Run, Firestore
```
