# SparkPulse: Technical Documentation

## 1. Architecture

```
Browser ──HTTPS──► Cloud Run (FastAPI, app/)
   │                 │  ├─ Firestore: datasets/, jobs/ (metadata, status history)
   │                 │  ├─ Dataproc Jobs API: submit_job / get_job / cancel_job
   │                 │  └─ GCS: signed URLs, outputs listing, summary.json
   │  signed PUT/GET  ▼
   └──────────────► Cloud Storage bucket
                      raw/<dataset_id>/…      uploads
                      samples/…               one-click demo datasets
                      code/main.py, spark_jobs.zip, prepare_data.py
                      outputs/<job_id>/…      pipeline results
                      benchmarks/<run_id>/…   timing JSON + summary.json
                         ▲
                         │ read input / write outputs (GCS connector)
                  Dataproc cluster sparkpulse-main (image 2.2: Spark 3.5, Python 3.11)
                  runs spark_jobs/main.py with --py-files spark_jobs.zip
```

**Request flow for a job**
1. `POST /api/uploads/sign` checks the filename and size, creates a `datasets/<id>` record (`pending_upload`) and returns a
   V4 signed PUT URL. The browser uploads the file **directly to GCS**, so there is no Cloud Run 32 MB request limit,
   and shows a progress bar.
2. `POST /api/datasets/<id>/validate` reads the first 64 KB (and the last 8 bytes for Parquet) from GCS and checks the structure.
   The dataset becomes `valid` or `invalid`. The record stores the column list and the Spark-sanitized column names.
3. `POST /api/jobs` checks the parameters (tasks, target exists, k, sample fraction) and submits a Dataproc PySpark job
   with id `sparkpulse-<job_id>`. The job record starts as `queued`.
4. The UI polls `GET /api/jobs/<id>` every 5 s. Jobs that are not finished are refreshed from Dataproc (`get_job`) and the
   state is mapped (table below). Start/finish timestamps come from Dataproc `status_history`.
5. When the job finishes, the API returns `outputs/<job_id>/summary.json` and the UI renders metrics, tables and charts.
   `GET /api/jobs/<id>/outputs` lists the files with signed download URLs. Parquet folders are grouped.

| Dataproc state | UI status |
|---|---|
| `PENDING`, `SETUP_DONE` | queued |
| `RUNNING`, `CANCEL_PENDING`, `CANCEL_STARTED` | running |
| `DONE` | completed |
| `ERROR`, `CANCELLED`, `ATTEMPT_FAILURE` | failed (message taken from the job's own `error.json` when available) |

**Pluggable backends** (`app/config.py`, `app/services.py`): the API depends on three small interfaces, `Storage`,
`Runner` and `Store`. Each one is chosen by an environment variable. `BACKEND` is only a preset.

| Interface | Cloud | Open source (free) | Local |
|---|---|---|---|
| `Storage` (`STORAGE_BACKEND`) | `GCSStorage`: V4 signed URLs | `S3Storage`: SeaweedFS/MinIO/AWS via boto3, presigned URLs signed with `S3_PUBLIC_ENDPOINT_URL`, Spark uses `s3a://` | `LocalStorage`: upload/download through the API |
| `Runner` (`RUNNER_BACKEND`) | `DataprocRunner`: Jobs API, states from Dataproc | `SparkSubmitRunner`: `spark-submit` (client mode) to `SPARK_MASTER_URL` (standalone/YARN/k8s/local); conf in a private properties file | `LocalRunner`: `python -m spark_jobs.main` |
| `Store` (`STORE_BACKEND`) | `FirestoreStore` | `SqlStore`: PostgreSQL (psycopg, `SELECT … FOR UPDATE`) or SQLite | `JsonFileStore` |

`SparkSubmitRunner` and `LocalRunner` share a bounded worker pool, so extra jobs really wait in the *queued* state.
Their states map onto the same queued/running/completed/failed model as Dataproc. The UI, the API code and the Spark
entrypoint are the same in every mode.

**Open-source deployment** (`docker-compose.yml`):

```
browser ──► app :8000 (FastAPI + spark-submit driver) ──► spark-master :7077 ──► spark-worker × N (executors)
   │              │  └─► postgres (job/dataset documents)               │
   └─presigned──► seaweedfs :8333 (S3 API) ◄────────── s3a:// read/write ┘
```

## 2. Spark pipeline (`spark_jobs/`)

`main.py` takes `--input --format --output --tasks --target --k --group-by …`. The steps:

| Step | Module | Details |
|---|---|---|
| Ingest + validate | `ingest.py` | CSV (header, inferSchema), JSON (lines, falling back to multiLine), Parquet; column names sanitized for MLlib; fails fast on <2 columns, 0 rows, all-null data or a missing target |
| Profiling | `profiling.py` | single aggregation pass: nulls (incl. NaN) and approx distinct per column; numeric min/max/mean/std/median; duplicate rows |
| Cleaning | `cleaning.py` | ① drop duplicates ② drop columns >50% null ③ drop rows with a null target ④ taxi mode: derive `trip_duration_min`, `pickup_hour`, `pickup_dow`, `is_weekend`, `speed_mph` and filter invalid trips ⑤ impute medians / `"unknown"`. Rows before and after are recorded for every step |
| Supervised | `supervised.py` | auto problem type (string/boolean or ≤10 integer classes → classification). Pipeline: StringIndexer → (OneHot + scaler for the linear model) → RandomForest and Linear/Logistic Regression, 80/20 split, seed 42. Metrics: RMSE/MAE/R² or accuracy/F1/precision/recall/AUC. Also outputs RF feature importance and sample predictions |
| Unsupervised | `clustering.py` | VectorAssembler → StandardScaler → KMeans(k). Silhouette (on a sample above 500k rows), WSSSE, cluster sizes, cluster feature means, optional elbow k=2..8 |
| Feature analysis | `feature_analysis.py` | Pearson correlation matrix (MLlib `Correlation`), strongest pairs, correlations with the target, plus RF importance |
| Aggregation | `aggregation.py` | taxi: trips, avg fare/distance/duration/tip %, revenue by hour, weekday and payment type, top-10 pickup zones (window rank). Generic: count/avg/min/max by categorical column(s) |

Design notes:
- The cleaned DataFrame is **cached** once and reused by the four analytics tasks.
- `spark.sql.shuffle.partitions` is set to 3 × default parallelism, and AQE coalesces small partitions.
- Supervised training is capped at `--max-train-rows` (1M, sampled) to keep interactive jobs fast.
- Small results are written as single JSON/CSV files through the Hadoop FileSystem API, so the same code writes to `gs://`
  on Dataproc and to local paths in tests. Large results are written as Parquet.
- Each analytics task runs on its own: if one fails (e.g. K-Means on a dataset with a single numeric column), it is
  reported in `task_status`/`errors` and the other tasks still finish. Ingest/validation errors fail the whole job,
  and `error.json` is written.
- Benchmark mode (`--benchmark-task`) prepares and caches the input once, then times the task `warmup + repeats` times
  inside the same Spark application, so cluster startup and job submission time are not measured.

## 3. Security
- Uploads and downloads use short-lived (30 min) V4 signed URLs. On Cloud Run they are signed through IAM `signBlob`
  (the service account has `iam.serviceAccountTokenCreator` on itself), so no key files are needed.
- Least-privilege service account: `dataproc.editor`, `datastore.user`, `storage.objectAdmin`, `iam.serviceAccountUser` on
  the Dataproc VM service account.
- Filenames are sanitized and objects get uuid prefixes. Local file routes block path traversal.
- Optional shared access token (`APP_ACCESS_TOKEN`), compared in constant time and stored in an HttpOnly cookie.
- There are no secrets in the repo; `.env` is git-ignored.

## 4. Benchmark method
See [benchmark_results.md](benchmark_results.md).
- **Configurations:** 1 node = single-node cluster; 2, 4 and 8 = standard clusters with the same worker machine type.
- **Tasks:** K-Means training and aggregation.
- **Repetitions:** 1 warm-up + 3 timed runs per configuration.
- **Formulas:** speedup S(n) = T(1)/T(n), efficiency E(n) = S(n)/n.
