# SparkPulse: Manual Testing & Demo Guide

This guide explains how to test SparkPulse by hand and how to give a demo. It covers:
- environment setup
- a 15-minute demo script
- detailed test cases with expected results, grouped by assignment requirement
- how to inspect the backing services
- troubleshooting
- a results log you can fill in

Use the free **open-source Docker stack** (`./start.sh`) unless stated otherwise. It has the same UI, API and Spark
code as the Google Cloud deployment. Section 9 lists what differs on GCP.

---

## 1. Environment setup

### 1.1 Prerequisites
| Item | Requirement |
|---|---|
| Docker Desktop | running, about 6 GB RAM free for Docker (Settings → Resources) |
| Ports | 8000 (app), 8080 (Spark master UI), 8333 (S3 API), 8888 (storage file browser), 4040 (Spark job UI), 18080 (Spark History Server) free. `start.sh` checks these first |
| Browser | Chrome, Edge, Firefox or Safari (current versions) |
| Optional | Python 3.11 venv (`make setup`) for the API/curl checks and the benchmark scripts |

### 1.2 Start / stop
```bash
cd pyspark-data-analytics-ml-pipeline
./start.sh                 # first run builds the image (about 5 min); later runs take about 20 s
./start.sh --demo          # also registers the taxi sample and submits a full job
./stop.sh                  # stop, data is kept
./stop.sh --purge          # stop AND delete all datasets, outputs, benchmark results and job history
```
On success `start.sh` prints:
```
  SparkPulse is running (open-source stack)
  Web app        : http://localhost:8000
  API docs       : http://localhost:8000/docs
  Spark master UI: http://localhost:8080   (workers alive: 2/2)
  Spark job UI   : http://localhost:4040   (live, only while a job runs)
  Spark history  : http://localhost:18080  (finished jobs: jobs, stages, executors)
  Storage files  : http://localhost:8888/buckets/sparkpulse/   (file browser, this machine only)
  S3 API         : http://localhost:8333   (signed requests only, a plain browser visit shows AccessDenied)
```

### 1.3 Clean state before a formal test run or demo
```bash
./stop.sh --purge --yes && ./start.sh
```
After this the dashboard shows **0** datasets and **0** jobs. The bundled samples are re-seeded automatically into storage under `samples/`.

### 1.4 URLs
| What | URL |
|---|---|
| Dashboard | http://localhost:8000/ |
| Datasets | http://localhost:8000/datasets |
| Jobs & history | http://localhost:8000/jobs |
| Job detail | http://localhost:8000/jobs/&lt;job_id&gt; |
| Benchmarks | http://localhost:8000/benchmarks |
| Swagger / OpenAPI | http://localhost:8000/docs |
| Health | http://localhost:8000/healthz |
| Spark master UI | http://localhost:8080 |
| Spark application UI (running job) | http://localhost:4040 (live, exists only while a job runs) |
| Spark History Server (finished jobs: jobs, stages, SQL, **executors**) | http://localhost:18080 |
| Storage file browser (uploads, outputs, benchmarks) | http://localhost:8888/buckets/sparkpulse/ (this machine only) |
| S3 API endpoint | http://localhost:8333 (for signed requests only: opening it in a browser shows **AccessDenied**, which is expected) |

---

## 2. Test data

### 2.1 Bundled samples (one-click in the UI: *Upload dataset → "Or use a sample dataset"*)
12 synthetic, deterministic datasets from 9 industries. With *Target = Auto-detect* the job picks the target shown.
Cleaning removes exactly the listed duplicates (rows after cleaning = rows − duplicates, except taxi, which also
filters invalid trips).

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

The same files are in `data/sample/` if you want to upload them from disk instead.


### 2.2 Negative and edge-case files (`data/manual_tests/`)
| File | Expected result |
|---|---|
| `notes.txt` | Rejected immediately: *Unsupported file type '.txt'. Allowed: .csv, .json, .jsonl, .parquet* |
| `one_column.csv` | **Invalid**: *CSV must have a header row with at least 2 columns* |
| `semicolon_delimited.csv` | **Invalid**: *Only comma-separated CSV files are supported* |
| `broken.json` | **Invalid**: *Invalid JSON: Expecting ',' delimiter (line 1)* |
| `fake.parquet` | **Invalid**: *Not a valid Parquet file (missing PAR1 magic bytes)* |
| `all_nulls.csv` | **Valid** on upload (the structure is fine), but the job **fails** in Spark: *DataValidationError: All columns are null* |
| `one_numeric_column.csv` | Valid. Job **completes**, but `kmeans` and `features` fail on their own (*needs at least 2 numeric features/columns*) while the other tasks succeed |
| `orders_array.json` | Valid JSON **array** (120 orders). Good for a custom multi-class classification on `category` |

---

## 3. Demo script (about 15 minutes)

| # | Time | Say / show | Action | Requirement |
|---|---|---|---|---|
| 1 | 1 min | Architecture: browser → FastAPI → `spark-submit` → Spark cluster; data in S3 storage; history in PostgreSQL. The same code runs on GCP Dataproc + GCS + Firestore, chosen by environment variables | Show the README diagram, then run `./start.sh` output / `docker compose ps` | Cloud execution |
| 2 | 1 min | The Spark cluster is real: master + workers | Open http://localhost:8080 → *Alive Workers: 2* | Cloud execution |
| 3 | 2 min | Upload + validation | Dashboard → Choose file → `data/sample/customer_churn.csv` → **Upload & validate** → progress bar → *✔ valid (9 columns…)*. Then upload `data/manual_tests/broken.json` → red error | Req 1 |
| 4 | 1 min | One-click sample | *Or use a sample dataset* → `sample_taxi.csv` → valid, 18 columns | Req 1 |
| 5 | 1 min | Trigger a job | Click **Run a job →** (or Datasets → **Run job**) → keep all 6 tasks, target *Auto-detect*, k = 5, tick **K-Means elbow analysis** → **Submit job** | Req 4 |
| 6 | 2 min | Live monitoring | The job page shows **Running** (pulsing badge); click **Live Spark UI ↗** (http://localhost:4040) to show Spark stages/executors; open Jobs page → status updates every 5 s; the job finishes in about 1.5–2 min → **Completed** | Req 4 |
| 7 | 3 min | Results walkthrough | Job page sections: **Overview** (task timings chart) → **1 · Dataset profile** (rows, columns, types, missing, distinct, min/max/mean/std/median) → **2 · Data cleaning** (5 steps with row counts) → **3 · Supervised learning** (RandomForest vs Linear Regression, R² ≈ 0.94–0.95, feature importance) → **4 · K-Means** (cluster sizes, elbow chart, profiles) → **5 · Feature analysis** (correlations with fare) → **6 · Aggregations** (trips by hour chart, payment types, top zones) | Req 2, 3 |
| 7b | 1 min | Spark internals after the run | On the job page click **Executors (history) ↗** → Spark History Server shows that job's executors, tasks and shuffle, plus the Jobs/Stages tabs | Req 4 |
| 8 | 1 min | Outputs in cloud storage | **Output files** card → download `aggregation/by_hour.csv` and `supervised/metrics.json`; show `cleaned/` Parquet folder URI `s3a://sparkpulse/outputs/<id>/cleaned` | Req 3, 4 |
| 9 | 1 min | Failure handling | Upload `data/manual_tests/all_nulls.csv` → Run job → status **Failed** with error *All columns are null* | Req 4 |
| 10 | 1 min | History | Jobs page → filter chips **Completed / Failed** → durations and timestamps | Req 4 |
| 10b | 1 min | Other industries (optional) | Run `machine_sensors.parquet` (manufacturing, classification) or `house_prices.csv` (real estate, regression) with *Auto-detect* to show the same pipeline adapting to a different domain, format and problem type | Req 1–3 |
| 11 | 1 min | Performance evaluation | Benchmarks page → table (avg time, speedup, efficiency) + 3 charts. Explain the method: 1/2/4/8 nodes, 1 warm-up + 3 runs, S(n)=T(1)/T(n), E(n)=S(n)/n | Req 5 |

**Before the demo:**
1. Do a clean start (§1.3).
2. Publish benchmark results (§6.1) so the Benchmarks page isn't empty.
3. Optionally pre-run one taxi job, so you can show results instantly if time is short.

---

## 4. Detailed test cases

Record results in the log template in §10. "UI" steps happen in the browser. "API" steps can also be run with curl
(examples in §7).

### 4.1 Environment & configuration (ENV)
| ID | Test | Steps | Expected result |
|---|---|---|---|
| ENV-01 | Start the stack | `./start.sh` | All containers up (`docker compose ps`: app, postgres, seaweedfs, spark-master, 2× spark-worker). The summary block is printed with *workers alive: 2/2* |
| ENV-02 | Health | Open http://localhost:8000/healthz | `{"status":"ok","backend":"oss","storage":"s3","runner":"spark_submit","store":"sql"}` |
| ENV-03 | Footer shows the backends | Any page, scroll to the bottom | *backend oss: storage s3 · runner spark_submit · store sql · Spark master spark://spark-master:7077* |
| ENV-04 | Port conflict detection | Start something on port 8000 (e.g. another app), then `./start.sh` | Script stops **before** starting containers: *port 8000 (APP_PORT) is used by …* plus a hint |
| ENV-05 | Alternate ports | `APP_PORT=8010 SPARK_UI_PORT=8090 ./start.sh` | App on http://localhost:8010, Spark UI on :8090 |
| ENV-06 | Scale workers | `./start.sh --no-build --workers 4` | Spark UI shows 4 alive workers. A later `./start.sh --no-build` keeps 4 |
| ENV-07 | Stop keeps data | Run a job → `./stop.sh` → `./start.sh --no-build` | Datasets, job history, outputs and driver logs (`/srv/local_data/logs`) are all still there |
| ENV-08 | Purge | `./stop.sh --purge` → answer `n` | *Aborted.* Nothing is deleted. With `y` (or `--yes`), all volumes (S3 data, PostgreSQL, driver logs) are deleted and the dashboard shows 0/0 after the next start |
| ENV-09 | Script help / bad option | `./start.sh --help`, `./stop.sh --bogus` | Usage text; *Unknown option* with exit code 1 |

### 4.2 Requirement 1: Cloud storage & ingestion (ING)
| ID | Test | Steps | Expected result |
|---|---|---|---|
| ING-01 | Upload CSV | Dashboard → Upload `data/sample/customer_churn.csv` | Progress bar reaches 100%. *✔ customer_churn.csv is valid (9 columns: customer_id, age, …)* with a link *Run a job →* |
| ING-02 | Upload JSON lines | Upload `data/sample/customer_churn.json` | Valid, 9 columns |
| ING-03 | Upload JSON array | Upload `data/manual_tests/orders_array.json` | Valid, 5 columns (order_id, category, price, quantity, discount) |
| ING-04 | Upload Parquet | Upload `data/sample/customer_churn.parquet` | Valid. *Columns* column on the Datasets page says *schema at runtime* (Spark reads the Parquet schema) |
| ING-05 | Register sample | *Or use a sample dataset* → `sample_taxi.csv` | Valid, 18 columns |
| ING-06 | Unsupported type | Upload `data/manual_tests/notes.txt` | Red message *Unsupported file type '.txt'…*. **No** dataset row is created |
| ING-07 | Bad CSV structure | Upload `one_column.csv`, then `semicolon_delimited.csv` | Each is listed on Datasets with status **Invalid** and its error message. No *Run job* button (only *Re-validate*) |
| ING-08 | Bad JSON | Upload `broken.json` | Invalid: *Invalid JSON: Expecting ',' delimiter (line 1)* |
| ING-09 | Fake Parquet | Upload `fake.parquet` | Invalid: *Not a valid Parquet file (missing PAR1 magic bytes)* |
| ING-10 | Stored in object storage | After ING-01, look at the dataset URI on the Datasets page, then open http://localhost:8888/buckets/sparkpulse/raw/ | URI `s3a://sparkpulse/raw/<dataset_id>/customer_churn.csv` (on GCP: `gs://<bucket>/raw/...`). The file browser shows the folder `<dataset_id>/` containing the file |
| ING-13 | Storage is private | Open http://localhost:8333/ and http://localhost:8333/sparkpulse/samples/sample_taxi.csv in a browser | Both return XML `AccessDenied` (403): the bucket only accepts signed requests. The app's upload/download links work because they are presigned |
| ING-11 | Filename sanitizing | Rename a copy of the churn CSV to `My Data (1).csv` and upload it | Stored as `My_Data_1.csv` |
| ING-12 | Spark-side validation | Upload `all_nulls.csv` → Run job (any tasks) | Upload says valid. The job ends **Failed**: *DataValidationError: All columns are null* |

### 4.3 Requirement 2: Data preparation (PREP)
Run a full job on **sample_taxi.csv** (all tasks, defaults). Open the job page.

| ID | Check | Expected (taxi) | Expected (churn, target `churn`) |
|---|---|---|---|
| PREP-01 | Overview: Input rows / Columns | 3,075 / 18 | 1,530 / 9 |
| PREP-02 | Profile: Missing cells | 384 (0.69%) | 99 |
| PREP-03 | Profile: Duplicate rows | 75 | 30 |
| PREP-04 | Profile table has per column: type, missing, missing %, distinct, min, max, mean, std, median | Yes. E.g. `fare_amount` type *double*, missing 16, min −64.54 (a negative fare from the dirty data), max 127.3 | Yes |
| PREP-05 | Cleaning step `remove_duplicates` | 3,075 → 3,000 (−75) | 1,530 → 1,500 (−30) |
| PREP-06 | Cleaning step `drop_null_target` | 3,000 → 2,985 (−15) | 0 removed |
| PREP-07 | Cleaning step `filter_invalid_rows` (taxi only) | 2,985 → 2,925 (−60): fares ≤ 0, distance outside (0,100], duration outside [1,180] min, passengers outside [1,6] | step not present |
| PREP-08 | Cleaning step `impute_nulls` | Description says numeric columns were filled with the median and text columns with *unknown* | same |
| PREP-09 | Final rows ("Rows after cleaning") | **2,925** (4.88% removed) | **1,500** |
| PREP-10 | Cleaned dataset saved | Output files list `cleaned/` (folder, Parquet) | same |
| PREP-11 | Downloads match the UI | Download `profile.json` and `cleaning_report.json` | Numbers match the UI |

### 4.4 Requirement 3: Analytics & MLlib (ML)
| ID | Test | Steps | Expected result |
|---|---|---|---|
| ML-01 | Supervised regression (auto) | Taxi job, target *Auto-detect* | Section *3 · Supervised learning: regression on fare_amount*. Two models: random_forest and linear_regression with RMSE/MAE/R². **R² > 0.9** for both (about 0.94–0.95). The best model is marked ★. Train/test about 80/20 (≈ 2,345 / 580) |
| ML-02 | Feature importance | Same job | Bar chart. Top features are `RatecodeID`, `trip_distance`, `trip_duration_min` |
| ML-03 | Supervised classification (binary) | Churn CSV, target `churn` | *classification on churn*. Accuracy about 0.7, **AUC about 0.8** (the auc metric is shown for binary targets) |
| ML-04 | Multi-class classification | `orders_array.json`, target `category`, k = 3, group-by `category` | Classification with metrics accuracy/f1/weightedPrecision/weightedRecall. Aggregation table `by_category` |
| ML-05 | K-Means | Taxi job, k = 5 | *4 · Unsupervised learning: K-Means (k = 5)*: silhouette value, WSSSE, iterations. The cluster sizes chart totals 2,925 rows. The cluster profile table shows feature means |
| ML-06 | Elbow analysis | Re-run with **K-Means elbow analysis** ticked | An extra line chart with silhouette and WSSSE for k = 2…8 |
| ML-07 | Custom k | Run with k = 3 | 3 clusters. k = 1 or 21 → rejected (allowed range 2–20) |
| ML-08 | Feature analysis | Taxi job | *5 · Feature analysis*: correlation with target: `trip_distance` ≈ 0.77, `trip_duration_min` ≈ 0.77. Strongest feature pairs. Full correlation matrix (expandable) |
| ML-09 | Aggregations (taxi) | Taxi job | *6 · Aggregations (taxi)*: by_hour (24 rows, chart), by_weekday, by_payment_type (Credit card, Cash, …), top_pickup_zones (10 rows, revenue descending) |
| ML-10 | Aggregations (generic) | Churn job | Tables `by_contract`, `by_internet_service` with count/avg/min/max |
| ML-11 | Task isolation | `one_numeric_column.csv`, all tasks | Job **Completed**. Overview task badges: kmeans **Failed**, features **Failed** (with reasons), others **Completed** |
| ML-12 | Task subset | Run with only *Profiling* + *Aggregations* ticked | Only those sections appear. Faster run |
| ML-13 | Save model | Tick **Save trained model** | Output files include folder `supervised/model/` |
| ML-14 | Sample fraction | Sample fraction 0.5 on taxi | Input rows ≈ 1,500 |
| ML-16 | Multi-industry samples (auto target) | For each sample in §2.1, register it and run all tasks with *Target = Auto-detect* | The job **Completes** with all 6 tasks *Completed*. The supervised section shows the auto target and task type from §2.1, with metrics near the *Typical result*. Rows after cleaning = rows − duplicates. Aggregations group by the dataset's categorical columns (e.g. `by_crop`, `by_department`, `by_machine_type`) |
| ML-17 | Formats across industries | Run `energy_consumption.json` (JSON lines), `crop_yield.json` (JSON array) and `machine_sensors.parquet` | All three ingest and complete. The Parquet file shows *schema at runtime* on the Datasets page |
| ML-18 | Domain insight sanity | Check *Feature importance* | Loans: `credit_score`, `debt_to_income`, `interest_rate` on top. Machines: `tool_wear_min`, `vibration_mm_s`. Houses: `city`, `sqft`. Crops: `crop`, `rainfall_mm`, `irrigated` |
| ML-15 | Outputs in storage | Output files card | Contains `summary.json`, `profile.json`, `cleaning_report.json`, `timings.json`, `supervised/metrics.json`, `supervised/predictions_sample.csv`, `supervised/feature_importance.csv`, `kmeans/metrics.json`, `kmeans/cluster_sizes.csv`, `kmeans/cluster_profiles.csv`, `features/correlations.json`, `features/correlation_matrix.csv`, `aggregation/*.csv`, `aggregation/results.json`, `cleaned/` |

### 4.5 Requirement 4: Job monitoring & UI (JOB)
| ID | Test | Steps | Expected result |
|---|---|---|---|
| JOB-01 | Lifecycle | Submit a taxi job and stay on its page | Badge shows **Running** (pulsing), then **Completed** without a page reload. The timeline shows Submitted / Started / Finished / Duration / Engine state (*DONE*). Header: *spark-submit to spark://spark-master:7077* |
| JOB-02 | Queued state | Submit two jobs back-to-back (e.g. taxi full + taxi profile-only) | The second job shows **Queued** until the first finishes (the stack runs 1 job at a time by default: `MAX_CONCURRENT_JOBS=1`) |
| JOB-03 | Failed state | ING-12 | **Failed** badge, red error box with the Spark error message |
| JOB-04 | Cancel | Open a queued or running job → **Cancel** → confirm | Status **Failed**, error *Cancelled by user*. The Cancel button disappears, and the Spark app leaves the Spark UI's running applications. Via the API, cancelling again → **400** *Job already failed* |
| JOB-05 | History list | Jobs page | All jobs, newest first: job id, dataset, tasks, status, submitted/started/finished, duration |
| JOB-06 | Status filters | Click **Completed**, **Failed**, **Queued**, **Running**, **All** | The list filters accordingly |
| JOB-07 | Auto refresh | Keep the Jobs page open while a job runs | Status changes without reloading (5 s polling) |
| JOB-08 | Dashboard KPIs | Dashboard | Datasets / Jobs / Queued / Running / Completed / Failed counters match the Jobs page. *Recent jobs* shows the latest 5 |
| JOB-09 | Download | Job page → Output files → **Download** on `aggregation/by_hour.csv` | The browser downloads `by_hour.csv`. First line: `pickup_hour,trips,avg_fare,avg_distance,avg_duration_min,revenue,avg_tip_pct` |
| JOB-10 | Folder outputs | Output files | `cleaned/` shows total size, *N files* and its `s3a://` URI (no direct download: it's a Parquet dataset). Browse the part files at http://localhost:8888/buckets/sparkpulse/outputs/&lt;job_id&gt;/cleaned/ |
| JOB-11 | Deep link | Copy a job URL, open it in a new tab | Same page and data |
| JOB-12 | Unknown job | http://localhost:8000/jobs/doesnotexist | 404 *Job not found* |
| JOB-13 | Spark UI integration | While a job runs: http://localhost:4040 | Spark application UI with jobs/stages/executors. The master UI (:8080) lists the app `sparkpulse-pipeline-<job_id>` |
| JOB-15 | Finished jobs in Spark History Server | After a job completes, click **Spark jobs & stages (history) ↗** / **Executors (history) ↗** on its page (or open http://localhost:18080) | The History Server lists the app `sparkpulse-pipeline-<job_id>` (id `app-…`, also shown on the job page). Jobs/Stages/SQL tabs show all Spark jobs as succeeded; the **Executors** tab shows the driver plus one executor per worker with task, input and shuffle totals, even though no job is running any more. Failed and cancelled jobs appear too (marked incomplete if the driver was killed) |
| JOB-16 | Live vs history UI | While a job runs, click **Live Spark UI ↗** on its page; reload http://localhost:4040 after it finishes | During the run: the live Spark UI with active stages/executors. After the run: 4040 no longer responds (expected, the driver exited) and the page shows the history links instead |
| JOB-14 | Restart during a run | Start a job → `./stop.sh` → `./start.sh --no-build` | The interrupted job is marked **Failed**: *Job state lost (server restart)*. Other history is intact |

### 4.6 Requirement 5: Performance evaluation (BENCH)
| ID | Test | Steps | Expected result |
|---|---|---|---|
| BENCH-01 | Empty state | After a purge, open /benchmarks | Message *No benchmark results published yet…* |
| BENCH-02 | Publish and view | §6.1 (quick) or §6.2 (full) | Table with task, nodes, config, runs, avg time, std, speedup (×), efficiency (%), plus 3 charts: average time, speedup with an *ideal* dashed line, efficiency |
| BENCH-03 | Formula check | Pick any row | speedup = avg_time(1 node) / avg_time(n). efficiency = speedup / n. 1-node rows are 1.00× / 100% |
| BENCH-04 | Report files | After `analyze.py` | `benchmark/results/summary.csv`, `benchmark_raw.csv`, `benchmark_table.md`, `benchmark_chart.png` (and `docs/benchmark_chart.png` unless `--docs ""`) |

### 4.7 API (API)
| ID | Test | Expected result |
|---|---|---|
| API-01 | http://localhost:8000/docs | Swagger UI lists `/api/uploads/sign`, `/api/datasets…`, `/api/jobs…`, `/api/benchmarks`, `/healthz` |
| API-02 | `GET /api/config` | backend, components, cluster `spark://spark-master:7077`, `max_upload_mb` 2048, task list |
| API-03 | `POST /api/jobs` with target `nope` | **400** *Target 'nope' is not a column. Available: …* |
| API-04 | `POST /api/jobs` with `k: 1` or `sample_fraction: 0` or `tasks: ["bogus"]` | **422** validation error |
| API-05 | `POST /api/jobs` for an invalid dataset | **400** *Dataset is not valid (status: invalid)* |
| API-06 | `POST /api/uploads/sign` with `size` > 2 GB | **400** *File is too large…* |

### 4.8 Security (SEC)
| ID | Test | Steps | Expected result |
|---|---|---|---|
| SEC-01 | Access token | `APP_ACCESS_TOKEN=demo123 ./start.sh --no-build` | Pages → *Access token required* form (401). `/api/*` → 401 JSON. `/healthz` still 200 |
| SEC-02 | Sign in | Open http://localhost:8000/?token=demo123 | The dashboard loads. A cookie keeps you signed in for later pages/API calls. A wrong token → *Invalid token.* |
| SEC-03 | Header auth | `curl -H "X-Access-Token: demo123" localhost:8000/api/datasets` | 200 |
| SEC-04 | Disable again | `./start.sh --no-build` (no token in env/.env) | Open access again |
| SEC-05 | Secrets not in logs | `docker compose exec app sh -c 'head -1 /srv/local_data/logs/*.log'` | The `spark-submit` command line contains `--properties-file`, **not** the S3 secret key |
| SEC-06 | Presigned URL expiry | Copy a download URL, wait more than 30 min, open it | Storage returns an access-denied/expired error |

---

## 5. Inspecting the backing services

```bash
docker compose ps                                     # all containers and states
docker compose logs -f app                            # web app + spark-submit driver output
docker compose logs spark-worker | tail -50           # executors

# Job history in PostgreSQL
docker compose exec postgres psql -U sparkpulse -c \
  "select kind, id, created_at, data::json->>'status' as status from sparkpulse_documents order by created_at desc limit 10;"

# Files in the S3 bucket: browse http://localhost:8888/buckets/sparkpulse/  (raw/, samples/, outputs/<job_id>/, benchmarks/)
# or list them with boto3 (needs the project venv: make setup)
.venv/bin/python - <<'EOF'
import boto3
s3 = boto3.client("s3", endpoint_url="http://localhost:8333", aws_access_key_id="sparkpulse",
                  aws_secret_access_key="sparkpulse-secret", region_name="us-east-1")
for o in s3.list_objects_v2(Bucket="sparkpulse", Prefix="outputs/").get("Contents", [])[:30]:
    print(f'{o["Size"]:>10}  {o["Key"]}')
EOF

# Spark master state (workers, running/completed apps)
curl -s localhost:8080/json/ | python3 -m json.tool | head -40

# Per-job driver log inside the app container
docker compose exec app ls /srv/local_data/logs/
```

---

## 6. Benchmark procedures

### 6.1 Quick: publish existing results to the Benchmarks page (seconds)
Useful for demos. This publishes the local `local[n]` benchmark that is already in the repo, labelled as such:
```bash
.venv/bin/python benchmark/analyze.py --input benchmark/results/raw/local --out /tmp/demo-bench --docs "" \
  --mode "local[n] threads (demo data)" --upload s3://sparkpulse/benchmarks/summary.json
```
Refresh http://localhost:8000/benchmarks. You should see 8 rows (kmeans + aggregate × 1/2/4/8) and 3 charts.

If `benchmark/results/raw/local` doesn't exist on your machine, create it with `make benchmark-local` (about 20 min).

### 6.2 Full: Spark standalone workers 1/2/4/8 on Docker (about 20–30 min)
```bash
make benchmark-oss
```
This generates 500k rows, uploads them to S3, scales the workers 1→2→4→8, runs 1 warm-up + 3 timed runs per task, analyses
the results and publishes them to the UI.

> On one laptop, all workers share the same CPU and RAM. Don't expect a real speedup: see
> `docs/benchmark_results.md`. Real scaling numbers come from Dataproc (`make benchmark`) or from workers on separate machines.

### 6.3 Cloud: Dataproc 1/2/4/8 nodes
See the README sections *Deploy to Google Cloud* and *Benchmark*. Run
`make benchmark`, then `make analyze RUN=gs://$BUCKET/benchmarks/<run_id> UPLOAD=gs://$BUCKET/benchmarks/summary.json`.

---

## 7. curl / API walkthrough (without the UI)

```bash
B=http://localhost:8000
# 1. register the taxi sample (or use /api/uploads/sign + PUT for your own file)
DS=$(curl -s -X POST $B/api/datasets/register -H 'Content-Type: application/json' \
      -d '{"key":"samples/sample_taxi.csv"}' | python3 -c 'import json,sys;print(json.load(sys.stdin)["id"])')
# 2. submit a job
JOB=$(curl -s -X POST $B/api/jobs -H 'Content-Type: application/json' \
      -d "{\"dataset_id\":\"$DS\",\"k\":4,\"num_trees\":10}" | python3 -c 'import json,sys;print(json.load(sys.stdin)["id"])')
# 3. poll status (queued -> running -> completed/failed)
while :; do S=$(curl -s $B/api/jobs/$JOB | python3 -c 'import json,sys; print(json.load(sys.stdin)["job"]["status"])')
  echo "$(date +%T) $S"; [[ $S == completed || $S == failed ]] && break; sleep 3; done
# 4. list outputs with download URLs
curl -s $B/api/jobs/$JOB/outputs | python3 -m json.tool | head -30
```

Upload your own file through the API (same two-step flow the browser uses):
```bash
F=data/sample/customer_churn.csv
SIGN=$(curl -s -X POST $B/api/uploads/sign -H 'Content-Type: application/json' \
        -d "{\"filename\":\"$(basename $F)\",\"size\":$(wc -c < $F)}")
URL=$(echo "$SIGN" | python3 -c 'import json,sys;print(json.load(sys.stdin)["upload"]["url"])')
ID=$(echo "$SIGN"  | python3 -c 'import json,sys;print(json.load(sys.stdin)["dataset_id"])')
curl -s -X PUT -H 'Content-Type: text/csv' --data-binary @$F "$URL" && curl -s -X POST $B/api/datasets/$ID/validate
```

---

## 8. Troubleshooting

| Symptom | Cause / fix |
|---|---|
| `start.sh`: *port 8000 … is used by …* | Another app (e.g. a different project) is using the port. Stop it, or use `APP_PORT=8010 ./start.sh` |
| *Docker daemon is not running* | Start Docker Desktop |
| http://localhost:8333 shows *AccessDenied* | Expected. That is the S3 **API**, which only accepts signed requests. To look at files, use the file browser at http://localhost:8888/buckets/sparkpulse/ |
| Upload fails with *network/CORS error* | The S3 endpoint isn't reachable from the browser. Check that `http://localhost:8333` is up (`docker compose ps seaweedfs`). If you changed `S3_PORT`, restart with `./start.sh` so presigned URLs use the new port |
| Job stuck in **Queued** | Another job is running (1 at a time by default). Wait, cancel it, or set `MAX_CONCURRENT_JOBS=2` |
| Job **Failed** quickly | Open the job page error box. Full driver log: `docker compose exec app cat /srv/local_data/logs/<job_id>.log` |
| Spark UI shows 0 workers | `docker compose logs spark-worker`. Restart with `./start.sh --no-build --workers 2` |
| Slow or OOM with many workers | Docker Desktop RAM is too low. Use ≤ 4 workers, or raise Docker memory |
| http://localhost:4040 doesn't load | Normal when no job is running: the live UI belongs to the running driver. Finished jobs are at http://localhost:18080 |
| A finished job is missing on :18080 | The History Server rescans every 5 s; refresh. Jobs that ran before the History Server was added have no event log |
| Benchmarks page empty | No `benchmarks/summary.json` published yet (§6.1) |
| Start from scratch | `./stop.sh --purge --yes && ./start.sh` |

---

## 9. Differences on Google Cloud (BACKEND=gcp)

| Aspect | Open-source stack | GCP |
|---|---|---|
| Dataset/output URIs | `s3a://sparkpulse/...` | `gs://<bucket>/...` |
| Job header | *spark-submit to spark://spark-master:7077* | *Dataproc job sparkpulse-&lt;id&gt; on sparkpulse-main* |
| Engine states | PENDING → RUNNING → DONE/ERROR | Dataproc PENDING/SETUP_DONE → RUNNING → DONE/ERROR |
| Spark UI | live localhost:4040, finished jobs localhost:18080 (History Server), cluster :8080 | Dataproc → cluster → *Web interfaces* → *Spark History Server* (Component Gateway, enabled by `create_cluster.sh`). Set `SPARK_HISTORY_URL` to that URL to get per-job links |
| History store | PostgreSQL | Firestore (`datasets`, `jobs` collections) |
| Driver logs | `/srv/local_data/logs/<job>.log` in the app container | Dataproc job page / `driver_output_uri` |

All test cases in §4 apply unchanged, except the Docker-specific ones: ENV-04…09, JOB-14, SEC-05 and §6.2.

---

## 10. Test results log

| ID | Result (Pass/Fail) | Tester | Date | Notes / job id |
|---|---|---|---|---|
| ENV-01 | | | | |
| ENV-02 | | | | |
| ING-01 | | | | |
| ING-06 | | | | |
| PREP-01…11 | | | | |
| ML-01 | | | | |
| ML-05 | | | | |
| ML-08 | | | | |
| ML-09 | | | | |
| ML-11 | | | | |
| JOB-01 | | | | |
| JOB-02 | | | | |
| JOB-03 | | | | |
| JOB-04 | | | | |
| JOB-09 | | | | |
| BENCH-02 | | | | |
| SEC-01 | | | | |

*Expected values in this guide were measured on the open-source Docker stack (2 workers). ML metrics can differ
slightly between environments because data partitioning affects sampling. Profile and cleaning counts are exact.*
