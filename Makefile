SHELL := /bin/bash
PY := .venv/bin/python
JAVA_HOME ?= $(shell /usr/libexec/java_home -v 17 2>/dev/null)
export JAVA_HOME

OSS_WORKERS ?= 2

.PHONY: oss-up oss-down oss-logs oss-scale oss-ps benchmark-oss run-local-oss setup sample-data test test-fast lint format run-local docker-build docker-run \
        gcp-setup cluster upload-code upload-data bench-data smoke deploy benchmark benchmark-local analyze teardown

setup:            ## create venv and install dependencies
	uv venv --python 3.11 .venv
	uv pip install --python $(PY) -r requirements-dev.txt

sample-data:      ## regenerate data/sample datasets
	$(PY) scripts/make_sample_data.py
	$(PY) -c "import pandas as pd; pd.read_csv('data/sample/customer_churn.csv').to_parquet('data/sample/customer_churn.parquet', index=False)"

test:             ## full test suite (includes local Spark end-to-end tests)
	$(PY) -m pytest -q

test-fast:        ## tests without the slow end-to-end subprocess tests
	$(PY) -m pytest -q -m "not slow"

lint:
	$(PY) -m ruff check .

format:
	$(PY) -m ruff check . --fix && $(PY) -m ruff format .

run-local:        ## web app with local Spark backend on http://localhost:8000
	BACKEND=local $(PY) -m uvicorn app.main:create_app --factory --reload --port 8000

run-local-oss:    ## app with spark-submit runner (local[*]) + SQLite store, no Docker needed
	BACKEND=local RUNNER_BACKEND=spark_submit STORE_BACKEND=sql SPARK_MASTER_URL="local[*]" \
	  SPARK_SUBMIT_BIN=.venv/bin/spark-submit $(PY) -m uvicorn app.main:create_app --factory --reload --port 8000

oss-up:           ## start free open-source stack (SeaweedFS S3 + Postgres + Spark standalone + app) on :8000
	SPARK_WORKERS=$(OSS_WORKERS) docker compose up -d --build
	@echo "App http://localhost:8000 · Spark UI http://localhost:8080 · S3 http://localhost:8333"

oss-scale:        ## scale Spark workers, e.g. make oss-scale OSS_WORKERS=4
	docker compose up -d --no-recreate --scale spark-worker=$(OSS_WORKERS) spark-worker

oss-ps:
	docker compose ps

oss-logs:
	docker compose logs -f app

oss-down:         ## stop the stack (add ARGS=-v to also delete data volumes)
	docker compose down $(ARGS)

benchmark-oss:    ## benchmark on 1/2/4/8 Spark standalone workers (Docker) + analysis + publish to UI
	$(PY) scripts/make_sample_data.py --out data/bench --taxi-rows 500000 --churn-rows 10
	mv data/bench/sample_taxi.csv data/bench/taxi_500k.csv
	$(PY) benchmark/run_benchmark.py --mode standalone --upload-input data/bench/taxi_500k.csv --run-id oss-$${RUN_ID:-latest}
	$(PY) benchmark/analyze.py --input s3a://sparkpulse/benchmarks/oss-$${RUN_ID:-latest} \
	  --upload s3://sparkpulse/benchmarks/summary.json

docker-build:
	docker build -t sparkpulse:latest .

docker-run:
	docker run --rm -p 8080:8080 -e BACKEND=local sparkpulse:latest

gcp-setup:        ## enable APIs, bucket, Firestore, IAM
	scripts/setup_gcp.sh

cluster:          ## create main Dataproc cluster
	scripts/create_cluster.sh

upload-code:      ## zip spark_jobs and upload to gs://$$BUCKET/code
	scripts/upload_code.sh

upload-data:      ## upload samples + NYC taxi months (MONTHS="2024-01 2024-02")
	scripts/upload_sample_data.sh $(MONTHS)

bench-data:       ## build gs://$$BUCKET/bench/taxi from uploaded months
	scripts/prepare_bench_data.sh $(REPLICATE)

smoke:            ## run one pipeline job on Dataproc
	scripts/smoke_test.sh

deploy:           ## deploy web app to Cloud Run
	scripts/deploy_app.sh

benchmark:        ## Dataproc benchmark on 1/2/4/8 nodes (MODE=clusters|executors)
	set -a; source .env; set +a; $(PY) benchmark/run_benchmark.py --mode $${MODE:-clusters} \
	  --input gs://$$BUCKET/bench/taxi --format parquet --run-id $${RUN_ID:-$$(date +%Y%m%d-%H%M%S)}

benchmark-local:  ## local[n] benchmark on a generated 1M-row dataset (pipeline check)
	$(PY) scripts/make_sample_data.py --out data/bench --taxi-rows 1000000 --churn-rows 10
	$(PY) benchmark/run_benchmark.py --mode local --input data/bench/sample_taxi.csv --run-id local

analyze:          ## RUN=gs://bucket/benchmarks/<id> or local folder
	$(PY) benchmark/analyze.py --input $(RUN) $(if $(UPLOAD),--upload $(UPLOAD),)

teardown:
	scripts/teardown.sh
