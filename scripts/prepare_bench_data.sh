#!/usr/bin/env bash
# Build the benchmark dataset gs://$BUCKET/bench/taxi from uploaded months on the main cluster.
# Usage: scripts/prepare_bench_data.sh [replicate]   (replicate=2 doubles the rows)
source "$(dirname "$0")/env.sh"
INPUTS="$(gcloud storage ls "gs://$BUCKET/raw/nyc-taxi/*.parquet" | paste -sd, -)"
gcloud dataproc jobs submit pyspark "gs://$BUCKET/code/prepare_data.py" --cluster="$CLUSTER_NAME" \
  --region="$REGION" -- --inputs "$INPUTS" --output "gs://$BUCKET/bench/taxi" --replicate "${1:-1}" --partitions 64
