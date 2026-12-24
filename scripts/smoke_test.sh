#!/usr/bin/env bash
# Submit one full pipeline job directly to Dataproc (bypassing the web app).
source "$(dirname "$0")/env.sh"
INPUT="${1:-gs://$BUCKET/samples/sample_taxi.csv}"
OUT="gs://$BUCKET/outputs/smoke-$(date +%Y%m%d-%H%M%S)"
gcloud dataproc jobs submit pyspark "gs://$BUCKET/code/main.py" --cluster="$CLUSTER_NAME" --region="$REGION" \
  --py-files="gs://$BUCKET/code/spark_jobs.zip" -- --input "$INPUT" --output "$OUT" --job-id smoke
gcloud storage ls -r "$OUT" | head -40
