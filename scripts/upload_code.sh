#!/usr/bin/env bash
# Package spark_jobs/ and upload the job code to gs://$BUCKET/code/.
source "$(dirname "$0")/env.sh"
cd "$ROOT_DIR"
mkdir -p dist
rm -f dist/spark_jobs.zip
zip -qr dist/spark_jobs.zip spark_jobs -x "*/__pycache__/*" "*.pyc"
gcloud storage cp dist/spark_jobs.zip spark_jobs/main.py spark_jobs/prepare_data.py "gs://$BUCKET/code/"
echo "Uploaded job code to gs://$BUCKET/code/"
