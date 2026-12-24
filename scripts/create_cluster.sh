#!/usr/bin/env bash
# Create the main Dataproc cluster used by the web app (1 master + 2 workers).
source "$(dirname "$0")/env.sh"
if gcloud dataproc clusters describe "$CLUSTER_NAME" --region="$REGION" >/dev/null 2>&1; then
  echo "Cluster $CLUSTER_NAME already exists"; exit 0
fi
gcloud dataproc clusters create "$CLUSTER_NAME" --region="$REGION" \
  --image-version=2.2-debian12 \
  --master-machine-type="${MASTER_MACHINE:-e2-standard-4}" --master-boot-disk-size=50GB \
  --worker-machine-type="${WORKER_MACHINE:-e2-standard-4}" --worker-boot-disk-size=50GB \
  --num-workers="${NUM_WORKERS:-2}" \
  --enable-component-gateway --bucket="$BUCKET" \
  --labels=app=sparkpulse,purpose=main
