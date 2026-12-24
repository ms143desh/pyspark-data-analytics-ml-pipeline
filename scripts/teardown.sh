#!/usr/bin/env bash
# Delete billable resources (cluster, Cloud Run service). Bucket is kept unless --bucket is passed.
source "$(dirname "$0")/env.sh"
read -r -p "Delete cluster $CLUSTER_NAME and service $SERVICE_NAME in $PROJECT_ID? [y/N] " ok
[[ "$ok" == "y" ]] || exit 1
gcloud dataproc clusters delete "$CLUSTER_NAME" --region="$REGION" --quiet || true
gcloud run services delete "$SERVICE_NAME" --region="$REGION" --quiet || true
for c in $(gcloud dataproc clusters list --region="$REGION" --filter="labels.purpose=benchmark" --format="value(clusterName)"); do
  gcloud dataproc clusters delete "$c" --region="$REGION" --quiet || true
done
if [[ "${1:-}" == "--bucket" ]]; then
  read -r -p "Also delete gs://$BUCKET and ALL its data? [y/N] " ok2
  [[ "$ok2" == "y" ]] && gcloud storage rm -r "gs://$BUCKET"
fi
