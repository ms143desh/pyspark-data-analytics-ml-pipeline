#!/usr/bin/env bash
# Upload bundled samples + NYC TLC yellow taxi months to the bucket.
# Usage: scripts/upload_sample_data.sh [months...]   e.g. 2024-01 2024-02 2024-03
source "$(dirname "$0")/env.sh"
cd "$ROOT_DIR"
gcloud storage cp data/sample/*.csv data/sample/*.json data/sample/*.parquet "gs://$BUCKET/samples/"

MONTHS=("$@")
[[ ${#MONTHS[@]} -eq 0 ]] && MONTHS=(2024-01)
TMP="$(mktemp -d)"
for m in "${MONTHS[@]}"; do
  f="yellow_tripdata_${m}.parquet"
  echo "Downloading $f"
  curl -fsSL -o "$TMP/$f" "https://d37ci6vzurychx.cloudfront.net/trip-data/$f"
  gcloud storage cp "$TMP/$f" "gs://$BUCKET/raw/nyc-taxi/$f"
done
# first month also as a one-click sample in the UI
gcloud storage cp "$TMP/yellow_tripdata_${MONTHS[0]}.parquet" "gs://$BUCKET/samples/"
rm -rf "$TMP"
echo "Done. Files under gs://$BUCKET/raw/nyc-taxi/ and gs://$BUCKET/samples/"
