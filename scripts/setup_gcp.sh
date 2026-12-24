#!/usr/bin/env bash
# One-time GCP setup: APIs, bucket (+CORS), Firestore, service account and IAM. Safe to re-run.
source "$(dirname "$0")/env.sh"
echo "Project=$PROJECT_ID Region=$REGION Bucket=gs://$BUCKET"

gcloud services enable dataproc.googleapis.com compute.googleapis.com storage.googleapis.com \
  run.googleapis.com cloudbuild.googleapis.com artifactregistry.googleapis.com \
  firestore.googleapis.com iamcredentials.googleapis.com

gcloud storage buckets describe "gs://$BUCKET" >/dev/null 2>&1 || \
  gcloud storage buckets create "gs://$BUCKET" --location="$REGION" --uniform-bucket-level-access

ORIGIN="${APP_URL:-*}"
cat > /tmp/sparkpulse-cors.json <<JSON
[{"origin": ["$ORIGIN"], "method": ["GET", "PUT", "HEAD"],
  "responseHeader": ["Content-Type", "Content-Disposition"], "maxAgeSeconds": 3600}]
JSON
gcloud storage buckets update "gs://$BUCKET" --cors-file=/tmp/sparkpulse-cors.json

gcloud firestore databases describe --database="(default)" >/dev/null 2>&1 || \
  gcloud firestore databases create --location="$REGION" --type=firestore-native

gcloud iam service-accounts describe "$APP_SA" >/dev/null 2>&1 || \
  gcloud iam service-accounts create "${APP_SA%%@*}" --display-name="SparkPulse web app"

for role in roles/dataproc.editor roles/datastore.user roles/storage.objectAdmin roles/logging.logWriter; do
  gcloud projects add-iam-policy-binding "$PROJECT_ID" --member="serviceAccount:$APP_SA" --role="$role" \
    --condition=None >/dev/null
done
# Needed to sign GCS URLs from Cloud Run (IAM signBlob on itself)
gcloud iam service-accounts add-iam-policy-binding "$APP_SA" --member="serviceAccount:$APP_SA" \
  --role=roles/iam.serviceAccountTokenCreator >/dev/null
# Dataproc jobs run as the cluster VM service account; the app must be allowed to act as it
PROJECT_NUMBER="$(gcloud projects describe "$PROJECT_ID" --format='value(projectNumber)')"
COMPUTE_SA="${PROJECT_NUMBER}-compute@developer.gserviceaccount.com"
gcloud iam service-accounts add-iam-policy-binding "$COMPUTE_SA" --member="serviceAccount:$APP_SA" \
  --role=roles/iam.serviceAccountUser >/dev/null
# Cluster VMs need storage + dataproc worker roles
for role in roles/dataproc.worker roles/storage.objectAdmin; do
  gcloud projects add-iam-policy-binding "$PROJECT_ID" --member="serviceAccount:$COMPUTE_SA" --role="$role" \
    --condition=None >/dev/null
done

echo
echo "CPU quota in $REGION (8-worker benchmark with e2-standard-2 needs ~20 vCPUs):"
gcloud compute regions describe "$REGION" --format="table(quotas.filter(metric:CPUS).limit, quotas.filter(metric:CPUS).usage)" \
  2>/dev/null || true
echo "Setup complete."
