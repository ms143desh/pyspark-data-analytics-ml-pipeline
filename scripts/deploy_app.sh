#!/usr/bin/env bash
# Build and deploy the web app to Cloud Run.
source "$(dirname "$0")/env.sh"
cd "$ROOT_DIR"
ENV_VARS="BACKEND=gcp,PROJECT_ID=$PROJECT_ID,REGION=$REGION,BUCKET=$BUCKET,CLUSTER_NAME=$CLUSTER_NAME"
[[ -n "${APP_ACCESS_TOKEN:-}" ]] && ENV_VARS="$ENV_VARS,APP_ACCESS_TOKEN=$APP_ACCESS_TOKEN"
gcloud run deploy "$SERVICE_NAME" --source=. --region="$REGION" --allow-unauthenticated \
  --service-account="$APP_SA" --memory=1Gi --cpu=1 --min-instances=0 --max-instances=3 \
  --set-env-vars="$ENV_VARS"
URL="$(gcloud run services describe "$SERVICE_NAME" --region="$REGION" --format='value(status.url)')"
echo "Deployed: $URL"
echo "Tip: restrict bucket CORS to the app: APP_URL=$URL scripts/setup_gcp.sh"
