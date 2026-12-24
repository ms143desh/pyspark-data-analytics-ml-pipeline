#!/usr/bin/env bash
# Shared environment for SparkPulse scripts. Values come from .env (see .env.example) or the shell.
set -euo pipefail
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
if [[ -f "$ROOT_DIR/.env" ]]; then
  set -a; source "$ROOT_DIR/.env"; set +a
fi
: "${PROJECT_ID:?Set PROJECT_ID in .env}"
REGION="${REGION:-europe-west1}"
BUCKET="${BUCKET:-${PROJECT_ID}-sparkpulse}"
CLUSTER_NAME="${CLUSTER_NAME:-sparkpulse-main}"
SERVICE_NAME="${SERVICE_NAME:-sparkpulse}"
APP_SA_NAME="${APP_SA_NAME:-sparkpulse-app}"
APP_SA="${APP_SA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"
export PROJECT_ID REGION BUCKET CLUSTER_NAME SERVICE_NAME APP_SA ROOT_DIR
gcloud config set project "$PROJECT_ID" >/dev/null 2>&1
