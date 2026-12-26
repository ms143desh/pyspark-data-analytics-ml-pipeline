#!/usr/bin/env bash
# Build and start SparkPulse with the free open-source stack in Docker:
#   web app (FastAPI + spark-submit driver) · Spark standalone master + workers · SeaweedFS (S3) · PostgreSQL
#
# Usage: ./start.sh [--no-build] [--workers N] [--demo] [--logs]
#   --no-build   start without rebuilding the image
#   --workers N  number of Spark worker containers (default: SPARK_WORKERS from env/.env, else the
#                currently running count, else 2)
#   --demo       register the bundled sample taxi dataset and run a full pipeline job after startup
#   --logs       follow the app logs after startup (Ctrl+C stops following, not the app)
#
# Ports (override via environment or .env): APP_PORT=8000 SPARK_UI_PORT=8080 S3_PORT=8333 SPARK_APP_UI_PORT=4040
#   S3_BROWSER_PORT=8888 (storage file browser, bound to localhost only) SPARK_HISTORY_PORT=18080
#   e.g.  APP_PORT=8010 ./start.sh
set -euo pipefail
cd "$(dirname "$0")"

BUILD=1 DEMO=0 LOGS=0 WORKERS_ARG=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --no-build) BUILD=0 ;;
    --demo) DEMO=1 ;;
    --logs) LOGS=1 ;;
    --workers) [[ $# -ge 2 ]] || { echo "--workers needs a number" >&2; exit 1; }; WORKERS_ARG="$2"; shift ;;
    --workers=*) WORKERS_ARG="${1#*=}" ;;
    -h|--help) sed -n '2,14p' "$0"; exit 0 ;;
    *) echo "Unknown option: $1 (see ./start.sh --help)" >&2; exit 1 ;;
  esac
  shift
done

PROJECT=sparkpulse
info() { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
warn() { printf '\033[1;33mWARN:\033[0m %s\n' "$*" >&2; }
fail() { printf '\033[1;31mERROR:\033[0m %s\n' "$*" >&2; exit 1; }

# Prevent concurrent start/stop runs (they would recreate/remove each other's containers)
LOCK_DIR="${TMPDIR:-/tmp}/${PROJECT}-docker.lock"
if ! mkdir "$LOCK_DIR" 2>/dev/null; then
  if kill -0 "$(cat "$LOCK_DIR/pid" 2>/dev/null)" 2>/dev/null; then
    fail "another start.sh/stop.sh is already running (pid $(cat "$LOCK_DIR/pid")). Wait for it to finish."
  fi
  rm -rf "$LOCK_DIR" && mkdir "$LOCK_DIR"
fi
echo $$ > "$LOCK_DIR/pid"
trap 'rm -rf "$LOCK_DIR"' EXIT

command -v docker >/dev/null 2>&1 || fail "Docker is not installed. Install Docker Desktop: https://docs.docker.com/get-docker/"
docker info >/dev/null 2>&1 || fail "Docker daemon is not running. Start Docker Desktop and retry."
docker compose version >/dev/null 2>&1 || fail "Docker Compose v2 is required ('docker compose')."
command -v curl >/dev/null 2>&1 || fail "curl is required."

# Value from the shell environment first, then .env (last assignment wins), then the default.
env_value() {
  local name=$1 default=${2:-} line
  if [[ -n "${!name:-}" ]]; then echo "${!name}"; return; fi
  if [[ -f .env ]]; then
    line=$(grep -E "^[[:space:]]*${name}=" .env | tail -n 1 || true)
    line=${line#*=}; line=${line%%#*}; line=${line//\"/}; line=${line//\'/}
    line="${line#"${line%%[![:space:]]*}"}"; line="${line%"${line##*[![:space:]]}"}"
    if [[ -n "$line" ]]; then echo "$line"; return; fi
  fi
  echo "$default"
}

APP_PORT=$(env_value APP_PORT 8000)
SPARK_UI_PORT=$(env_value SPARK_UI_PORT 8080)
S3_PORT=$(env_value S3_PORT 8333)
SPARK_APP_UI_PORT=$(env_value SPARK_APP_UI_PORT 4040)
S3_BROWSER_PORT=$(env_value S3_BROWSER_PORT 8888)
SPARK_HISTORY_PORT=$(env_value SPARK_HISTORY_PORT 18080)
# keep the current worker count on re-runs unless --workers / SPARK_WORKERS says otherwise
RUNNING_WORKERS=$(docker ps -q --filter "label=com.docker.compose.project=${PROJECT}" \
  --filter "label=com.docker.compose.service=spark-worker" | wc -l | tr -d ' ')
[[ "$RUNNING_WORKERS" -gt 0 ]] || RUNNING_WORKERS=2
SPARK_WORKERS=${WORKERS_ARG:-$(env_value SPARK_WORKERS "$RUNNING_WORKERS")}
[[ "$SPARK_WORKERS" =~ ^[1-9][0-9]*$ ]] || fail "--workers / SPARK_WORKERS must be a positive integer (got '$SPARK_WORKERS')"
APP_ACCESS_TOKEN=$(env_value APP_ACCESS_TOKEN "")
export APP_PORT SPARK_UI_PORT S3_PORT SPARK_APP_UI_PORT S3_BROWSER_PORT SPARK_HISTORY_PORT SPARK_WORKERS
# Presigned URLs must point at the S3 port the browser can reach
export S3_PUBLIC_ENDPOINT_URL="${S3_PUBLIC_ENDPOINT_URL:-http://localhost:${S3_PORT}}"

# ---- port conflict check (e.g. another project already publishing :8000) ----
port_conflict() { # prints a description of whoever holds the port, unless it is this project
  local port=$1 owner
  if [[ -n "$(docker ps -q --filter "publish=${port}" --filter "label=com.docker.compose.project=${PROJECT}")" ]]; then
    return 1  # our own running container: fine, compose keeps it
  fi
  owner=$(docker ps --filter "publish=${port}" --format '{{.Names}} (compose project: {{.Label "com.docker.compose.project"}})' | head -n 1)
  if [[ -n "$owner" ]]; then echo "Docker container ${owner}"; return 0; fi
  # any other listener: try to bind the port ourselves
  if ! python3 -c "import socket,sys; s=socket.socket(); s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1); s.bind(('0.0.0.0', int(sys.argv[1])))" "$port" 2>/dev/null; then
    owner=$(lsof -nP -iTCP:"${port}" -sTCP:LISTEN 2>/dev/null | awk 'NR==2 {print $1" (pid "$2")"}' || true)
    echo "process ${owner:-unknown (check: lsof -nP -iTCP:${port} -sTCP:LISTEN)}"
    return 0
  fi
  return 1
}
PORT_HINT="  Either stop the other application (e.g. its ./stop.sh or 'docker stop <container>'),
  or run SparkPulse on other ports, for example:
      APP_PORT=8010 SPARK_UI_PORT=8090 ./start.sh
  (or set APP_PORT / SPARK_UI_PORT / S3_PORT / SPARK_APP_UI_PORT / S3_BROWSER_PORT / SPARK_HISTORY_PORT in .env)"
CONFLICTS=()
for spec in "APP_PORT:${APP_PORT}" "SPARK_UI_PORT:${SPARK_UI_PORT}" "S3_PORT:${S3_PORT}" "SPARK_APP_UI_PORT:${SPARK_APP_UI_PORT}" \
            "S3_BROWSER_PORT:${S3_BROWSER_PORT}" "SPARK_HISTORY_PORT:${SPARK_HISTORY_PORT}"; do
  var=${spec%%:*}; port=${spec#*:}
  if who=$(port_conflict "$port"); then
    CONFLICTS+=("  port ${port} (${var}) is used by ${who}")
  fi
done
if [[ ${#CONFLICTS[@]} -gt 0 ]]; then
  printf '\033[1;31mERROR:\033[0m required ports are already in use:\n' >&2
  printf '%s\n' "${CONFLICTS[@]}" >&2
  printf '\n%s\n' "$PORT_HINT" >&2
  exit 1
fi

# ---- start ----
DESC="Spark workers=${SPARK_WORKERS}, storage=SeaweedFS (S3), store=PostgreSQL"
UP_ARGS=(up -d --remove-orphans --scale "spark-worker=${SPARK_WORKERS}")
if [[ $BUILD -eq 1 ]]; then
  info "Building image and starting (${DESC})..."
  UP_ARGS+=(--build)
else
  info "Starting (${DESC})..."
fi
if ! docker compose "${UP_ARGS[@]}"; then
  printf '\n\033[1;31mERROR:\033[0m docker compose failed (see above). If it says "port is already allocated":\n%s\n' "$PORT_HINT" >&2
  exit 1
fi

BASE_URL="http://localhost:${APP_PORT}"
AUTH=()
[[ -n "$APP_ACCESS_TOKEN" ]] && AUTH=(-H "X-Access-Token: ${APP_ACCESS_TOKEN}")

info "Waiting for the app to become healthy at ${BASE_URL}/healthz ..."
HEALTHY=0
for _ in $(seq 1 90); do
  if curl -fsS "${BASE_URL}/healthz" >/dev/null 2>&1; then HEALTHY=1; break; fi
  state=$(docker compose ps app --format '{{.State}}' 2>/dev/null | head -n 1)
  [[ "$state" == "exited" || "$state" == "dead" ]] && break
  sleep 2
done
if [[ $HEALTHY -ne 1 ]]; then
  docker compose ps -a || true
  docker compose logs --tail 40 app || true
  fail "The app did not become healthy. See the logs above (./start.sh --logs, or docker compose logs seaweedfs postgres)."
fi

info "Waiting for ${SPARK_WORKERS} Spark worker(s) to register with the master ..."
ALIVE=0
for _ in $(seq 1 45); do
  ALIVE=$(curl -fsS "http://localhost:${SPARK_UI_PORT}/json/" 2>/dev/null \
    | python3 -c 'import json,sys; print(json.load(sys.stdin)["aliveworkers"])' 2>/dev/null || echo 0)
  [[ "$ALIVE" -ge "$SPARK_WORKERS" ]] && break
  sleep 2
done
if [[ "$ALIVE" -lt "$SPARK_WORKERS" ]]; then
  warn "only ${ALIVE}/${SPARK_WORKERS} Spark workers registered so far (jobs still run; check: docker compose logs spark-worker)"
fi

if [[ $DEMO -eq 1 ]]; then
  info "Demo: registering samples/sample_taxi.csv and submitting a full pipeline job..."
  DEMO_JOB=$(
    curl -fsS "${AUTH[@]+"${AUTH[@]}"}" -H "Content-Type: application/json" \
      -d '{"key": "samples/sample_taxi.csv"}' "${BASE_URL}/api/datasets/register" \
    | python3 -c 'import json,sys; d=json.load(sys.stdin); assert d["status"]=="valid", d; print(d["id"])' \
    | xargs -I{} curl -fsS "${AUTH[@]+"${AUTH[@]}"}" -H "Content-Type: application/json" \
        -d '{"dataset_id": "{}", "num_trees": 10}' "${BASE_URL}/api/jobs" \
    | python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])'
  ) || DEMO_JOB=""
  if [[ -n "$DEMO_JOB" ]]; then
    echo "   job ${DEMO_JOB} submitted (about 1-2 min): ${BASE_URL}/jobs/${DEMO_JOB}"
  else
    warn "demo job could not be submitted (check ./start.sh --logs)"
  fi
fi

cat <<MSG

  SparkPulse is running (open-source stack)
  ------------------------------------------------
  Web app        : ${BASE_URL}
  API health     : ${BASE_URL}/healthz
  API docs       : ${BASE_URL}/docs
  Spark master UI: http://localhost:${SPARK_UI_PORT}   (workers alive: ${ALIVE}/${SPARK_WORKERS})
  Spark job UI   : http://localhost:${SPARK_APP_UI_PORT}   (live, only while a job runs)
  Spark history  : http://localhost:${SPARK_HISTORY_PORT}  (finished jobs: jobs, stages, executors)
  Storage files  : http://localhost:${S3_BROWSER_PORT}/buckets/$(env_value BUCKET sparkpulse)/   (file browser, this machine only)
  S3 API         : ${S3_PUBLIC_ENDPOINT_URL}   (signed requests only, a plain browser visit shows AccessDenied)
  Scale workers  : ./start.sh --no-build --workers 4
  Logs           : docker compose logs -f app
  Stop           : ./stop.sh   (./stop.sh --purge also deletes stored datasets, outputs and job history)
MSG
[[ -n "$APP_ACCESS_TOKEN" ]] && echo "  Access token   : open ${BASE_URL}/?token=<APP_ACCESS_TOKEN> once to sign in"
echo

if [[ $LOGS -eq 1 ]]; then
  rm -rf "$LOCK_DIR"; trap - EXIT  # release the lock while following logs
  docker compose logs -f app
fi
