#!/usr/bin/env bash
# Stop SparkPulse (open-source Docker stack: app, Spark master/workers, SeaweedFS, PostgreSQL).
#
# Usage: ./stop.sh [--purge] [--yes]
#   --purge  also delete the data volumes (uploaded datasets, job outputs, benchmark results, job history, driver logs)
#   --yes    do not ask for confirmation when purging
set -euo pipefail
cd "$(dirname "$0")"

PURGE=0 YES=0
for arg in "$@"; do
  case "$arg" in
    --purge) PURGE=1 ;;
    --yes|-y) YES=1 ;;
    -h|--help) sed -n '2,6p' "$0"; exit 0 ;;
    *) echo "Unknown option: $arg (see ./stop.sh --help)" >&2; exit 1 ;;
  esac
done

PROJECT=sparkpulse
LOCK_DIR="${TMPDIR:-/tmp}/${PROJECT}-docker.lock"
if ! mkdir "$LOCK_DIR" 2>/dev/null; then
  if kill -0 "$(cat "$LOCK_DIR/pid" 2>/dev/null)" 2>/dev/null; then
    echo "ERROR: another start.sh/stop.sh is already running (pid $(cat "$LOCK_DIR/pid")). Wait for it to finish." >&2
    exit 1
  fi
  rm -rf "$LOCK_DIR" && mkdir "$LOCK_DIR"
fi
echo $$ > "$LOCK_DIR/pid"
trap 'rm -rf "$LOCK_DIR"' EXIT

command -v docker >/dev/null 2>&1 || { echo "Docker is not installed." >&2; exit 1; }
docker info >/dev/null 2>&1 || { echo "Docker daemon is not running; nothing to stop." >&2; exit 0; }

RUNNING=$(docker compose ps -q 2>/dev/null | wc -l | tr -d ' ')
if [[ $PURGE -eq 1 ]]; then
  if [[ $YES -ne 1 ]]; then
    read -r -p "This permanently deletes all uploaded datasets, job outputs, benchmark results and job history. Continue? [y/N] " answer
    [[ "$answer" =~ ^[Yy]$ ]] || { echo "Aborted."; exit 1; }
  fi
  echo "==> Stopping ${RUNNING} container(s) and removing the data volumes..."
  docker compose down --volumes --remove-orphans
else
  echo "==> Stopping ${RUNNING} container(s) (data volumes are kept)..."
  docker compose down --remove-orphans
fi
echo "==> Stopped."
