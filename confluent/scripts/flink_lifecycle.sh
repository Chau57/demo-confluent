#!/usr/bin/env bash
set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"
ACTION="${1:-status}"
FLINK_REST_URL="${FLINK_REST_URL:-http://localhost:8082}"

status_jobs() {
  command -v curl >/dev/null 2>&1 || { echo "Flink REST API: UNKNOWN (curl missing)"; exit 1; }
  if ! curl -fsS "${FLINK_REST_URL}/jobs/overview" >/dev/null 2>&1; then
    echo "Flink REST API: STOPPED"
    exit 1
  fi
  if command -v jq >/dev/null 2>&1; then
    local count
    count="$(curl -fsS "${FLINK_REST_URL}/jobs/overview" | jq '.jobs | length')"
    echo "Flink REST API: RUNNING (${count} jobs)"
    curl -fsS "${FLINK_REST_URL}/jobs/overview" | jq -r '.jobs[]? | "\(.jid)\t\(.name)\t\(.state)"'
  else
    curl -fsS "${FLINK_REST_URL}/jobs/overview"
  fi
}

deploy_jobs() {
  bash "${SCRIPT_DIR}/deploy_flink_jobs.sh"
}

cancel_jobs() {
  command -v curl >/dev/null 2>&1 || { echo "curl missing"; exit 1; }
  command -v jq >/dev/null 2>&1 || { echo "jq missing"; exit 1; }
  local running_jobs
  running_jobs="$(curl -fsS "${FLINK_REST_URL}/jobs/overview" | jq -r '.jobs[]? | select(.state == "RUNNING") | .jid')"
  for jid in ${running_jobs}; do
    echo "Cancelling job ${jid}..."
    curl -fsS -X PATCH "${FLINK_REST_URL}/jobs/${jid}" >/dev/null 2>&1 || true
  done
  echo "All running Flink jobs cancelled."
}

restart_jobs() {
  cancel_jobs
  sleep 2
  deploy_jobs
}

case "${ACTION}" in
  status) status_jobs ;;
  deploy) deploy_jobs ;;
  cancel) cancel_jobs ;;
  restart) restart_jobs ;;
  cleanup) cancel_jobs ;;
  *)
    echo "Usage: $0 [status|deploy|cancel|restart|cleanup]" >&2
    exit 2
    ;;
esac
