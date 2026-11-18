#!/usr/bin/env bash
# RetailSync demo lifecycle (SPEC-005). Thin orchestration over the existing scripts.
# Cleanup only ever touches the Compose project 'retailsync' via destroy.sh; it is a dry run
# unless --execute is passed, and it reports what remains afterwards.
set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
INFRA="${ROOT_DIR}/infrastructure/scripts"
if [[ -z "${PYTHON:-}" ]]; then
  if [[ -x "${ROOT_DIR}/.venv/bin/python" ]]; then
    PYTHON="${ROOT_DIR}/.venv/bin/python"
  elif command -v python3 >/dev/null 2>&1; then
    PYTHON="python3"
  elif command -v python >/dev/null 2>&1; then
    PYTHON="python"
  elif [[ -x "${ROOT_DIR}/.venv/Scripts/python.exe" ]]; then
    PYTHON="${ROOT_DIR}/.venv/Scripts/python.exe"
  fi
fi

usage() {
  cat >&2 <<'EOF'
Usage: scripts/demo.sh <command> [options]
  provision                 start local infrastructure (idempotent)
  deploy                    migrate serving schema, register connectors, deploy Flink jobs (idempotent)
  seed                      apply Alembic migrations and load deterministic data (idempotent)
  run [e2e options]         run the four end-to-end scenarios (see scripts/e2e_validation.py --help)
  inspect                   component status plus CDC convergence snapshot
  cleanup [destroy options] dry run by default; --execute removes only Compose project 'retailsync'
EOF
  exit 2
}

load_env() {
  [[ -f "${ROOT_DIR}/.env" ]] || return 0
  local line key value
  while IFS= read -r line || [[ -n "${line}" ]]; do
    line="${line%$'\r'}"
    [[ -z "${line}" || "${line}" == \#* || "${line}" != *=* ]] && continue
    key="${line%%=*}"; value="${line#*=}"
    case "${key}" in
      SOURCE_DB_URL|SERVING_DB_URL) [[ -n "${!key:-}" ]] || export "${key}=${value}" ;;
    esac
  done < "${ROOT_DIR}/.env"
}

cmd_provision() { bash "${INFRA}/provision.sh" "$@"; }

cmd_deploy() {
  bash "${INFRA}/deploy.sh" connectors
  bash "${INFRA}/deploy.sh" flink
}

cmd_seed() {
  load_env
  : "${SOURCE_DB_URL:=postgresql+asyncpg://retail_user:retail_pass@localhost:5432/retail_source}"
  export SOURCE_DB_URL
  # The target database is created from the checked-in SQL; only the source needs Alembic.
  (cd "${ROOT_DIR}" && "${PYTHON}" -m alembic upgrade head)
  # seed.py uses psycopg2, which rejects the +asyncpg driver suffix; it strips it itself.
  "${PYTHON}" "${ROOT_DIR}/db/seeds/seed.py"
}

cmd_run() { "${PYTHON}" "${SCRIPT_DIR}/e2e_validation.py" "$@"; }

cmd_inspect() {
  local result=0
  bash "${INFRA}/status.sh" || result=$?
  echo "== CDC convergence (single pass, 5s bound) =="
  bash "${ROOT_DIR}/confluent/scripts/verify_cdc_convergence.sh" 5 || result=$?
  return "${result}"
}

cmd_cleanup() {
  local result=0
  bash "${INFRA}/destroy.sh" "$@" || result=$?
  echo "== Remaining RetailSync resources =="
  docker compose -f "${ROOT_DIR}/infrastructure/docker-compose.yml" ps -a || true
  docker volume ls --filter label=com.docker.compose.project=retailsync --format '{{.Name}}' || true
  return "${result}"
}

[[ $# -ge 1 ]] || usage
command="$1"; shift
case "${command}" in
  provision) cmd_provision "$@" ;;
  deploy) cmd_deploy "$@" ;;
  seed) cmd_seed "$@" ;;
  run) cmd_run "$@" ;;
  inspect) cmd_inspect "$@" ;;
  cleanup) cmd_cleanup "$@" ;;
  *) usage ;;
esac
