#!/usr/bin/env bash
set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"
COMPONENT="${1:-all}"
COMPOSE_FILE="${ROOT_DIR}/infrastructure/docker-compose.yml"

compose() {
  docker compose -f "${COMPOSE_FILE}" "$@"
}

if [[ -f "${ROOT_DIR}/.env" ]]; then
  while IFS= read -r line || [[ -n "${line}" ]]; do
    line="${line%$'\r'}"
    [[ -z "${line}" || "${line}" == \#* || "${line}" != *=* ]] && continue
    key="${line%%=*}"
    value="${line#*=}"
    case "${key}" in
      DEBEZIUM_PASS|CDC_CONFLUENT_WRITER_PASS|RETAILSYNC_ALLOW_LEGACY_DEPLOY)
        export "${key}=${value}"
        ;;
    esac
  done < "${ROOT_DIR}/.env"
fi

require_command() {
  command -v "$1" >/dev/null 2>&1 || { echo "Missing required command: $1" >&2; exit 1; }
}

deploy_connectors() {
  require_command docker
  require_command curl
  require_command jq
  : "${DEBEZIUM_PASS:?Set DEBEZIUM_PASS in .env before deploying connectors}"
  : "${CDC_CONFLUENT_WRITER_PASS:?Set CDC_CONFLUENT_WRITER_PASS in .env before deploying connectors}"
  compose exec -T postgres-source psql -U retail_user -d retail_source -v ON_ERROR_STOP=1 -v "debezium_pass=${DEBEZIUM_PASS}" < "${ROOT_DIR}/confluent/01_source_replication_user.sql"
  compose exec -T postgres-confluent-target psql -U retail_user -d retail_confluent_target -v ON_ERROR_STOP=1 -v "cdc_pass=${CDC_CONFLUENT_WRITER_PASS}" < "${ROOT_DIR}/confluent/02_target_write_user.sql"
  bash "${ROOT_DIR}/confluent/scripts/register_connectors.sh"
}

deploy_flink() {
  require_command docker
  require_command curl
  require_command jq
  bash "${SCRIPT_DIR}/acquire-flink-jars.sh"
  local flink_lib="${ROOT_DIR}/confluent/flink/lib"
  local required_jars=(flink-sql-connector-kafka-3.1.0-1.18.jar flink-sql-avro-confluent-registry-1.18.1.jar)
  local jar
  for jar in "${required_jars[@]}"; do
    [[ -f "${flink_lib}/${jar}" ]] || { echo "Missing Flink connector JAR: ${flink_lib}/${jar}" >&2; exit 1; }
  done
  bash "${ROOT_DIR}/confluent/scripts/deploy_flink_jobs.sh"
}

case "${COMPONENT}" in
  connectors) deploy_connectors ;;
  flink) deploy_flink ;;
  all)
    deploy_connectors
    deploy_flink
    ;;
  *)
    echo "Usage: $0 [connectors|flink|all]" >&2
    exit 2
    ;;
esac

echo "Deployment request completed for: ${COMPONENT}"
