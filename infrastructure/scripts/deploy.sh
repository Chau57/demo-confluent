#!/usr/bin/env bash
set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"
COMPONENT="${1:-all}"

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

require_target_or_legacy_opt_in() {
  if [[ "${RETAILSYNC_ALLOW_LEGACY_DEPLOY:-false}" != "true" ]]; then
    echo "RetailSync target deployment artifacts are not implemented yet." >&2
    echo "SPEC-003 must replace the legacy connector configs and SPEC-004 must replace the legacy Flink jobs." >&2
    echo "To maintain the old inventory lab explicitly, set RETAILSYNC_ALLOW_LEGACY_DEPLOY=true." >&2
    exit 3
  fi
}

deploy_connectors() {
  require_target_or_legacy_opt_in
  require_command curl
  require_command jq
  : "${DEBEZIUM_PASS:?Set DEBEZIUM_PASS in .env before deploying connectors}"
  : "${CDC_CONFLUENT_WRITER_PASS:?Set CDC_CONFLUENT_WRITER_PASS in .env before deploying connectors}"
  bash "${ROOT_DIR}/confluent/scripts/register_connectors.sh"
}

deploy_flink() {
  require_target_or_legacy_opt_in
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
