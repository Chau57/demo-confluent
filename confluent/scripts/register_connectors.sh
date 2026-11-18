#!/usr/bin/env bash
set -Eeuo pipefail

CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"
CONNECTORS_DIR="${ROOT_DIR}/confluent/connectors"

if [[ -f "${ROOT_DIR}/.env" ]]; then
  while IFS= read -r line || [[ -n "${line}" ]]; do
    line="${line%$'\r'}"
    [[ -z "${line}" || "${line}" == \#* || "${line}" != *=* ]] && continue
    key="${line%%=*}"
    value="${line#*=}"
    case "${key}" in
      DEBEZIUM_PASS|CDC_CONFLUENT_WRITER_PASS) export "${key}=${value}" ;;
    esac
  done < "${ROOT_DIR}/.env"
fi

: "${DEBEZIUM_PASS:?Set DEBEZIUM_PASS in .env}"
: "${CDC_CONFLUENT_WRITER_PASS:?Set CDC_CONFLUENT_WRITER_PASS in .env}"
command -v curl >/dev/null 2>&1 || { echo "Missing required command: curl" >&2; exit 1; }

PYTHON_BIN="python3"
if ! command -v python3 >/dev/null 2>&1; then
  if command -v python >/dev/null 2>&1; then
    PYTHON_BIN="python"
  fi
fi

if ! command -v jq >/dev/null 2>&1 && ! command -v "${PYTHON_BIN}" >/dev/null 2>&1; then
  echo "Missing required command: jq or python" >&2
  exit 1
fi

until curl -fsS "${CONNECT_URL}/connectors" >/dev/null; do
  echo "Waiting for Kafka Connect at ${CONNECT_URL}..."
  sleep 3
done

register_connector() {
  local file="$1" name payload
  if command -v jq >/dev/null 2>&1; then
    name="$(jq -r '.name' "${file}")"
    payload="$(jq --arg debezium "${DEBEZIUM_PASS}" --arg sink "${CDC_CONFLUENT_WRITER_PASS}" '
      .config
      | with_entries(
          if .value == "${env:DEBEZIUM_PASS}" then .value = $debezium
          elif .value == "${env:CDC_CONFLUENT_WRITER_PASS}" then .value = $sink
          else . end
        )
    ' "${file}")"
  else
    name="$("${PYTHON_BIN}" -c "import json, sys; print(json.load(open(sys.argv[1]))['name'])" "${file}")"
    payload="$("${PYTHON_BIN}" -c "
import json, os, sys
data = json.load(open(sys.argv[1]))
cfg = data.get('config', {})
dbz = os.environ.get('DEBEZIUM_PASS', '')
sink = os.environ.get('CDC_CONFLUENT_WRITER_PASS', '')
for k, v in list(cfg.items()):
    if v == '\${env:DEBEZIUM_PASS}':
        cfg[k] = dbz
    elif v == '\${env:CDC_CONFLUENT_WRITER_PASS}':
        cfg[k] = sink
print(json.dumps(cfg))
" "${file}")"
  fi
  curl -fsS -X PUT -H "Content-Type: application/json" --data "${payload}"     "${CONNECT_URL}/connectors/${name}/config" >/dev/null
  echo "Configured ${name}"
}

files=(
  debezium-reference.json
  debezium-transactions.json
  jdbc-sink-categories.json
  jdbc-sink-stores.json
  jdbc-sink-customers.json
  jdbc-sink-products.json
  jdbc-sink-sales-orders.json
  jdbc-sink-sales-order-items.json
  jdbc-sink-sales-returns.json
  jdbc-sink-sales-return-items.json
  jdbc-sink-balances.json
  jdbc-sink-restocks.json
  jdbc-sink-stock-transfers.json
  serving-sink-inventory-availability.json
  serving-sink-customer-loyalty.json
  serving-sink-low-stock-alerts.json
)
for file in "${files[@]}"; do
  register_connector "${CONNECTORS_DIR}/${file}"
done

obsolete=(
  retailsync-debezium-source retail-debezium-source retail-jdbc-sink-products retail-jdbc-sink-stores
  retail-jdbc-sink-balances retail-jdbc-sink-movements retailsync-jdbc-sink-inventory-movements
  retail-route-sink-customers retail-route-sink-sales
  retail-route-sink-shipments retail-route-sink-sensors retail-transform-sink-inventory
  retail-transform-sink-customers retail-transform-sink-sales
  retail-transform-sink-shipments retail-transform-sink-sensors
)
for name in "${obsolete[@]}"; do
  curl -fsS -X DELETE "${CONNECT_URL}/connectors/${name}" >/dev/null 2>&1 || true
done

echo "RetailSync CDC connectors deployed."
