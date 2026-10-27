#!/usr/bin/env bash
set -euo pipefail

CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CONNECTORS_DIR="${SCRIPT_DIR}/../connectors"

# Load .env if available
ENV_FILE="${SCRIPT_DIR}/../../.env"
if [ -f "$ENV_FILE" ]; then
  # export non-comment lines
  export $(grep -v '^#' "$ENV_FILE" | xargs -0 2>/dev/null || grep -v '^#' "$ENV_FILE" | xargs)
fi

DEBEZIUM_PASS="${DEBEZIUM_PASS:-retail_pass}"
CDC_CONFLUENT_WRITER_PASS="${CDC_CONFLUENT_WRITER_PASS:-retail_pass}"

echo "Checking Kafka Connect at ${CONNECT_URL}..."
until curl -s "${CONNECT_URL}/connectors" > /dev/null; do
  echo "Waiting for Kafka Connect to be ready..."
  sleep 3
done
echo "Kafka Connect is ready."

register_connector() {
  local config_file="$1"
  local connector_name
  connector_name=$(grep -o '"name": *"[^"]*"' "$config_file" | head -1 | cut -d'"' -f4)

  echo "Registering connector: ${connector_name}..."

  # Substitute environment variables in JSON config
  local payload
  payload=$(cat "$config_file" | sed \
    -e "s/\${DEBEZIUM_PASS}/${DEBEZIUM_PASS}/g" \
    -e "s/\${env:DEBEZIUM_PASS}/${DEBEZIUM_PASS}/g" \
    -e "s/\${CDC_CONFLUENT_WRITER_PASS}/${CDC_CONFLUENT_WRITER_PASS}/g" \
    -e "s/\${env:CDC_CONFLUENT_WRITER_PASS}/${CDC_CONFLUENT_WRITER_PASS}/g")

  # Create or update connector
  curl -s -X PUT \
    -H "Content-Type: application/json" \
    -d "$(echo "$payload" | jq '.config')" \
    "${CONNECT_URL}/connectors/${connector_name}/config" > /dev/null

  echo "Connector ${connector_name} configured."
}

# 1. Register Debezium Source Connector
register_connector "${CONNECTORS_DIR}/debezium-source.json"

# 2. Register JDBC Sink Connectors
register_connector "${CONNECTORS_DIR}/jdbc-sink-products.json"
register_connector "${CONNECTORS_DIR}/jdbc-sink-stores.json"
register_connector "${CONNECTORS_DIR}/jdbc-sink-balances.json"
register_connector "${CONNECTORS_DIR}/jdbc-sink-movements.json"
register_connector "${CONNECTORS_DIR}/jdbc-sink-route-customers.json"
register_connector "${CONNECTORS_DIR}/jdbc-sink-route-sales.json"
register_connector "${CONNECTORS_DIR}/jdbc-sink-transform-inventory.json"
register_connector "${CONNECTORS_DIR}/jdbc-sink-route-shipments.json"
register_connector "${CONNECTORS_DIR}/jdbc-sink-route-sensors.json"

for legacy in retail-transform-sink-customers retail-transform-sink-sales retail-transform-sink-shipments retail-transform-sink-sensors; do
  curl -s -o /dev/null -X DELETE "${CONNECT_URL}/connectors/${legacy}" || true
done

echo ""
echo "=== Checking Connector Statuses ==="
for c in retail-debezium-source retail-jdbc-sink-products retail-jdbc-sink-stores retail-jdbc-sink-balances retail-jdbc-sink-movements \
  retail-route-sink-customers retail-route-sink-sales retail-transform-sink-inventory \
  retail-route-sink-shipments retail-route-sink-sensors; do
  echo -n "Connector $c: "
  curl -s "${CONNECT_URL}/connectors/${c}/status" | jq -r '.connector.state // "NOT FOUND"'
done

echo ""
echo "All connectors processed."
