#!/usr/bin/env bash
set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"
FLINK_DIR="${ROOT_DIR}/confluent/flink"
FLINK_REST_URL="${FLINK_REST_URL:-http://localhost:8082}"

echo "=== Deploying RetailSync Flink SQL Jobs (SPEC-004) ==="

topics=(inventory.availability inventory.low_stock_alerts customer.loyalty_scores replenishment.requests)
for topic in "${topics[@]}"; do
  if [[ "${topic}" == "inventory.low_stock_alerts" ]]; then
    docker exec retail-kafka kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists \
      --topic "$topic" --partitions 1 --replication-factor 1 --config cleanup.policy=delete --config retention.ms=604800000 >/dev/null 2>&1 || true
  else
    docker exec retail-kafka kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists \
      --topic "$topic" --partitions 1 --replication-factor 1 --config cleanup.policy=compact >/dev/null 2>&1 || true
  fi
done

sql_files=(
  "01_inventory_availability.sql"
  "02_low_stock_alerts.sql"
  "03_customer_loyalty.sql"
  "04_replenishment_requests.sql"
)

# Wait for Flink JobManager REST API
until curl -fsS "${FLINK_REST_URL}/jobs/overview" >/dev/null 2>&1; do
  echo "Waiting for Flink JobManager at ${FLINK_REST_URL}..."
  sleep 3
done

for file in "${sql_files[@]}"; do
  if [[ ! -f "${FLINK_DIR}/${file}" ]]; then
    echo "Error: Flink SQL file not found: ${FLINK_DIR}/${file}" >&2
    exit 1
  fi
  echo "Submitting ${file} to Flink JobManager..."
  docker cp "${FLINK_DIR}/${file}" "retail-flink-jobmanager:/tmp/${file}"
  docker exec -i retail-flink-jobmanager /opt/flink/bin/sql-client.sh -f "/tmp/${file}" || {
    echo "Warning: Flink sql-client returned non-zero for ${file} (may already be registered)" >&2
  }
done

echo ""
echo "=== Flink Running Jobs ==="
if command -v jq >/dev/null 2>&1; then
  curl -s "${FLINK_REST_URL}/jobs/overview" | jq -r '.jobs[]? | "\(.name): \(.state)"' 2>/dev/null || true
else
  curl -s "${FLINK_REST_URL}/jobs/overview" 2>/dev/null || true
fi
echo ""
echo "RetailSync Flink jobs deployment completed."
