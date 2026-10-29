#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
FLINK_DIR="${SCRIPT_DIR}/../flink"

echo "=== Deploying Flink SQL Jobs ==="

topics=(
  inventory.raw_customers inventory.raw_sales inventory.raw_inventory inventory.raw_shipments inventory.raw_sensors
  transform.inventory inventory.commands inventory.events inventory.command-results inventory.opening_balances.v2
)
for topic in "${topics[@]}"; do
  docker exec retail-kafka kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists \
    --topic "$topic" --partitions 1 --replication-factor 1 >/dev/null
done

jobs=(
  "stock_availability.sql|insert-into_default_catalog.default_database.stock_availability"
  "low_stock_alerts.sql|insert-into_default_catalog.default_database.inventory_alerts_sink"
  "transform_inventory.sql|insert-into_default_catalog.default_database.inventory_health_stream"
)

for entry in "${jobs[@]}"; do
  file="${entry%%|*}"
  name="${entry#*|}"
  if curl -fsS http://localhost:8082/jobs/overview | jq -e --arg name "$name" '.jobs[] | select(.name == $name and .state == "RUNNING")' >/dev/null; then
    echo "Skipping ${file}: already RUNNING."
    continue
  fi
  docker cp "${FLINK_DIR}/${file}" "retail-flink-jobmanager:/tmp/${file}"
  echo "Submitting ${file}..."
  docker exec -i retail-flink-jobmanager /opt/flink/bin/sql-client.sh -f "/tmp/${file}"
done

sleep 3
for entry in "${jobs[@]}"; do
  file="${entry%%|*}"
  name="${entry#*|}"
  curl -fsS http://localhost:8082/jobs/overview | jq -e --arg name "$name" \
    '.jobs[] | select(.name == $name and .state == "RUNNING")' >/dev/null || {
      echo "Flink job is not RUNNING: ${file}" >&2
      exit 1
    }
done

echo ""
echo "=== Flink Running Jobs ==="
curl -s http://localhost:8082/jobs/overview | jq -r '.jobs[] | "\(.name): \(.state)"' 2>/dev/null || true
