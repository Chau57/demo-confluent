#!/usr/bin/env bash
set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"
COMPOSE_FILE="${ROOT_DIR}/infrastructure/docker-compose.yml"

compose() {
  docker compose -f "${COMPOSE_FILE}" "$@"
}

command -v docker >/dev/null 2>&1 || { echo "Missing required command: docker" >&2; exit 1; }
docker info >/dev/null 2>&1 || { echo "Docker daemon is not available." >&2; exit 1; }
bash "${SCRIPT_DIR}/acquire-flink-jars.sh"
compose config >/dev/null

services=(postgres-source postgres-confluent-target zookeeper kafka schema-registry connect flink-jobmanager flink-taskmanager)
if [[ "${1:-}" == "--with-console" ]]; then
  services+=(ksqldb-server control-center)
fi

echo "Starting RetailSync local infrastructure..."
compose up -d "${services[@]}"

echo "Waiting for Kafka..."
for _ in $(seq 1 40); do
  if compose exec -T kafka kafka-topics --bootstrap-server kafka:29092 --list >/dev/null 2>&1; then
    break
  fi
  sleep 3
done
compose exec -T kafka kafka-topics --bootstrap-server kafka:29092 --list >/dev/null 2>&1 || { echo "Kafka did not become ready within 120 seconds." >&2; exit 1; }

compact_topics=(retailsync.cdc.categories retailsync.cdc.products retailsync.cdc.stores retailsync.cdc.customers retailsync.cdc.inventory_balances retailsync.cdc.restocks retailsync.cdc.stock_transfers retailsync.cdc.sales_orders retailsync.cdc.sales_order_items retailsync.cdc.sales_returns retailsync.cdc.sales_return_items inventory.availability customer.loyalty_scores replenishment.requests)
for topic in "${compact_topics[@]}"; do
  compose exec -T kafka kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists --topic "${topic}" --partitions 1 --replication-factor 1 --config cleanup.policy=compact >/dev/null
done

compose exec -T kafka kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists --topic inventory.low_stock_alerts --partitions 1 --replication-factor 1 --config cleanup.policy=delete --config retention.ms=604800000 >/dev/null

echo "Provisioning complete. Run infrastructure/scripts/status.sh to inspect services."
