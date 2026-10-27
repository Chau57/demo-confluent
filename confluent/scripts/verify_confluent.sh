#!/usr/bin/env bash
set -euo pipefail

CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"

echo "=== 1. Kafka Connect Status ==="
curl -s "${CONNECT_URL}/connectors" | jq .

echo ""
echo "=== 2. Connector Details & States ==="
for c in retail-debezium-source retail-jdbc-sink-products retail-jdbc-sink-stores retail-jdbc-sink-balances retail-jdbc-sink-movements; do
  echo "--- $c ---"
  curl -s "${CONNECT_URL}/connectors/${c}/status" | jq '{name: .name, connector_state: .connector.state, tasks: .tasks}'
done

echo ""
echo "=== 3. Kafka Topics ==="
docker exec -i retail-kafka kafka-topics --bootstrap-server kafka:29092 --list

echo ""
echo "=== 4. Target vs Source Verification ==="
docker exec -i retail-source-db psql -U retail_user -d retail_source < confluent/verify_replication.sql
echo "--- Confluent Target DB ---"
docker exec -i retail-confluent-target-db psql -U retail_user -d retail_confluent_target < confluent/verify_replication.sql

echo ""
echo "Verification complete."
