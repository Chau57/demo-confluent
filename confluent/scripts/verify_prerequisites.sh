#!/usr/bin/env bash
set -euo pipefail

echo "=== 1. Checking Source Database Configuration ==="
docker exec -i retail-source-db psql -U retail_user -d retail_source < confluent/verify_prerequisites.sql

echo ""
echo "=== 2. Checking Confluent Target DB Write User ==="
docker exec -i retail-confluent-target-db psql -U retail_user -d retail_confluent_target -c "
SELECT rolname, rolcanlogin FROM pg_roles WHERE rolname = 'cdc_confluent_writer';
SELECT t AS tbl, has_table_privilege('cdc_confluent_writer', 'public.' || t, 'INSERT') AS can_insert
FROM unnest(ARRAY['products','stores','inventory_balances','inventory_movements']) AS t;
"

echo ""
echo "=== 3. Checking Confluent Target Schema and Triggers ==="
docker exec -i retail-confluent-target-db psql -U retail_user -d retail_confluent_target -c "
SELECT table_name FROM information_schema.tables WHERE table_schema='public' AND table_name IN ('products','stores','inventory_balances','inventory_movements');
SELECT tgname, relname FROM pg_trigger JOIN pg_class ON pg_trigger.tgrelid = pg_class.oid WHERE tgname = 'trg_set_replicated_at';
"

echo ""
echo "Prerequisites verification complete."
