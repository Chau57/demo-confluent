-- =============================================================
--  Run the SAME script on the SOURCE and on the CONFLUENT TARGET, then compare output.
--    docker exec -i retail-source-db           psql -U retail_user -d retail_source           < confluent/verify_replication.sql
--    docker exec -i retail-confluent-target-db psql -U retail_user -d retail_confluent_target < confluent/verify_replication.sql
--
--  Row-set checksums ignore target-only columns (replicated_at), so source and
--  target values must be identical when replication is caught up.
-- =============================================================

-- 1. Row counts            -- after initial snapshot expect: 200 / 3 / 600 / movements
SELECT 'products' AS tbl, COUNT(*) AS cnt FROM products
UNION ALL SELECT 'stores',              COUNT(*) FROM stores
UNION ALL SELECT 'inventory_balances',  COUNT(*) FROM inventory_balances
UNION ALL SELECT 'inventory_movements', COUNT(*) FROM inventory_movements;

-- 2. Content checksums     -- source and target hashes must match
SELECT 'products' AS tbl,
       md5(string_agg(concat_ws('|', product_id, sku, name, category, unit_price), ';' ORDER BY product_id)) AS checksum
FROM products
UNION ALL
SELECT 'stores',
       md5(string_agg(concat_ws('|', store_id, store_name, location), ';' ORDER BY store_id))
FROM stores
UNION ALL
SELECT 'inventory_balances',
       md5(string_agg(concat_ws('|', store_id, product_id, quantity, version, updated_at), ';' ORDER BY store_id, product_id))
FROM inventory_balances
UNION ALL
SELECT 'inventory_movements',
       md5(string_agg(concat_ws('|', movement_id, operation_id, store_id, product_id, movement_type, quantity_delta, occurred_at), ';' ORDER BY movement_id))
FROM inventory_movements;

-- 3. Most recently changed balances (compare quantity + version between the two DBs)
SELECT store_id, product_id, quantity, version, updated_at
FROM inventory_balances
ORDER BY updated_at DESC, store_id, product_id
LIMIT 5;
