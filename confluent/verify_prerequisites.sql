-- =============================================================
--  Run on the SOURCE database as retail_user:
--    docker exec -i retail-source-db psql -U retail_user -d retail_source < confluent/verify_prerequisites.sql
-- =============================================================

-- 1. Logical decoding enabled                         -- expect: logical
SHOW wal_level;

-- 2. Room for slots/senders                           -- expect: >= 10
SHOW max_replication_slots;
SHOW max_wal_senders;

-- 3. Debezium replication role                        -- expect: rolreplication = t, rolcanlogin = t
SELECT rolname, rolcanlogin, rolreplication FROM pg_roles WHERE rolname = 'debezium_user';

-- 4. Read privilege on the four replicated tables     -- expect: 4 rows, can_select = t
SELECT t AS tbl, has_table_privilege('debezium_user', 'public.' || t, 'SELECT') AS can_select
FROM unnest(ARRAY['products','stores','inventory_balances','inventory_movements']) AS t;

-- 5. Primary keys exist (needed for CDC upsert/delete) -- expect: 4 rows
SELECT conrelid::regclass AS tbl, conname FROM pg_constraint
WHERE contype = 'p' AND conrelid::regclass::text IN ('products','stores','inventory_balances','inventory_movements');

-- 6. Replication slots check
--    expect: debezium_slot with plugin = pgoutput once connector starts.
SELECT slot_name, plugin, slot_type, active, restart_lsn
FROM pg_replication_slots;
