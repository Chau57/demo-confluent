-- =============================================================
--  Run on the SOURCE database (retail_source, host port 5432) as retail_user.
--
--  The password is supplied at run time; it is never stored in this file:
--    docker exec -i retail-source-db psql -U retail_user -d retail_source \
--      -v ON_ERROR_STOP=1 -v debezium_pass="$DEBEZIUM_PASS" \
--      < confluent/01_source_replication_user.sql
--
--  Debezium PostgreSQL Connector reads WAL via the `pgoutput` plugin. Two connectors
--  share the allowlist so rarely-changing reference tables are separate from busy ones:
--    retailsync-debezium-reference    publication retailsync_ref_pub / slot retailsync_ref_slot
--    retailsync-debezium-transactions publication retailsync_txn_pub / slot retailsync_txn_slot
-- =============================================================

\if :{?debezium_pass}
\else
  \echo 'ERROR: pass the password with -v debezium_pass=...'
  \quit
\endif

-- Role: created if absent, password (re)set every run => idempotent.
SELECT format('CREATE ROLE debezium_user LOGIN REPLICATION PASSWORD %L', :'debezium_pass')
 WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'debezium_user') \gexec
SELECT format('ALTER ROLE debezium_user LOGIN REPLICATION PASSWORD %L', :'debezium_pass') \gexec

-- Read access is limited to the CDC allowlist. Derived/serving and operational
-- tables are deliberately excluded.
DO $$ BEGIN EXECUTE format('GRANT CONNECT ON DATABASE %I TO debezium_user', current_database()); END $$;
GRANT USAGE   ON SCHEMA public          TO debezium_user;
GRANT SELECT ON TABLE
  public.categories,
  public.products,
  public.stores,
  public.customers,
  public.inventory_balances,
  public.restocks,
  public.stock_transfers,
  public.sales_orders,
  public.sales_order_items,
  public.sales_returns,
  public.sales_return_items
TO debezium_user;

-- Publications: created here by the table owner so debezium_user needs no CREATE
-- privilege (Debezium runs with publication.autocreate.mode=disabled). Idempotent.
SELECT 'CREATE PUBLICATION retailsync_ref_pub FOR TABLE public.categories, public.products, public.stores, public.customers'
 WHERE NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'retailsync_ref_pub') \gexec
SELECT 'CREATE PUBLICATION retailsync_txn_pub FOR TABLE public.inventory_balances, public.restocks, public.stock_transfers, public.sales_orders, public.sales_order_items, public.sales_returns, public.sales_return_items'
 WHERE NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'retailsync_txn_pub') \gexec

-- Keep existing publications current after upgrading an already-initialized lab.
ALTER PUBLICATION retailsync_ref_pub SET TABLE
  public.categories,
  public.products,
  public.stores,
  public.customers;
ALTER PUBLICATION retailsync_txn_pub SET TABLE
  public.inventory_balances,
  public.restocks,
  public.stock_transfers,
  public.sales_orders,
  public.sales_order_items,
  public.sales_returns,
  public.sales_return_items;

-- The single-connector publication from earlier versions is no longer used.
DROP PUBLICATION IF EXISTS retailsync_cdc_pub;

-- Flink's debezium-avro-confluent format needs the full "before" image on UPDATE events
-- (it fails with "The before field of UPDATE message is null" under the default identity).
-- Only the tables Flink reads are changed. Idempotent.
ALTER TABLE public.inventory_balances REPLICA IDENTITY FULL;
ALTER TABLE public.products           REPLICA IDENTITY FULL;
ALTER TABLE public.sales_orders       REPLICA IDENTITY FULL;
ALTER TABLE public.sales_returns      REPLICA IDENTITY FULL;
-- 04_replenishment_requests.sql reads stores to tell STORE from DC nodes.
ALTER TABLE public.stores             REPLICA IDENTITY FULL;

