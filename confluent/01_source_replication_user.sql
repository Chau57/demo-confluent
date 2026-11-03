-- =============================================================
--  Run on the SOURCE database (retail_source, host port 5432) as retail_user.
--
--  The password is supplied at run time; it is never stored in this file:
--    docker exec -i retail-source-db psql -U retail_user -d retail_source \
--      -v ON_ERROR_STOP=1 -v debezium_pass="$DEBEZIUM_PASS" \
--      < confluent/01_source_replication_user.sql
--
--  Debezium PostgreSQL Connector reads WAL via the `pgoutput` plugin
--  using publication `retailsync_cdc_pub` and slot `retailsync_cdc_slot`.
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
GRANT CONNECT ON DATABASE retail_source TO debezium_user;
GRANT USAGE   ON SCHEMA public          TO debezium_user;
GRANT SELECT ON TABLE
  public.categories,
  public.products,
  public.stores,
  public.customers,
  public.inventory_balances,
  public.inventory_movements,
  public.sales_orders,
  public.sales_order_items,
  public.sales_returns,
  public.sales_return_items
TO debezium_user;

-- Publication: created here by the table owner so debezium_user needs no CREATE
-- privilege (Debezium runs with publication.autocreate.mode=disabled). Idempotent.
SELECT 'CREATE PUBLICATION retailsync_cdc_pub FOR TABLE public.categories, public.products, public.stores, public.customers, public.inventory_balances, public.inventory_movements, public.sales_orders, public.sales_order_items, public.sales_returns, public.sales_return_items'
 WHERE NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'retailsync_cdc_pub') \gexec

-- Keep an existing publication current after upgrading an already-initialized lab.
ALTER PUBLICATION retailsync_cdc_pub SET TABLE
  public.categories,
  public.products,
  public.stores,
  public.customers,
  public.inventory_balances,
  public.inventory_movements,
  public.sales_orders,
  public.sales_order_items,
  public.sales_returns,
  public.sales_return_items;
