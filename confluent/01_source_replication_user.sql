-- =============================================================
--  Run on the SOURCE database (retail_source, host port 5432) as retail_user.
--
--  The password is supplied at run time; it is never stored in this file:
--    docker exec -i retail-source-db psql -U retail_user -d retail_source \
--      -v ON_ERROR_STOP=1 -v debezium_pass="$DEBEZIUM_PASS" \
--      < confluent/01_source_replication_user.sql
--
--  Debezium PostgreSQL Connector reads WAL via the `pgoutput` plugin
--  using publication `debezium_pub` and replication slot `debezium_slot`.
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

-- Read access: initial snapshot reads the tables over JDBC.
GRANT CONNECT ON DATABASE retail_source TO debezium_user;
GRANT USAGE   ON SCHEMA public          TO debezium_user;
GRANT SELECT  ON ALL TABLES IN SCHEMA public TO debezium_user;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO debezium_user;

-- Publication: created here by the table owner so debezium_user needs no CREATE
-- privilege (Debezium runs with publication.autocreate.mode=disabled). Idempotent.
SELECT 'CREATE PUBLICATION debezium_pub FOR TABLE public.products, public.stores, public.inventory_balances, public.inventory_movements, public.raw_customers, public.raw_sales, public.raw_inventory, public.raw_shipments, public.raw_sensors'
 WHERE NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'debezium_pub') \gexec

-- Keep an existing publication current after upgrading an already-initialized lab.
ALTER PUBLICATION debezium_pub SET TABLE
  public.products,
  public.stores,
  public.inventory_balances,
  public.inventory_movements,
  public.raw_customers,
  public.raw_sales,
  public.raw_inventory,
  public.raw_shipments,
  public.raw_sensors;
