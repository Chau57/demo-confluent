-- =============================================================
--  Run on the CONFLUENT TARGET database (retail_confluent_target, host port 5434) as retail_user.
--
--    docker exec -i retail-confluent-target-db psql -U retail_user -d retail_confluent_target \
--      -v ON_ERROR_STOP=1 -v cdc_pass="$CDC_CONFLUENT_WRITER_PASS" \
--      < confluent/02_target_write_user.sql
--
--  Prerequisite: db/migrations/002_target_replicated_at.sql (lag column + trigger).
-- =============================================================

\if :{?cdc_pass}
\else
  \echo 'ERROR: pass the password with -v cdc_pass=...'
  \quit
\endif

SELECT format('CREATE ROLE cdc_confluent_writer LOGIN PASSWORD %L', :'cdc_pass')
 WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'cdc_confluent_writer') \gexec
SELECT format('ALTER ROLE cdc_confluent_writer LOGIN PASSWORD %L', :'cdc_pass') \gexec

GRANT CONNECT ON DATABASE retail_confluent_target TO cdc_confluent_writer;
GRANT USAGE   ON SCHEMA public                    TO cdc_confluent_writer;

-- DML is limited to replica and serving tables. No TRUNCATE, DDL, or
-- default privileges are granted.
GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE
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
  public.sales_return_items,
  public.inventory_availability,
  public.customer_loyalty_accounts,
  public.low_stock_alerts,
  public.loyalty_order_points
TO cdc_confluent_writer;
