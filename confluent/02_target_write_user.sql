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

-- Data tables: DML access for JDBC Sink Connector
GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA public TO cdc_confluent_writer;
ALTER DEFAULT PRIVILEGES IN SCHEMA public
    GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON TABLES TO cdc_confluent_writer;
