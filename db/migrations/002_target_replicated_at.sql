-- =============================================================
--  TARGET-ONLY migration: apply to the Confluent target.
--  DO NOT apply to the source database.
--
--  Why: CDC mirrors `updated_at` verbatim from source, so
--  (target.updated_at - source.updated_at) is always 0.
--  `replicated_at` is stamped by the TARGET database at apply time, so
--      lag_ms = target.replicated_at - source.updated_at
--  measures real end-to-end replication latency.
--
--  clock_timestamp() (not NOW()) is used so batched applies inside one
--  transaction still get distinct, real wall-clock times.
-- =============================================================

ALTER TABLE inventory_balances
    ADD COLUMN IF NOT EXISTS replicated_at TIMESTAMPTZ;

CREATE OR REPLACE FUNCTION set_replicated_at() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    NEW.replicated_at := clock_timestamp();
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS trg_set_replicated_at ON inventory_balances;
CREATE TRIGGER trg_set_replicated_at
    BEFORE INSERT OR UPDATE ON inventory_balances
    FOR EACH ROW EXECUTE FUNCTION set_replicated_at();
