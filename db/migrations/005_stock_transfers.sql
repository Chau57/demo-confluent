-- =============================================================
--  Distribution center -> store replenishment (SPEC: stock transfers)
--
--  * stores.node_type   : STORE (sells to customers) or DC (holds stock, ships to stores)
--  * stock_transfers    : one row per shipment, REQUESTED -> SHIPPED -> RECEIVED
--                         (or REQUESTED -> CANCELLED)
--
--  Idempotent. Run on the source database. The target database gets the same
--  objects so the replica tables exist before the JDBC sinks are added.
-- =============================================================

ALTER TABLE stores
    ADD COLUMN IF NOT EXISTS node_type VARCHAR(10) NOT NULL DEFAULT 'STORE';

DO $$ BEGIN
    ALTER TABLE stores
        ADD CONSTRAINT ck_stores_node_type CHECK (node_type IN ('STORE', 'DC'));
EXCEPTION WHEN duplicate_object THEN NULL; END $$;

CREATE TABLE IF NOT EXISTS stock_transfers (
    transfer_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    from_node_id UUID NOT NULL REFERENCES stores(store_id),
    to_node_id UUID NOT NULL REFERENCES stores(store_id),
    product_id UUID NOT NULL REFERENCES products(product_id),
    quantity INTEGER NOT NULL CHECK (quantity > 0),
    status VARCHAR(10) NOT NULL DEFAULT 'REQUESTED'
        CHECK (status IN ('REQUESTED', 'SHIPPED', 'RECEIVED', 'CANCELLED')),
    idempotency_key VARCHAR(200) NOT NULL UNIQUE,
    version BIGINT NOT NULL DEFAULT 1,
    requested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    shipped_at TIMESTAMPTZ,
    received_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CHECK (from_node_id <> to_node_id)
);

-- At most one open transfer per destination and product. This is what stops a repeated
-- low-stock signal from opening duplicate shipments.
CREATE UNIQUE INDEX IF NOT EXISTS uq_open_transfer_per_store_product
    ON stock_transfers (to_node_id, product_id)
    WHERE status IN ('REQUESTED', 'SHIPPED');

CREATE INDEX IF NOT EXISTS idx_transfers_status_requested
    ON stock_transfers (status, requested_at DESC);
