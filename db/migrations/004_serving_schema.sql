-- =============================================================
--  RetailSync Serving Schema (SPEC-004)
--  Tables materialized from Flink stream processing outputs.
-- =============================================================

CREATE TABLE IF NOT EXISTS inventory_availability (
    store_id UUID NOT NULL,
    product_id UUID NOT NULL,
    quantity INTEGER NOT NULL,
    status VARCHAR(30) NOT NULL,
    source_version BIGINT NOT NULL,
    as_of TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (store_id, product_id)
);

CREATE TABLE IF NOT EXISTS low_stock_alerts (
    alert_id VARCHAR(100) PRIMARY KEY,
    store_id UUID NOT NULL,
    product_id UUID NOT NULL,
    old_status VARCHAR(30),
    new_status VARCHAR(30) NOT NULL,
    quantity INTEGER NOT NULL,
    low_stock_threshold INTEGER NOT NULL,
    alert_time TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_inventory_availability_status ON inventory_availability(status);
CREATE INDEX IF NOT EXISTS idx_low_stock_alerts_store_product ON low_stock_alerts(store_id, product_id, alert_time DESC);
