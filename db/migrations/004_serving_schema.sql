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

CREATE TABLE IF NOT EXISTS customer_loyalty_accounts (
    customer_id UUID PRIMARY KEY,
    total_points BIGINT NOT NULL DEFAULT 0,
    tier VARCHAR(50) NOT NULL DEFAULT 'BRONZE',
    as_of TIMESTAMPTZ NOT NULL DEFAULT NOW()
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

CREATE TABLE IF NOT EXISTS loyalty_order_points (
    order_id UUID PRIMARY KEY,
    customer_id UUID NOT NULL,
    net_eligible_vnd NUMERIC(14,0) NOT NULL DEFAULT 0,
    points BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_inventory_availability_status ON inventory_availability(status);
CREATE INDEX IF NOT EXISTS idx_low_stock_alerts_store_product ON low_stock_alerts(store_id, product_id, alert_time DESC);
CREATE INDEX IF NOT EXISTS idx_loyalty_order_points_customer ON loyalty_order_points(customer_id);
