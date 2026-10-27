-- Target datasets for five independent Confluent routes. Four are transported
-- unchanged; only inventory is materialized after a Flink transformation.

CREATE TABLE IF NOT EXISTS raw_customers (
    event_id       VARCHAR(36) PRIMARY KEY,
    full_name      VARCHAR(200) NOT NULL,
    email          VARCHAR(320) NOT NULL,
    loyalty_points INTEGER NOT NULL,
    event_ts       BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS raw_sales (
    event_id         VARCHAR(36) PRIMARY KEY,
    product_sku      VARCHAR(50) NOT NULL,
    store_code       VARCHAR(30) NOT NULL,
    quantity         INTEGER NOT NULL,
    unit_price_cents INTEGER NOT NULL,
    discount_pct     INTEGER NOT NULL,
    event_ts         BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS inventory_health (
    event_id        VARCHAR(36) PRIMARY KEY,
    product_sku     VARCHAR(50) NOT NULL,
    store_code      VARCHAR(30) NOT NULL,
    quantity        INTEGER NOT NULL,
    stock_status    VARCHAR(20) NOT NULL,
    reorder_quantity INTEGER NOT NULL,
    source_event_ts BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS raw_shipments (
    event_id      VARCHAR(36) PRIMARY KEY,
    tracking_code VARCHAR(80) NOT NULL,
    carrier       VARCHAR(80) NOT NULL,
    origin        VARCHAR(80) NOT NULL,
    destination   VARCHAR(80) NOT NULL,
    status        VARCHAR(40) NOT NULL,
    event_ts      BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS raw_sensors (
    event_id      VARCHAR(36) PRIMARY KEY,
    device_id     VARCHAR(80) NOT NULL,
    temperature_c DOUBLE PRECISION NOT NULL,
    humidity_pct  DOUBLE PRECISION NOT NULL,
    event_ts      BIGINT NOT NULL
);
