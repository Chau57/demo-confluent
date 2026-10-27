-- =============================================================================
-- Flink SQL: Low-Stock Alerts & Recovery Stream
-- Monitors stock_availability and publishes alerts when quantity drops below threshold
-- =============================================================================

SET 'parallelism.default' = '1';

CREATE TABLE IF NOT EXISTS stock_availability_source (
    store_id           STRING,
    product_id         STRING,
    available_quantity BIGINT,
    last_updated       STRING,
    PRIMARY KEY (store_id, product_id) NOT ENFORCED
) WITH (
    'connector' = 'upsert-kafka',
    'topic' = 'inventory.availability',
    'properties.bootstrap.servers' = 'kafka:29092',
    'properties.group.id' = 'flink-alerts-group',
    'key.format' = 'json',
    'value.format' = 'json'
);

CREATE TABLE IF NOT EXISTS inventory_alerts_sink (
    store_id       STRING,
    product_id     STRING,
    alert_type     STRING,   -- 'low_stock' or 'stock_recovered'
    current_qty    BIGINT,
    threshold      INT,
    alert_time     STRING,
    PRIMARY KEY (store_id, product_id) NOT ENFORCED
) WITH (
    'connector' = 'upsert-kafka',
    'topic' = 'inventory.alerts',
    'properties.bootstrap.servers' = 'kafka:29092',
    'key.format' = 'json',
    'value.format' = 'json'
);

INSERT INTO inventory_alerts_sink
SELECT
    store_id,
    product_id,
    CASE
        WHEN available_quantity < 20 THEN 'low_stock'
        ELSE 'stock_recovered'
    END AS alert_type,
    available_quantity AS current_qty,
    20 AS threshold,
    last_updated AS alert_time
FROM stock_availability_source
WHERE available_quantity < 20 OR available_quantity BETWEEN 20 AND 25;
