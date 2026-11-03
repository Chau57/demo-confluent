-- =============================================================
-- RetailSync Flink Pipeline 02: Low Stock Alerts (SPEC-004)
-- Emits deterministic alerts when inventory balance transitions to or drops below low stock threshold.
-- =============================================================

CREATE TABLE IF NOT EXISTS cdc_inventory_balances_alerts (
    store_id STRING,
    product_id STRING,
    quantity INT,
    version BIGINT,
    updated_at TIMESTAMP_LTZ(3),
    PRIMARY KEY (store_id, product_id) NOT ENFORCED
) WITH (
    'connector' = 'kafka',
    'topic' = 'retailsync.cdc.inventory_balances',
    'properties.bootstrap.servers' = 'kafka:29092',
    'properties.group.id' = 'flink-inventory-balances-alerts-group',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'debezium-avro-confluent',
    'debezium-avro-confluent.url' = 'http://schema-registry:8081'
);

CREATE TABLE IF NOT EXISTS cdc_products_alerts (
    product_id STRING,
    sku STRING,
    category_id STRING,
    name STRING,
    unit_price DECIMAL(14, 0),
    low_stock_threshold INT,
    active BOOLEAN,
    PRIMARY KEY (product_id) NOT ENFORCED
) WITH (
    'connector' = 'kafka',
    'topic' = 'retailsync.cdc.products',
    'properties.bootstrap.servers' = 'kafka:29092',
    'properties.group.id' = 'flink-products-alerts-group',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'debezium-avro-confluent',
    'debezium-avro-confluent.url' = 'http://schema-registry:8081'
);

CREATE TABLE IF NOT EXISTS low_stock_alerts_sink (
    alert_id STRING,
    store_id STRING,
    product_id STRING,
    old_status STRING,
    new_status STRING,
    quantity INT,
    low_stock_threshold INT,
    alert_time TIMESTAMP_LTZ(3)
) WITH (
    'connector' = 'kafka',
    'topic' = 'inventory.low_stock_alerts',
    'properties.bootstrap.servers' = 'kafka:29092',
    'format' = 'json'
);

INSERT INTO low_stock_alerts_sink
SELECT
    CONCAT(b.store_id, ':', b.product_id, ':', CAST(b.version AS STRING)) AS alert_id,
    b.store_id,
    b.product_id,
    'IN_STOCK' AS old_status,
    CASE
        WHEN b.quantity <= 0 THEN 'OUT_OF_STOCK'
        ELSE 'LOW_STOCK'
    END AS new_status,
    b.quantity,
    COALESCE(p.low_stock_threshold, 10) AS low_stock_threshold,
    CURRENT_TIMESTAMP AS alert_time
FROM cdc_inventory_balances_alerts AS b
JOIN cdc_products_alerts AS p
    ON b.product_id = p.product_id
WHERE b.quantity <= COALESCE(p.low_stock_threshold, 10);
