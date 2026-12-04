-- =============================================================
-- RetailSync Flink Pipeline 02: Low Stock Alerts (SPEC-004)
-- Current low-stock STATE: one row per (store, product) at or below its threshold, keyed
-- store:product. Further sales update the row; it is retracted when the store is replenished.
-- old_status is NULL: this job does not keep the previous status (see the cloud variant).
-- =============================================================

CREATE TABLE IF NOT EXISTS cdc_inventory_balances_alerts (
    store_id STRING,
    product_id STRING,
    quantity INT,
    version BIGINT,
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
    alert_time TIMESTAMP(3),
    PRIMARY KEY (alert_id) NOT ENFORCED
) WITH (
    'connector' = 'upsert-kafka',
    'topic' = 'inventory.low_stock_alerts',
    'properties.bootstrap.servers' = 'kafka:29092',
    'key.format' = 'avro-confluent',
    'key.avro-confluent.url' = 'http://schema-registry:8081',
    'value.format' = 'avro-confluent',
    'value.avro-confluent.url' = 'http://schema-registry:8081',
    'sink.buffer-flush.max-rows' = '1',
    'sink.buffer-flush.interval' = '100ms'
);

INSERT INTO low_stock_alerts_sink
SELECT
    CONCAT(b.store_id, ':', b.product_id) AS alert_id,
    b.store_id,
    b.product_id,
    CAST(NULL AS STRING) AS old_status,
    CASE
        WHEN b.quantity <= 0 THEN 'OUT_OF_STOCK'
        ELSE 'LOW_STOCK'
    END AS new_status,
    b.quantity,
    COALESCE(p.low_stock_threshold, 10) AS low_stock_threshold,
    CAST(CURRENT_TIMESTAMP AS TIMESTAMP(3)) AS alert_time
FROM cdc_inventory_balances_alerts AS b
JOIN cdc_products_alerts AS p
    ON b.product_id = p.product_id
WHERE b.quantity <= COALESCE(p.low_stock_threshold, 10);