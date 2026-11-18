-- =============================================================
-- RetailSync Flink Pipeline 01: Inventory Availability (SPEC-004)
-- Computes real-time inventory status (OUT_OF_STOCK, LOW_STOCK, IN_STOCK)
-- from CDC inventory_balances joined with products low_stock_threshold.
-- =============================================================

CREATE TABLE IF NOT EXISTS cdc_inventory_balances (
    store_id STRING,
    product_id STRING,
    quantity INT,
    version BIGINT,
    PRIMARY KEY (store_id, product_id) NOT ENFORCED
) WITH (
    'connector' = 'kafka',
    'topic' = 'retailsync.cdc.inventory_balances',
    'properties.bootstrap.servers' = 'kafka:29092',
    'properties.group.id' = 'flink-inventory-balances-group',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'debezium-avro-confluent',
    'debezium-avro-confluent.url' = 'http://schema-registry:8081'
);

CREATE TABLE IF NOT EXISTS cdc_products (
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
    'properties.group.id' = 'flink-products-group',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'debezium-avro-confluent',
    'debezium-avro-confluent.url' = 'http://schema-registry:8081'
);

CREATE TABLE IF NOT EXISTS inventory_availability_sink (
    store_id STRING,
    product_id STRING,
    quantity INT,
    status STRING,
    source_version BIGINT,
    as_of TIMESTAMP(3),
    PRIMARY KEY (store_id, product_id) NOT ENFORCED
) WITH (
    'connector' = 'upsert-kafka',
    'topic' = 'inventory.availability',
    'properties.bootstrap.servers' = 'kafka:29092',
    'key.format' = 'avro-confluent',
    'key.avro-confluent.url' = 'http://schema-registry:8081',
    'value.format' = 'avro-confluent',
    'value.avro-confluent.url' = 'http://schema-registry:8081',
    'sink.buffer-flush.max-rows' = '1',
    'sink.buffer-flush.interval' = '100ms'
);

INSERT INTO inventory_availability_sink
SELECT
    b.store_id,
    b.product_id,
    b.quantity,
    CASE
        WHEN b.quantity <= 0 THEN 'OUT_OF_STOCK'
        WHEN b.quantity <= COALESCE(p.low_stock_threshold, 10) THEN 'LOW_STOCK'
        ELSE 'IN_STOCK'
    END AS status,
    b.version AS source_version,
    CAST(CURRENT_TIMESTAMP AS TIMESTAMP(3)) AS as_of
FROM cdc_inventory_balances AS b
LEFT JOIN cdc_products AS p
    ON b.product_id = p.product_id;