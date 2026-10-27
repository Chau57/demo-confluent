SET 'parallelism.default' = '1';

CREATE TABLE raw_inventory_stream (
    event_id STRING,
    product_sku STRING,
    store_code STRING,
    quantity INT,
    reorder_level INT,
    event_ts BIGINT
) WITH (
    'connector' = 'kafka',
    'topic' = 'inventory.raw_inventory',
    'properties.bootstrap.servers' = 'kafka:29092',
    'properties.group.id' = 'flink-transform-inventory',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'avro-confluent',
    'avro-confluent.url' = 'http://schema-registry:8081'
);

CREATE TABLE inventory_health_stream (
    event_id STRING,
    product_sku STRING,
    store_code STRING,
    quantity INT,
    stock_status STRING,
    reorder_quantity INT,
    source_event_ts BIGINT,
    PRIMARY KEY (event_id) NOT ENFORCED
) WITH (
    'connector' = 'upsert-kafka',
    'topic' = 'transform.inventory',
    'properties.bootstrap.servers' = 'kafka:29092',
    'key.format' = 'avro-confluent',
    'key.avro-confluent.url' = 'http://schema-registry:8081',
    'value.format' = 'avro-confluent',
    'value.avro-confluent.url' = 'http://schema-registry:8081'
);

INSERT INTO inventory_health_stream
SELECT
    event_id,
    UPPER(TRIM(product_sku)),
    UPPER(TRIM(store_code)),
    quantity,
    CASE
        WHEN quantity = 0 THEN 'OUT_OF_STOCK'
        WHEN quantity <= reorder_level THEN 'LOW_STOCK'
        ELSE 'HEALTHY'
    END,
    CASE WHEN quantity <= reorder_level THEN reorder_level * 2 - quantity ELSE 0 END,
    event_ts
FROM raw_inventory_stream;

