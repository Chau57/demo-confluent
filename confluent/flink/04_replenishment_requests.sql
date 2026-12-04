-- =============================================================
-- RetailSync Flink Pipeline 04: Replenishment Requests
-- One row per (store, product) that is at or below its low-stock threshold while the
-- distribution center still holds stock. suggested_qty refills the store to twice its
-- threshold, capped by what the DC holds. The sink is an upsert topic keyed by
-- (to_store_id, product_id): once the store is replenished the key is retracted and a
-- tombstone is written. Duplicate prevention for the transfer itself is the partial unique
-- index on stock_transfers, not this job.
--
-- stores is read with the Debezium format, which needs REPLICA IDENTITY FULL on the
-- source table (see confluent/01_source_replication_user.sql).
-- =============================================================

CREATE TABLE IF NOT EXISTS cdc_inventory_balances_repl (
    store_id STRING,
    product_id STRING,
    quantity INT,
    version BIGINT,
    PRIMARY KEY (store_id, product_id) NOT ENFORCED
) WITH (
    'connector' = 'kafka',
    'topic' = 'retailsync.cdc.inventory_balances',
    'properties.bootstrap.servers' = 'kafka:29092',
    'properties.group.id' = 'flink-inventory-balances-repl-group',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'debezium-avro-confluent',
    'debezium-avro-confluent.url' = 'http://schema-registry:8081'
);

CREATE TABLE IF NOT EXISTS cdc_products_repl (
    product_id STRING,
    low_stock_threshold INT,
    active BOOLEAN,
    PRIMARY KEY (product_id) NOT ENFORCED
) WITH (
    'connector' = 'kafka',
    'topic' = 'retailsync.cdc.products',
    'properties.bootstrap.servers' = 'kafka:29092',
    'properties.group.id' = 'flink-products-repl-group',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'debezium-avro-confluent',
    'debezium-avro-confluent.url' = 'http://schema-registry:8081'
);

CREATE TABLE IF NOT EXISTS cdc_stores_repl (
    store_id STRING,
    node_type STRING,
    active BOOLEAN,
    PRIMARY KEY (store_id) NOT ENFORCED
) WITH (
    'connector' = 'kafka',
    'topic' = 'retailsync.cdc.stores',
    'properties.bootstrap.servers' = 'kafka:29092',
    'properties.group.id' = 'flink-stores-repl-group',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'debezium-avro-confluent',
    'debezium-avro-confluent.url' = 'http://schema-registry:8081'
);

CREATE TABLE IF NOT EXISTS replenishment_requests_sink (
    to_store_id STRING,
    product_id STRING,
    source_dc_id STRING,
    store_quantity INT,
    low_stock_threshold INT,
    dc_quantity INT,
    suggested_qty INT,
    source_version BIGINT,
    as_of TIMESTAMP(3),
    PRIMARY KEY (to_store_id, product_id) NOT ENFORCED
) WITH (
    'connector' = 'upsert-kafka',
    'topic' = 'replenishment.requests',
    'properties.bootstrap.servers' = 'kafka:29092',
    'key.format' = 'avro-confluent',
    'key.avro-confluent.url' = 'http://schema-registry:8081',
    'value.format' = 'avro-confluent',
    'value.avro-confluent.url' = 'http://schema-registry:8081',
    'sink.buffer-flush.max-rows' = '1',
    'sink.buffer-flush.interval' = '100ms'
);

INSERT INTO replenishment_requests_sink
SELECT
    b.store_id AS to_store_id,
    b.product_id,
    d.store_id AS source_dc_id,
    b.quantity AS store_quantity,
    p.low_stock_threshold,
    d.quantity AS dc_quantity,
    LEAST(2 * p.low_stock_threshold - b.quantity, d.quantity) AS suggested_qty,
    b.version AS source_version,
    CAST(CURRENT_TIMESTAMP AS TIMESTAMP(3)) AS as_of
FROM cdc_inventory_balances_repl AS b
JOIN cdc_stores_repl AS s
    ON b.store_id = s.store_id AND s.node_type = 'STORE'
JOIN cdc_products_repl AS p
    ON b.product_id = p.product_id
JOIN cdc_inventory_balances_repl AS d
    ON d.product_id = b.product_id
JOIN cdc_stores_repl AS dc
    ON d.store_id = dc.store_id AND dc.node_type = 'DC'
WHERE b.quantity <= p.low_stock_threshold
  AND d.quantity > 0
  AND s.active = TRUE
  AND dc.active = TRUE
  AND p.active = TRUE;
