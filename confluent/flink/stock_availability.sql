-- =============================================================================
-- Flink SQL: Real-Time Stock Availability Aggregation
-- available_quantity = opening_quantity (bootstrap) + SUM(quantity_delta) (CDC movements)
-- =============================================================================
SET 'parallelism.default' = '1';

-- Debezium (ExtractNewRecordState) Avro output. UUIDs and timestamps are Avro strings.
CREATE TABLE IF NOT EXISTS inventory_movements_stream (
    store_id       STRING,
    product_id     STRING,
    quantity_delta INT,
    occurred_at    STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'inventory.inventory_movements',
    'properties.bootstrap.servers' = 'kafka:29092',
    'properties.group.id' = 'flink-stock-availability-group',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'avro-confluent',
    'avro-confluent.url' = 'http://schema-registry:8081'
);

-- Written once by confluent/scripts/bootstrap_flink.py (JSON)
CREATE TABLE IF NOT EXISTS opening_balances_stream (
    store_id         STRING,
    product_id       STRING,
    opening_quantity INT
) WITH (
    'connector' = 'kafka',
    'topic' = 'inventory.opening_balances',
    'properties.bootstrap.servers' = 'kafka:29092',
    'properties.group.id' = 'flink-opening-balances-group',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json'
);

CREATE TABLE IF NOT EXISTS stock_availability (
    store_id           STRING,
    product_id         STRING,
    available_quantity BIGINT,
    last_updated       STRING,
    PRIMARY KEY (store_id, product_id) NOT ENFORCED
) WITH (
    'connector' = 'upsert-kafka',
    'topic' = 'inventory.availability',
    'properties.bootstrap.servers' = 'kafka:29092',
    'key.format' = 'json',
    'value.format' = 'json'
);

INSERT INTO stock_availability
SELECT
    store_id,
    product_id,
    SUM(delta)       AS available_quantity,
    MAX(occurred_at) AS last_updated
FROM (
    SELECT store_id, product_id, quantity_delta AS delta, occurred_at
    FROM inventory_movements_stream
    UNION ALL
    SELECT store_id, product_id, opening_quantity AS delta, '1970-01-01T00:00:00Z' AS occurred_at
    FROM opening_balances_stream
)
GROUP BY store_id, product_id;
