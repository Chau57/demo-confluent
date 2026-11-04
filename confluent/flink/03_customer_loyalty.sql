-- =============================================================
-- RetailSync Flink Pipeline 03: Customer Loyalty (SPEC-004)
-- Computes real-time loyalty points and tiers from completed orders and return adjustments.
-- =============================================================

CREATE TABLE IF NOT EXISTS cdc_sales_orders (
    order_id STRING,
    customer_id STRING,
    store_id STRING,
    status STRING,
    total_vnd DECIMAL(14, 0),
    idempotency_key STRING,
    PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
    'connector' = 'kafka',
    'topic' = 'retailsync.cdc.sales_orders',
    'properties.bootstrap.servers' = 'kafka:29092',
    'properties.group.id' = 'flink-sales-orders-loyalty-group',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'debezium-avro-confluent',
    'debezium-avro-confluent.url' = 'http://schema-registry:8081'
);

CREATE TABLE IF NOT EXISTS cdc_sales_returns (
    return_id STRING,
    order_id STRING,
    idempotency_key STRING,
    refund_total_vnd DECIMAL(14, 0),
    PRIMARY KEY (return_id) NOT ENFORCED
) WITH (
    'connector' = 'kafka',
    'topic' = 'retailsync.cdc.sales_returns',
    'properties.bootstrap.servers' = 'kafka:29092',
    'properties.group.id' = 'flink-sales-returns-loyalty-group',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'debezium-avro-confluent',
    'debezium-avro-confluent.url' = 'http://schema-registry:8081'
);

CREATE TABLE IF NOT EXISTS customer_loyalty_sink (
    customer_id STRING,
    total_points BIGINT,
    tier STRING,
    as_of TIMESTAMP(3),
    PRIMARY KEY (customer_id) NOT ENFORCED
) WITH (
    'connector' = 'upsert-kafka',
    'topic' = 'customer.loyalty_scores',
    'properties.bootstrap.servers' = 'kafka:29092',
    'key.format' = 'avro-confluent',
    'key.avro-confluent.url' = 'http://schema-registry:8081',
    'value.format' = 'avro-confluent',
    'value.avro-confluent.url' = 'http://schema-registry:8081'
);

CREATE VIEW IF NOT EXISTS order_returns_agg AS
SELECT
    order_id,
    SUM(refund_total_vnd) AS total_refund_vnd
FROM cdc_sales_returns
GROUP BY order_id;

CREATE VIEW IF NOT EXISTS order_contributions AS
SELECT
    o.order_id,
    o.customer_id,
    FLOOR(CAST(GREATEST(o.total_vnd - COALESCE(r.total_refund_vnd, 0), 0) AS DOUBLE) / 10000.0) AS order_points
FROM cdc_sales_orders AS o
LEFT JOIN order_returns_agg AS r
    ON o.order_id = r.order_id
WHERE o.status = 'COMPLETED' AND o.customer_id IS NOT NULL;

CREATE VIEW IF NOT EXISTS customer_totals AS
SELECT
    customer_id,
    CAST(SUM(order_points) AS BIGINT) AS total_points
FROM order_contributions
GROUP BY customer_id;

INSERT INTO customer_loyalty_sink
SELECT
    customer_id,
    COALESCE(total_points, 0) AS total_points,
    CASE
        WHEN COALESCE(total_points, 0) >= 1500 THEN 'GOLD'
        WHEN COALESCE(total_points, 0) >= 500 THEN 'SILVER'
        ELSE 'BRONZE'
    END AS tier,
    CAST(CURRENT_TIMESTAMP AS TIMESTAMP(3)) AS as_of
FROM customer_totals;