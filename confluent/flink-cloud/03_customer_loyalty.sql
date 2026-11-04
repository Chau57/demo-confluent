-- =============================================================
-- RetailSync Flink (Confluent Cloud) 03: Customer Loyalty (SPEC-004)
-- Same logic as confluent/flink/03_customer_loyalty.sql. The intermediate views are
-- inlined as common table expressions so the whole job is one statement.
-- =============================================================

CREATE TABLE IF NOT EXISTS `customer.loyalty_scores` (
    customer_id STRING NOT NULL,
    total_points BIGINT,
    tier STRING,
    as_of TIMESTAMP_LTZ(3),
    PRIMARY KEY (customer_id) NOT ENFORCED
) DISTRIBUTED BY HASH (customer_id) INTO 1 BUCKETS
WITH (
    'changelog.mode' = 'upsert',
    'kafka.cleanup-policy' = 'compact',
    'key.format' = 'avro-registry',
    'value.format' = 'avro-registry'
);

INSERT INTO `customer.loyalty_scores`
WITH order_returns_agg AS (
    SELECT
        order_id,
        SUM(refund_total_vnd) AS total_refund_vnd
    FROM `retailsync.cdc.sales_returns`
    GROUP BY order_id
),
order_contributions AS (
    SELECT
        o.order_id,
        o.customer_id,
        o.`$rowtime` AS changed_at,
        FLOOR(CAST(GREATEST(o.total_vnd - COALESCE(r.total_refund_vnd, 0), 0) AS DOUBLE) / 10000.0) AS order_points
    FROM `retailsync.cdc.sales_orders` AS o
    LEFT JOIN order_returns_agg AS r
        ON o.order_id = r.order_id
    WHERE o.status = 'COMPLETED' AND o.customer_id IS NOT NULL
),
customer_totals AS (
    SELECT
        customer_id,
        CAST(SUM(order_points) AS BIGINT) AS total_points,
        MAX(changed_at) AS as_of
    FROM order_contributions
    GROUP BY customer_id
)
SELECT
    customer_id,
    COALESCE(total_points, 0) AS total_points,
    CASE
        WHEN COALESCE(total_points, 0) >= 1500 THEN 'GOLD'
        WHEN COALESCE(total_points, 0) >= 500 THEN 'SILVER'
        ELSE 'BRONZE'
    END AS tier,
    as_of
FROM customer_totals;
