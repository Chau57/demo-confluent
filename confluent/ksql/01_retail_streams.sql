-- ============================================================================
-- RETAILSYNC SALES ANALYTICS (ksqlDB)
-- Reads the Debezium CDC topics retailsync.cdc.* and builds running sales
-- totals per product category and per store, counting COMPLETED orders only.
--
-- Design notes:
--   * Base streams declare only the columns that are needed. Debezium keys are
--     ignored (KEY_FORMAT = NONE) because tables are rebuilt from AFTER->pk.
--   * Order items are created while the order is still PENDING and the order
--     is completed later, so a stream-table join would miss the completion.
--     Everything downstream of the base streams is therefore a TABLE and uses
--     table-table foreign-key joins, which re-evaluate when the order status
--     changes. The aggregates stay correct because ksqlDB retracts old rows.
--   * Tables cannot be windowed in ksqlDB, so the aggregates are running
--     totals, not 5-minute windows.
--   * Low-stock alerts are produced by the Flink statement
--     retailsync-low-stock-alerts and are not duplicated here.
--   * Result topics are prefixed with ksql. and never write to retailsync.cdc.*
-- ============================================================================

SET 'auto.offset.reset' = 'earliest';

-- 1. Base streams over the CDC topics --------------------------------------

CREATE STREAM IF NOT EXISTS orders_cdc (
    `after` STRUCT<
        `order_id` VARCHAR,
        `store_id` VARCHAR,
        `status` VARCHAR,
        `total_vnd` DECIMAL(14, 0)
    >,
    `op` VARCHAR
) WITH (
    KAFKA_TOPIC = 'retailsync.cdc.sales_orders',
    KEY_FORMAT = 'NONE',
    VALUE_FORMAT = 'AVRO'
);

CREATE STREAM IF NOT EXISTS order_items_cdc (
    `after` STRUCT<
        `order_item_id` VARCHAR,
        `order_id` VARCHAR,
        `product_id` VARCHAR,
        `quantity` INTEGER,
        `line_total_vnd` DECIMAL(14, 0)
    >,
    `op` VARCHAR
) WITH (
    KAFKA_TOPIC = 'retailsync.cdc.sales_order_items',
    KEY_FORMAT = 'NONE',
    VALUE_FORMAT = 'AVRO'
);

CREATE STREAM IF NOT EXISTS products_cdc (
    `after` STRUCT<
        `product_id` VARCHAR,
        `category_id` VARCHAR,
        `sku` VARCHAR,
        `name` VARCHAR
    >,
    `op` VARCHAR
) WITH (
    KAFKA_TOPIC = 'retailsync.cdc.products',
    KEY_FORMAT = 'NONE',
    VALUE_FORMAT = 'AVRO'
);

CREATE STREAM IF NOT EXISTS categories_cdc (
    `after` STRUCT<
        `category_id` VARCHAR,
        `name` VARCHAR
    >,
    `op` VARCHAR
) WITH (
    KAFKA_TOPIC = 'retailsync.cdc.categories',
    KEY_FORMAT = 'NONE',
    VALUE_FORMAT = 'AVRO'
);

CREATE STREAM IF NOT EXISTS stores_cdc (
    `after` STRUCT<
        `store_id` VARCHAR,
        `code` VARCHAR,
        `name` VARCHAR
    >,
    `op` VARCHAR
) WITH (
    KAFKA_TOPIC = 'retailsync.cdc.stores',
    KEY_FORMAT = 'NONE',
    VALUE_FORMAT = 'AVRO'
);

-- 2. Latest-state tables keyed by primary key ------------------------------
-- Delete events have AFTER = null and are skipped by the WHERE clause.

CREATE TABLE IF NOT EXISTS orders_table WITH (
    KAFKA_TOPIC = 'ksql.orders_latest',
    KEY_FORMAT = 'KAFKA',
    VALUE_FORMAT = 'AVRO',
    PARTITIONS = 1
) AS
SELECT
    `after`->`order_id` AS order_id,
    LATEST_BY_OFFSET(`after`->`store_id`) AS store_id,
    LATEST_BY_OFFSET(`after`->`status`) AS status,
    LATEST_BY_OFFSET(`after`->`total_vnd`) AS total_vnd
FROM orders_cdc
WHERE `after` IS NOT NULL
GROUP BY `after`->`order_id`
EMIT CHANGES;

CREATE TABLE IF NOT EXISTS order_items_table WITH (
    KAFKA_TOPIC = 'ksql.order_items_latest',
    KEY_FORMAT = 'KAFKA',
    VALUE_FORMAT = 'AVRO',
    PARTITIONS = 1
) AS
SELECT
    `after`->`order_item_id` AS order_item_id,
    LATEST_BY_OFFSET(`after`->`order_id`) AS order_id,
    LATEST_BY_OFFSET(`after`->`product_id`) AS product_id,
    LATEST_BY_OFFSET(`after`->`quantity`) AS quantity,
    LATEST_BY_OFFSET(`after`->`line_total_vnd`) AS line_total_vnd
FROM order_items_cdc
WHERE `after` IS NOT NULL
GROUP BY `after`->`order_item_id`
EMIT CHANGES;

CREATE TABLE IF NOT EXISTS products_table WITH (
    KAFKA_TOPIC = 'ksql.products_latest',
    KEY_FORMAT = 'KAFKA',
    VALUE_FORMAT = 'AVRO',
    PARTITIONS = 1
) AS
SELECT
    `after`->`product_id` AS product_id,
    LATEST_BY_OFFSET(`after`->`category_id`) AS category_id,
    LATEST_BY_OFFSET(`after`->`sku`) AS sku,
    LATEST_BY_OFFSET(`after`->`name`) AS product_name
FROM products_cdc
WHERE `after` IS NOT NULL
GROUP BY `after`->`product_id`
EMIT CHANGES;

CREATE TABLE IF NOT EXISTS categories_table WITH (
    KAFKA_TOPIC = 'ksql.categories_latest',
    KEY_FORMAT = 'KAFKA',
    VALUE_FORMAT = 'AVRO',
    PARTITIONS = 1
) AS
SELECT
    `after`->`category_id` AS category_id,
    LATEST_BY_OFFSET(`after`->`name`) AS category_name
FROM categories_cdc
WHERE `after` IS NOT NULL
GROUP BY `after`->`category_id`
EMIT CHANGES;

CREATE TABLE IF NOT EXISTS stores_table WITH (
    KAFKA_TOPIC = 'ksql.stores_latest',
    KEY_FORMAT = 'KAFKA',
    VALUE_FORMAT = 'AVRO',
    PARTITIONS = 1
) AS
SELECT
    `after`->`store_id` AS store_id,
    LATEST_BY_OFFSET(`after`->`code`) AS store_code,
    LATEST_BY_OFFSET(`after`->`name`) AS store_name
FROM stores_cdc
WHERE `after` IS NOT NULL
GROUP BY `after`->`store_id`
EMIT CHANGES;

-- 3. Foreign-key joins: order line + order status -> product -> category ----

CREATE TABLE IF NOT EXISTS completed_item_sales WITH (
    KAFKA_TOPIC = 'ksql.completed_item_sales',
    KEY_FORMAT = 'KAFKA',
    VALUE_FORMAT = 'AVRO',
    PARTITIONS = 1
) AS
SELECT
    i.order_item_id AS order_item_id,
    i.order_id AS order_id,
    i.product_id AS product_id,
    i.quantity AS quantity,
    i.line_total_vnd AS line_total_vnd,
    o.store_id AS store_id
FROM order_items_table i
INNER JOIN orders_table o ON i.order_id = o.order_id
WHERE o.status = 'COMPLETED'
EMIT CHANGES;

CREATE TABLE IF NOT EXISTS item_sales_with_product WITH (
    KAFKA_TOPIC = 'ksql.item_sales_with_product',
    KEY_FORMAT = 'KAFKA',
    VALUE_FORMAT = 'AVRO',
    PARTITIONS = 1
) AS
SELECT
    s.order_item_id AS order_item_id,
    s.store_id AS store_id,
    s.product_id AS product_id,
    p.sku AS product_sku,
    p.product_name AS product_name,
    p.category_id AS category_id,
    s.quantity AS quantity,
    s.line_total_vnd AS line_total_vnd
FROM completed_item_sales s
INNER JOIN products_table p ON s.product_id = p.product_id
EMIT CHANGES;

CREATE TABLE IF NOT EXISTS item_sales_with_category WITH (
    KAFKA_TOPIC = 'ksql.item_sales_with_category',
    KEY_FORMAT = 'KAFKA',
    VALUE_FORMAT = 'AVRO',
    PARTITIONS = 1
) AS
SELECT
    s.order_item_id AS order_item_id,
    s.store_id AS store_id,
    c.category_name AS category_name,
    s.quantity AS quantity,
    s.line_total_vnd AS line_total_vnd
FROM item_sales_with_product s
INNER JOIN categories_table c ON s.category_id = c.category_id
EMIT CHANGES;

CREATE TABLE IF NOT EXISTS item_sales_with_store WITH (
    KAFKA_TOPIC = 'ksql.item_sales_with_store',
    KEY_FORMAT = 'KAFKA',
    VALUE_FORMAT = 'AVRO',
    PARTITIONS = 1
) AS
SELECT
    s.order_item_id AS order_item_id,
    st.store_name AS store_name,
    s.quantity AS quantity,
    s.line_total_vnd AS line_total_vnd
FROM completed_item_sales s
INNER JOIN stores_table st ON s.store_id = st.store_id
EMIT CHANGES;

-- 4. Continuous aggregations (running totals over COMPLETED orders) --------

CREATE TABLE IF NOT EXISTS category_sales_analytics WITH (
    KAFKA_TOPIC = 'ksql.category_sales_analytics',
    KEY_FORMAT = 'KAFKA',
    VALUE_FORMAT = 'AVRO',
    PARTITIONS = 1
) AS
SELECT
    category_name,
    COUNT(*) AS total_line_items,
    SUM(quantity) AS total_units_sold,
    SUM(line_total_vnd) AS total_revenue_vnd
FROM item_sales_with_category
GROUP BY category_name
EMIT CHANGES;

CREATE TABLE IF NOT EXISTS store_sales_analytics WITH (
    KAFKA_TOPIC = 'ksql.store_sales_analytics',
    KEY_FORMAT = 'KAFKA',
    VALUE_FORMAT = 'AVRO',
    PARTITIONS = 1
) AS
SELECT
    store_name,
    COUNT(*) AS total_line_items,
    SUM(quantity) AS total_units_sold,
    SUM(line_total_vnd) AS total_revenue_vnd
FROM item_sales_with_store
GROUP BY store_name
EMIT CHANGES;
