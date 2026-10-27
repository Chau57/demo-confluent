-- ============================================================================
-- RETAILSYNC STREAM PROCESSING TOPOLOGY (ksqlDB)
-- 100% Real Products, Real Stores & Real Inventory Movements from Storefront
-- ============================================================================

SET 'auto.offset.reset' = 'earliest';

-- 1. Stream: Products (CDC from PostgreSQL 'products' table)
CREATE STREAM IF NOT EXISTS products_stream (
    product_id VARCHAR,
    sku VARCHAR,
    name VARCHAR,
    category VARCHAR,
    created_at VARCHAR
) WITH (
    KAFKA_TOPIC = 'inventory.products',
    KEY_FORMAT = 'AVRO',
    VALUE_FORMAT = 'AVRO'
);

-- 2. Lookup Table: Products Table (Primary key = product_id)
CREATE TABLE IF NOT EXISTS products_table
WITH (
    KAFKA_TOPIC = 'ksql.products_lookup',
    KEY_FORMAT = 'KAFKA',
    VALUE_FORMAT = 'AVRO',
    PARTITIONS = 1
) AS
SELECT 
    product_id,
    LATEST_BY_OFFSET(sku) AS sku,
    LATEST_BY_OFFSET(name) AS product_name,
    LATEST_BY_OFFSET(category) AS category
FROM products_stream
GROUP BY product_id
EMIT CHANGES;

-- 3. Stream: Stores (CDC from PostgreSQL 'stores' table)
CREATE STREAM IF NOT EXISTS stores_stream (
    store_id VARCHAR,
    store_name VARCHAR,
    location VARCHAR,
    created_at VARCHAR
) WITH (
    KAFKA_TOPIC = 'inventory.stores',
    KEY_FORMAT = 'AVRO',
    VALUE_FORMAT = 'AVRO'
);

-- 4. Lookup Table: Stores Table (Primary key = store_id)
CREATE TABLE IF NOT EXISTS stores_table
WITH (
    KAFKA_TOPIC = 'ksql.stores_lookup',
    KEY_FORMAT = 'KAFKA',
    VALUE_FORMAT = 'AVRO',
    PARTITIONS = 1
) AS
SELECT 
    store_id,
    LATEST_BY_OFFSET(store_name) AS store_name,
    LATEST_BY_OFFSET(location) AS store_location
FROM stores_stream
GROUP BY store_id
EMIT CHANGES;

-- 5. Stream: Inventory Movements (CDC from PostgreSQL 'inventory_movements' table)
CREATE STREAM IF NOT EXISTS inventory_movements_stream (
    movement_id VARCHAR,
    operation_id VARCHAR,
    store_id VARCHAR,
    product_id VARCHAR,
    movement_type VARCHAR,
    quantity_delta INTEGER,
    occurred_at VARCHAR,
    created_at VARCHAR
) WITH (
    KAFKA_TOPIC = 'inventory.inventory_movements',
    KEY_FORMAT = 'AVRO',
    VALUE_FORMAT = 'AVRO'
);

-- 6. Intermediate Stream Join: Movements + Product Details
CREATE STREAM IF NOT EXISTS sales_with_product_stream
WITH (
    KAFKA_TOPIC = 'ksql.sales_with_products',
    KEY_FORMAT = 'KAFKA',
    VALUE_FORMAT = 'AVRO',
    PARTITIONS = 1
) AS
SELECT 
    m.movement_id AS sale_id,
    m.operation_id,
    m.store_id,
    m.product_id,
    p.sku AS product_sku,
    p.product_name,
    p.category AS product_category,
    ABS(m.quantity_delta) AS quantity_sold,
    m.occurred_at
FROM inventory_movements_stream m
INNER JOIN products_table p ON m.product_id = p.product_id
WHERE m.movement_type = 'sale'
EMIT CHANGES;

-- 7. Full Enriched Stream Join: + Store Details
CREATE STREAM IF NOT EXISTS enriched_sales_stream
WITH (
    KAFKA_TOPIC = 'ksql.enriched_sales',
    KEY_FORMAT = 'KAFKA',
    VALUE_FORMAT = 'AVRO',
    PARTITIONS = 1
) AS
SELECT 
    s.sale_id,
    s.operation_id,
    s.store_id,
    st.store_name,
    st.store_location,
    s.product_id,
    s.product_sku,
    s.product_name,
    s.product_category,
    s.quantity_sold,
    s.occurred_at
FROM sales_with_product_stream s
INNER JOIN stores_table st ON s.store_id = st.store_id
EMIT CHANGES;

-- 8. Continuous Aggregation: Sales Leaderboard by Category (5-minute Tumbling Window)
CREATE TABLE IF NOT EXISTS category_sales_analytics
WITH (
    KAFKA_TOPIC = 'ksql.category_sales_analytics',
    KEY_FORMAT = 'KAFKA',
    VALUE_FORMAT = 'AVRO',
    PARTITIONS = 1
) AS
SELECT 
    product_category,
    COUNT(*) AS total_transactions,
    SUM(quantity_sold) AS total_units_sold
FROM enriched_sales_stream
WINDOW TUMBLING (SIZE 5 MINUTES)
GROUP BY product_category
EMIT CHANGES;

-- 9. Continuous Aggregation: Store Sales Performance (5-minute Tumbling Window)
CREATE TABLE IF NOT EXISTS store_sales_analytics
WITH (
    KAFKA_TOPIC = 'ksql.store_sales_analytics',
    KEY_FORMAT = 'KAFKA',
    VALUE_FORMAT = 'AVRO',
    PARTITIONS = 1
) AS
SELECT 
    store_name,
    COUNT(*) AS total_sales_orders,
    SUM(quantity_sold) AS total_units_sold
FROM enriched_sales_stream
WINDOW TUMBLING (SIZE 5 MINUTES)
GROUP BY store_name
EMIT CHANGES;

-- 10. Stream: Inventory Balances (CDC from PostgreSQL 'inventory_balances' table)
CREATE STREAM IF NOT EXISTS inventory_balances_stream (
    store_id VARCHAR,
    product_id VARCHAR,
    quantity INTEGER,
    version BIGINT,
    updated_at VARCHAR
) WITH (
    KAFKA_TOPIC = 'inventory.inventory_balances',
    KEY_FORMAT = 'AVRO',
    VALUE_FORMAT = 'AVRO'
);

-- 11. Stream Join: Balances + Product Info
CREATE STREAM IF NOT EXISTS balances_with_products_stream
WITH (
    KAFKA_TOPIC = 'ksql.balances_with_products',
    KEY_FORMAT = 'KAFKA',
    VALUE_FORMAT = 'AVRO',
    PARTITIONS = 1
) AS
SELECT 
    b.store_id,
    b.product_id,
    p.sku AS product_sku,
    p.product_name,
    p.category AS product_category,
    b.quantity AS remaining_stock,
    b.version AS balance_version,
    b.updated_at
FROM inventory_balances_stream b
INNER JOIN products_table p ON b.product_id = p.product_id
EMIT CHANGES;

-- 12. Real-Time Critical Low Stock Alert Stream (Stock <= 25 units with Store Name)
CREATE STREAM IF NOT EXISTS low_stock_alerts_stream
WITH (
    KAFKA_TOPIC = 'ksql.low_stock_alerts',
    KEY_FORMAT = 'KAFKA',
    VALUE_FORMAT = 'AVRO',
    PARTITIONS = 1
) AS
SELECT 
    bp.store_id,
    st.store_name,
    bp.product_id,
    bp.product_sku,
    bp.product_name,
    bp.product_category,
    bp.remaining_stock,
    bp.balance_version,
    bp.updated_at
FROM balances_with_products_stream bp
INNER JOIN stores_table st ON bp.store_id = st.store_id
WHERE bp.remaining_stock <= 25
EMIT CHANGES;
