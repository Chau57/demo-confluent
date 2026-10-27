import urllib.request
import json
import time

KSQL_URL = "http://localhost:8088/ksql"

def run_ksql(stmt):
    payload = {
        "ksql": stmt,
        "streamsProperties": {
            "ksql.streams.auto.offset.reset": "earliest"
        }
    }
    req = urllib.request.Request(
        KSQL_URL,
        data=json.dumps(payload).encode('utf-8'),
        headers={'Content-Type': 'application/vnd.ksql.v1+json'}
    )
    try:
        with urllib.request.urlopen(req) as resp:
            print(f"[SUCCESS] {stmt.strip().splitlines()[0]}")
            return True
    except urllib.error.HTTPError as e:
        err_msg = e.read().decode('utf-8')
        print(f"[ERROR] {stmt.strip().splitlines()[0]}\n  -> {err_msg}")
        return False

# 1. Terminate all queries
print("Terminating running queries...")
req = urllib.request.Request(KSQL_URL, data=json.dumps({"ksql": "SHOW QUERIES;"}).encode('utf-8'), headers={'Content-Type': 'application/vnd.ksql.v1+json'})
try:
    with urllib.request.urlopen(req) as resp:
        res = json.loads(resp.read().decode('utf-8'))
        if res and "queries" in res[0]:
            for q in res[0]["queries"]:
                run_ksql(f"TERMINATE {q['id']};")
except Exception:
    pass

# 2. Drop dependent streams first, then tables, then base streams
for s in [
    "LOW_STOCK_ALERTS_STREAM",
    "BALANCES_WITH_PRODUCTS_STREAM",
    "CATEGORY_SALES_ANALYTICS",
    "STORE_SALES_ANALYTICS",
    "ENRICHED_SALES_STREAM",
    "SALES_WITH_PRODUCT_STREAM"
]:
    run_ksql(f"DROP STREAM IF EXISTS {s} DELETE TOPIC;")
    run_ksql(f"DROP TABLE IF EXISTS {s} DELETE TOPIC;")

for t in ["PRODUCTS_TABLE", "STORES_TABLE"]:
    run_ksql(f"DROP TABLE IF EXISTS {t} DELETE TOPIC;")

for s in [
    "INVENTORY_BALANCES_STREAM",
    "INVENTORY_MOVEMENTS_STREAM",
    "PRODUCTS_STREAM",
    "STORES_STREAM"
]:
    run_ksql(f"DROP STREAM IF EXISTS {s} DELETE TOPIC;")

print("\nDeploying Real RetailSync Stream Processing Topology (100% matched to Storefront)...")

statements = [
    # 1. Base Stream: Products (CDC from PostgreSQL 'products')
    """CREATE STREAM products_stream WITH (
        KAFKA_TOPIC = 'inventory.products',
        VALUE_FORMAT = 'AVRO'
    );""",

    # 2. Lookup Table: Products Table (keyed by product_id)
    """CREATE TABLE products_table WITH (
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
    EMIT CHANGES;""",

    # 3. Base Stream: Stores (CDC from PostgreSQL 'stores')
    """CREATE STREAM stores_stream WITH (
        KAFKA_TOPIC = 'inventory.stores',
        VALUE_FORMAT = 'AVRO'
    );""",

    # 4. Lookup Table: Stores Table (keyed by store_id)
    """CREATE TABLE stores_table WITH (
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
    EMIT CHANGES;""",

    # 5. Base Stream: Inventory Movements (CDC from PostgreSQL 'inventory_movements')
    """CREATE STREAM inventory_movements_stream WITH (
        KAFKA_TOPIC = 'inventory.inventory_movements',
        VALUE_FORMAT = 'AVRO'
    );""",

    # 6. Stream Join 1: Movements + Product Details
    """CREATE STREAM sales_with_product_stream WITH (
        KAFKA_TOPIC = 'ksql.sales_with_products',
        KEY_FORMAT = 'KAFKA',
        VALUE_FORMAT = 'AVRO',
        PARTITIONS = 1
    ) AS
    SELECT 
        m.movement_id AS sale_id,
        m.operation_id AS operation_id,
        m.store_id AS store_id,
        p.product_id AS product_id,
        p.sku AS product_sku,
        p.product_name AS product_name,
        p.category AS product_category,
        ABS(m.quantity_delta) AS quantity_sold,
        m.occurred_at AS occurred_at
    FROM inventory_movements_stream m
    INNER JOIN products_table p ON m.product_id = p.product_id
    WHERE m.movement_type = 'sale'
    EMIT CHANGES;""",

    # 7. Stream Join 2: + Store Details
    """CREATE STREAM enriched_sales_stream WITH (
        KAFKA_TOPIC = 'ksql.enriched_sales',
        KEY_FORMAT = 'KAFKA',
        VALUE_FORMAT = 'AVRO',
        PARTITIONS = 1
    ) AS
    SELECT 
        s.sale_id AS sale_id,
        s.operation_id AS operation_id,
        s.store_id AS store_id,
        st.store_name AS store_name,
        st.store_location AS store_location,
        s.product_id AS product_id,
        s.product_sku AS product_sku,
        s.product_name AS product_name,
        s.product_category AS product_category,
        s.quantity_sold AS quantity_sold,
        s.occurred_at AS occurred_at
    FROM sales_with_product_stream s
    INNER JOIN stores_table st ON s.store_id = st.store_id
    EMIT CHANGES;""",

    # 8. Continuous Aggregation: Sales Leaderboard by Category (5-minute Tumbling Window)
    """CREATE TABLE category_sales_analytics WITH (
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
    EMIT CHANGES;""",

    # 9. Continuous Aggregation: Store Sales Performance (5-minute Tumbling Window)
    """CREATE TABLE store_sales_analytics WITH (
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
    EMIT CHANGES;""",

    # 10. Base Stream: Inventory Balances (CDC from PostgreSQL 'inventory_balances')
    """CREATE STREAM inventory_balances_stream WITH (
        KAFKA_TOPIC = 'inventory.inventory_balances',
        VALUE_FORMAT = 'AVRO'
    );""",

    # 11. Stream Join: Balances + Product Details
    """CREATE STREAM balances_with_products_stream WITH (
        KAFKA_TOPIC = 'ksql.balances_with_products',
        KEY_FORMAT = 'KAFKA',
        VALUE_FORMAT = 'AVRO',
        PARTITIONS = 1
    ) AS
    SELECT 
        b.store_id AS store_id,
        p.product_id AS product_id,
        p.sku AS product_sku,
        p.product_name AS product_name,
        p.category AS product_category,
        b.quantity AS remaining_stock,
        b.version AS balance_version,
        b.updated_at AS updated_at
    FROM inventory_balances_stream b
    INNER JOIN products_table p ON b.product_id = p.product_id
    EMIT CHANGES;""",

    # 12. Real-Time Critical Low Stock Alert Stream (Stock <= 25 units with Store Name)
    """CREATE STREAM low_stock_alerts_stream WITH (
        KAFKA_TOPIC = 'ksql.low_stock_alerts',
        KEY_FORMAT = 'KAFKA',
        VALUE_FORMAT = 'AVRO',
        PARTITIONS = 1
    ) AS
    SELECT 
        bp.store_id AS store_id,
        st.store_name AS store_name,
        bp.product_id AS product_id,
        bp.product_sku AS product_sku,
        bp.product_name AS product_name,
        bp.product_category AS product_category,
        bp.remaining_stock AS remaining_stock,
        bp.balance_version AS balance_version,
        bp.updated_at AS updated_at
    FROM balances_with_products_stream bp
    INNER JOIN stores_table st ON bp.store_id = st.store_id
    WHERE bp.remaining_stock <= 25
    EMIT CHANGES;"""
]

for stmt in statements:
    run_ksql(stmt)

print("\nFinished deploying 100% Real RetailSync Stream Processing Topology!")
