"""Deterministic, repeatable RetailSync demo data."""
from __future__ import annotations
import os, random, sys, uuid
import psycopg2
import psycopg2.extras

NAMESPACE = uuid.UUID("7f58422d-3af2-4bc6-8c76-618ddba75b30")
CATEGORIES = ["HOME", "KITCHEN", "OFFICE", "LIFESTYLE", "GIFT"]
# (store_id, code, name, location, node_type). The distribution center stays last so the
# seeded random balances of the stores above do not change.
STORES = [
    ("00000000-0000-0000-0000-000000000001", "HCM-01", "Ho Chi Minh Flagship", "District 1", "STORE"),
    ("00000000-0000-0000-0000-000000000002", "HN-01", "Hanoi Central", "Hoan Kiem", "STORE"),
    ("00000000-0000-0000-0000-000000000003", "DN-01", "Da Nang Riverside", "Hai Chau", "STORE"),
    ("00000000-0000-0000-0000-000000000004", "DC-HCM", "Ho Chi Minh Distribution Center", "Thu Duc", "DC"),
]
TIERS = [("BRONZE", 0, 499), ("SILVER", 500, 1499), ("GOLD", 1500, None)]


def stable_id(kind: str, value: str) -> str:
    return str(uuid.uuid5(NAMESPACE, f"{kind}:{value}"))


def connection():
    url = os.getenv("SOURCE_DB_URL")
    if not url:
        sys.exit("SOURCE_DB_URL is required")
    return psycopg2.connect(url.replace("postgresql+asyncpg://", "postgresql://"))


def main() -> None:
    conn = connection()
    try:
        with conn.cursor() as cur:
            categories = [(stable_id("category", name), name) for name in CATEGORIES]
            psycopg2.extras.execute_values(cur, "INSERT INTO categories(category_id,name) VALUES %s ON CONFLICT(name) DO NOTHING", categories)
            psycopg2.extras.execute_values(cur, "INSERT INTO stores(store_id,code,name,location,node_type) VALUES %s ON CONFLICT(code) DO UPDATE SET name=EXCLUDED.name,location=EXCLUDED.location,node_type=EXCLUDED.node_type,active=TRUE", STORES)
            tiers = [(stable_id("tier", name), name, low, high) for name, low, high in TIERS]
            psycopg2.extras.execute_values(cur, "INSERT INTO loyalty_tiers(tier_id,name,min_points,max_points) VALUES %s ON CONFLICT(name) DO UPDATE SET min_points=EXCLUDED.min_points,max_points=EXCLUDED.max_points", tiers)
            category_ids = {name: stable_id("category", name) for name in CATEGORIES}
            products = []
            for number in range(1, 201):
                category = CATEGORIES[(number - 1) % len(CATEGORIES)]
                products.append((stable_id("product", str(number)), f"RS-{number:04d}", category_ids[category], f"{category.title()} Essential {number:03d}", 25000 + number * 5000, 10 + number % 11))
            psycopg2.extras.execute_values(cur, "INSERT INTO products(product_id,sku,category_id,name,unit_price,low_stock_threshold) VALUES %s ON CONFLICT(sku) DO UPDATE SET category_id=EXCLUDED.category_id,name=EXCLUDED.name,unit_price=EXCLUDED.unit_price,low_stock_threshold=EXCLUDED.low_stock_threshold,active=TRUE", products)
            customers = [(stable_id("customer", str(n)), f"customer{n:03d}@retailsync.local", f"+8490{n:07d}", f"Demo Customer {n:03d}") for n in range(1, 101)]
            psycopg2.extras.execute_values(cur, "INSERT INTO customers(customer_id,email,phone,name) VALUES %s ON CONFLICT(email) DO UPDATE SET phone=EXCLUDED.phone,name=EXCLUDED.name,active=TRUE", customers)
            random.seed(42)
            balances = [
                (store_id, product_id, random.randint(2000, 5000) if node_type == "DC" else random.randint(20, 250))
                for store_id, *_, node_type in STORES for product_id, *_ in products
            ]
            psycopg2.extras.execute_values(cur, "INSERT INTO inventory_balances(store_id,product_id,quantity) VALUES %s ON CONFLICT(store_id,product_id) DO NOTHING", balances)
        conn.commit()
        print("Seed complete: 5 categories, 3 stores + 1 distribution center, 200 products, 100 customers, 800 balances")
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


if __name__ == "__main__":
    main()
