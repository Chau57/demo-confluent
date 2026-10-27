"""
db/seeds/seed.py
─────────────────
Seed the source PostgreSQL database with:
  - 3 stores (fixed UUIDs — deterministic across environments)
  - 200 products from data/processed/products.csv
  - 600 inventory_balances (3 stores × 200 products, random.seed(42))

Idempotent: uses INSERT … ON CONFLICT DO NOTHING throughout.

Usage
  SOURCE_DB_URL=postgresql://retail_user:retail_pass@localhost:5432/retail_source \
  python db/seeds/seed.py
"""

import os
import random
import sys
from pathlib import Path

import pandas as pd
import psycopg2
import psycopg2.extras

# ── Fixed store definitions ───────────────────────────────────────────────────
STORES = [
    {
        "store_id": "00000000-0000-0000-0000-000000000001",
        "store_name": "London Flagship",
        "location": "London, UK",
    },
    {
        "store_id": "00000000-0000-0000-0000-000000000002",
        "store_name": "Manchester North",
        "location": "Manchester, UK",
    },
    {
        "store_id": "00000000-0000-0000-0000-000000000003",
        "store_name": "Birmingham Central",
        "location": "Birmingham, UK",
    },
]

# seed.py lives at db/seeds/seed.py — go up two levels to reach project root
ROOT = Path(__file__).resolve().parent.parent.parent
PRODUCTS_CSV = ROOT / "data" / "processed" / "products.csv"


def get_connection() -> psycopg2.extensions.connection:
    url = os.environ.get("SOURCE_DB_URL")
    if not url:
        sys.exit(
            "[ERROR] SOURCE_DB_URL environment variable is not set.\n"
            "Example: export SOURCE_DB_URL=postgresql://retail_user:retail_pass@localhost:5432/retail_source"
        )
    # psycopg2 doesn't accept postgresql+asyncpg:// scheme
    url = url.replace("postgresql+asyncpg://", "postgresql://")
    return psycopg2.connect(url)


def seed_stores(cur: psycopg2.extensions.cursor) -> int:
    inserted = 0
    for store in STORES:
        cur.execute(
            """
            INSERT INTO stores (store_id, store_name, location, created_at)
            VALUES (%s, %s, %s, NOW())
            ON CONFLICT DO NOTHING
            """,
            (store["store_id"], store["store_name"], store["location"]),
        )
        inserted += cur.rowcount
    return inserted


def seed_products(cur: psycopg2.extensions.cursor) -> tuple[int, list[str]]:
    if not PRODUCTS_CSV.exists():
        sys.exit(
            f"[ERROR] {PRODUCTS_CSV} not found.\n"
            "Run: python scripts/ingest_uci_dataset.py"
        )
    df = pd.read_csv(PRODUCTS_CSV, dtype=str)
    required = {"product_id", "sku", "name", "category", "unit_price"}
    if not required.issubset(df.columns):
        sys.exit(f"[ERROR] products.csv missing columns: {required - set(df.columns)}")

    rows = [
        (row["product_id"], row["sku"], row["name"], row["category"], float(row["unit_price"]))
        for _, row in df.iterrows()
    ]
    psycopg2.extras.execute_values(
        cur,
        """
        INSERT INTO products (product_id, sku, name, category, unit_price, created_at)
        VALUES %s
        ON CONFLICT DO NOTHING
        """,
        rows,
        template="(%s, %s, %s, %s, %s, NOW())",
    )
    product_ids = [r[0] for r in rows]
    return cur.rowcount, product_ids


def seed_balances(
    cur: psycopg2.extensions.cursor,
    product_ids: list[str],
) -> int:
    random.seed(42)  # reproducible opening stock
    balance_rows = []
    for store in STORES:
        for product_id in product_ids:
            qty = random.randint(50, 500)
            balance_rows.append((store["store_id"], product_id, qty))

    psycopg2.extras.execute_values(
        cur,
        """
        INSERT INTO inventory_balances (store_id, product_id, quantity, version, updated_at)
        VALUES %s
        ON CONFLICT DO NOTHING
        """,
        balance_rows,
        template="(%s, %s, %s, 1, NOW())",
    )
    return cur.rowcount


def main() -> None:
    print("Connecting to source DB …")
    conn = get_connection()
    conn.autocommit = False
    cur = conn.cursor()

    try:
        print("  Seeding stores …")
        stores_inserted = seed_stores(cur)

        print("  Seeding products …")
        products_inserted, product_ids = seed_products(cur)

        print("  Seeding inventory balances …")
        balances_inserted = seed_balances(cur, product_ids)

        conn.commit()
        print(
            f"\nSeed complete:\n"
            f"  stores inserted:   {stores_inserted}\n"
            f"  products inserted: {products_inserted}\n"
            f"  balances inserted: {balances_inserted}\n"
            f"  (0 = already existed, idempotent re-run)"
        )

    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()
        conn.close()


if __name__ == "__main__":
    main()
