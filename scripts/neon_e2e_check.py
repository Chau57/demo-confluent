"""End-to-end check of the Neon-backed API: write via HTTP, verify rows in Neon via a direct connection.

Usage: python scripts/neon_e2e_check.py   (backend on 127.0.0.1:8000; SOURCE_DB_URL in .env)
"""
import json
import os
import sys
import urllib.request
import uuid
from pathlib import Path

import psycopg2

BASE = "http://127.0.0.1:8000/api"
STORE = "00000000-0000-0000-0000-000000000001"


def load_env() -> None:
    """Orders are written to the SOURCE DB, so verify against SOURCE_DB_URL (psycopg2 form)."""
    for line in (Path(__file__).resolve().parents[1] / ".env").read_text(encoding="utf-8").splitlines():
        if line.startswith("SOURCE_DB_URL="):
            url = line.split("=", 1)[1].strip().strip('"')
            os.environ["SOURCE_DB_URL"] = url.replace("postgresql+asyncpg://", "postgresql://")


def call(method: str, path: str, body: dict | None = None, key: str | None = None):
    headers = {"Content-Type": "application/json"}
    if key:
        headers["Idempotency-Key"] = key
    req = urllib.request.Request(
        BASE + path, method=method, headers=headers,
        data=json.dumps(body).encode() if body is not None else None,
    )
    with urllib.request.urlopen(req, timeout=30) as resp:  # noqa: S310 - fixed localhost URL
        return resp.status, json.loads(resp.read())


def qty(cur, product_id: str) -> int:
    cur.execute("SELECT quantity FROM inventory_balances WHERE store_id=%s AND product_id=%s", (STORE, product_id))
    return cur.fetchone()[0]


def main() -> int:
    load_env()
    conn = psycopg2.connect(os.environ["SOURCE_DB_URL"])
    conn.autocommit = True
    cur = conn.cursor()
    cur.execute("SELECT current_database(), current_user")
    print("Neon connection:", cur.fetchone())

    _, products = call("GET", "/products?limit=1")
    pid = products[0]["product_id"]
    before = qty(cur, pid)

    status, order = call("POST", "/orders", {"store_id": STORE, "items": [{"product_id": pid, "quantity": 2}]}, f"neon-e2e-{uuid.uuid4()}")
    print("POST /orders ->", status, order["status"], order["order_id"])
    status, done = call("POST", f"/orders/{order['order_id']}/complete", None, f"neon-e2e-{uuid.uuid4()}")
    print("POST /orders/{id}/complete ->", status)
    _, fetched = call("GET", f"/orders/{order['order_id']}")
    after = qty(cur, pid)

    cur.execute("SELECT status FROM sales_orders WHERE order_id=%s", (order["order_id"],))
    db_status = cur.fetchone()[0]
    print(f"GET order status={fetched['status']} | Neon sales_orders.status={db_status}")
    print(f"inventory {before} -> {after}")

    ok = fetched["status"] == db_status and after == before - 2
    print("RESULT:", "PASS" if ok else "FAIL")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
