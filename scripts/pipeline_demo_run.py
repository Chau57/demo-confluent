"""Drive one batch of business activity through the live pipeline and report each hop.

Source API -> Neon source -> Debezium -> Kafka -> (JDBC sinks | Flink -> serving sinks) -> Neon target -> API.
Requires the backend on 127.0.0.1:8000 and .env pointing at both Neon projects.
"""
from __future__ import annotations

import json
import time
import urllib.error
import urllib.request
import uuid

import psycopg2
from dotenv import dotenv_values

API = "http://127.0.0.1:8000/api"
STORE = "00000000-0000-0000-0000-000000000001"
WAIT_SECONDS = 150

env = dotenv_values(".env")


def _dsn(key: str) -> str:
    return env[key].replace("postgresql+asyncpg://", "postgresql://").split("?")[0] + "?sslmode=require"


src = psycopg2.connect(_dsn("SOURCE_DB_URL"))
tgt = psycopg2.connect(_dsn("DATABASE_URL_UNPOOLED"))
src.autocommit = tgt.autocommit = True


def call(method: str, path: str, body: dict | None = None):
    headers = {"Content-Type": "application/json"}
    if method == "POST":
        headers["Idempotency-Key"] = str(uuid.uuid4())
    req = urllib.request.Request(
        API + path, method=method, headers=headers, data=json.dumps(body).encode() if body is not None else None
    )
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            return resp.status, json.loads(resp.read() or "null")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode()[:200]


def count(conn, table: str) -> int:
    cur = conn.cursor()
    cur.execute(f"select count(*) from {table}")
    return cur.fetchone()[0]


def step(label: str, status: int, expected: tuple[int, ...] = (200, 201)) -> None:
    print(f"  {'OK ' if status in expected else 'ERR'} {label} -> {status}")
    if status not in expected:
        raise SystemExit(f"step failed: {label}")


def inventory_diff() -> list[str]:
    """Compare every inventory row by key, quantity and version, not just the row count."""
    def rows(conn):
        cur = conn.cursor()
        cur.execute("select store_id, product_id, quantity, version from inventory_balances")
        return {(str(r[0]), str(r[1])): (r[2], r[3]) for r in cur.fetchall()}

    source, target = rows(src), rows(tgt)
    out = [f"MISSING in target {k}" for k in sorted(source.keys() - target.keys())]
    out += [f"EXTRA in target   {k}" for k in sorted(target.keys() - source.keys())]
    for k in sorted(source.keys() & target.keys()):
        (sq, sv), (tq, tv) = source[k], target[k]
        if tv < sv:
            out.append(f"LAGGING {k} source v{sv} target v{tv}")
        elif tv > sv:
            out.append(f"AHEAD   {k} source v{sv} target v{tv}")
        elif tq != sq:
            out.append(f"MISMATCH {k} v{sv} source qty {sq} target qty {tq}")
    return out


TABLES = [
    "sales_orders", "sales_order_items", "sales_returns", "sales_return_items",
    "restocks", "stock_transfers", "inventory_balances",
]
SERVING = ["inventory_availability", "low_stock_alerts"]

print("== 1. before")
before = {t: (count(src, t), count(tgt, t)) for t in TABLES}
before_serving = {t: count(tgt, t) for t in SERVING}
for t, (a, b) in before.items():
    print(f"  {t:20} source={a:4} target={b:4}")

print("== 2. business activity through the API (writes to Neon source only)")
_, customers = call("GET", "/customers?limit=1")
customer = customers[0]["customer_id"]
_, products = call("GET", "/products?limit=3")
product, other = products[0]["product_id"], products[1]["product_id"]

# Pick a product close to its low-stock threshold so one order tips it over.
cur = tgt.cursor()
cur.execute(
    "select a.product_id, a.quantity, p.low_stock_threshold from inventory_availability a "
    "join products p using(product_id) where a.store_id=%s and a.quantity > p.low_stock_threshold "
    "order by a.quantity - p.low_stock_threshold limit 1",
    (STORE,),
)
low_pid, qty, threshold = cur.fetchone()
print(f"  low-stock candidate: qty={qty} threshold={threshold}")

s, order = call("POST", "/orders", {"store_id": STORE, "customer_id": customer,
                                    "items": [{"product_id": low_pid, "quantity": qty - threshold + 1}]})
step("create order that crosses the low-stock threshold", s)
s, _ = call("POST", f"/orders/{order['order_id']}/complete")
step("complete order", s)

s, order2 = call("POST", "/orders", {"store_id": STORE, "customer_id": customer,
                                     "items": [{"product_id": other, "quantity": 2}]})
step("create second order", s)
s, _ = call("POST", f"/orders/{order2['order_id']}/complete")
step("complete second order", s)
s, _ = call("POST", f"/orders/{order2['order_id']}/receive")
step("receive second order (delivered)", s)
s, _ = call("POST", f"/orders/{order2['order_id']}/returns",
            {"items": [{"order_item_id": order2["items"][0]["order_item_id"], "quantity": 1, "restockable": True}]})
step("return one item", s)

_, nodes = call("GET", "/stores?node_type=DC")
dc = next((n["store_id"] for n in nodes if n.get("node_type") == "DC"), None)
if dc:
    # Supplier stock enters at the DC only; a store is supplied by a transfer.
    s, _ = call("POST", "/inventory/restocks", {"store_id": dc, "product_id": other, "quantity": 5})
    step("restock the distribution center", s)
    s, rejected = call("POST", "/inventory/restocks", {"store_id": STORE, "product_id": other, "quantity": 5})
    step("direct store restock is rejected", s, expected=(422,))
    s, tr = call("POST", "/transfers", {"from_node_id": dc, "to_node_id": STORE, "product_id": products[2]["product_id"], "quantity": 3})
    step("create stock transfer", s)
    s, _ = call("POST", f"/transfers/{tr['transfer_id']}/ship")
    step("ship transfer", s)
    s, _ = call("POST", f"/transfers/{tr['transfer_id']}/receive")
    step("receive transfer", s)

print(f"== 3. waiting up to {WAIT_SECONDS}s for replication and Flink")
deadline = time.time() + WAIT_SECONDS
while True:
    now = {t: (count(src, t), count(tgt, t)) for t in TABLES}
    replicated = all(a == b for a, b in now.values()) and not inventory_diff()
    cur = tgt.cursor()
    cur.execute("select count(*) from low_stock_alerts where product_id=%s", (low_pid,))
    alert = cur.fetchone()[0] > 0
    if (replicated and alert) or time.time() > deadline:
        break
    time.sleep(10)

print("== 4. result")
ok = True
diff = inventory_diff()
print(f"  {'OK ' if not diff else 'ERR'} inventory_balances key/quantity/version identical in source and target")
for line in diff[:10]:
    print(f"      {line}")
ok &= not diff
for t, (a, b) in now.items():
    match = a == b
    ok &= match
    print(f"  {'OK ' if match else 'ERR'} {t:20} source={a:4} target={b:4}  (+{a - before[t][0]} new)")
cur = tgt.cursor()
for t in SERVING:
    cur.execute(f"select count(*) from {t}")
    n = cur.fetchone()[0]
    print(f"  serving {t:26} {before_serving[t]} -> {n}")
print(f"  {'OK ' if alert else 'ERR'} low_stock_alerts has a row for the product that crossed its threshold")
ok &= alert

s, alerts = call("GET", "/inventory/alerts")
print(f"  API /inventory/alerts -> {s}, {len(alerts) if isinstance(alerts, list) else '?'} alert(s)")
print("RESULT:", "PASS" if ok else "FAIL")
raise SystemExit(0 if ok else 1)
