"""Deploy the RetailSync ksqlDB sales analytics topology.

The statements live in confluent/ksql/01_retail_streams.sql (single source of
truth). This script terminates old queries, drops previous objects in
dependency order, then runs every statement of the SQL file through the
ksqlDB REST API.
"""
import json
import os
import re
import sys
import urllib.error
import urllib.request

KSQL_URL = os.environ.get("KSQL_URL", "http://localhost:8088") + "/ksql"
SQL_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "ksql", "01_retail_streams.sql")
HEADERS = {"Content-Type": "application/vnd.ksql.v1+json"}

# Drop order: dependents first. Includes objects of the legacy movement-based
# topology so that a re-run on an old ksqlDB state starts clean.
DROP_TABLES = [
    "CATEGORY_SALES_ANALYTICS", "STORE_SALES_ANALYTICS",
    "ITEM_SALES_WITH_CATEGORY", "ITEM_SALES_WITH_STORE", "ITEM_SALES_WITH_PRODUCT",
    "COMPLETED_ITEM_SALES",
    "ORDERS_TABLE", "ORDER_ITEMS_TABLE", "PRODUCTS_TABLE", "CATEGORIES_TABLE", "STORES_TABLE",
]
DROP_STREAMS = [
    # legacy objects
    "LOW_STOCK_ALERTS_STREAM", "BALANCES_WITH_PRODUCTS_STREAM", "ENRICHED_SALES_STREAM",
    "SALES_WITH_PRODUCT_STREAM", "INVENTORY_BALANCES_STREAM", "INVENTORY_MOVEMENTS_STREAM",
    "PRODUCTS_STREAM", "STORES_STREAM",
    # current base streams
    "ORDERS_CDC", "ORDER_ITEMS_CDC", "PRODUCTS_CDC", "CATEGORIES_CDC", "STORES_CDC",
]


def post(statement):
    payload = {
        "ksql": statement,
        "streamsProperties": {"ksql.streams.auto.offset.reset": "earliest"},
    }
    req = urllib.request.Request(
        KSQL_URL, data=json.dumps(payload).encode("utf-8"), headers=HEADERS
    )
    with urllib.request.urlopen(req, timeout=60) as resp:
        return json.loads(resp.read().decode("utf-8"))


def run_ksql(statement):
    label = statement.strip().splitlines()[0]
    try:
        post(statement)
        print(f"[SUCCESS] {label}")
        return True
    except urllib.error.HTTPError as exc:
        print(f"[ERROR] {label}\n  -> {exc.read().decode('utf-8')}")
        return False


def load_statements(path):
    """Split the SQL file into statements, skipping comments and SET lines."""
    with open(path, encoding="utf-8") as handle:
        text = handle.read()
    text = re.sub(r"--[^\n]*", "", text)
    statements = [s.strip() + ";" for s in text.split(";") if s.strip()]
    return [s for s in statements if not s.upper().startswith("SET ")]


def terminate_queries():
    print("Terminating running queries...")
    try:
        result = post("SHOW QUERIES;")
    except (urllib.error.URLError, OSError) as exc:
        print(f"[WARN] Could not list queries: {exc}")
        return
    for query in (result[0].get("queries", []) if result else []):
        run_ksql(f"TERMINATE {query['id']};")


def main():
    statements = load_statements(SQL_FILE)
    terminate_queries()

    for name in DROP_TABLES:
        run_ksql(f"DROP TABLE IF EXISTS {name} DELETE TOPIC;")
    for name in DROP_STREAMS:
        run_ksql(f"DROP STREAM IF EXISTS {name};")

    print("\nDeploying RetailSync sales analytics topology...")
    failed = [s for s in statements if not run_ksql(s)]
    if failed:
        print(f"\n{len(failed)} statement(s) failed.")
        return 1
    print("\nFinished deploying RetailSync sales analytics topology.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
