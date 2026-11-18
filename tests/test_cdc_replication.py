from __future__ import annotations

import json
import os
import subprocess
import time
import urllib.request
import uuid
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
CONNECTORS = ROOT / "confluent" / "connectors"
TABLES = {
    "categories": "category_id",
    "products": "product_id",
    "stores": "store_id",
    "customers": "customer_id",
    "inventory_balances": "store_id,product_id",
    "restocks": "restock_id",
    "stock_transfers": "transfer_id",
    "sales_orders": "order_id",
    "sales_order_items": "order_item_id",
    "sales_returns": "return_id",
    "sales_return_items": "return_item_id",
}


def load(name: str) -> dict:
    return json.loads((CONNECTORS / name).read_text(encoding="utf-8"))


REFERENCE_TABLES = {"categories", "products", "stores", "customers"}


def test_sources_have_exact_retailsync_allowlist_and_envelope_contract() -> None:
    reference = load("debezium-reference.json")["config"]
    transactions = load("debezium-transactions.json")["config"]
    listed = [set(c["table.include.list"].split(",")) for c in (reference, transactions)]
    assert listed[0] == {f"public.{t}" for t in REFERENCE_TABLES}
    assert listed[1] == {f"public.{t}" for t in TABLES if t not in REFERENCE_TABLES}
    assert listed[0].isdisjoint(listed[1])
    assert listed[0] | listed[1] == {f"public.{table}" for table in TABLES}
    # Each connector owns its own slot, publication and logical-server prefix.
    for key in ("slot.name", "publication.name", "topic.prefix"):
        assert reference[key] != transactions[key], key
    for config in (reference, transactions):
        assert config["plugin.name"] == "pgoutput"
        assert config["publication.autocreate.mode"] == "disabled"
        assert config["transforms"] == "reroute"
        assert config["transforms.reroute.topic.replacement"] == "retailsync.cdc.$1"
        assert "unwrap" not in config["transforms"]
        assert config["tombstones.on.delete"] == "true"


def test_every_table_has_avro_idempotent_hard_delete_sink() -> None:
    sinks = [load(path.name)["config"] for path in CONNECTORS.glob("jdbc-sink-*.json")]
    by_topic = {config["topics"]: config for config in sinks}
    assert set(by_topic) == {f"retailsync.cdc.{table}" for table in TABLES}
    for table, key in TABLES.items():
        config = by_topic[f"retailsync.cdc.{table}"]
        assert config["table.name.format"] == table
        assert config["insert.mode"] == "upsert"
        assert config["pk.mode"] == "record_key"
        assert config["pk.fields"] == key
        assert config["delete.enabled"] == "true"
        assert config["auto.create"] == "false"
        assert config["auto.evolve"] == "false"
        assert config["transforms"] == "unwrap"
        assert config["transforms.unwrap.drop.tombstones"] == "false"
        assert config["transforms.unwrap.delete.handling.mode"] == "none"
        assert config["key.converter"].endswith("AvroConverter")
        assert config["value.converter"].endswith("AvroConverter")


def test_roles_and_cleanup_are_narrowly_scoped() -> None:
    source_role = (ROOT / "confluent" / "01_source_replication_user.sql").read_text(encoding="utf-8")
    target_role = (ROOT / "confluent" / "02_target_write_user.sql").read_text(encoding="utf-8")
    lifecycle = (ROOT / "confluent" / "scripts" / "cdc_lifecycle.sh").read_text(encoding="utf-8")
    assert "ALL TABLES IN SCHEMA" not in source_role
    assert "ALTER DEFAULT PRIVILEGES" not in source_role
    assert "ALL TABLES IN SCHEMA" not in target_role
    assert "DELETE, TRUNCATE" not in target_role
    assert "delete-retailsync-cdc-topics" in lifecycle
    for table in TABLES:
        assert f"retailsync.cdc.{table}" in lifecycle


LIVE = os.getenv("RETAILSYNC_CDC_LIVE") == "1"
pytestmark_live = pytest.mark.skipif(not LIVE, reason="set RETAILSYNC_CDC_LIVE=1 for Docker CDC acceptance tests")


def psql(container: str, database: str, sql: str) -> str:
    result = subprocess.run(
        ["docker", "exec", container, "psql", "-U", "retail_user", "-d", database, "-At", "-v", "ON_ERROR_STOP=1", "-c", sql],
        check=False,
        capture_output=True,
        text=True,
    )
    if result.returncode:
        pytest.fail(f"psql failed in {container}: {result.stderr.strip()}", pytrace=False)
    return result.stdout.strip()


def wait_target(sql: str, expected: str, timeout: float = 45) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if psql("retail-confluent-target-db", "retail_confluent_target", sql) == expected:
            return
        time.sleep(0.5)
    raise AssertionError(f"target did not converge: {sql}")


@pytest.mark.skipif(not LIVE, reason="set RETAILSYNC_CDC_LIVE=1 for Docker CDC acceptance tests")
def test_live_snapshot_mutation_delete_restart_and_duplicate_delivery() -> None:
    for table, key in TABLES.items():
        count = f"select count(*) from {table}"
        assert psql("retail-source-db", "retail_source", count) == psql(
            "retail-confluent-target-db", "retail_confluent_target", count
        ), table

    category_id, store_id, product_id = (str(uuid.uuid4()) for _ in range(3))
    sku = f"cdc-{product_id[:8]}"
    code = f"C{store_id[:8]}"
    source = "retail-source-db"
    db = "retail_source"
    try:
        psql(source, db, f"insert into categories(category_id,name) values ('{category_id}','CDC {category_id}')")
        psql(source, db, f"insert into stores(store_id,code,name) values ('{store_id}','{code}','CDC Store')")
        psql(source, db, f"insert into products(product_id,sku,category_id,name,unit_price) values ('{product_id}','{sku}','{category_id}','CDC Product',1000)")
        psql(source, db, f"insert into inventory_balances(store_id,product_id,quantity,version) values ('{store_id}','{product_id}',5,1)")
        row = f"select quantity||'|'||version from inventory_balances where store_id='{store_id}' and product_id='{product_id}'"
        wait_target(row, "5|1")

        # Two same-key deliveries must still leave one current row.
        psql(source, db, f"update inventory_balances set quantity=8,version=2 where store_id='{store_id}' and product_id='{product_id}'")
        psql(source, db, f"update inventory_balances set quantity=8,version=2 where store_id='{store_id}' and product_id='{product_id}'")
        wait_target(row, "8|2")
        wait_target(f"select count(*) from inventory_balances where store_id='{store_id}' and product_id='{product_id}'", "1")

        urllib.request.urlopen(
            urllib.request.Request(
                "http://localhost:8083/connectors/retailsync-debezium-transactions/restart?includeTasks=true&onlyFailed=false",
                method="POST",
            ),
            timeout=10,
        ).read()
        wait_target(row, "8|2")

        psql(source, db, f"delete from inventory_balances where store_id='{store_id}' and product_id='{product_id}'")
        wait_target(f"select count(*) from inventory_balances where store_id='{store_id}' and product_id='{product_id}'", "0")
    finally:
        psql(source, db, f"delete from inventory_balances where store_id='{store_id}' and product_id='{product_id}'")
        psql(source, db, f"delete from products where product_id='{product_id}'")
        psql(source, db, f"delete from stores where store_id='{store_id}'")
        psql(source, db, f"delete from categories where category_id='{category_id}'")
