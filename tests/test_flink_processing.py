from __future__ import annotations

import json
from pathlib import Path
import pytest

ROOT = Path(__file__).resolve().parents[1]
FLINK_DIR = ROOT / "confluent" / "flink"
CONNECTORS_DIR = ROOT / "confluent" / "connectors"


def source(path: str) -> str:
    return (ROOT / path).read_text(encoding="utf-8")


def test_inventory_availability_sql_logic() -> None:
    sql = source("confluent/flink/01_inventory_availability.sql")
    assert "retailsync.cdc.inventory_balances" in sql
    assert "retailsync.cdc.products" in sql
    assert "inventory.availability" in sql
    assert "OUT_OF_STOCK" in sql
    assert "LOW_STOCK" in sql
    assert "IN_STOCK" in sql
    assert "low_stock_threshold" in sql
    assert "PRIMARY KEY (store_id, product_id)" in sql
    assert "'connector' = 'upsert-kafka'" in sql


def test_low_stock_alerts_sql_logic() -> None:
    for path in ("confluent/flink/02_low_stock_alerts.sql", "confluent/flink-cloud/02_low_stock_alerts.sql"):
        sql = source(path)
        assert "inventory.low_stock_alerts" in sql
        assert "WHERE b.quantity <= COALESCE(p.low_stock_threshold, 10)" in sql
        assert "old_status" in sql
        assert "new_status" in sql
        # Current state keyed by (store, product): the inventory version must not be part of the key,
        # otherwise every further sale below the threshold creates a new "alert".
        assert "CONCAT(b.store_id, ':', b.product_id) AS alert_id" in sql
        assert "AS STRING)) AS alert_id" not in sql
        # No fabricated previous status.
        assert "'IN_STOCK' AS old_status" not in sql


def test_replenishment_requests_sql_logic() -> None:
    for path in ("confluent/flink/04_replenishment_requests.sql", "confluent/flink-cloud/04_replenishment_requests.sql"):
        sql = source(path)
        assert "retailsync.cdc.inventory_balances" in sql
        assert "retailsync.cdc.stores" in sql
        assert "retailsync.cdc.products" in sql
        assert "replenishment.requests" in sql
        assert "node_type = 'STORE'" in sql and "node_type = 'DC'" in sql
        assert "b.quantity <= p.low_stock_threshold" in sql
        assert "d.quantity > 0" in sql
        # Same business rules as request_transfer(): all three entities must be active.
        for rule in ("s.active = TRUE", "dc.active = TRUE", "p.active = TRUE"):
            assert rule in sql, rule
        assert "LEAST(2 * p.low_stock_threshold - b.quantity, d.quantity)" in sql
        # Keyed by (store, product) so a replenished store's row is retracted, not appended per version.
        assert "PRIMARY KEY (to_store_id, product_id)" in sql
        assert "alert_id" not in sql.replace("low_stock_alerts", "")


def test_serving_sink_connector_configs() -> None:
    avail_cfg = json.loads(source("confluent/connectors/serving-sink-inventory-availability.json"))["config"]
    assert avail_cfg["topics"] == "inventory.availability"
    assert avail_cfg["table.name.format"] == "inventory_availability"
    assert avail_cfg["insert.mode"] == "upsert"
    assert avail_cfg["pk.fields"] == "store_id,product_id"

    alerts_cfg = json.loads(source("confluent/connectors/serving-sink-low-stock-alerts.json"))["config"]
    assert alerts_cfg["topics"] == "inventory.low_stock_alerts"
    assert alerts_cfg["table.name.format"] == "low_stock_alerts"
    assert alerts_cfg["pk.fields"] == "alert_id"


def test_serving_schema_and_models() -> None:
    schema_sql = source("db/migrations/004_serving_schema.sql")
    for tbl in ("inventory_availability", "low_stock_alerts"):
        assert f"CREATE TABLE IF NOT EXISTS {tbl}" in schema_sql

    models_py = source("backend/models.py")
    assert "class InventoryAvailability" in models_py
    assert "class LowStockAlert" in models_py

    serving_py = source("backend/routers/serving.py")
    assert "/inventory/availability" in serving_py
    assert "/inventory/alerts" in serving_py


def test_flink_lifecycle_and_deployment_scripts() -> None:
    deploy_sh = source("confluent/scripts/deploy_flink_jobs.sh")
    deploy_ps1 = source("confluent/scripts/deploy_flink_jobs.ps1")
    lifecycle_sh = source("confluent/scripts/flink_lifecycle.sh")

    for file in (
        "01_inventory_availability.sql", "02_low_stock_alerts.sql",
        "04_replenishment_requests.sql",
    ):
        assert file in deploy_sh
        assert file in deploy_ps1

    assert "jobs/overview" in lifecycle_sh
    assert "deploy_flink_jobs.sh" in lifecycle_sh
