"""Tests for the /admin pipeline demo: comparison logic, route wiring and static assets."""
from __future__ import annotations

import asyncio
import os
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]
BACKEND = ROOT / "backend"
os.environ.setdefault("SOURCE_DB_URL", "postgresql+asyncpg://u:p@127.0.0.1:1/none")
if str(BACKEND) not in sys.path:
    sys.path.insert(0, str(BACKEND))

from sqlalchemy.exc import OperationalError  # noqa: E402

from app.services import comparison  # noqa: E402

STORE = uuid.uuid4()
P1, P2 = uuid.uuid4(), uuid.uuid4()
NOW = datetime.now(timezone.utc)


class FakeResult:
    def __init__(self, rows):
        self._rows = rows

    def all(self):
        return self._rows


class FakeSession:
    """Returns queued result sets in call order; an Exception instance is raised instead."""

    def __init__(self, *results):
        self._results = list(results)
        self.rollbacks = 0

    async def execute(self, _stmt):
        item = self._results.pop(0)
        if isinstance(item, Exception):
            raise item
        return FakeResult(item)

    async def rollback(self):
        self.rollbacks += 1


def source_rows():
    return [
        SimpleNamespace(product_id=P1, sku="A1", name="Alpha", quantity=7, version=3, updated_at=NOW),
        SimpleNamespace(product_id=P2, sku="B2", name="Beta", quantity=5, version=1, updated_at=NOW),
    ]


def replica_rows(p1_version=3, p1_qty=7):
    return [
        SimpleNamespace(product_id=P1, quantity=p1_qty, version=p1_version),
        SimpleNamespace(product_id=P2, quantity=5, version=1),
    ]


def serving_rows(p1_version=3):
    return [
        SimpleNamespace(product_id=P1, quantity=7, status="IN_STOCK", source_version=p1_version, as_of=NOW),
        SimpleNamespace(product_id=P2, quantity=5, status="IN_STOCK", source_version=1, as_of=NOW),
    ]


def run(coro):
    return asyncio.run(coro)


def test_layer_ok_requires_same_version_and_quantity() -> None:
    assert comparison._layer_ok(3, 7, 3, 7)
    assert not comparison._layer_ok(2, 9, 3, 7)      # behind
    assert not comparison._layer_ok(3, 8, 3, 7)      # same version, different quantity
    # A newer downstream version proves nothing about the quantity, so it is not "ok" by itself.
    assert not comparison._layer_ok(4, 1, 3, 7)


def test_layer_status_distinguishes_late_from_wrong() -> None:
    assert comparison.layer_status(3, 7, 3, 7) == "SYNCED"
    assert comparison.layer_status(2, 9, 3, 7) == "LAGGING"
    assert comparison.layer_status(3, 8, 3, 7) == "MISMATCH"
    assert comparison.layer_status(4, 1, 3, 7) == "AHEAD"


def test_same_version_different_quantity_is_a_mismatch_not_a_pass() -> None:
    result = run(comparison.compare_inventory(
        FakeSession(source_rows()), FakeSession(replica_rows(p1_qty=9), serving_rows()), STORE))
    first = result.rows[0]
    assert first.replica_status == "MISMATCH" and first.replica_ok is False
    assert result.summary.replica_synced == 1


def test_missing_and_lagging_rows_get_their_own_status() -> None:
    result = run(comparison.compare_inventory(
        FakeSession(source_rows()),
        FakeSession(replica_rows(p1_version=2)[:1], serving_rows()[:1]), STORE))
    assert result.rows[0].replica_status == "LAGGING"
    assert result.rows[1].replica_status == "MISSING" and result.rows[1].serving_status == "MISSING"


def test_a_row_only_in_the_target_is_reported_as_extra() -> None:
    ghost = uuid.uuid4()
    replica = replica_rows() + [SimpleNamespace(product_id=ghost, quantity=1, version=1)]
    result = run(comparison.compare_inventory(
        FakeSession(source_rows()), FakeSession(replica, serving_rows()), STORE))
    assert result.summary.replica_extra == [str(ghost)]
    assert result.summary.serving_extra == []
    assert result.summary.replica_synced == 2  # the extra row does not hide behind the matching count


def test_ahead_rows_are_checked_against_a_fresh_source_read() -> None:
    # The first source read is stale (v3); by the time the replica was read the source was at v4.
    fresh = [SimpleNamespace(product_id=P1, sku="A1", name="Alpha", quantity=6, version=4, updated_at=NOW)]
    replica = [SimpleNamespace(product_id=P1, quantity=6, version=4), SimpleNamespace(product_id=P2, quantity=5, version=1)]
    result = run(comparison.compare_inventory(
        FakeSession(source_rows(), fresh), FakeSession(replica, serving_rows(p1_version=4)), STORE))
    assert result.rows[0].source.version == 4
    assert result.rows[0].replica_status == "SYNCED"


def test_ahead_with_the_wrong_quantity_is_not_accepted() -> None:
    fresh = [SimpleNamespace(product_id=P1, sku="A1", name="Alpha", quantity=6, version=4, updated_at=NOW)]
    replica = [SimpleNamespace(product_id=P1, quantity=99, version=4), SimpleNamespace(product_id=P2, quantity=5, version=1)]
    result = run(comparison.compare_inventory(
        FakeSession(source_rows(), fresh), FakeSession(replica, serving_rows(p1_version=4)), STORE))
    assert result.rows[0].replica_status == "MISMATCH"


def test_all_layers_in_sync() -> None:
    result = run(comparison.compare_inventory(
        FakeSession(source_rows()), FakeSession(replica_rows(), serving_rows()), STORE))
    assert result.layers.replica and result.layers.serving
    assert result.summary.rows == 2
    assert result.summary.source_units == 12
    assert result.summary.fully_synced == 2
    assert all(r.replica_ok and r.serving_ok for r in result.rows)


def test_lagging_replica_and_flink_are_reported_per_row() -> None:
    result = run(comparison.compare_inventory(
        FakeSession(source_rows()),
        FakeSession(replica_rows(p1_version=2, p1_qty=9), serving_rows(p1_version=2)), STORE))
    first = result.rows[0]
    assert first.replica_ok is False and first.serving_ok is False
    assert result.summary.replica_synced == 1
    assert result.summary.serving_synced == 1
    assert result.summary.fully_synced == 1


def test_missing_downstream_row_counts_as_not_synced() -> None:
    result = run(comparison.compare_inventory(
        FakeSession(source_rows()),
        FakeSession(replica_rows()[:1], serving_rows()[:1]), STORE))
    second = result.rows[1]
    assert second.replica is None and second.replica_ok is False
    assert second.serving is None and second.serving_ok is False


def test_no_serving_database_reports_layers_unavailable_not_failed() -> None:
    result = run(comparison.compare_inventory(FakeSession(source_rows()), None, STORE))
    assert not result.layers.replica and not result.layers.serving
    assert result.summary.replica_synced is None
    assert result.summary.fully_synced is None
    assert all(r.replica_ok is None and r.serving_ok is None for r in result.rows)
    assert all(r.replica_status == "UNAVAILABLE" and r.serving_status == "UNAVAILABLE" for r in result.rows)


def test_unreadable_serving_layer_degrades_and_rolls_back() -> None:
    broken = OperationalError("select", {}, Exception("connection refused"))
    serving = FakeSession(replica_rows(), broken)
    result = run(comparison.compare_inventory(FakeSession(source_rows()), serving, STORE))
    assert result.layers.replica is True
    assert result.layers.serving is False
    assert result.summary.serving_synced is None
    assert result.summary.fully_synced is None
    assert serving.rollbacks == 1


@pytest.fixture(scope="module")
def client():
    pytest.importorskip("httpx")
    from fastapi.testclient import TestClient
    from app.main import app
    return TestClient(app)


def test_admin_page_and_assets_are_served(client) -> None:
    page = client.get("/admin")
    assert page.status_code == 200
    assert "/admin.js" in page.text and "/admin.css" in page.text
    assert client.get("/admin.js").status_code == 200
    assert client.get("/admin.css").status_code == 200
    assert client.get("/customer").status_code == 200  # storefront untouched


def test_admin_visualizes_generated_lineage() -> None:
    html = (BACKEND / "static/admin.html").read_text(encoding="utf-8")
    for label in (
        "11 governed source tables", "Reference connector", "Transactions connector",
        "retailsync.cdc.*", "11 JDBC sinks", "3 Flink Cloud jobs", "2 serving sinks",
        "inventory.availability", "inventory.low_stock_alerts",
        "replenishment.requests",
    ):
        assert label in html
    assert "The generated lineage stops at <code>replenishment.requests</code>" in html

def test_comparison_route_is_registered_and_validates_input(client) -> None:
    assert client.get("/api/demo/comparison").status_code == 422
    assert client.get("/api/demo/comparison?store_id=not-a-uuid").status_code == 422
    paths = client.get("/openapi.json").json()["paths"]
    assert "/api/demo/comparison" in paths


def test_admin_page_ids_used_by_script_exist() -> None:
    html = (BACKEND / "static/admin.html").read_text(encoding="utf-8")
    js = (BACKEND / "static/admin.js").read_text(encoding="utf-8")
    import re
    used = set(re.findall(r'\$\("([a-z0-9-]+)"\)', js))
    used |= {f"{base}-sub" for base in ("stat-source", "stat-replica", "stat-serving")}
    dynamic = {f"n-{n}" for n in ("source", "debezium", "kafka", "replica", "flink", "serving")}
    dynamic |= {f"s-{n}" for n in ("source", "debezium", "kafka", "replica", "flink", "serving")}
    dynamic |= {"a-wal", "a-avro", "a-sink", "a-flink-in", "a-flink-out"}
    missing = sorted(i for i in used if f'id="{i}"' not in html and i not in dynamic)
    # ids built with template strings (n-/s-/a-) are checked via `dynamic`
    for ident in dynamic:
        assert f'id="{ident}"' in html, ident
    assert not [m for m in missing if not m.startswith(("n-", "s-"))], missing
