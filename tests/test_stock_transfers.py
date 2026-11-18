"""Distribution center -> store transfers.

Static checks always run. The API tests are opt-in like tests/test_retail_integration.py:
set RETAILSYNC_TEST_DB_URL to a migrated (001 + 005), seeded, disposable database.
"""
from __future__ import annotations

import os
import sys
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
BACKEND = ROOT / "backend"
TEST_DB = os.getenv("RETAILSYNC_TEST_DB_URL")
# The engine reads SOURCE_DB_URL when the app is first imported, so set it before that.
os.environ["SOURCE_DB_URL"] = TEST_DB or os.environ.get("SOURCE_DB_URL", "postgresql+asyncpg://u:p@127.0.0.1:1/none")
if str(BACKEND) not in sys.path:
    sys.path.insert(0, str(BACKEND))

needs_db = pytest.mark.skipif(not TEST_DB, reason="RETAILSYNC_TEST_DB_URL is not set")


def source(path: str) -> str:
    return (ROOT / path).read_text(encoding="utf-8")


# ── static checks ───────────────────────────────────────────────────────────

def test_migration_is_idempotent_and_guards_open_transfers() -> None:
    sql = source("db/migrations/005_stock_transfers.sql")
    assert "ADD COLUMN IF NOT EXISTS node_type" in sql
    assert "CREATE TABLE IF NOT EXISTS stock_transfers" in sql
    assert "CHECK (from_node_id <> to_node_id)" in sql
    assert "'REQUESTED', 'SHIPPED', 'RECEIVED', 'CANCELLED'" in sql
    # One open transfer per destination and product.
    assert "CREATE UNIQUE INDEX IF NOT EXISTS uq_open_transfer_per_store_product" in sql
    assert "WHERE status IN ('REQUESTED', 'SHIPPED')" in sql


def test_migration_is_mounted_for_both_databases_and_alembic() -> None:
    compose = source("docker-compose.yml")
    mounts = [line for line in compose.splitlines() if "005_stock_transfers.sql:/docker-entrypoint-initdb.d/" in line]
    assert len(mounts) == 2  # source and target database
    revision = source("db/alembic/versions/20261104_03_stock_transfers.py")
    assert 'down_revision = "20261103_02"' in revision


def test_orm_model_matches_migration() -> None:
    from models import StockTransfer, Store

    columns = {c.name for c in StockTransfer.__table__.columns}
    assert columns == {
        "transfer_id", "from_node_id", "to_node_id", "product_id", "quantity", "status",
        "idempotency_key", "version", "requested_at", "shipped_at", "received_at", "updated_at",
    }
    assert "node_type" in Store.__table__.columns


def test_routes_are_registered() -> None:
    from app.main import app

    paths = set(app.openapi()["paths"])
    for suffix in ("", "/{transfer_id}", "/{transfer_id}/ship", "/{transfer_id}/receive", "/{transfer_id}/cancel"):
        assert f"/api/transfers{suffix}" in paths


def test_request_rejects_same_source_and_destination() -> None:
    from pydantic import ValidationError
    from schemas import CreateTransferRequest

    node = uuid.uuid4()
    with pytest.raises(ValidationError):
        CreateTransferRequest(from_node_id=node, to_node_id=node, product_id=uuid.uuid4(), quantity=1)
    with pytest.raises(ValidationError):
        CreateTransferRequest(from_node_id=node, to_node_id=uuid.uuid4(), product_id=uuid.uuid4(), quantity=0)


def test_store_contract_includes_node_type() -> None:
    sql = source("confluent/schemas/retailsync.cdc.stores-value.avsc")
    assert '"node_type"' in sql
    assert '"connect.default": "STORE"' in sql


# ── API tests against a real PostgreSQL ─────────────────────────────────────

def key(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4()}"


def client():
    os.environ["SOURCE_DB_URL"] = TEST_DB or ""
    from fastapi.testclient import TestClient
    from app.main import app
    return TestClient(app)


def _setup(api, product_index: int):
    dc = api.get("/api/stores?node_type=DC").json()[0]
    store = api.get("/api/stores").json()[0]
    product = api.get("/api/products?limit=500").json()[product_index]
    return dc, store, product


def _qty(api, node_id: str, product_id: str) -> int:
    rows = api.get(f"/api/inventory?store_id={node_id}&product_id={product_id}").json()
    return rows[0]["quantity"] if rows else 0


def _open(api, dc, store, product, quantity: int = 10):
    response = api.post(
        "/api/transfers", headers={"Idempotency-Key": key("req")},
        json={"from_node_id": dc["store_id"], "to_node_id": store["store_id"],
              "product_id": product["product_id"], "quantity": quantity},
    )
    assert response.status_code == 201, response.text
    return response.json()


def _act(api, transfer_id: str, action: str, idem: str | None = None):
    return api.post(f"/api/transfers/{transfer_id}/{action}", headers={"Idempotency-Key": idem or key(action)})


@needs_db
def test_stores_endpoint_hides_distribution_centers_by_default() -> None:
    with client() as api:
        default_types = {row["node_type"] for row in api.get("/api/stores").json()}
        assert default_types == {"STORE"}
        assert {row["node_type"] for row in api.get("/api/stores?node_type=DC").json()} == {"DC"}
        assert {row["node_type"] for row in api.get("/api/stores?node_type=ALL").json()} == {"STORE", "DC"}


@needs_db
def test_ship_and_receive_move_stock_and_conserve_the_total() -> None:
    with client() as api:
        dc, store, product = _setup(api, 1)
        dc_before = _qty(api, dc["store_id"], product["product_id"])
        store_before = _qty(api, store["store_id"], product["product_id"])
        transfer = _open(api, dc, store, product, 25)
        assert transfer["status"] == "REQUESTED"
        # Requesting does not move stock.
        assert _qty(api, dc["store_id"], product["product_id"]) == dc_before

        shipped = _act(api, transfer["transfer_id"], "ship")
        assert shipped.status_code == 200 and shipped.json()["status"] == "SHIPPED"
        assert _qty(api, dc["store_id"], product["product_id"]) == dc_before - 25
        # In transit: out of the DC, not yet in the store.
        assert _qty(api, store["store_id"], product["product_id"]) == store_before

        received = _act(api, transfer["transfer_id"], "receive")
        assert received.status_code == 200 and received.json()["status"] == "RECEIVED"
        assert _qty(api, store["store_id"], product["product_id"]) == store_before + 25
        assert (_qty(api, dc["store_id"], product["product_id"])
                + _qty(api, store["store_id"], product["product_id"])) == dc_before + store_before


@needs_db
def test_only_one_open_transfer_per_store_and_product() -> None:
    with client() as api:
        dc, store, product = _setup(api, 2)
        first = _open(api, dc, store, product, 5)
        duplicate = api.post(
            "/api/transfers", headers={"Idempotency-Key": key("dup")},
            json={"from_node_id": dc["store_id"], "to_node_id": store["store_id"],
                  "product_id": product["product_id"], "quantity": 5},
        )
        assert duplicate.status_code == 409
        assert duplicate.json()["code"] == "TRANSFER_ALREADY_OPEN"
        assert _act(api, first["transfer_id"], "cancel").status_code == 200
        # Once cancelled, a new request is allowed again.
        again = _open(api, dc, store, product, 5)
        assert _act(api, again["transfer_id"], "cancel").status_code == 200


@needs_db
def test_state_machine_rejects_invalid_transitions() -> None:
    with client() as api:
        dc, store, product = _setup(api, 3)
        transfer = _open(api, dc, store, product, 5)
        tid = transfer["transfer_id"]
        early = _act(api, tid, "receive")
        assert early.status_code == 409 and early.json()["code"] == "TRANSFER_INVALID_STATE"
        assert _act(api, tid, "ship").status_code == 200
        assert _act(api, tid, "ship").status_code == 409  # a different key is a new request
        assert _act(api, tid, "cancel").status_code == 409  # the stock already left
        assert _act(api, tid, "receive").status_code == 200
        assert _act(api, tid, "receive").status_code == 409


@needs_db
def test_replayed_ship_does_not_move_stock_twice() -> None:
    with client() as api:
        dc, store, product = _setup(api, 4)
        before = _qty(api, dc["store_id"], product["product_id"])
        transfer = _open(api, dc, store, product, 7)
        ship_key = key("ship-once")
        first = _act(api, transfer["transfer_id"], "ship", ship_key)
        replay = _act(api, transfer["transfer_id"], "ship", ship_key)
        assert first.status_code == 200 and replay.status_code == 200
        assert replay.json()["replayed"] is True
        assert _qty(api, dc["store_id"], product["product_id"]) == before - 7
        assert _act(api, transfer["transfer_id"], "receive").status_code == 200


@needs_db
def test_ship_fails_when_the_distribution_center_lacks_stock() -> None:
    with client() as api:
        dc, store, product = _setup(api, 5)
        before = _qty(api, dc["store_id"], product["product_id"])
        transfer = _open(api, dc, store, product, before + 1000)
        failed = _act(api, transfer["transfer_id"], "ship")
        assert failed.status_code == 422 and failed.json()["code"] == "INSUFFICIENT_STOCK"
        assert _qty(api, dc["store_id"], product["product_id"]) == before
        assert _act(api, transfer["transfer_id"], "cancel").status_code == 200


@needs_db
def test_nodes_must_be_a_distribution_center_and_a_store() -> None:
    with client() as api:
        dc, store, product = _setup(api, 6)
        body = {"product_id": product["product_id"], "quantity": 1}
        from_store = api.post("/api/transfers", headers={"Idempotency-Key": key("bad")},
                              json={**body, "from_node_id": store["store_id"], "to_node_id": dc["store_id"]})
        assert from_store.status_code == 404
        # A distribution center cannot sell to customers.
        order = api.post("/api/orders", headers={"Idempotency-Key": key("dc-order")},
                         json={"store_id": dc["store_id"], "items": [{"product_id": product["product_id"], "quantity": 1}]})
        assert order.status_code == 404


@needs_db
def test_concurrent_ship_moves_stock_once() -> None:
    with client() as api:
        dc, store, product = _setup(api, 7)
        before = _qty(api, dc["store_id"], product["product_id"])
        transfer = _open(api, dc, store, product, 11)
        with ThreadPoolExecutor(max_workers=2) as pool:
            responses = list(pool.map(lambda _: _act(api, transfer["transfer_id"], "ship"), range(2)))
        assert sorted(r.status_code for r in responses) == [200, 409]
        assert _qty(api, dc["store_id"], product["product_id"]) == before - 11
        assert _act(api, transfer["transfer_id"], "receive").status_code == 200
