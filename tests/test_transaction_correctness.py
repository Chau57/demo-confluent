"""Integration tests for transactional boundaries, concurrency control, and inventory invariants."""
from __future__ import annotations

import os
import sys
import uuid
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

ROOT = Path(__file__).resolve().parents[1]
BACKEND = ROOT / "backend"
if str(BACKEND) not in sys.path:
    sys.path.insert(0, str(BACKEND))

TEST_DB = os.getenv("RETAILSYNC_TEST_DB_URL")
if TEST_DB:
    os.environ["SOURCE_DB_URL"] = TEST_DB

from app.main import app  # noqa: E402

needs_db = pytest.mark.skipif(not TEST_DB, reason="RETAILSYNC_TEST_DB_URL is not set")


def key(prefix: str = "txn") -> str:
    return f"{prefix}-{uuid.uuid4()}"


def client() -> TestClient:
    return TestClient(app)


def _setup_nodes(api: TestClient):
    dc = api.get("/api/stores?node_type=DC").json()[0]
    stores = api.get("/api/stores").json()
    product = api.get("/api/products?limit=10").json()[0]
    # Clean open transfers
    for s in stores:
        for t in api.get(f"/api/transfers?to_node_id={s['store_id']}&limit=500").json():
            if t["product_id"] == product["product_id"]:
                if t["status"] == "REQUESTED":
                    api.post(f"/api/transfers/{t['transfer_id']}/cancel", headers={"Idempotency-Key": key("c")})
                elif t["status"] == "SHIPPED":
                    api.post(f"/api/transfers/{t['transfer_id']}/receive", headers={"Idempotency-Key": key("r")})
    return dc, stores, product


def _qty(api: TestClient, node_id: str, product_id: str) -> int:
    rows = api.get(f"/api/inventory?store_id={node_id}&product_id={product_id}").json()
    return rows[0]["quantity"] if rows else 0


@needs_db
def test_inventory_conservation_during_full_transfer_lifecycle() -> None:
    with client() as api:
        dc, stores, product = _setup_nodes(api)
        store = stores[0]
        # Restock DC with 100 units
        api.post("/api/inventory/restocks", headers={"Idempotency-Key": key("rs")},
                 json={"store_id": dc["store_id"], "product_id": product["product_id"], "quantity": 100})
        dc_init = _qty(api, dc["store_id"], product["product_id"])
        store_init = _qty(api, store["store_id"], product["product_id"])
        total_initial = dc_init + store_init

        # Step 1: Request Transfer (15 units)
        tr = api.post("/api/transfers", headers={"Idempotency-Key": key("tr")},
                      json={"from_node_id": dc["store_id"], "to_node_id": store["store_id"],
                            "product_id": product["product_id"], "quantity": 15})
        assert tr.status_code == 201
        tid = tr.json()["transfer_id"]
        # Stock has not moved yet
        assert _qty(api, dc["store_id"], product["product_id"]) == dc_init
        assert _qty(api, store["store_id"], product["product_id"]) == store_init

        # Step 2: Ship Transfer
        shipped = api.post(f"/api/transfers/{tid}/ship", headers={"Idempotency-Key": key("ship")})
        assert shipped.status_code == 200
        assert _qty(api, dc["store_id"], product["product_id"]) == dc_init - 15
        assert _qty(api, store["store_id"], product["product_id"]) == store_init  # In transit

        # Total in source tables (DC + store) is total_initial - 15 (in transit in transfer record)
        assert _qty(api, dc["store_id"], product["product_id"]) + _qty(api, store["store_id"], product["product_id"]) == total_initial - 15

        # Step 3: Receive Transfer
        received = api.post(f"/api/transfers/{tid}/receive", headers={"Idempotency-Key": key("rec")})
        assert received.status_code == 200
        assert _qty(api, store["store_id"], product["product_id"]) == store_init + 15
        # Total conserved
        assert _qty(api, dc["store_id"], product["product_id"]) + _qty(api, store["store_id"], product["product_id"]) == total_initial


@needs_db
def test_negative_inventory_prevention_on_concurrent_orders() -> None:
    with client() as api:
        dc, stores, product = _setup_nodes(api)
        store = stores[0]
        # Provide store with exactly 10 items
        api.post("/api/inventory/restocks", headers={"Idempotency-Key": key("rs-dc")},
                 json={"store_id": dc["store_id"], "product_id": product["product_id"], "quantity": 50})
        tr = api.post("/api/transfers", headers={"Idempotency-Key": key("tr-fill")},
                      json={"from_node_id": dc["store_id"], "to_node_id": store["store_id"],
                            "product_id": product["product_id"], "quantity": 10})
        if tr.status_code == 201:
            api.post(f"/api/transfers/{tr.json()['transfer_id']}/ship", headers={"Idempotency-Key": key("s")})
            api.post(f"/api/transfers/{tr.json()['transfer_id']}/receive", headers={"Idempotency-Key": key("r")})

        curr_stock = _qty(api, store["store_id"], product["product_id"])
        assert curr_stock >= 10

        # Launch 3 orders each requesting curr_stock items
        orders = []
        for i in range(3):
            o = api.post("/api/orders", headers={"Idempotency-Key": key(f"ord-{i}")},
                         json={"store_id": store["store_id"], "items": [{"product_id": product["product_id"], "quantity": curr_stock}]})
            assert o.status_code == 201
            orders.append(o.json()["order_id"])

        with ThreadPoolExecutor(max_workers=3) as pool:
            results = list(pool.map(lambda oid: api.post(f"/api/orders/{oid}/complete", headers={"Idempotency-Key": key("cmp")}), orders))

        codes = sorted([r.status_code for r in results])
        assert codes == [200, 422, 422]  # Exactly one succeeded, others rejected
        final_stock = _qty(api, store["store_id"], product["product_id"])
        assert final_stock == 0  # Never negative


@needs_db
def test_prohibited_store_to_store_transfer() -> None:
    with client() as api:
        dc, stores, product = _setup_nodes(api)
        if len(stores) < 2:
            pytest.skip("Requires at least 2 stores")
        # Attempt transfer from Store 0 to Store 1
        resp = api.post("/api/transfers", headers={"Idempotency-Key": key("bad-tr")},
                        json={"from_node_id": stores[0]["store_id"], "to_node_id": stores[1]["store_id"],
                              "product_id": product["product_id"], "quantity": 5})
        assert resp.status_code == 404
        assert "Active distribution center not found" in resp.text
