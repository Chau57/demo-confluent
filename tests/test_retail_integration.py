"""Opt-in PostgreSQL tests; set RETAILSYNC_TEST_DB_URL to a migrated, seeded disposable DB."""
from __future__ import annotations
import os
import uuid
from concurrent.futures import ThreadPoolExecutor
import pytest

TEST_DB = os.getenv("RETAILSYNC_TEST_DB_URL")
pytestmark = pytest.mark.skipif(not TEST_DB, reason="RETAILSYNC_TEST_DB_URL is not set")


def client():
    os.environ["SOURCE_DB_URL"] = TEST_DB or ""
    from fastapi.testclient import TestClient
    from app.main import app
    return TestClient(app)


def key(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4()}"


def test_idempotency_price_snapshot_completion_and_partial_return() -> None:
    with client() as api:
        product = api.get("/api/products?limit=1").json()[0]
        store = api.get("/api/stores").json()[0]
        customer = api.get("/api/customers?limit=1").json()[0]
        body = {"store_id": store["store_id"], "customer_id": customer["customer_id"], "items": [{"product_id": product["product_id"], "quantity": 2}]}
        create_key = key("create")
        created = api.post("/api/orders", headers={"Idempotency-Key": create_key}, json=body)
        replay = api.post("/api/orders", headers={"Idempotency-Key": create_key}, json=body)
        assert created.status_code == 201
        assert replay.json()["order_id"] == created.json()["order_id"]
        assert replay.json()["replayed"] is True
        order = created.json()
        assert order["items"][0]["unit_price_vnd"] == product["unit_price_vnd"]
        completed = api.post(f"/api/orders/{order['order_id']}/complete", headers={"Idempotency-Key": key("complete")})
        assert completed.status_code == 200
        item = completed.json()["items"][0]
        received = api.post(f"/api/orders/{order['order_id']}/receive", headers={"Idempotency-Key": key("receive")})
        assert received.status_code == 200
        assert received.json()["status"] == "DELIVERED"
        assert received.json()["return_deadline"] is not None
        returned = api.post(f"/api/orders/{order['order_id']}/returns", headers={"Idempotency-Key": key("return")}, json={"items": [{"order_item_id": item["order_item_id"], "quantity": 1, "restockable": True}]})
        assert returned.status_code == 201
        excess = api.post(f"/api/orders/{order['order_id']}/returns", headers={"Idempotency-Key": key("excess")}, json={"items": [{"order_item_id": item["order_item_id"], "quantity": 2, "restockable": True}]})
        assert excess.status_code == 422
        assert excess.json()["code"] == "RETURN_EXCEEDS_PURCHASED"


def test_concurrent_checkout_allows_only_available_stock() -> None:
    with client() as api:
        store = api.get("/api/stores").json()[0]
        balance = api.get(f"/api/inventory?store_id={store['store_id']}&limit=1").json()[0]
        orders = []
        for _ in range(2):
            response = api.post("/api/orders", headers={"Idempotency-Key": key("create-concurrent")}, json={"store_id": store["store_id"], "items": [{"product_id": balance["product_id"], "quantity": balance["quantity"]}]})
            orders.append(response.json()["order_id"])
        with ThreadPoolExecutor(max_workers=2) as pool:
            responses = list(pool.map(lambda order_id: api.post(f"/api/orders/{order_id}/complete", headers={"Idempotency-Key": key("complete-concurrent")}), orders))
        assert sorted(response.status_code for response in responses) == [200, 422]
        failure = next(response for response in responses if response.status_code == 422)
        assert failure.json()["code"] == "INSUFFICIENT_STOCK"
