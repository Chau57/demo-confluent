"""Replenishment consumer: request mapping, idempotency and failure handling (no Kafka needed)."""
from __future__ import annotations

import pytest

from scripts import replenishment_consumer as rc

STORE = "00000000-0000-0000-0000-000000000001"
DC = "00000000-0000-0000-0000-000000000004"
PRODUCT = "00274991-d112-5601-b12b-2746a19d6d40"
KEY = {"to_store_id": STORE, "product_id": PRODUCT}
VALUE = {"source_dc_id": DC, "suggested_qty": 19, "source_version": 5}


class FakeResponse:
    def __init__(self, status: int, body: dict | None = None) -> None:
        self.status_code = status
        self._body = body or {}

    def json(self) -> dict:
        return self._body


class FakeHttp:
    def __init__(self, *responses: FakeResponse) -> None:
        self.responses = list(responses)
        self.calls: list[tuple[str, dict, dict | None]] = []

    def post(self, url: str, json=None, headers=None, timeout=None) -> FakeResponse:
        self.calls.append((url, headers, json))
        return self.responses.pop(0)


def test_idempotency_key_is_stable_per_store_product_and_version() -> None:
    assert rc.idempotency_key(STORE, PRODUCT, 5) == f"replen:{STORE}:{PRODUCT}:5"
    assert rc.idempotency_key(STORE, PRODUCT, 6) != rc.idempotency_key(STORE, PRODUCT, 5)


def test_creates_a_transfer_from_the_dc_with_the_suggested_quantity() -> None:
    http = FakeHttp(FakeResponse(201, {"transfer_id": "t1"}))
    assert rc.handle_request(KEY, VALUE, http, "http://api") == "created"
    url, headers, body = http.calls[0]
    assert url == "http://api/transfers"
    assert headers["Idempotency-Key"] == f"replen:{STORE}:{PRODUCT}:5"
    assert body == {"from_node_id": DC, "to_node_id": STORE, "product_id": PRODUCT, "quantity": 19}


@pytest.mark.parametrize("key,value", [
    (KEY, None),                                  # tombstone: store was replenished
    (None, VALUE),
    (KEY, {**VALUE, "suggested_qty": 0}),
    (KEY, {**VALUE, "source_dc_id": None}),
])
def test_tombstones_and_empty_suggestions_are_skipped_without_calling_the_api(key, value) -> None:
    http = FakeHttp()
    assert rc.handle_request(key, value, http, "http://api") == "skipped"
    assert http.calls == []


def test_open_transfer_conflict_is_treated_as_done() -> None:
    http = FakeHttp(FakeResponse(409, {"code": "TRANSFER_ALREADY_OPEN"}))
    assert rc.handle_request(KEY, VALUE, http, "http://api") == "duplicate"


def test_other_client_errors_are_rejected_not_retried() -> None:
    http = FakeHttp(FakeResponse(404, {"code": "NOT_FOUND"}))
    assert rc.handle_request(KEY, VALUE, http, "http://api") == "rejected"


def test_server_errors_and_unreachable_api_are_retried() -> None:
    with pytest.raises(rc.RetryableError):
        rc.handle_request(KEY, VALUE, FakeHttp(FakeResponse(503)), "http://api")

    class Down:
        def post(self, *args, **kwargs):
            raise ConnectionError("refused")

    with pytest.raises(rc.RetryableError):
        rc.handle_request(KEY, VALUE, Down(), "http://api")


def test_auto_advance_ships_then_receives_with_derived_keys() -> None:
    http = FakeHttp(FakeResponse(201, {"transfer_id": "t1"}), FakeResponse(200), FakeResponse(200))
    assert rc.handle_request(KEY, VALUE, http, "http://api", auto_advance=True) == "completed"
    assert [c[0] for c in http.calls] == [
        "http://api/transfers", "http://api/transfers/t1/ship", "http://api/transfers/t1/receive",
    ]
    base = f"replen:{STORE}:{PRODUCT}:5"
    assert [c[1]["Idempotency-Key"] for c in http.calls] == [base, f"{base}:ship", f"{base}:receive"]


def test_auto_advance_stops_when_shipping_is_rejected() -> None:
    http = FakeHttp(FakeResponse(201, {"transfer_id": "t1"}), FakeResponse(422, {"code": "INSUFFICIENT_STOCK"}))
    assert rc.handle_request(KEY, VALUE, http, "http://api", auto_advance=True) == "rejected"
    assert len(http.calls) == 2


def test_schema_registry_basic_auth_only_when_credentials_exist() -> None:
    assert rc.schema_registry_config({}) == {"url": "http://localhost:8081"}
    cfg = rc.schema_registry_config({"SCHEMA_REGISTRY_URL": "https://sr", "SCHEMA_REGISTRY_API_KEY": "k", "SCHEMA_REGISTRY_API_SECRET": "s"})
    assert cfg == {"url": "https://sr", "basic.auth.user.info": "k:s"}
