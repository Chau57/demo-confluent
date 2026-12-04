"""Replenishment consumer: signal handling, idempotency, recovery and failure handling (no Kafka needed)."""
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
        self.get_calls: list[str] = []

    def get(self, url: str, headers=None, timeout=None) -> FakeResponse:
        self.get_calls.append(url)
        return self.responses.pop(0)

    def post(self, url: str, json=None, headers=None, timeout=None) -> FakeResponse:
        self.calls.append((url, headers, json))
        return self.responses.pop(0)


def decision(outcome: str, status: str = "REQUESTED", **extra) -> FakeResponse:
    body = {"outcome": outcome, **extra}
    if outcome != "NOT_NEEDED":
        body["transfer"] = {"transfer_id": "t1", "status": status}
    return FakeResponse(200, body)


def test_idempotency_key_is_stable_per_store_product_and_version() -> None:
    assert rc.idempotency_key(STORE, PRODUCT, 5) == f"replen:{STORE}:{PRODUCT}:5"
    assert rc.idempotency_key(STORE, PRODUCT, 6) != rc.idempotency_key(STORE, PRODUCT, 5)


def test_only_the_signal_is_sent_never_the_recommended_quantity() -> None:
    http = FakeHttp(decision("CREATED"))
    assert rc.handle_request(KEY, VALUE, http, "http://api") == "created"
    url, headers, body = http.calls[0]
    assert url == "http://api/replenishment/requests"
    assert headers["Idempotency-Key"] == f"replen:{STORE}:{PRODUCT}:5"
    # The backend decides the quantity from authoritative state, so the stale value is not in the payload.
    assert body == {"store_id": STORE, "product_id": PRODUCT}


def test_changed_dc_stock_under_the_same_key_sends_the_identical_payload() -> None:
    first, second = FakeHttp(decision("CREATED")), FakeHttp(decision("CREATED"))
    rc.handle_request(KEY, VALUE, first, "http://api")
    rc.handle_request(KEY, {**VALUE, "suggested_qty": 10, "dc_quantity": 100}, second, "http://api")
    assert first.calls[0][1:] == second.calls[0][1:]  # no idempotency conflict is possible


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


def test_stale_recommendation_is_not_needed_when_the_store_was_already_restocked() -> None:
    http = FakeHttp(FakeResponse(200, {"outcome": "NOT_NEEDED", "reason": "STORE_ABOVE_THRESHOLD"}))
    assert rc.handle_request(KEY, VALUE, http, "http://api", auto_advance=True) == "not_needed"
    assert len(http.calls) == 1  # nothing was shipped or received


def test_an_existing_open_transfer_is_not_created_again() -> None:
    http = FakeHttp(decision("EXISTING"))
    assert rc.handle_request(KEY, VALUE, http, "http://api") == "duplicate"


def test_replayed_request_returns_the_original_transfer() -> None:
    http = FakeHttp(decision("CREATED", replayed=True))
    assert rc.handle_request(KEY, VALUE, http, "http://api") == "duplicate"


def test_other_client_errors_are_rejected_not_retried() -> None:
    http = FakeHttp(FakeResponse(404, {"code": "NOT_FOUND"}))
    assert rc.handle_request(KEY, VALUE, http, "http://api") == "rejected"


def test_a_race_on_the_open_transfer_index_is_retried_not_dropped() -> None:
    http = FakeHttp(FakeResponse(409, {"code": "TRANSFER_ALREADY_OPEN"}))
    with pytest.raises(rc.RetryableError):
        rc.handle_request(KEY, VALUE, http, "http://api")


def test_server_errors_and_unreachable_api_are_retried() -> None:
    with pytest.raises(rc.RetryableError):
        rc.handle_request(KEY, VALUE, FakeHttp(FakeResponse(503)), "http://api")

    class Down:
        def post(self, *args, **kwargs):
            raise ConnectionError("refused")

    with pytest.raises(rc.RetryableError):
        rc.handle_request(KEY, VALUE, Down(), "http://api")


def test_auto_advance_ships_then_receives_with_keys_derived_from_the_transfer() -> None:
    http = FakeHttp(decision("CREATED"), FakeResponse(200), FakeResponse(200))
    assert rc.handle_request(KEY, VALUE, http, "http://api", auto_advance=True) == "completed"
    assert [c[0] for c in http.calls] == [
        "http://api/replenishment/requests", "http://api/transfers/t1/ship", "http://api/transfers/t1/receive",
    ]
    assert [c[1]["Idempotency-Key"] for c in http.calls[1:]] == ["replen-ship:t1", "replen-receive:t1"]


def test_dc_without_stock_defers_and_keeps_the_transfer_open() -> None:
    http = FakeHttp(decision("CREATED"), FakeResponse(422, {"code": "INSUFFICIENT_STOCK"}))
    assert rc.handle_request(KEY, VALUE, http, "http://api", auto_advance=True) == "deferred"
    assert len(http.calls) == 2


def test_replenishment_recovers_after_dc_restock() -> None:
    """The transfer left REQUESTED by a DC shortage is shipped by the next recommendation."""
    first = FakeHttp(decision("CREATED"), FakeResponse(422, {"code": "INSUFFICIENT_STOCK"}))
    assert rc.handle_request(KEY, VALUE, first, "http://api", auto_advance=True) == "deferred"
    # The DC is restocked, Flink emits a new recommendation (new source_version); the backend returns
    # the open transfer instead of rejecting it, and the consumer resumes it.
    second = FakeHttp(decision("EXISTING"), FakeResponse(200), FakeResponse(200))
    assert rc.handle_request(KEY, {**VALUE, "source_version": 6}, second, "http://api", auto_advance=True) == "completed"
    assert [c[0] for c in second.calls[1:]] == ["http://api/transfers/t1/ship", "http://api/transfers/t1/receive"]


def test_a_shipped_transfer_is_resumed_from_receive() -> None:
    http = FakeHttp(decision("EXISTING", status="SHIPPED"), FakeResponse(200))
    assert rc.handle_request(KEY, VALUE, http, "http://api", auto_advance=True) == "completed"
    assert [c[0] for c in http.calls[1:]] == ["http://api/transfers/t1/receive"]


def test_a_finished_transfer_is_not_advanced_again() -> None:
    http = FakeHttp(decision("CREATED", status="RECEIVED", replayed=True))
    assert rc.handle_request(KEY, VALUE, http, "http://api", auto_advance=True) == "duplicate"
    assert len(http.calls) == 1


def test_a_transfer_advanced_by_someone_else_is_a_duplicate_not_an_error() -> None:
    http = FakeHttp(decision("EXISTING"), FakeResponse(409, {"code": "TRANSFER_INVALID_STATE"}))
    assert rc.handle_request(KEY, VALUE, http, "http://api", auto_advance=True) == "duplicate"


def test_other_ship_failures_are_rejected_for_a_person_to_look_at() -> None:
    http = FakeHttp(decision("CREATED"), FakeResponse(404, {"code": "NOT_FOUND"}))
    assert rc.handle_request(KEY, VALUE, http, "http://api", auto_advance=True) == "rejected"


def test_server_error_while_shipping_is_retried() -> None:
    http = FakeHttp(decision("CREATED"), FakeResponse(500))
    with pytest.raises(rc.RetryableError):
        rc.handle_request(KEY, VALUE, http, "http://api", auto_advance=True)


def test_schema_registry_basic_auth_only_when_credentials_exist() -> None:
    assert rc.schema_registry_config({}) == {"url": "http://localhost:8081"}
    cfg = rc.schema_registry_config({"SCHEMA_REGISTRY_URL": "https://sr", "SCHEMA_REGISTRY_API_KEY": "k", "SCHEMA_REGISTRY_API_SECRET": "s"})
    assert cfg == {"url": "https://sr", "basic.auth.user.info": "k:s"}


def test_recover_open_transfers_finds_and_advances_transfers() -> None:
    # 1. GET /transfers?status=REQUESTED -> [transfer1]
    # 2. POST /transfers/t1/ship -> 200
    # 3. POST /transfers/t1/receive -> 200
    # 4. GET /transfers?status=SHIPPED -> [transfer2]
    # 5. POST /transfers/t2/receive -> 200
    http = FakeHttp(
        FakeResponse(200, [{"transfer_id": "t1", "status": "REQUESTED"}]),
        FakeResponse(200, {"transfer_id": "t1", "status": "SHIPPED"}),
        FakeResponse(200, {"transfer_id": "t1", "status": "RECEIVED"}),
        FakeResponse(200, [{"transfer_id": "t2", "status": "SHIPPED"}]),
        FakeResponse(200, {"transfer_id": "t2", "status": "RECEIVED"}),
    )
    counts = rc.recover_open_transfers(http, "http://api", auto_advance=True)
    assert counts == {"recovered_completed": 2}
    assert len(http.get_calls) == 2
    assert [c[0] for c in http.calls] == [
        "http://api/transfers/t1/ship",
        "http://api/transfers/t1/receive",
        "http://api/transfers/t2/receive",
    ]


def test_recover_open_transfers_without_auto_advance_does_nothing() -> None:
    http = FakeHttp()
    counts = rc.recover_open_transfers(http, "http://api", auto_advance=False)
    assert counts == {}
    assert http.get_calls == []
