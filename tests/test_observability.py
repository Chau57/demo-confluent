"""Tests for application observability, metrics endpoints, and correlation IDs."""
from __future__ import annotations

import sys
import uuid
from pathlib import Path
from fastapi.testclient import TestClient

ROOT = Path(__file__).resolve().parents[1]
BACKEND = ROOT / "backend"
if str(BACKEND) not in sys.path:
    sys.path.insert(0, str(BACKEND))

from app.main import app  # noqa: E402
from app.services.metrics import metrics  # noqa: E402


def test_correlation_id_is_propagated_or_generated() -> None:
    client = TestClient(app)
    # Provided header
    corr = str(uuid.uuid4())
    resp = client.get("/health", headers={"X-Correlation-ID": corr})
    assert resp.status_code == 200
    assert resp.headers["X-Correlation-ID"] == corr

    # Generated header
    resp2 = client.get("/health")
    assert resp2.status_code == 200
    assert "X-Correlation-ID" in resp2.headers
    assert len(resp2.headers["X-Correlation-ID"]) > 0


def test_metrics_endpoints_are_registered_and_return_valid_data() -> None:
    client = TestClient(app)
    # Test prometheus text endpoint
    resp = client.get("/metrics")
    assert resp.status_code == 200
    assert "text/plain" in resp.headers["content-type"]
    assert "retailsync_uptime_seconds" in resp.text
    assert "retailsync_http_requests_total" in resp.text

    # Test JSON endpoint
    resp_json = client.get("/metrics/json")
    assert resp_json.status_code == 200
    data = resp_json.json()
    assert "uptime_seconds" in data
    assert "http_requests_total" in data
    assert "http_requests_by_endpoint" in data
    assert "transactions_total" in data
    assert "replenishment_outcomes" in data


def test_metrics_registry_records_transactions_and_outcomes() -> None:
    metrics.record_transaction("order_complete", True)
    metrics.record_transaction("order_complete", False, "INSUFFICIENT_STOCK")
    metrics.record_replenishment("CREATED")
    metrics.record_replenishment("NOT_NEEDED")
    metrics.record_reconciliation("SYNCED")

    snap = metrics.snapshot()
    assert snap["transactions_total"]["order_complete"] >= 2
    assert snap["transactions_failed"]["order_complete:INSUFFICIENT_STOCK"] >= 1
    assert snap["replenishment_outcomes"]["CREATED"] >= 1
    assert snap["replenishment_outcomes"]["NOT_NEEDED"] >= 1
    assert snap["reconciliation_checks"]["SYNCED"] >= 1
