"""Unit and integration tests for data correctness, reconciliation statuses, and Flink mapping rules."""
from __future__ import annotations

import uuid
from datetime import datetime, timezone
import pytest

from app.services.comparison import (
    layer_status, SYNCED, LAGGING, MISMATCH, AHEAD, MISSING, UNAVAILABLE,
)
from app.services.retail import replenishment_quantity


def test_reconciliation_status_matrix() -> None:
    # 1. Exact match
    assert layer_status(downstream_version=5, downstream_qty=20, source_version=5, source_qty=20) == SYNCED

    # 2. Lagging downstream (older version)
    assert layer_status(downstream_version=4, downstream_qty=20, source_version=5, source_qty=20) == LAGGING
    assert layer_status(downstream_version=3, downstream_qty=10, source_version=5, source_qty=20) == LAGGING

    # 3. Mismatch (same version, different quantity)
    assert layer_status(downstream_version=5, downstream_qty=18, source_version=5, source_qty=20) == MISMATCH

    # 4. Ahead downstream (newer version than source snapshot read)
    assert layer_status(downstream_version=6, downstream_qty=20, source_version=5, source_qty=20) == AHEAD


def test_replenishment_quantity_edge_cases() -> None:
    # Store at or below threshold: target is 2 * threshold
    # threshold = 10, current = 5, dc = 100 -> needed = 2*10 - 5 = 15, dc has 100 -> min(15, 100) = 15
    qty, reason = replenishment_quantity(threshold=10, current=5, dc_available=100)
    assert qty == 15
    assert reason is None

    # DC stock constraint: needed = 15, dc has only 8 -> capped at 8
    qty, reason = replenishment_quantity(threshold=10, current=5, dc_available=8)
    assert qty == 8
    assert reason is None

    # DC completely out of stock -> 0, DC_OUT_OF_STOCK
    qty, reason = replenishment_quantity(threshold=10, current=5, dc_available=0)
    assert qty == 0
    assert reason == "DC_OUT_OF_STOCK"

    # Store already above threshold -> 0, STORE_ABOVE_THRESHOLD
    qty, reason = replenishment_quantity(threshold=10, current=11, dc_available=100)
    assert qty == 0
    assert reason == "STORE_ABOVE_THRESHOLD"

    # Store exactly at threshold -> needed = 20 - 10 = 10
    qty, reason = replenishment_quantity(threshold=10, current=10, dc_available=50)
    assert qty == 10
    assert reason is None
