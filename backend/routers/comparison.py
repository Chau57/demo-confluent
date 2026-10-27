"""
backend/routers/comparison.py
──────────────────────────────
GET /api/comparison              — reads source and Confluent target concurrently.
GET /api/comparison/validate     — full scan correctness report for both DBs.
GET /api/comparison/lag-history  — lag time series from the most recent load test.

Queries run in parallel via asyncio.gather() to minimise measurement bias.
lag_ms = target.replicated_at − source.updated_at (clamped to 0, guard against clock skew).
"""

import asyncio
import uuid
from datetime import datetime, timezone
from typing import Literal

from fastapi import APIRouter, Depends, Query
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

import flink_feed
import lag_store
from database import get_confluent_db, get_source_db
from schemas import (
    ComparisonResponse,
    ComparisonRow,
    FlinkAlert,
    FlinkAvailability,
    LagDataPoint,
    LagHistoryResponse,
    TargetState,
    ValidationResponse,
    ValidationRow,
)

router = APIRouter(prefix="/comparison", tags=["Comparison"])
# Flink endpoints live under /api/flink, not /api/comparison
flink_router = APIRouter(prefix="/flink", tags=["Flink"])

# ── Raw SQL query (same shape for both DBs) ──────────────────────────────────
# replicated_at exists only on targets (db/migrations/002_target_replicated_at.sql);
# it is stamped by the target DB at apply time. to_jsonb() keeps this one query valid
# on the source and on targets not yet migrated (falls back to updated_at => lag 0).
_BALANCE_SQL = """
SELECT
    ib.store_id,
    s.store_name,
    ib.product_id,
    p.sku,
    ib.quantity,
    ib.version,
    ib.updated_at,
    COALESCE((to_jsonb(ib) ->> 'replicated_at')::timestamptz, ib.updated_at) AS applied_at
FROM inventory_balances ib
JOIN stores  s ON s.store_id  = ib.store_id
JOIN products p ON p.product_id = ib.product_id
{where}
ORDER BY s.store_name, p.sku
LIMIT :limit
"""


async def _query_balances(
    db: AsyncSession,
    store_id: uuid.UUID | None,
    product_id: uuid.UUID | None,
    limit: int,
) -> list[dict]:
    """Execute balance query against one DB; returns list of row dicts."""
    conditions = []
    params: dict = {"limit": limit}
    if store_id:
        conditions.append("ib.store_id = :store_id")
        params["store_id"] = str(store_id)
    if product_id:
        conditions.append("ib.product_id = :product_id")
        params["product_id"] = str(product_id)

    where_clause = ("WHERE " + " AND ".join(conditions)) if conditions else ""
    sql = _BALANCE_SQL.format(where=where_clause)

    try:
        result = await db.execute(text(sql), params)
        return [dict(row._mapping) for row in result]
    except Exception:
        # Target DB not yet available (CDC not wired) → return empty
        return []


def _to_target_state(row: dict, source_updated_at: datetime) -> TargetState:
    # lag = when the target applied the change - when the source committed it
    lag_ms = max(
        0,
        int((row["applied_at"] - source_updated_at).total_seconds() * 1000),
    )
    return TargetState(
        quantity=row["quantity"],
        version=row["version"],
        updated_at=row["updated_at"],
        lag_ms=lag_ms,
    )


@router.get(
    "",
    response_model=ComparisonResponse,
    summary="Compare source vs targets",
    description=(
        "Query source and Confluent target concurrently and return per-row replication lag. "
        "Target sections are null when CDC has not been configured."
    ),
)
async def compare(
    store_id: uuid.UUID | None = Query(None),
    product_id: uuid.UUID | None = Query(None),
    limit: int = Query(50, ge=1, le=600),
    source_db: AsyncSession = Depends(get_source_db),
    confluent_db: AsyncSession = Depends(get_confluent_db),
) -> ComparisonResponse:
    # Parallel queries to both DBs
    source_rows, confluent_rows = await asyncio.gather(
        _query_balances(source_db, store_id, product_id, limit),
        _query_balances(confluent_db, store_id, product_id, limit),
    )

    # Index targets by (store_id, product_id) for O(1) lookup
    conf_index = {(str(r["store_id"]), str(r["product_id"])): r for r in confluent_rows}

    comparison_rows: list[ComparisonRow] = []
    for src in source_rows:
        key = (str(src["store_id"]), str(src["product_id"]))
        src_updated = src["updated_at"].replace(tzinfo=timezone.utc)

        conf_row = conf_index.get(key)

        conf_state = _to_target_state(conf_row, src_updated) if conf_row else None

        # In sync = at least one target is wired and every wired target matches
        # source on quantity and version (targets not yet built are ignored).
        targets = [t for t in (conf_state,) if t is not None]
        in_sync = bool(targets) and all(
            t.quantity == src["quantity"] and t.version == src["version"]
            for t in targets
        )

        comparison_rows.append(
            ComparisonRow(
                store_id=src["store_id"],
                store_name=src["store_name"],
                product_id=src["product_id"],
                sku=src["sku"],
                source=TargetState(
                    quantity=src["quantity"],
                    version=src["version"],
                    updated_at=src["updated_at"],
                    lag_ms=0,
                ),
                confluent_target=conf_state,
                in_sync=in_sync,
            )
        )

    return ComparisonResponse(
        as_of=datetime.now(timezone.utc),
        rows=comparison_rows,
    )


# ── Full correctness scan ─────────────────────────────────────────────────────

_FULL_SCAN_LIMIT = 100_000


@router.get(
    "/validate",
    response_model=ValidationResponse,
    summary="Full correctness check across source and Confluent target",
    description=(
        "Scans every balance row in the source and Confluent target (concurrently) and "
        "lists rows where a target quantity differs from the source. A target that "
        "returns no rows at all is treated as not wired up and reported as unavailable."
    ),
)
async def validate(
    source_db: AsyncSession = Depends(get_source_db),
    confluent_db: AsyncSession = Depends(get_confluent_db),
) -> ValidationResponse:
    source_rows, confluent_rows = await asyncio.gather(
        _query_balances(source_db, None, None, _FULL_SCAN_LIMIT),
        _query_balances(confluent_db, None, None, _FULL_SCAN_LIMIT),
    )

    confluent_available = bool(confluent_rows)
    conf_index = {(str(r["store_id"]), str(r["product_id"])): r["quantity"] for r in confluent_rows}

    discrepancies: list[ValidationRow] = []
    for src in source_rows:
        key = (str(src["store_id"]), str(src["product_id"]))
        conf_qty = conf_index.get(key)

        conf_bad = confluent_available and conf_qty != src["quantity"]
        if not conf_bad:
            continue

        discrepancies.append(
            ValidationRow(
                store_id=src["store_id"],
                product_id=src["product_id"],
                sku=src["sku"],
                store_name=src["store_name"],
                source_qty=src["quantity"],
                confluent_qty=conf_qty,
                confluent_delta=(conf_qty - src["quantity"]) if conf_qty is not None else None,
            )
        )

    total = len(source_rows)
    out_of_sync = len(discrepancies)
    return ValidationResponse(
        validated_at=datetime.now(timezone.utc),
        total_rows=total,
        in_sync_rows=total - out_of_sync,
        out_of_sync_rows=out_of_sync,
        all_in_sync=total > 0 and out_of_sync == 0 and confluent_available,
        confluent_available=confluent_available,
        discrepancies=discrepancies,
    )


# ── Lag history ───────────────────────────────────────────────────────────────

@router.get(
    "/lag-history",
    response_model=LagHistoryResponse,
    summary="Lag time series from last load test",
)
async def lag_history(
    pipeline: Literal["confluent", "all"] = Query("all"),
    limit: int = Query(500, ge=1, le=10_000),
) -> LagHistoryResponse:
    records = lag_store.get_lag_history(limit=limit, pipeline=pipeline)
    return LagHistoryResponse(
        series=[
            LagDataPoint(
                timestamp=r.timestamp,
                confluent_lag_ms=r.confluent_lag_ms,
                event=r.event_type,
            )
            for r in records
        ]
    )

# ── Flink analytics (Phase 3 prerequisite; empty when Flink is not running) ───

async def _names(db: AsyncSession) -> tuple[dict[str, str], dict[str, str]]:
    """Return ({store_id: store_name}, {product_id: sku}) from the source DB."""
    stores = await db.execute(text("SELECT store_id, store_name FROM stores"))
    products = await db.execute(text("SELECT product_id, sku FROM products"))
    return (
        {str(r.store_id): r.store_name for r in stores},
        {str(r.product_id): r.sku for r in products},
    )


@flink_router.get(
    "/availability",
    response_model=list[FlinkAvailability],
    summary="Flink computed availability",
    description="Latest `available_quantity` per (store, product) from the inventory.availability topic.",
)
async def flink_availability() -> list[FlinkAvailability]:
    return [
        FlinkAvailability(
            store_id=str(v["store_id"]),
            product_id=str(v["product_id"]),
            available_quantity=int(v["available_quantity"]),
            last_updated=str(v["last_updated"]) if v.get("last_updated") is not None else None,
        )
        for v in flink_feed.get_availability()
        if v.get("available_quantity") is not None
    ]


@flink_router.get(
    "/alerts",
    response_model=list[FlinkAlert],
    summary="Flink low-stock alerts",
    description="Last 20 alerts (newest first) from the inventory.alerts topic.",
)
async def flink_alerts(source_db: AsyncSession = Depends(get_source_db)) -> list[FlinkAlert]:
    raw = flink_feed.get_alerts()
    if not raw:
        return []
    store_names, skus = await _names(source_db)
    return [
        FlinkAlert(
            store_id=str(a["store_id"]),
            product_id=str(a["product_id"]),
            store_name=store_names.get(str(a["store_id"])),
            sku=skus.get(str(a["product_id"])),
            alert_type=str(a.get("alert_type", "")),
            current_qty=int(a.get("current_qty", 0)),
            threshold=int(a.get("threshold", 0)),
            alert_time=str(a["alert_time"]) if a.get("alert_time") is not None else None,
        )
        for a in raw
    ]
