"""Read-only comparison of one store's inventory across the source, the replica and Flink output.

Source  : transactional PostgreSQL (``inventory_balances``), owned by the API.
Replica : ``inventory_balances`` in the target database, written by the JDBC sink from Debezium CDC.
Serving : ``inventory_availability`` in the target database, written by the sink from Flink output.

The replica and serving layers are optional. If one cannot be read, it is reported as unavailable
instead of failing the request, because the dashboard must still show the source of truth.
"""
from __future__ import annotations

import logging
import uuid
from datetime import datetime, timezone

from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from models import InventoryAvailability, InventoryBalance, Product
from schemas import (
    ComparisonLayers, ComparisonRow, ComparisonSummary, InventoryComparisonResponse,
    ReplicaView, ServingView, SourceView,
)

logger = logging.getLogger(__name__)


SYNCED, LAGGING, MISMATCH, MISSING, AHEAD, UNAVAILABLE = (
    "SYNCED", "LAGGING", "MISMATCH", "MISSING", "AHEAD", "UNAVAILABLE",
)


def layer_status(downstream_version: int, downstream_qty: int, source_version: int, source_qty: int) -> str:
    """Compare one downstream row with the source row.

    SYNCED   same version and quantity
    LAGGING  downstream version is older
    MISMATCH same version, different quantity (data is wrong, not late)
    AHEAD    downstream version is newer than the source snapshot; this proves nothing about the
             quantity, so the caller re-reads the source before accepting it
    """
    if downstream_version > source_version:
        return AHEAD
    if downstream_version < source_version:
        return LAGGING
    return SYNCED if downstream_qty == source_qty else MISMATCH


def _layer_ok(downstream_version: int, downstream_qty: int, source_version: int, source_qty: int) -> bool:
    return layer_status(downstream_version, downstream_qty, source_version, source_qty) == SYNCED


async def _read_replica(serving: AsyncSession, store_id: uuid.UUID) -> dict[uuid.UUID, ReplicaView] | None:
    try:
        rows = (await serving.execute(
            select(InventoryBalance.product_id, InventoryBalance.quantity, InventoryBalance.version)
            .where(InventoryBalance.store_id == store_id)
        )).all()
    except (SQLAlchemyError, OSError):
        logger.warning("Replica read failed", exc_info=True)
        await serving.rollback()
        return None
    return {r.product_id: ReplicaView(quantity=r.quantity, version=r.version) for r in rows}


async def _read_serving(serving: AsyncSession, store_id: uuid.UUID) -> dict[uuid.UUID, ServingView] | None:
    try:
        rows = (await serving.execute(
            select(
                InventoryAvailability.product_id, InventoryAvailability.quantity,
                InventoryAvailability.status, InventoryAvailability.source_version,
                InventoryAvailability.as_of,
            ).where(InventoryAvailability.store_id == store_id)
        )).all()
    except (SQLAlchemyError, OSError):
        logger.warning("Serving read failed", exc_info=True)
        await serving.rollback()
        return None
    return {
        r.product_id: ServingView(
            quantity=r.quantity, status=r.status, source_version=r.source_version, as_of=r.as_of,
        )
        for r in rows
    }


def _status(layer_rows: dict | None, product_id: uuid.UUID, version_of, source) -> str:
    if layer_rows is None:
        return UNAVAILABLE
    row = layer_rows.get(product_id)
    if row is None:
        return MISSING
    return layer_status(version_of(row), row.quantity, source.version, source.quantity)


async def _read_source(source: AsyncSession, store_id: uuid.UUID, product_ids: list[uuid.UUID] | None = None):
    stmt = (
        select(
            InventoryBalance.product_id, Product.sku, Product.name,
            InventoryBalance.quantity, InventoryBalance.version, InventoryBalance.updated_at,
        )
        .join(Product, Product.product_id == InventoryBalance.product_id)
        .where(InventoryBalance.store_id == store_id)
        .order_by(Product.sku)
    )
    if product_ids is not None:
        stmt = stmt.where(InventoryBalance.product_id.in_(product_ids))
    return (await source.execute(stmt)).all()


async def compare_inventory(
    source: AsyncSession, serving: AsyncSession | None, store_id: uuid.UUID
) -> InventoryComparisonResponse:
    source_rows = await _read_source(source, store_id)

    replica = await _read_replica(serving, store_id) if serving is not None else None
    availability = await _read_serving(serving, store_id) if serving is not None else None
    replica_version = lambda row: row.version  # noqa: E731
    serving_version = lambda row: row.source_version  # noqa: E731

    def statuses(rows_):
        return {
            s.product_id: (
                _status(replica, s.product_id, replica_version, s),
                _status(availability, s.product_id, serving_version, s),
            )
            for s in rows_
        }

    result = statuses(source_rows)
    # The source was read before the downstream layers, so a newer downstream version only means a
    # commit landed in between. Re-read those rows once instead of calling them correct.
    ahead = [pid for pid, pair in result.items() if AHEAD in pair]
    if ahead:
        fresh = {s.product_id: s for s in await _read_source(source, store_id, ahead)}
        source_rows = [fresh.get(s.product_id, s) for s in source_rows]
        result = statuses(source_rows)

    rows: list[ComparisonRow] = []
    for s in source_rows:
        replica_status, serving_status = result[s.product_id]
        rows.append(ComparisonRow(
            product_id=s.product_id, sku=s.sku, name=s.name,
            source=SourceView(quantity=s.quantity, version=s.version, updated_at=s.updated_at),
            replica=replica.get(s.product_id) if replica is not None else None,
            serving=availability.get(s.product_id) if availability is not None else None,
            replica_status=replica_status, serving_status=serving_status,
            replica_ok=None if replica is None else replica_status == SYNCED,
            serving_ok=None if availability is None else serving_status == SYNCED,
        ))

    source_ids = {s.product_id for s in source_rows}
    replica_extra = None if replica is None else sorted(str(p) for p in replica if p not in source_ids)
    serving_extra = None if availability is None else sorted(str(p) for p in availability if p not in source_ids)
    replica_synced = None if replica is None else sum(1 for x in rows if x.replica_ok)
    serving_synced = None if availability is None else sum(1 for x in rows if x.serving_ok)
    fully_synced = (
        sum(1 for x in rows if x.replica_ok and x.serving_ok)
        if replica is not None and availability is not None else None
    )
    return InventoryComparisonResponse(
        store_id=store_id,
        generated_at=datetime.now(timezone.utc),
        layers=ComparisonLayers(replica=replica is not None, serving=availability is not None),
        summary=ComparisonSummary(
            rows=len(rows), source_units=sum(x.source.quantity for x in rows),
            replica_synced=replica_synced, serving_synced=serving_synced, fully_synced=fully_synced,
            replica_extra=replica_extra, serving_extra=serving_extra,
        ),
        rows=rows,
    )
