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


def _layer_ok(downstream_version: int, downstream_qty: int, source_version: int, source_qty: int) -> bool:
    """A layer is current when it has reached the source version and agrees on quantity."""
    if downstream_version > source_version:
        return True  # the source snapshot was read just before a newer commit
    return downstream_version == source_version and downstream_qty == source_qty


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


async def compare_inventory(
    source: AsyncSession, serving: AsyncSession | None, store_id: uuid.UUID
) -> InventoryComparisonResponse:
    source_rows = (await source.execute(
        select(
            InventoryBalance.product_id, Product.sku, Product.name,
            InventoryBalance.quantity, InventoryBalance.version, InventoryBalance.updated_at,
        )
        .join(Product, Product.product_id == InventoryBalance.product_id)
        .where(InventoryBalance.store_id == store_id)
        .order_by(Product.sku)
    )).all()

    replica = await _read_replica(serving, store_id) if serving is not None else None
    availability = await _read_serving(serving, store_id) if serving is not None else None

    rows: list[ComparisonRow] = []
    for s in source_rows:
        r = replica.get(s.product_id) if replica is not None else None
        a = availability.get(s.product_id) if availability is not None else None
        rows.append(ComparisonRow(
            product_id=s.product_id, sku=s.sku, name=s.name,
            source=SourceView(quantity=s.quantity, version=s.version, updated_at=s.updated_at),
            replica=r, serving=a,
            replica_ok=None if replica is None else (
                r is not None and _layer_ok(r.version, r.quantity, s.version, s.quantity)
            ),
            serving_ok=None if availability is None else (
                a is not None and _layer_ok(a.source_version, a.quantity, s.version, s.quantity)
            ),
        ))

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
        ),
        rows=rows,
    )
