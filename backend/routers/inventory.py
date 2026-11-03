"""
backend/routers/inventory.py
────────────────────────────
GET /api/inventory  — current balances from source DB with store+product details.
"""

import uuid

from fastapi import APIRouter, Depends, Query
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from database import get_source_db
from models import InventoryBalance, Product, Store
from schemas import InventoryBalanceResponse

router = APIRouter(prefix="/inventory", tags=["Inventory"])


@router.get(
    "",
    response_model=list[InventoryBalanceResponse],
    summary="View inventory balances",
    description="Return current stock levels from the source database, joinable with store and product details.",
)
async def list_inventory(
    store_id: uuid.UUID | None = Query(None),
    product_id: uuid.UUID | None = Query(None),
    limit: int = Query(600, ge=1, le=10000),
    db: AsyncSession = Depends(get_source_db),
) -> list[InventoryBalanceResponse]:
    stmt = (
        select(
            InventoryBalance.store_id,
            Store.name.label("store_name"),
            InventoryBalance.product_id,
            Product.sku,
            Product.name,
            InventoryBalance.quantity,
            InventoryBalance.version,
            InventoryBalance.updated_at,
        )
        .join(Store, Store.store_id == InventoryBalance.store_id)
        .join(Product, Product.product_id == InventoryBalance.product_id)
    )
    if store_id:
        stmt = stmt.where(InventoryBalance.store_id == store_id)
    if product_id:
        stmt = stmt.where(InventoryBalance.product_id == product_id)
    stmt = stmt.order_by(Store.name, Product.sku).limit(limit)

    result = await db.execute(stmt)
    rows = result.mappings().all()
    return [InventoryBalanceResponse(**row) for row in rows]
