import uuid

from fastapi import APIRouter, Depends, Query
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.services.retail import NotFoundError
from database import get_serving_db
from models import CustomerLoyaltyAccount, InventoryAvailability, LowStockAlert
from schemas import AvailabilityResponse, LowStockAlertResponse, LoyaltyResponse

router = APIRouter(tags=["Derived reads"])


@router.get("/inventory/availability", response_model=list[AvailabilityResponse])
async def availability(
    store_id: uuid.UUID | None = Query(None),
    db: AsyncSession = Depends(get_serving_db),
) -> list[AvailabilityResponse]:
    stmt = select(InventoryAvailability)
    if store_id:
        stmt = stmt.where(InventoryAvailability.store_id == store_id)
    return (await db.execute(stmt.order_by(
        InventoryAvailability.store_id, InventoryAvailability.product_id
    ))).scalars().all()


@router.get("/customers/{customer_id}/loyalty", response_model=LoyaltyResponse)
async def loyalty(
    customer_id: uuid.UUID, db: AsyncSession = Depends(get_serving_db),
) -> LoyaltyResponse:
    account = await db.get(CustomerLoyaltyAccount, customer_id)
    if not account:
        raise NotFoundError("Loyalty account not found", {"customer_id": str(customer_id)})
    return LoyaltyResponse.model_validate(account)


@router.get("/inventory/alerts", response_model=list[LowStockAlertResponse])
async def alerts(
    store_id: uuid.UUID | None = Query(None),
    product_id: uuid.UUID | None = Query(None),
    limit: int = Query(50, ge=1, le=200),
    db: AsyncSession = Depends(get_serving_db),
) -> list[LowStockAlertResponse]:
    stmt = select(LowStockAlert)
    if store_id:
        stmt = stmt.where(LowStockAlert.store_id == store_id)
    if product_id:
        stmt = stmt.where(LowStockAlert.product_id == product_id)
    return (await db.execute(stmt.order_by(LowStockAlert.alert_time.desc()).limit(limit))).scalars().all()
