from fastapi import APIRouter, Depends, Query
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from database import get_source_db
from models import Store
from schemas import StoreResponse

router = APIRouter(prefix="/stores", tags=["Stores"])


@router.get("", response_model=list[StoreResponse])
async def list_stores(
    node_type: str = Query("STORE", pattern="^(STORE|DC|ALL)$"),
    db: AsyncSession = Depends(get_source_db),
) -> list[StoreResponse]:
    """Selling stores by default. Use node_type=DC for distribution centers or ALL for both."""
    stmt = select(Store).where(Store.active.is_(True))
    if node_type != "ALL":
        stmt = stmt.where(Store.node_type == node_type)
    return (await db.execute(stmt.order_by(Store.name))).scalars().all()
