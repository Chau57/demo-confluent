"""
backend/routers/stores.py
─────────────────────────
GET /api/stores  — store list from source DB.
"""

from fastapi import APIRouter, Depends
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from database import get_source_db
from models import Store
from schemas import StoreResponse

router = APIRouter(prefix="/stores", tags=["Stores"])


@router.get(
    "",
    response_model=list[StoreResponse],
    summary="List stores",
    description="Return all stores from the source database.",
)
async def list_stores(
    db: AsyncSession = Depends(get_source_db),
) -> list[StoreResponse]:
    result = await db.execute(select(Store).order_by(Store.store_name))
    return result.scalars().all()
