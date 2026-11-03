from fastapi import APIRouter, Depends
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from database import get_source_db
from models import Store
from schemas import StoreResponse

router = APIRouter(prefix="/stores", tags=["Stores"])


@router.get("", response_model=list[StoreResponse])
async def list_stores(db: AsyncSession = Depends(get_source_db)) -> list[StoreResponse]:
    return (await db.execute(
        select(Store).where(Store.active.is_(True)).order_by(Store.name)
    )).scalars().all()
