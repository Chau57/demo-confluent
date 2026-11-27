import uuid

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from database import get_source_db
from models import Store
from schemas import StoreResponse, StoreWrite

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


async def _commit(db: AsyncSession) -> None:
    try:
        await db.commit()
    except IntegrityError as exc:
        await db.rollback()
        raise HTTPException(status_code=409, detail="Store code is already in use") from exc


@router.post("", response_model=StoreResponse, status_code=201)
async def create_store(body: StoreWrite, db: AsyncSession = Depends(get_source_db)) -> Store:
    store = Store(**body.model_dump(), active=True)
    db.add(store)
    await _commit(db)
    await db.refresh(store)
    return store


@router.put("/{store_id}", response_model=StoreResponse)
async def update_store(
    store_id: uuid.UUID, body: StoreWrite, db: AsyncSession = Depends(get_source_db),
) -> Store:
    store = await db.get(Store, store_id)
    if not store or not store.active:
        raise HTTPException(status_code=404, detail="Store not found")
    for field, value in body.model_dump().items():
        setattr(store, field, value)
    await _commit(db)
    await db.refresh(store)
    return store


@router.delete("/{store_id}", status_code=204)
async def deactivate_store(store_id: uuid.UUID, db: AsyncSession = Depends(get_source_db)) -> None:
    store = await db.get(Store, store_id)
    if not store or not store.active:
        raise HTTPException(status_code=404, detail="Store not found")
    store.active = False
    await db.commit()
