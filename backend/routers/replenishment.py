from fastapi import APIRouter, Depends, Header
from sqlalchemy.ext.asyncio import AsyncSession

from app.services import retail
from database import get_source_db
from schemas import ReplenishmentRequest, ReplenishmentResponse

router = APIRouter(prefix="/replenishment", tags=["Replenishment"])


@router.post("/requests", response_model=ReplenishmentResponse)
async def request_replenishment(
    body: ReplenishmentRequest,
    idempotency_key: str = Header(..., alias="Idempotency-Key", min_length=1, max_length=200),
    db: AsyncSession = Depends(get_source_db),
) -> ReplenishmentResponse:
    return await retail.request_replenishment(db, body, idempotency_key)
