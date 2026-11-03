from fastapi import APIRouter, Depends, Header
from sqlalchemy.ext.asyncio import AsyncSession

from app.services import retail
from database import get_source_db
from schemas import RestockRequest, RestockResponse

router = APIRouter(prefix="/inventory/restocks", tags=["Inventory"])


@router.post("", response_model=RestockResponse, status_code=201)
async def create_restock(
    body: RestockRequest,
    idempotency_key: str = Header(..., alias="Idempotency-Key", min_length=1, max_length=200),
    db: AsyncSession = Depends(get_source_db),
) -> RestockResponse:
    return await retail.restock(db, body, idempotency_key)
