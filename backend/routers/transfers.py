import uuid

from fastapi import APIRouter, Depends, Header, Query
from sqlalchemy.ext.asyncio import AsyncSession

from app.services import retail
from database import get_source_db
from schemas import CreateTransferRequest, TransferResponse

router = APIRouter(prefix="/transfers", tags=["Transfers"])
IdempotencyHeader = Header(..., alias="Idempotency-Key", min_length=1, max_length=200)


@router.post("", response_model=TransferResponse, status_code=201)
async def request_transfer(
    body: CreateTransferRequest, idempotency_key: str = IdempotencyHeader,
    db: AsyncSession = Depends(get_source_db),
) -> TransferResponse:
    return await retail.request_transfer(db, body, idempotency_key)


@router.get("", response_model=list[TransferResponse])
async def list_transfers(
    status: str | None = Query(None, pattern="^(REQUESTED|SHIPPED|RECEIVED|CANCELLED)$"),
    to_node_id: uuid.UUID | None = Query(None),
    limit: int = Query(100, ge=1, le=1000),
    db: AsyncSession = Depends(get_source_db),
) -> list[TransferResponse]:
    return await retail.list_transfers(db, status, to_node_id, limit)


@router.get("/{transfer_id}", response_model=TransferResponse)
async def get_transfer(
    transfer_id: uuid.UUID, db: AsyncSession = Depends(get_source_db),
) -> TransferResponse:
    return await retail.get_transfer(db, transfer_id)


@router.post("/{transfer_id}/ship", response_model=TransferResponse)
async def ship_transfer(
    transfer_id: uuid.UUID, idempotency_key: str = IdempotencyHeader,
    db: AsyncSession = Depends(get_source_db),
) -> TransferResponse:
    return await retail.ship_transfer(db, transfer_id, idempotency_key)


@router.post("/{transfer_id}/receive", response_model=TransferResponse)
async def receive_transfer(
    transfer_id: uuid.UUID, idempotency_key: str = IdempotencyHeader,
    db: AsyncSession = Depends(get_source_db),
) -> TransferResponse:
    return await retail.receive_transfer(db, transfer_id, idempotency_key)


@router.post("/{transfer_id}/cancel", response_model=TransferResponse)
async def cancel_transfer(
    transfer_id: uuid.UUID, idempotency_key: str = IdempotencyHeader,
    db: AsyncSession = Depends(get_source_db),
) -> TransferResponse:
    return await retail.cancel_transfer(db, transfer_id, idempotency_key)
