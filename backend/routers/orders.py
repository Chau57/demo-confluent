import uuid

from fastapi import APIRouter, Depends, Header, Query
from sqlalchemy.ext.asyncio import AsyncSession

from app.services import retail
from database import get_source_db
from schemas import (
    CompleteOrderResponse, CreateOrderRequest, CreateReturnRequest,
    OrderResponse, ReturnResponse,
)

router = APIRouter(prefix="/orders", tags=["Orders"])
IdempotencyHeader = Header(..., alias="Idempotency-Key", min_length=1, max_length=200)


@router.get("", response_model=list[OrderResponse])
async def list_orders(
    status: str | None = Query(None, pattern="^(PENDING|SHIPPING|DELIVERED|RECEIVED|COMPLETED|RETURNED|CANCELLED)$"),
    customer_id: uuid.UUID | None = Query(None),
    limit: int = Query(100, ge=1, le=500),
    db: AsyncSession = Depends(get_source_db),
) -> list[OrderResponse]:
    return await retail.list_orders(db, limit=limit, status=status, customer_id=customer_id)


@router.post("", response_model=OrderResponse, status_code=201)
async def create_order(
    body: CreateOrderRequest, idempotency_key: str = IdempotencyHeader,
    db: AsyncSession = Depends(get_source_db),
) -> OrderResponse:
    return await retail.create_order(db, body, idempotency_key)


@router.post("/{order_id}/complete", response_model=CompleteOrderResponse)
async def complete_order(
    order_id: uuid.UUID, idempotency_key: str = IdempotencyHeader,
    db: AsyncSession = Depends(get_source_db),
) -> CompleteOrderResponse:
    return await retail.complete_order(db, order_id, idempotency_key)


@router.post("/{order_id}/receive", response_model=OrderResponse)
async def receive_order(
    order_id: uuid.UUID, idempotency_key: str = IdempotencyHeader,
    db: AsyncSession = Depends(get_source_db),
) -> OrderResponse:
    return await retail.receive_order(db, order_id, idempotency_key)


@router.get("/{order_id}", response_model=OrderResponse)
async def get_order(
    order_id: uuid.UUID, db: AsyncSession = Depends(get_source_db),
) -> OrderResponse:
    return await retail.get_order(db, order_id)


@router.post("/{order_id}/returns", response_model=ReturnResponse, status_code=201)
async def create_return(
    order_id: uuid.UUID, body: CreateReturnRequest,
    idempotency_key: str = IdempotencyHeader,
    db: AsyncSession = Depends(get_source_db),
) -> ReturnResponse:
    return await retail.create_return(db, order_id, body, idempotency_key)
