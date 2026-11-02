"""HTTP adapter for atomic inventory operations.

Business rules and transaction handling live in app.services.inventory. This
module binds request schemas to FastAPI and translates expected domain failures
into stable HTTP responses.
"""

from __future__ import annotations

from collections.abc import Awaitable
from typing import TypeVar

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.services import inventory as inventory_service
from database import get_source_db
from schemas import (
    CheckoutRequest,
    CheckoutResponse,
    MutationResponse,
    RestockRequest,
    ReturnRequest,
    SellRequest,
    TransferRequest,
    TransferResponse,
)

router = APIRouter(prefix="/inventory", tags=["Operations"])
ResponseT = TypeVar("ResponseT")


async def _execute(
    operation: Awaitable[ResponseT], *, insufficient_stock_prefix: str = ""
) -> ResponseT:
    """Translate service failures without leaking web concerns into the domain."""
    try:
        return await operation
    except inventory_service.DuplicateOperationError:
        raise HTTPException(status_code=409, detail="Duplicate operation_id") from None
    except inventory_service.InsufficientStockError as exc:
        raise HTTPException(
            status_code=422,
            detail=f"{insufficient_stock_prefix}{exc}",
        ) from None
    except inventory_service.InventoryNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from None
    except IntegrityError:
        # The unique index remains the final guard during concurrent requests.
        raise HTTPException(status_code=409, detail="Duplicate operation_id") from None


@router.post(
    "/checkout",
    response_model=CheckoutResponse,
    summary="Place a customer order",
    description=(
        "Atomically sell every cart line at one store. All lines are rolled back "
        "when any product is missing or has insufficient stock."
    ),
)
async def checkout(
    body: CheckoutRequest,
    db: AsyncSession = Depends(get_source_db),
) -> CheckoutResponse:
    return await _execute(inventory_service.checkout_inventory(db, body))


@router.post(
    "/sell",
    response_model=MutationResponse,
    summary="Sell products",
    description=(
        "Atomically deduct stock and record a sale movement. Returns 409 on "
        "duplicate operation_id, 422 on insufficient stock."
    ),
)
async def sell(
    body: SellRequest,
    db: AsyncSession = Depends(get_source_db),
) -> MutationResponse:
    return await _execute(inventory_service.sell_inventory(db, body))


@router.post(
    "/restock",
    response_model=MutationResponse,
    summary="Restock products",
    description="Atomically increase stock and record a restock movement.",
)
async def restock(
    body: RestockRequest,
    db: AsyncSession = Depends(get_source_db),
) -> MutationResponse:
    return await _execute(inventory_service.restock_inventory(db, body))


@router.post(
    "/return",
    response_model=MutationResponse,
    summary="Return products",
    description="Atomically increase stock from a customer return.",
)
async def return_products(
    body: ReturnRequest,
    db: AsyncSession = Depends(get_source_db),
) -> MutationResponse:
    return await _execute(inventory_service.return_inventory(db, body))


@router.post(
    "/transfer",
    response_model=TransferResponse,
    summary="Transfer stock between stores",
    description=(
        "Atomically move stock from one store to another in a single transaction. "
        "Returns 422 if source store has insufficient stock."
    ),
)
async def transfer(
    body: TransferRequest,
    db: AsyncSession = Depends(get_source_db),
) -> TransferResponse:
    return await _execute(
        inventory_service.transfer_inventory(db, body),
        insufficient_stock_prefix="Insufficient stock at source store: ",
    )
