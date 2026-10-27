"""
backend/routers/operations.py
──────────────────────────────
POST /api/inventory/{sell,restock,transfer,return}

Every mutation follows the strict 5-step atomic transaction pattern
defined in the constitution:
  1. Idempotency check (SELECT ... FOR UPDATE SKIP LOCKED)
  2. Balance row lock  (SELECT ... FOR UPDATE)
  3. Stock validation
  4. Append InventoryMovement
  5. Update InventoryBalance quantity + version + updated_at
"""

import uuid
from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from database import get_source_db
from models import InventoryBalance, InventoryMovement, MovementTypeEnum
from schemas import (
    CheckoutLineResponse,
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


# ── Domain errors ─────────────────────────────────────────────────────────────

class DuplicateOperationError(Exception):
    pass


class InsufficientStockError(Exception):
    def __init__(self, have: int, requested: int) -> None:
        self.have = have
        self.requested = requested
        super().__init__(f"Insufficient stock: have {have}, requested {requested}")


class NotFoundError(Exception):
    def __init__(self, entity: str, id_: uuid.UUID) -> None:
        self.entity = entity
        self.id_ = id_
        super().__init__(f"{entity} not found: {id_}")


# ── Helpers ───────────────────────────────────────────────────────────────────

async def _check_idempotency(
    session: AsyncSession,
    operation_id: uuid.UUID,
    store_id: uuid.UUID,
    product_id: uuid.UUID,
) -> None:
    """Raise DuplicateOperationError if this operation was already processed."""
    stmt = (
        select(InventoryMovement.movement_id)
        .where(
            InventoryMovement.operation_id == operation_id,
            InventoryMovement.store_id == store_id,
            InventoryMovement.product_id == product_id,
        )
        .with_for_update(skip_locked=True)
        .limit(1)
    )
    result = await session.execute(stmt)
    if result.scalar_one_or_none() is not None:
        raise DuplicateOperationError()


async def _lock_balance(
    session: AsyncSession,
    store_id: uuid.UUID,
    product_id: uuid.UUID,
) -> InventoryBalance:
    """Lock the balance row for UPDATE; raise NotFoundError if missing."""
    stmt = (
        select(InventoryBalance)
        .where(
            InventoryBalance.store_id == store_id,
            InventoryBalance.product_id == product_id,
        )
        .with_for_update()
    )
    result = await session.execute(stmt)
    row = result.scalar_one_or_none()
    if row is None:
        raise NotFoundError("InventoryBalance", store_id)
    return row


def _now() -> datetime:
    return datetime.now(timezone.utc)


# ── Customer checkout ─────────────────────────────────────────────────────────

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
    try:
        async with db.begin():
            # One operation id represents the whole cart. Seeing any matching
            # movement means that this order was already committed.
            existing = await db.execute(
                select(InventoryMovement.movement_id)
                .where(InventoryMovement.operation_id == body.operation_id)
                .limit(1)
            )
            if existing.scalar_one_or_none() is not None:
                raise DuplicateOperationError()

            product_ids = sorted((item.product_id for item in body.items), key=lambda value: value.bytes)
            locked = await db.execute(
                select(InventoryBalance)
                .where(
                    InventoryBalance.store_id == body.store_id,
                    InventoryBalance.product_id.in_(product_ids),
                )
                .order_by(InventoryBalance.product_id)
                .with_for_update()
            )
            balances = {row.product_id: row for row in locked.scalars().all()}

            for item in body.items:
                balance = balances.get(item.product_id)
                if balance is None:
                    raise NotFoundError("InventoryBalance", item.product_id)
                if balance.quantity < item.quantity:
                    raise InsufficientStockError(balance.quantity, item.quantity)

            now = _now()
            response_lines: list[CheckoutLineResponse] = []
            for item in body.items:
                balance = balances[item.product_id]
                movement = InventoryMovement(
                    movement_id=uuid.uuid4(),
                    operation_id=body.operation_id,
                    store_id=body.store_id,
                    product_id=item.product_id,
                    movement_type=MovementTypeEnum.sale,
                    quantity_delta=-item.quantity,
                    occurred_at=now,
                    created_at=now,
                )
                db.add(movement)
                balance.quantity -= item.quantity
                balance.version += 1
                balance.updated_at = now
                response_lines.append(
                    CheckoutLineResponse(
                        movement_id=movement.movement_id,
                        product_id=item.product_id,
                        quantity=item.quantity,
                        new_quantity=balance.quantity,
                        version=balance.version,
                    )
                )

        return CheckoutResponse(
            order_id=body.operation_id,
            store_id=body.store_id,
            item_count=sum(item.quantity for item in body.items),
            lines=response_lines,
        )

    except DuplicateOperationError:
        raise HTTPException(status_code=409, detail="Duplicate operation_id")
    except InsufficientStockError as e:
        raise HTTPException(status_code=422, detail=str(e))
    except NotFoundError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except IntegrityError:
        raise HTTPException(status_code=409, detail="Duplicate operation_id")


# ── Sell ──────────────────────────────────────────────────────────────────────

@router.post(
    "/sell",
    response_model=MutationResponse,
    summary="Sell products",
    description="Atomically deduct stock and record a sale movement. Returns 409 on duplicate operation_id, 422 on insufficient stock.",
)
async def sell(
    body: SellRequest,
    db: AsyncSession = Depends(get_source_db),
) -> MutationResponse:
    try:
        async with db.begin():
            # Step 1 — idempotency
            await _check_idempotency(db, body.operation_id, body.store_id, body.product_id)

            # Step 2 — lock balance
            balance = await _lock_balance(db, body.store_id, body.product_id)

            # Step 3 — validate
            if balance.quantity - body.quantity < 0:
                raise InsufficientStockError(balance.quantity, body.quantity)

            # Step 4 — append movement
            movement = InventoryMovement(
                movement_id=uuid.uuid4(),
                operation_id=body.operation_id,
                store_id=body.store_id,
                product_id=body.product_id,
                movement_type=MovementTypeEnum.sale,
                quantity_delta=-body.quantity,
                occurred_at=_now(),
                created_at=_now(),
            )
            db.add(movement)

            # Step 5 — update balance
            balance.quantity -= body.quantity
            balance.version += 1
            balance.updated_at = _now()

        return MutationResponse(
            movement_id=movement.movement_id,
            new_quantity=balance.quantity,
            version=balance.version,
        )

    except DuplicateOperationError:
        raise HTTPException(status_code=409, detail="Duplicate operation_id")
    except InsufficientStockError as e:
        raise HTTPException(status_code=422, detail=str(e))
    except NotFoundError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except IntegrityError:
        # Race: unique index fired before our explicit check
        raise HTTPException(status_code=409, detail="Duplicate operation_id")


# ── Restock ───────────────────────────────────────────────────────────────────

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
    try:
        async with db.begin():
            await _check_idempotency(db, body.operation_id, body.store_id, body.product_id)
            balance = await _lock_balance(db, body.store_id, body.product_id)

            movement = InventoryMovement(
                movement_id=uuid.uuid4(),
                operation_id=body.operation_id,
                store_id=body.store_id,
                product_id=body.product_id,
                movement_type=MovementTypeEnum.restock,
                quantity_delta=body.quantity,
                occurred_at=_now(),
                created_at=_now(),
            )
            db.add(movement)

            balance.quantity += body.quantity
            balance.version += 1
            balance.updated_at = _now()

        return MutationResponse(
            movement_id=movement.movement_id,
            new_quantity=balance.quantity,
            version=balance.version,
        )

    except DuplicateOperationError:
        raise HTTPException(status_code=409, detail="Duplicate operation_id")
    except NotFoundError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except IntegrityError:
        raise HTTPException(status_code=409, detail="Duplicate operation_id")


# ── Return ────────────────────────────────────────────────────────────────────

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
    try:
        async with db.begin():
            await _check_idempotency(db, body.operation_id, body.store_id, body.product_id)
            balance = await _lock_balance(db, body.store_id, body.product_id)

            movement = InventoryMovement(
                movement_id=uuid.uuid4(),
                operation_id=body.operation_id,
                store_id=body.store_id,
                product_id=body.product_id,
                movement_type=MovementTypeEnum.return_,
                quantity_delta=body.quantity,
                occurred_at=_now(),
                created_at=_now(),
            )
            db.add(movement)

            balance.quantity += body.quantity
            balance.version += 1
            balance.updated_at = _now()

        return MutationResponse(
            movement_id=movement.movement_id,
            new_quantity=balance.quantity,
            version=balance.version,
        )

    except DuplicateOperationError:
        raise HTTPException(status_code=409, detail="Duplicate operation_id")
    except NotFoundError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except IntegrityError:
        raise HTTPException(status_code=409, detail="Duplicate operation_id")


# ── Transfer ──────────────────────────────────────────────────────────────────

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
    try:
        async with db.begin():
            # Idempotency: check for either movement leg with this operation_id
            for store_id in (body.from_store_id, body.to_store_id):
                stmt = (
                    select(InventoryMovement.movement_id)
                    .where(
                        InventoryMovement.operation_id == body.operation_id,
                        InventoryMovement.store_id == store_id,
                        InventoryMovement.product_id == body.product_id,
                    )
                    .with_for_update(skip_locked=True)
                    .limit(1)
                )
                existing = await db.execute(stmt)
                if existing.scalar_one_or_none() is not None:
                    raise DuplicateOperationError()

            # INVARIANT: always lock lower UUID store_id first to prevent deadlock.
            first_id, second_id = sorted(
                [body.from_store_id, body.to_store_id], key=lambda u: u.bytes
            )
            first_balance = await _lock_balance(db, first_id, body.product_id)
            second_balance = await _lock_balance(db, second_id, body.product_id)

            # Identify which locked row is source vs destination
            from_balance = first_balance if first_id == body.from_store_id else second_balance
            to_balance = second_balance if second_id == body.to_store_id else first_balance

            # Validate source stock
            if from_balance.quantity - body.quantity < 0:
                raise InsufficientStockError(from_balance.quantity, body.quantity)

            now = _now()

            # Insert transfer_out movement
            out_movement = InventoryMovement(
                movement_id=uuid.uuid4(),
                operation_id=body.operation_id,
                store_id=body.from_store_id,
                product_id=body.product_id,
                movement_type=MovementTypeEnum.transfer_out,
                quantity_delta=-body.quantity,
                occurred_at=now,
                created_at=now,
            )
            db.add(out_movement)

            # Insert transfer_in movement
            in_movement = InventoryMovement(
                movement_id=uuid.uuid4(),
                operation_id=body.operation_id,
                store_id=body.to_store_id,
                product_id=body.product_id,
                movement_type=MovementTypeEnum.transfer_in,
                quantity_delta=body.quantity,
                occurred_at=now,
                created_at=now,
            )
            db.add(in_movement)

            # Update both balances
            from_balance.quantity -= body.quantity
            from_balance.version += 1
            from_balance.updated_at = now

            to_balance.quantity += body.quantity
            to_balance.version += 1
            to_balance.updated_at = now

        return TransferResponse(
            out_movement_id=out_movement.movement_id,
            in_movement_id=in_movement.movement_id,
            from_new_quantity=from_balance.quantity,
            to_new_quantity=to_balance.quantity,
        )

    except DuplicateOperationError:
        raise HTTPException(status_code=409, detail="Duplicate operation_id")
    except InsufficientStockError as e:
        raise HTTPException(
            status_code=422,
            detail=f"Insufficient stock at source store: {e}",
        )
    except NotFoundError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except IntegrityError:
        raise HTTPException(status_code=409, detail="Duplicate operation_id")
