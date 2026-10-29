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

import contextvars
import uuid
from datetime import datetime, timezone
from typing import Any

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

import inventory_command_bus
from database import SourceSession, get_source_db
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

# Public endpoints publish to Kafka. The command processor sets this flag while
# invoking the same transaction code so commands are not re-published.
_processing_command: contextvars.ContextVar[bool] = contextvars.ContextVar(
    "processing_inventory_command", default=False
)


async def _submit(operation_type: str, body: Any, response_type: type[Any]) -> Any:
    try:
        response = await inventory_command_bus.submit(
            operation_type,
            body.model_dump(mode="json"),
        )
    except inventory_command_bus.CommandBusUnavailable as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except inventory_command_bus.CommandRejected as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.detail) from exc
    return response_type(**response)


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
    if not _processing_command.get():
        return await _submit("checkout", body, CheckoutResponse)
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


def _event(
    *, operation_id: uuid.UUID, event_type: str, store_id: uuid.UUID,
    product_id: uuid.UUID, quantity_delta: int, new_quantity: int,
    version: int | None = None,
) -> dict[str, Any]:
    return {
        "event_id": str(uuid.uuid4()), "operation_id": str(operation_id),
        "event_type": event_type, "store_id": str(store_id),
        "product_id": str(product_id), "quantity_delta": quantity_delta,
        "new_quantity": new_quantity, "version": version,
        "occurred_at": _now().isoformat(), "producer": "fastapi",
    }


async def process_inventory_command(command: dict[str, Any]) -> dict[str, Any]:
    """Execute a Kafka command against the source DB and emit domain facts."""
    operation_id = str(command.get("operation_id", ""))
    operation_type = str(command.get("operation_type", ""))
    payload = command.get("payload")
    if not isinstance(payload, dict):
        return {"ok": False, "operation_id": operation_id, "status_code": 422,
                "detail": "Command payload must be an object", "events": []}

    token = _processing_command.set(True)
    try:
        async with SourceSession() as db:
            if operation_type == "sell":
                body = SellRequest(**payload)
                result = await sell(body, db)
                events = [_event(operation_id=body.operation_id, event_type="InventorySold",
                    store_id=body.store_id, product_id=body.product_id,
                    quantity_delta=-body.quantity, new_quantity=result.new_quantity,
                    version=result.version)]
            elif operation_type == "restock":
                body = RestockRequest(**payload)
                result = await restock(body, db)
                events = [_event(operation_id=body.operation_id, event_type="InventoryRestocked",
                    store_id=body.store_id, product_id=body.product_id,
                    quantity_delta=body.quantity, new_quantity=result.new_quantity,
                    version=result.version)]
            elif operation_type == "return":
                body = ReturnRequest(**payload)
                result = await return_products(body, db)
                events = [_event(operation_id=body.operation_id, event_type="InventoryReturned",
                    store_id=body.store_id, product_id=body.product_id,
                    quantity_delta=body.quantity, new_quantity=result.new_quantity,
                    version=result.version)]
            elif operation_type == "transfer":
                body = TransferRequest(**payload)
                result = await transfer(body, db)
                events = [
                    _event(operation_id=body.operation_id, event_type="InventoryTransferredOut",
                        store_id=body.from_store_id, product_id=body.product_id,
                        quantity_delta=-body.quantity, new_quantity=result.from_new_quantity),
                    _event(operation_id=body.operation_id, event_type="InventoryTransferredIn",
                        store_id=body.to_store_id, product_id=body.product_id,
                        quantity_delta=body.quantity, new_quantity=result.to_new_quantity),
                ]
            elif operation_type == "checkout":
                body = CheckoutRequest(**payload)
                result = await checkout(body, db)
                events = [_event(operation_id=body.operation_id, event_type="InventorySold",
                    store_id=body.store_id, product_id=line.product_id,
                    quantity_delta=-line.quantity, new_quantity=line.new_quantity,
                    version=line.version) for line in result.lines]
            else:
                return {"ok": False, "operation_id": operation_id, "status_code": 422,
                        "detail": f"Unknown inventory operation: {operation_type}", "events": []}
    except HTTPException as exc:
        return {"ok": False, "operation_id": operation_id, "status_code": exc.status_code,
                "detail": str(exc.detail), "events": []}
    except ValueError as exc:
        return {"ok": False, "operation_id": operation_id, "status_code": 422,
                "detail": str(exc), "events": []}
    finally:
        _processing_command.reset(token)

    return {"ok": True, "operation_id": operation_id, "operation_type": operation_type,
            "response": result.model_dump(mode="json"), "events": events}


@router.get("/command-bus/status", summary="Get inventory Kafka command bus status",
            description="Reports whether the FastAPI producer and command processor are connected.")
async def command_bus_status() -> dict[str, Any]:
    return inventory_command_bus.status()


@router.get("/operations/{operation_id}", summary="Get a processed inventory command result",
            description="Returns the latest result for an operation handled by this demo instance.")
async def operation_result(operation_id: uuid.UUID) -> dict[str, Any]:
    result = inventory_command_bus.get_result(str(operation_id))
    if result is None:
        raise HTTPException(status_code=404, detail="Operation result not found")
    return result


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
    if not _processing_command.get():
        return await _submit("sell", body, MutationResponse)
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
    if not _processing_command.get():
        return await _submit("restock", body, MutationResponse)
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
    if not _processing_command.get():
        return await _submit("return", body, MutationResponse)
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
    if not _processing_command.get():
        return await _submit("transfer", body, TransferResponse)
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
