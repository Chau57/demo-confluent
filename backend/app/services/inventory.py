"""Atomic inventory application service.

This module owns transaction boundaries, row locking, idempotency checks, and
inventory movements. It intentionally has no FastAPI or Kafka dependency.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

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


class InventoryServiceError(Exception):
    """Base class for expected inventory business failures."""


class DuplicateOperationError(InventoryServiceError):
    pass


class InsufficientStockError(InventoryServiceError):
    def __init__(self, have: int, requested: int) -> None:
        self.have = have
        self.requested = requested
        super().__init__(f"Insufficient stock: have {have}, requested {requested}")


class InventoryNotFoundError(InventoryServiceError):
    def __init__(self, entity: str, id_: uuid.UUID) -> None:
        self.entity = entity
        self.id_ = id_
        super().__init__(f"{entity} not found: {id_}")


def _now() -> datetime:
    return datetime.now(timezone.utc)


async def _check_idempotency(
    session: AsyncSession,
    operation_id: uuid.UUID,
    store_id: uuid.UUID,
    product_id: uuid.UUID,
) -> None:
    result = await session.execute(
        select(InventoryMovement.movement_id)
        .where(
            InventoryMovement.operation_id == operation_id,
            InventoryMovement.store_id == store_id,
            InventoryMovement.product_id == product_id,
        )
        .with_for_update(skip_locked=True)
        .limit(1)
    )
    if result.scalar_one_or_none() is not None:
        raise DuplicateOperationError()


async def _lock_balance(
    session: AsyncSession,
    store_id: uuid.UUID,
    product_id: uuid.UUID,
) -> InventoryBalance:
    result = await session.execute(
        select(InventoryBalance)
        .where(
            InventoryBalance.store_id == store_id,
            InventoryBalance.product_id == product_id,
        )
        .with_for_update()
    )
    balance = result.scalar_one_or_none()
    if balance is None:
        raise InventoryNotFoundError("InventoryBalance", product_id)
    return balance


async def checkout_inventory(
    session: AsyncSession, command: CheckoutRequest
) -> CheckoutResponse:
    async with session.begin():
        existing = await session.execute(
            select(InventoryMovement.movement_id)
            .where(InventoryMovement.operation_id == command.operation_id)
            .limit(1)
        )
        if existing.scalar_one_or_none() is not None:
            raise DuplicateOperationError()

        product_ids = sorted(
            (item.product_id for item in command.items), key=lambda value: value.bytes
        )
        locked = await session.execute(
            select(InventoryBalance)
            .where(
                InventoryBalance.store_id == command.store_id,
                InventoryBalance.product_id.in_(product_ids),
            )
            .order_by(InventoryBalance.product_id)
            .with_for_update()
        )
        balances = {row.product_id: row for row in locked.scalars().all()}

        for item in command.items:
            balance = balances.get(item.product_id)
            if balance is None:
                raise InventoryNotFoundError("InventoryBalance", item.product_id)
            if balance.quantity < item.quantity:
                raise InsufficientStockError(balance.quantity, item.quantity)

        now = _now()
        lines: list[CheckoutLineResponse] = []
        for item in command.items:
            balance = balances[item.product_id]
            movement = InventoryMovement(
                movement_id=uuid.uuid4(),
                operation_id=command.operation_id,
                store_id=command.store_id,
                product_id=item.product_id,
                movement_type=MovementTypeEnum.sale,
                quantity_delta=-item.quantity,
                occurred_at=now,
                created_at=now,
            )
            session.add(movement)
            balance.quantity -= item.quantity
            balance.version += 1
            balance.updated_at = now
            lines.append(
                CheckoutLineResponse(
                    movement_id=movement.movement_id,
                    product_id=item.product_id,
                    quantity=item.quantity,
                    new_quantity=balance.quantity,
                    version=balance.version,
                )
            )

    return CheckoutResponse(
        order_id=command.operation_id,
        store_id=command.store_id,
        item_count=sum(item.quantity for item in command.items),
        lines=lines,
    )


async def sell_inventory(
    session: AsyncSession, command: SellRequest
) -> MutationResponse:
    async with session.begin():
        await _check_idempotency(
            session, command.operation_id, command.store_id, command.product_id
        )
        balance = await _lock_balance(session, command.store_id, command.product_id)
        if balance.quantity < command.quantity:
            raise InsufficientStockError(balance.quantity, command.quantity)

        now = _now()
        movement = InventoryMovement(
            movement_id=uuid.uuid4(),
            operation_id=command.operation_id,
            store_id=command.store_id,
            product_id=command.product_id,
            movement_type=MovementTypeEnum.sale,
            quantity_delta=-command.quantity,
            occurred_at=now,
            created_at=now,
        )
        session.add(movement)
        balance.quantity -= command.quantity
        balance.version += 1
        balance.updated_at = now

    return MutationResponse(
        movement_id=movement.movement_id,
        new_quantity=balance.quantity,
        version=balance.version,
    )


async def restock_inventory(
    session: AsyncSession, command: RestockRequest
) -> MutationResponse:
    async with session.begin():
        await _check_idempotency(
            session, command.operation_id, command.store_id, command.product_id
        )
        balance = await _lock_balance(session, command.store_id, command.product_id)
        now = _now()
        movement = InventoryMovement(
            movement_id=uuid.uuid4(),
            operation_id=command.operation_id,
            store_id=command.store_id,
            product_id=command.product_id,
            movement_type=MovementTypeEnum.restock,
            quantity_delta=command.quantity,
            occurred_at=now,
            created_at=now,
        )
        session.add(movement)
        balance.quantity += command.quantity
        balance.version += 1
        balance.updated_at = now

    return MutationResponse(
        movement_id=movement.movement_id,
        new_quantity=balance.quantity,
        version=balance.version,
    )


async def return_inventory(
    session: AsyncSession, command: ReturnRequest
) -> MutationResponse:
    async with session.begin():
        await _check_idempotency(
            session, command.operation_id, command.store_id, command.product_id
        )
        balance = await _lock_balance(session, command.store_id, command.product_id)
        now = _now()
        movement = InventoryMovement(
            movement_id=uuid.uuid4(),
            operation_id=command.operation_id,
            store_id=command.store_id,
            product_id=command.product_id,
            movement_type=MovementTypeEnum.return_,
            quantity_delta=command.quantity,
            occurred_at=now,
            created_at=now,
        )
        session.add(movement)
        balance.quantity += command.quantity
        balance.version += 1
        balance.updated_at = now

    return MutationResponse(
        movement_id=movement.movement_id,
        new_quantity=balance.quantity,
        version=balance.version,
    )


async def transfer_inventory(
    session: AsyncSession, command: TransferRequest
) -> TransferResponse:
    async with session.begin():
        for store_id in (command.from_store_id, command.to_store_id):
            existing = await session.execute(
                select(InventoryMovement.movement_id)
                .where(
                    InventoryMovement.operation_id == command.operation_id,
                    InventoryMovement.store_id == store_id,
                    InventoryMovement.product_id == command.product_id,
                )
                .with_for_update(skip_locked=True)
                .limit(1)
            )
            if existing.scalar_one_or_none() is not None:
                raise DuplicateOperationError()

        first_id, second_id = sorted(
            [command.from_store_id, command.to_store_id], key=lambda value: value.bytes
        )
        first_balance = await _lock_balance(session, first_id, command.product_id)
        second_balance = await _lock_balance(session, second_id, command.product_id)
        from_balance = (
            first_balance if first_id == command.from_store_id else second_balance
        )
        to_balance = (
            second_balance if second_id == command.to_store_id else first_balance
        )
        if from_balance.quantity < command.quantity:
            raise InsufficientStockError(from_balance.quantity, command.quantity)

        now = _now()
        out_movement = InventoryMovement(
            movement_id=uuid.uuid4(),
            operation_id=command.operation_id,
            store_id=command.from_store_id,
            product_id=command.product_id,
            movement_type=MovementTypeEnum.transfer_out,
            quantity_delta=-command.quantity,
            occurred_at=now,
            created_at=now,
        )
        in_movement = InventoryMovement(
            movement_id=uuid.uuid4(),
            operation_id=command.operation_id,
            store_id=command.to_store_id,
            product_id=command.product_id,
            movement_type=MovementTypeEnum.transfer_in,
            quantity_delta=command.quantity,
            occurred_at=now,
            created_at=now,
        )
        session.add(out_movement)
        session.add(in_movement)
        from_balance.quantity -= command.quantity
        from_balance.version += 1
        from_balance.updated_at = now
        to_balance.quantity += command.quantity
        to_balance.version += 1
        to_balance.updated_at = now

    return TransferResponse(
        out_movement_id=out_movement.movement_id,
        in_movement_id=in_movement.movement_id,
        from_new_quantity=from_balance.quantity,
        to_new_quantity=to_balance.quantity,
    )
