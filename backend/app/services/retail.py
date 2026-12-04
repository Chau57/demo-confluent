from __future__ import annotations

import hashlib
import json
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from pydantic import BaseModel
from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from models import (
    Customer, IdempotencyKey, InventoryBalance, OrderStatusEnum, Product,
    Restock, SalesOrder, SalesOrderItem, SalesReturn, SalesReturnItem, StockTransfer, Store,
)
from schemas import (
    CompleteOrderResponse, CreateOrderRequest, CreateReturnRequest,
    CreateTransferRequest, OrderItemResponse, OrderResponse, ReplenishmentRequest,
    ReplenishmentResponse, RestockRequest, RestockResponse, ReturnItemResponse,
    ReturnResponse, TransferResponse,
)


class RetailError(Exception):
    code = "VALIDATION_ERROR"
    status_code = 422

    def __init__(self, message: str, details: dict | None = None) -> None:
        self.message = message
        self.details = details
        super().__init__(message)


class NotFoundError(RetailError):
    code = "NOT_FOUND"
    status_code = 404


class IdempotencyConflictError(RetailError):
    code = "IDEMPOTENCY_CONFLICT"
    status_code = 409


class OrderNotCompletableError(RetailError):
    code = "ORDER_NOT_COMPLETABLE"
    status_code = 409


class InsufficientStockError(RetailError):
    code = "INSUFFICIENT_STOCK"
    status_code = 422


class ReturnExceedsPurchasedError(RetailError):
    code = "RETURN_EXCEEDS_PURCHASED"
    status_code = 422


class TransferAlreadyOpenError(RetailError):
    code = "TRANSFER_ALREADY_OPEN"
    status_code = 409


class InvalidTransferStateError(RetailError):
    code = "TRANSFER_INVALID_STATE"
    status_code = 409


class RestockNotAllowedError(RetailError):
    code = "RESTOCK_DC_ONLY"
    status_code = 422


RETURN_WINDOW_DAYS = 3


def _return_deadline(order: SalesOrder) -> datetime | None:
    if order.status in (OrderStatusEnum.delivered, OrderStatusEnum.received) and order.completed_at:
        return order.completed_at + timedelta(days=RETURN_WINDOW_DAYS)
    return None


def _finalize_expired_order(order: SalesOrder, now: datetime) -> bool:
    deadline = _return_deadline(order)
    if deadline and deadline <= now:
        order.status = OrderStatusEnum.completed
        return True
    return False


def _hash(request: BaseModel | dict) -> str:
    payload = request.model_dump(mode="json") if isinstance(request, BaseModel) else request
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


async def _idempotency(
    session: AsyncSession, scope: str, key: str, request_hash: str
) -> IdempotencyKey | None:
    await session.execute(
        select(func.pg_advisory_xact_lock(func.hashtextextended(f"{scope}:{key}", 0)))
    )
    record = await session.get(IdempotencyKey, (scope, key), with_for_update=True)
    if record and record.request_hash != request_hash:
        raise IdempotencyConflictError("Idempotency key was already used with another payload")
    return record


def _record_key(
    session: AsyncSession, scope: str, key: str, request_hash: str,
    result_type: str, result_id: uuid.UUID,
) -> None:
    session.add(IdempotencyKey(
        scope=scope, key=key, request_hash=request_hash, status="COMPLETED",
        result_type=result_type, result_id=result_id,
    ))


async def _order_response(
    session: AsyncSession, order: SalesOrder, replayed: bool = False
) -> OrderResponse:
    item_rows = (await session.execute(
        select(SalesOrderItem, Product)
        .join(Product, Product.product_id == SalesOrderItem.product_id)
        .where(SalesOrderItem.order_id == order.order_id)
        .order_by(Product.sku)
    )).all()
    returned = dict((await session.execute(
        select(SalesReturnItem.order_item_id, func.coalesce(func.sum(SalesReturnItem.quantity), 0))
        .join(SalesReturn, SalesReturn.return_id == SalesReturnItem.return_id)
        .where(SalesReturn.order_id == order.order_id)
        .group_by(SalesReturnItem.order_item_id)
    )).all())
    items = [
        OrderItemResponse(
            order_item_id=item.order_item_id, product_id=item.product_id,
            sku=product.sku, name=product.name, quantity=item.quantity,
            unit_price_vnd=item.unit_price_vnd, line_total_vnd=item.line_total_vnd,
            returned_quantity=int(returned.get(item.order_item_id, 0)),
            eligible_return_quantity=item.quantity - int(returned.get(item.order_item_id, 0)),
        )
        for item, product in item_rows
    ]
    return OrderResponse(
        order_id=order.order_id, customer_id=order.customer_id, store_id=order.store_id,
        status=order.status.value, total_vnd=order.total_vnd, created_at=order.created_at,
        completed_at=order.completed_at, return_deadline=_return_deadline(order),
        items=items, replayed=replayed,
    )


async def get_order(session: AsyncSession, order_id: uuid.UUID) -> OrderResponse:
    order = await session.get(SalesOrder, order_id)
    if not order:
        raise NotFoundError("Order not found", {"order_id": str(order_id)})
    if _finalize_expired_order(order, datetime.now(timezone.utc)):
        await session.commit()
    return await _order_response(session, order)


async def list_orders(
    session: AsyncSession, limit: int = 100, status: str | None = None,
    customer_id: uuid.UUID | None = None,
) -> list[OrderResponse]:
    stmt = select(SalesOrder).order_by(SalesOrder.created_at.desc()).limit(limit)
    if status:
        stmt = stmt.where(SalesOrder.status == OrderStatusEnum(status))
    if customer_id:
        stmt = stmt.where(SalesOrder.customer_id == customer_id)
    orders = (await session.execute(stmt)).scalars().all()
    if not orders:
        return []
    finalized = [_finalize_expired_order(order, datetime.now(timezone.utc)) for order in orders]
    if any(finalized):
        await session.commit()

    order_ids = [order.order_id for order in orders]
    item_rows = (await session.execute(
        select(SalesOrderItem, Product)
        .join(Product, Product.product_id == SalesOrderItem.product_id)
        .where(SalesOrderItem.order_id.in_(order_ids))
        .order_by(Product.sku)
    )).all()
    returned = dict((await session.execute(
        select(SalesReturnItem.order_item_id, func.coalesce(func.sum(SalesReturnItem.quantity), 0))
        .join(SalesReturn, SalesReturn.return_id == SalesReturnItem.return_id)
        .where(SalesReturn.order_id.in_(order_ids))
        .group_by(SalesReturnItem.order_item_id)
    )).all())
    items_by_order: dict[uuid.UUID, list[OrderItemResponse]] = {order_id: [] for order_id in order_ids}
    for item, product in item_rows:
        returned_quantity = int(returned.get(item.order_item_id, 0))
        items_by_order[item.order_id].append(OrderItemResponse(
            order_item_id=item.order_item_id, product_id=item.product_id,
            sku=product.sku, name=product.name, quantity=item.quantity,
            unit_price_vnd=item.unit_price_vnd, line_total_vnd=item.line_total_vnd,
            returned_quantity=returned_quantity,
            eligible_return_quantity=item.quantity - returned_quantity,
        ))
    return [OrderResponse(
        order_id=order.order_id, customer_id=order.customer_id, store_id=order.store_id,
        status=order.status.value, total_vnd=order.total_vnd, created_at=order.created_at,
        completed_at=order.completed_at, return_deadline=_return_deadline(order),
        items=items_by_order[order.order_id],
    ) for order in orders]


async def create_order(
    session: AsyncSession, request: CreateOrderRequest, key: str
) -> OrderResponse:
    request_hash = _hash(request)
    async with session.begin():
        previous = await _idempotency(session, "create-order", key, request_hash)
        if previous:
            order = await session.get(SalesOrder, previous.result_id)
            return await _order_response(session, order, replayed=True)
        store = await session.get(Store, request.store_id)
        if not store or not store.active or store.node_type != "STORE":
            raise NotFoundError("Active store not found", {"store_id": str(request.store_id)})
        if request.customer_id:
            customer = await session.get(Customer, request.customer_id)
            if not customer or not customer.active:
                raise NotFoundError("Active customer not found", {"customer_id": str(request.customer_id)})
        product_ids = sorted((line.product_id for line in request.items), key=lambda x: x.bytes)
        products = (await session.execute(
            select(Product).where(Product.product_id.in_(product_ids), Product.active.is_(True))
            .order_by(Product.product_id)
        )).scalars().all()
        product_map = {product.product_id: product for product in products}
        if len(product_map) != len(product_ids):
            missing = next(product_id for product_id in product_ids if product_id not in product_map)
            raise NotFoundError("Active product not found", {"product_id": str(missing)})
        order = SalesOrder(
            order_id=uuid.uuid4(), customer_id=request.customer_id, store_id=request.store_id,
            status=OrderStatusEnum.pending, total_vnd=Decimal(0), idempotency_key=key,
        )
        total = Decimal(0)
        session.add(order)
        for line in request.items:
            product = product_map[line.product_id]
            line_total = product.unit_price * line.quantity
            total += line_total
            session.add(SalesOrderItem(
                order_item_id=uuid.uuid4(), order_id=order.order_id,
                product_id=line.product_id, quantity=line.quantity,
                unit_price_vnd=product.unit_price, line_total_vnd=line_total,
            ))
        order.total_vnd = total
        _record_key(session, "create-order", key, request_hash, "order", order.order_id)
        await session.flush()
        response = await _order_response(session, order)
    return response


async def complete_order(
    session: AsyncSession, order_id: uuid.UUID, key: str
) -> CompleteOrderResponse:
    request_hash = _hash({"order_id": str(order_id)})
    async with session.begin():
        previous = await _idempotency(session, "complete-order", key, request_hash)
        if previous:
            order = await session.get(SalesOrder, previous.result_id)
            return CompleteOrderResponse(**(await _order_response(session, order, True)).model_dump())
        order = (await session.execute(
            select(SalesOrder).where(SalesOrder.order_id == order_id).with_for_update()
        )).scalar_one_or_none()
        if not order:
            raise NotFoundError("Order not found", {"order_id": str(order_id)})
        if order.status != OrderStatusEnum.pending:
            raise OrderNotCompletableError("Only pending orders can be completed")
        items = (await session.execute(
            select(SalesOrderItem).where(SalesOrderItem.order_id == order_id)
            .order_by(SalesOrderItem.product_id)
        )).scalars().all()
        product_ids = [item.product_id for item in items]
        balances = (await session.execute(
            select(InventoryBalance)
            .where(InventoryBalance.store_id == order.store_id, InventoryBalance.product_id.in_(product_ids))
            .order_by(InventoryBalance.product_id).with_for_update()
        )).scalars().all()
        balance_map = {balance.product_id: balance for balance in balances}
        for item in items:
            balance = balance_map.get(item.product_id)
            if not balance:
                raise NotFoundError("Inventory balance not found", {"product_id": str(item.product_id)})
            if balance.quantity < item.quantity:
                raise InsufficientStockError(
                    "Insufficient stock", {
                        "product_id": str(item.product_id), "available": balance.quantity,
                        "requested": item.quantity,
                    },
                )
        now = datetime.now(timezone.utc)
        for item in items:
            balance = balance_map[item.product_id]
            balance.quantity -= item.quantity
            balance.version += 1
            balance.updated_at = now
        order.status = OrderStatusEnum.shipping
        order.completed_at = None
        _record_key(session, "complete-order", key, request_hash, "order", order.order_id)
        await session.flush()
        response = CompleteOrderResponse(**(await _order_response(session, order)).model_dump())
    return response


async def receive_order(
    session: AsyncSession, order_id: uuid.UUID, key: str
) -> OrderResponse:
    request_hash = _hash({"order_id": str(order_id)})
    async with session.begin():
        previous = await _idempotency(session, "receive-order", key, request_hash)
        if previous:
            order = await session.get(SalesOrder, previous.result_id)
            return await _order_response(session, order, replayed=True)
        order = (await session.execute(
            select(SalesOrder).where(SalesOrder.order_id == order_id).with_for_update()
        )).scalar_one_or_none()
        if not order:
            raise NotFoundError("Order not found", {"order_id": str(order_id)})
        if order.status != OrderStatusEnum.shipping:
            raise OrderNotCompletableError("Only shipping orders can be marked as delivered")
        order.status = OrderStatusEnum.delivered
        order.completed_at = datetime.now(timezone.utc)
        _record_key(session, "receive-order", key, request_hash, "order", order.order_id)
        await session.flush()
        response = await _order_response(session, order)
    return response


async def restock(
    session: AsyncSession, request: RestockRequest, key: str
) -> RestockResponse:
    request_hash = _hash(request)
    async with session.begin():
        previous = await _idempotency(session, "restock", key, request_hash)
        if previous:
            restock_row = await session.get(Restock, previous.result_id)
            balance = await session.get(InventoryBalance, (restock_row.store_id, restock_row.product_id))
            return RestockResponse(
                restock_id=restock_row.restock_id, store_id=restock_row.store_id,
                product_id=restock_row.product_id, new_quantity=balance.quantity,
                version=balance.version, replayed=True,
            )
        # Supplier stock enters the network at the distribution center only. Stores are supplied
        # by a stock transfer, so the DC balance always reflects what left it.
        node = await session.get(Store, request.store_id)
        if not node:
            raise NotFoundError("Location not found", {"store_id": str(request.store_id)})
        if node.node_type != "DC":
            raise RestockNotAllowedError(
                "Supplier restock is only allowed at a distribution center; supply a store with a stock transfer",
                {"store_id": str(request.store_id), "node_type": node.node_type},
            )
        balance = (await session.execute(
            select(InventoryBalance).where(
                InventoryBalance.store_id == request.store_id,
                InventoryBalance.product_id == request.product_id,
            ).with_for_update()
        )).scalar_one_or_none()
        if not balance:
            raise NotFoundError("Inventory balance not found")
        now = datetime.now(timezone.utc)
        restock_row = Restock(
            restock_id=uuid.uuid4(), operation_id=uuid.uuid4(), idempotency_key=key,
            store_id=request.store_id, product_id=request.product_id,
            quantity=request.quantity, occurred_at=now,
        )
        session.add(restock_row)
        balance.quantity += request.quantity
        balance.version += 1
        balance.updated_at = now
        _record_key(session, "restock", key, request_hash, "restock", restock_row.restock_id)
        response = RestockResponse(
            restock_id=restock_row.restock_id, store_id=request.store_id,
            product_id=request.product_id, new_quantity=balance.quantity, version=balance.version,
        )
    return response


async def create_return(
    session: AsyncSession, order_id: uuid.UUID, request: CreateReturnRequest, key: str
) -> ReturnResponse:
    request_hash = _hash({"order_id": str(order_id), **request.model_dump(mode="json")})
    async with session.begin():
        previous = await _idempotency(session, "create-return", key, request_hash)
        if previous:
            existing = await session.get(SalesReturn, previous.result_id)
            return ReturnResponse(
                return_id=existing.return_id, order_id=existing.order_id,
                refund_total_vnd=existing.refund_total_vnd, created_at=existing.created_at,
                items=[ReturnItemResponse.model_validate(x, from_attributes=True) for x in existing.items],
                replayed=True,
            )
        order = (await session.execute(
            select(SalesOrder).where(SalesOrder.order_id == order_id).with_for_update()
        )).scalar_one_or_none()
        if not order:
            raise NotFoundError("Order not found")
        if order.status not in (OrderStatusEnum.delivered, OrderStatusEnum.received):
            raise OrderNotCompletableError("Returns require a delivered order")
        deadline = _return_deadline(order)
        if not deadline or deadline <= datetime.now(timezone.utc):
            raise OrderNotCompletableError("The 3-day return window has closed")
        requested_ids = sorted((line.order_item_id for line in request.items), key=lambda x: x.bytes)
        order_items = (await session.execute(
            select(SalesOrderItem).where(
                SalesOrderItem.order_id == order_id,
                SalesOrderItem.order_item_id.in_(requested_ids),
            ).order_by(SalesOrderItem.order_item_id).with_for_update(of=SalesOrderItem)
        )).scalars().all()
        item_map = {item.order_item_id: item for item in order_items}
        if len(item_map) != len(requested_ids):
            raise NotFoundError("Order item not found")
        returned = dict((await session.execute(
            select(SalesReturnItem.order_item_id, func.coalesce(func.sum(SalesReturnItem.quantity), 0))
            .where(SalesReturnItem.order_item_id.in_(requested_ids))
            .group_by(SalesReturnItem.order_item_id)
        )).all())
        for line in request.items:
            purchased = item_map[line.order_item_id].quantity
            already = int(returned.get(line.order_item_id, 0))
            if already + line.quantity > purchased:
                raise ReturnExceedsPurchasedError(
                    "Return quantity exceeds eligible purchased quantity",
                    {"order_item_id": str(line.order_item_id), "eligible": purchased - already},
                )
        restock_lines = [line for line in request.items if line.restockable]
        products_to_lock = sorted(
            (item_map[line.order_item_id].product_id for line in restock_lines), key=lambda x: x.bytes
        )
        balances = (await session.execute(
            select(InventoryBalance).where(
                InventoryBalance.store_id == order.store_id,
                InventoryBalance.product_id.in_(products_to_lock),
            ).order_by(InventoryBalance.product_id).with_for_update()
        )).scalars().all() if products_to_lock else []
        balance_map = {balance.product_id: balance for balance in balances}
        now = datetime.now(timezone.utc)
        sale_return = SalesReturn(
            return_id=uuid.uuid4(), order_id=order_id, idempotency_key=key,
            refund_total_vnd=Decimal(0), created_at=now,
        )
        session.add(sale_return)
        # Establish the parent row before return items reference return_id.
        await session.flush()
        response_items = []
        total = Decimal(0)
        for line in request.items:
            item = item_map[line.order_item_id]
            refund = item.unit_price_vnd * line.quantity
            total += refund
            return_item = SalesReturnItem(
                return_item_id=uuid.uuid4(), return_id=sale_return.return_id,
                order_item_id=item.order_item_id, quantity=line.quantity,
                refund_amount_vnd=refund, restockable=line.restockable,
            )
            session.add(return_item)
            response_items.append(ReturnItemResponse.model_validate(return_item, from_attributes=True))
            if line.restockable:
                balance = balance_map.get(item.product_id)
                if not balance:
                    raise NotFoundError("Inventory balance not found")
                balance.quantity += line.quantity
                balance.version += 1
                balance.updated_at = now
        sale_return.refund_total_vnd = total
        await session.flush()
        purchased_total = int((await session.execute(
            select(func.coalesce(func.sum(SalesOrderItem.quantity), 0))
            .where(SalesOrderItem.order_id == order_id)
        )).scalar_one())
        returned_total = int((await session.execute(
            select(func.coalesce(func.sum(SalesReturnItem.quantity), 0))
            .join(SalesReturn, SalesReturn.return_id == SalesReturnItem.return_id)
            .where(SalesReturn.order_id == order_id)
        )).scalar_one())
        if returned_total >= purchased_total:
            order.status = OrderStatusEnum.returned
        _record_key(session, "create-return", key, request_hash, "return", sale_return.return_id)
        response = ReturnResponse(
            return_id=sale_return.return_id, order_id=order_id, refund_total_vnd=total,
            created_at=now, items=response_items,
        )
    return response


# ── Distribution center -> store transfers ──────────────────────────────────

def _transfer_response(transfer: StockTransfer, replayed: bool = False) -> TransferResponse:
    return TransferResponse(
        transfer_id=transfer.transfer_id, from_node_id=transfer.from_node_id,
        to_node_id=transfer.to_node_id, product_id=transfer.product_id,
        quantity=transfer.quantity, status=transfer.status, version=transfer.version,
        requested_at=transfer.requested_at, shipped_at=transfer.shipped_at,
        received_at=transfer.received_at, replayed=replayed,
    )


async def _locked_transfer(session: AsyncSession, transfer_id: uuid.UUID) -> StockTransfer:
    transfer = (await session.execute(
        select(StockTransfer).where(StockTransfer.transfer_id == transfer_id).with_for_update()
    )).scalar_one_or_none()
    if not transfer:
        raise NotFoundError("Transfer not found", {"transfer_id": str(transfer_id)})
    return transfer


async def get_transfer(session: AsyncSession, transfer_id: uuid.UUID) -> TransferResponse:
    transfer = await session.get(StockTransfer, transfer_id)
    if not transfer:
        raise NotFoundError("Transfer not found", {"transfer_id": str(transfer_id)})
    return _transfer_response(transfer)


async def list_transfers(
    session: AsyncSession, status: str | None = None, to_node_id: uuid.UUID | None = None,
    limit: int = 100,
) -> list[TransferResponse]:
    stmt = select(StockTransfer)
    if status:
        stmt = stmt.where(StockTransfer.status == status)
    if to_node_id:
        stmt = stmt.where(StockTransfer.to_node_id == to_node_id)
    stmt = stmt.order_by(StockTransfer.requested_at.desc()).limit(limit)
    return [_transfer_response(row) for row in (await session.execute(stmt)).scalars().all()]


async def request_transfer(
    session: AsyncSession, request: CreateTransferRequest, key: str
) -> TransferResponse:
    """Open a REQUESTED transfer from a distribution center to a store. Stock does not move yet."""
    request_hash = _hash(request)
    async with session.begin():
        previous = await _idempotency(session, "create-transfer", key, request_hash)
        if previous:
            return _transfer_response(await session.get(StockTransfer, previous.result_id), True)
        source = await session.get(Store, request.from_node_id)
        if not source or not source.active or source.node_type != "DC":
            raise NotFoundError("Active distribution center not found", {"from_node_id": str(request.from_node_id)})
        destination = await session.get(Store, request.to_node_id)
        if not destination or not destination.active or destination.node_type != "STORE":
            raise NotFoundError("Active store not found", {"to_node_id": str(request.to_node_id)})
        product = await session.get(Product, request.product_id)
        if not product or not product.active:
            raise NotFoundError("Active product not found", {"product_id": str(request.product_id)})
        open_transfer = (await session.execute(
            select(StockTransfer.transfer_id).where(
                StockTransfer.to_node_id == request.to_node_id,
                StockTransfer.product_id == request.product_id,
                StockTransfer.status.in_(("REQUESTED", "SHIPPED")),
            )
        )).scalar_one_or_none()
        if open_transfer:
            raise TransferAlreadyOpenError(
                "An open transfer already exists for this store and product",
                {"transfer_id": str(open_transfer)},
            )
        now = datetime.now(timezone.utc)
        transfer = StockTransfer(
            transfer_id=uuid.uuid4(), from_node_id=request.from_node_id, to_node_id=request.to_node_id,
            product_id=request.product_id, quantity=request.quantity, status="REQUESTED",
            idempotency_key=key, version=1, requested_at=now, updated_at=now,
        )
        await _flush_transfer(session, transfer)
        _record_key(session, "create-transfer", key, request_hash, "transfer", transfer.transfer_id)
        response = _transfer_response(transfer)
    return response


async def _flush_transfer(session: AsyncSession, transfer: StockTransfer) -> None:
    session.add(transfer)
    try:
        await session.flush()
    except IntegrityError as exc:
        # Two requests raced past the open-transfer check; the partial unique index decides.
        if "uq_open_transfer_per_store_product" in str(exc.orig):
            raise TransferAlreadyOpenError("An open transfer already exists for this store and product") from exc
        raise


def replenishment_quantity(threshold: int, current: int, dc_available: int) -> tuple[int, str | None]:
    """Quantity to move from the DC to a store, and why it is zero when it is.

    Same rule as Flink job 04: refill to twice the threshold, capped by what the DC holds. The
    caller has already established that no transfer is open for this store and product, so there is
    no incoming stock to subtract.
    """
    if current > threshold:
        return 0, "STORE_ABOVE_THRESHOLD"
    needed = 2 * threshold - current
    if needed <= 0:
        return 0, "NO_DEMAND"
    if dc_available <= 0:
        return 0, "DC_OUT_OF_STOCK"
    return min(needed, dc_available), None


async def request_replenishment(
    session: AsyncSession, request: ReplenishmentRequest, key: str
) -> ReplenishmentResponse:
    """Act on a replenishment signal by deciding from the authoritative state, not from the signal.

    The upstream recommendation only says "look at this store and product". The quantity is computed
    here from the current store balance, the open transfers and the DC balance, so a stale or
    replayed recommendation can never create a transfer the store no longer needs.

    * An open transfer is returned as-is (EXISTING) so the caller can resume it.
    * Nothing to do returns NOT_NEEDED with a reason and records nothing, so the same key is
      evaluated again against fresh state if the signal is replayed.
    """
    request_hash = _hash(request)
    async with session.begin():
        previous = await _idempotency(session, "replenish", key, request_hash)
        if previous:
            transfer = await session.get(StockTransfer, previous.result_id)
            return ReplenishmentResponse(outcome="CREATED", transfer=_transfer_response(transfer, True), replayed=True)
        store = await session.get(Store, request.store_id)
        if not store or not store.active or store.node_type != "STORE":
            raise NotFoundError("Active store not found", {"store_id": str(request.store_id)})
        product = await session.get(Product, request.product_id)
        if not product or not product.active:
            raise NotFoundError("Active product not found", {"product_id": str(request.product_id)})
        # The model supports several DCs, replenishment assumes one (see SPEC-004 section 2.3).
        dc = (await session.execute(
            select(Store).where(Store.node_type == "DC", Store.active.is_(True)).order_by(Store.code).limit(1)
        )).scalar_one_or_none()
        if not dc:
            raise NotFoundError("Active distribution center not found")
        open_transfer = (await session.execute(
            select(StockTransfer).where(
                StockTransfer.to_node_id == store.store_id,
                StockTransfer.product_id == product.product_id,
                StockTransfer.status.in_(("REQUESTED", "SHIPPED")),
            )
        )).scalar_one_or_none()
        if open_transfer:
            return ReplenishmentResponse(outcome="EXISTING", transfer=_transfer_response(open_transfer))
        quantities = {
            row.store_id: row.quantity for row in (await session.execute(
                select(InventoryBalance).where(
                    InventoryBalance.product_id == product.product_id,
                    InventoryBalance.store_id.in_((store.store_id, dc.store_id)),
                )
            )).scalars().all()
        }
        quantity, reason = replenishment_quantity(
            product.low_stock_threshold, quantities.get(store.store_id, 0), quantities.get(dc.store_id, 0),
        )
        if quantity <= 0:
            return ReplenishmentResponse(outcome="NOT_NEEDED", reason=reason)
        now = datetime.now(timezone.utc)
        transfer = StockTransfer(
            transfer_id=uuid.uuid4(), from_node_id=dc.store_id, to_node_id=store.store_id,
            product_id=product.product_id, quantity=quantity, status="REQUESTED",
            idempotency_key=key, version=1, requested_at=now, updated_at=now,
        )
        await _flush_transfer(session, transfer)
        _record_key(session, "replenish", key, request_hash, "transfer", transfer.transfer_id)
        return ReplenishmentResponse(outcome="CREATED", transfer=_transfer_response(transfer))


async def ship_transfer(session: AsyncSession, transfer_id: uuid.UUID, key: str) -> TransferResponse:
    """REQUESTED -> SHIPPED. Takes the stock out of the distribution center; it is now in transit."""
    request_hash = _hash({"transfer_id": str(transfer_id)})
    async with session.begin():
        previous = await _idempotency(session, "ship-transfer", key, request_hash)
        if previous:
            return _transfer_response(await session.get(StockTransfer, previous.result_id), True)
        transfer = await _locked_transfer(session, transfer_id)
        if transfer.status != "REQUESTED":
            raise InvalidTransferStateError(
                "Only a REQUESTED transfer can be shipped", {"status": transfer.status},
            )
        balance = (await session.execute(
            select(InventoryBalance).where(
                InventoryBalance.store_id == transfer.from_node_id,
                InventoryBalance.product_id == transfer.product_id,
            ).with_for_update()
        )).scalar_one_or_none()
        if not balance:
            raise NotFoundError("Inventory balance not found", {"product_id": str(transfer.product_id)})
        if balance.quantity < transfer.quantity:
            raise InsufficientStockError(
                "Insufficient stock", {
                    "product_id": str(transfer.product_id), "available": balance.quantity,
                    "requested": transfer.quantity,
                },
            )
        now = datetime.now(timezone.utc)
        balance.quantity -= transfer.quantity
        balance.version += 1
        balance.updated_at = now
        transfer.status = "SHIPPED"
        transfer.shipped_at = now
        transfer.version += 1
        transfer.updated_at = now
        _record_key(session, "ship-transfer", key, request_hash, "transfer", transfer.transfer_id)
        response = _transfer_response(transfer)
    return response


async def receive_transfer(session: AsyncSession, transfer_id: uuid.UUID, key: str) -> TransferResponse:
    """SHIPPED -> RECEIVED. Adds the in-transit stock to the destination store."""
    request_hash = _hash({"transfer_id": str(transfer_id)})
    async with session.begin():
        previous = await _idempotency(session, "receive-transfer", key, request_hash)
        if previous:
            return _transfer_response(await session.get(StockTransfer, previous.result_id), True)
        transfer = await _locked_transfer(session, transfer_id)
        if transfer.status != "SHIPPED":
            raise InvalidTransferStateError(
                "Only a SHIPPED transfer can be received", {"status": transfer.status},
            )
        # A store may not have a balance row for this product yet. Stock in transit must never be lost.
        await session.execute(
            pg_insert(InventoryBalance)
            .values(store_id=transfer.to_node_id, product_id=transfer.product_id, quantity=0, version=1)
            .on_conflict_do_nothing(index_elements=["store_id", "product_id"])
        )
        balance = (await session.execute(
            select(InventoryBalance).where(
                InventoryBalance.store_id == transfer.to_node_id,
                InventoryBalance.product_id == transfer.product_id,
            ).with_for_update().execution_options(populate_existing=True)
        )).scalar_one()
        now = datetime.now(timezone.utc)
        balance.quantity += transfer.quantity
        balance.version += 1
        balance.updated_at = now
        transfer.status = "RECEIVED"
        transfer.received_at = now
        transfer.version += 1
        transfer.updated_at = now
        _record_key(session, "receive-transfer", key, request_hash, "transfer", transfer.transfer_id)
        response = _transfer_response(transfer)
    return response


async def cancel_transfer(session: AsyncSession, transfer_id: uuid.UUID, key: str) -> TransferResponse:
    """REQUESTED -> CANCELLED. A shipped transfer cannot be cancelled because the stock already left."""
    request_hash = _hash({"transfer_id": str(transfer_id)})
    async with session.begin():
        previous = await _idempotency(session, "cancel-transfer", key, request_hash)
        if previous:
            return _transfer_response(await session.get(StockTransfer, previous.result_id), True)
        transfer = await _locked_transfer(session, transfer_id)
        if transfer.status != "REQUESTED":
            raise InvalidTransferStateError(
                "Only a REQUESTED transfer can be cancelled", {"status": transfer.status},
            )
        now = datetime.now(timezone.utc)
        transfer.status = "CANCELLED"
        transfer.version += 1
        transfer.updated_at = now
        _record_key(session, "cancel-transfer", key, request_hash, "transfer", transfer.transfer_id)
        response = _transfer_response(transfer)
    return response
