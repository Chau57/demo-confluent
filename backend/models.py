from __future__ import annotations

import enum
import uuid
from datetime import datetime
from decimal import Decimal

from sqlalchemy import (
    BigInteger, Boolean, CheckConstraint, Enum, ForeignKey, Integer, Numeric,
    String, TIMESTAMP, Text, UniqueConstraint, func,
)
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship

TIMESTAMPTZ = TIMESTAMP(timezone=True)


class Base(DeclarativeBase):
    pass


class MovementTypeEnum(str, enum.Enum):
    sale = "SALE"
    restock = "RESTOCK"
    return_ = "RETURN"


class OrderStatusEnum(str, enum.Enum):
    pending = "PENDING"
    completed = "COMPLETED"
    cancelled = "CANCELLED"


class Category(Base):
    __tablename__ = "categories"
    category_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    name: Mapped[str] = mapped_column(String(100), unique=True, nullable=False)
    created_at: Mapped[datetime] = mapped_column(TIMESTAMPTZ, server_default=func.now(), nullable=False)


class Product(Base):
    __tablename__ = "products"
    __table_args__ = (
        CheckConstraint("unit_price >= 0", name="ck_product_price_nonnegative"),
        CheckConstraint("low_stock_threshold >= 0", name="ck_product_threshold_nonnegative"),
    )
    product_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    sku: Mapped[str] = mapped_column(String(50), unique=True, nullable=False)
    category_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("categories.category_id"), nullable=False)
    name: Mapped[str] = mapped_column(Text, nullable=False)
    unit_price: Mapped[Decimal] = mapped_column(Numeric(14, 0), nullable=False)
    low_stock_threshold: Mapped[int] = mapped_column(Integer, default=10, nullable=False)
    active: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)
    created_at: Mapped[datetime] = mapped_column(TIMESTAMPTZ, server_default=func.now(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(TIMESTAMPTZ, server_default=func.now(), nullable=False)
    category: Mapped[Category] = relationship(lazy="joined")


class Store(Base):
    __tablename__ = "stores"
    store_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    code: Mapped[str] = mapped_column(String(30), unique=True, nullable=False)
    name: Mapped[str] = mapped_column(String(100), nullable=False)
    location: Mapped[str | None] = mapped_column(String(200))
    active: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)
    created_at: Mapped[datetime] = mapped_column(TIMESTAMPTZ, server_default=func.now(), nullable=False)


class Customer(Base):
    __tablename__ = "customers"
    __table_args__ = (CheckConstraint("email IS NOT NULL OR phone IS NOT NULL", name="ck_customer_contact"),)
    customer_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    email: Mapped[str | None] = mapped_column(String(320), unique=True)
    phone: Mapped[str | None] = mapped_column(String(30), unique=True)
    name: Mapped[str] = mapped_column(String(200), nullable=False)
    active: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)
    created_at: Mapped[datetime] = mapped_column(TIMESTAMPTZ, server_default=func.now(), nullable=False)


class LoyaltyTier(Base):
    __tablename__ = "loyalty_tiers"
    __table_args__ = (CheckConstraint("max_points IS NULL OR max_points >= min_points", name="ck_tier_range"),)
    tier_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    name: Mapped[str] = mapped_column(String(50), unique=True, nullable=False)
    min_points: Mapped[int] = mapped_column(BigInteger, unique=True, nullable=False)
    max_points: Mapped[int | None] = mapped_column(BigInteger)


class InventoryBalance(Base):
    __tablename__ = "inventory_balances"
    __table_args__ = (CheckConstraint("quantity >= 0", name="ck_balance_quantity"),)
    store_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("stores.store_id"), primary_key=True)
    product_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("products.product_id"), primary_key=True)
    quantity: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    version: Mapped[int] = mapped_column(BigInteger, default=1, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(TIMESTAMPTZ, server_default=func.now(), nullable=False)


class SalesOrder(Base):
    __tablename__ = "sales_orders"
    order_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    customer_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("customers.customer_id"))
    store_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("stores.store_id"), nullable=False)
    status: Mapped[OrderStatusEnum] = mapped_column(
        Enum(OrderStatusEnum, name="order_status_enum", values_callable=lambda e: [x.value for x in e]),
        default=OrderStatusEnum.pending, nullable=False,
    )
    total_vnd: Mapped[Decimal] = mapped_column(Numeric(14, 0), default=0, nullable=False)
    idempotency_key: Mapped[str] = mapped_column(String(200), unique=True, nullable=False)
    created_at: Mapped[datetime] = mapped_column(TIMESTAMPTZ, server_default=func.now(), nullable=False)
    completed_at: Mapped[datetime | None] = mapped_column(TIMESTAMPTZ)
    cancelled_at: Mapped[datetime | None] = mapped_column(TIMESTAMPTZ)
    items: Mapped[list[SalesOrderItem]] = relationship(back_populates="order", lazy="selectin")


class SalesOrderItem(Base):
    __tablename__ = "sales_order_items"
    __table_args__ = (
        UniqueConstraint("order_id", "product_id", name="uq_order_product"),
        CheckConstraint("quantity > 0", name="ck_order_item_quantity"),
        CheckConstraint("line_total_vnd = unit_price_vnd * quantity", name="ck_order_item_total"),
    )
    order_item_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    order_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("sales_orders.order_id"), nullable=False)
    product_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("products.product_id"), nullable=False)
    quantity: Mapped[int] = mapped_column(Integer, nullable=False)
    unit_price_vnd: Mapped[Decimal] = mapped_column(Numeric(14, 0), nullable=False)
    line_total_vnd: Mapped[Decimal] = mapped_column(Numeric(14, 0), nullable=False)
    order: Mapped[SalesOrder] = relationship(back_populates="items")
    product: Mapped[Product] = relationship(lazy="joined")


class SalesReturn(Base):
    __tablename__ = "sales_returns"
    return_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    order_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("sales_orders.order_id"), nullable=False)
    idempotency_key: Mapped[str] = mapped_column(String(200), unique=True, nullable=False)
    refund_total_vnd: Mapped[Decimal] = mapped_column(Numeric(14, 0), nullable=False)
    created_at: Mapped[datetime] = mapped_column(TIMESTAMPTZ, server_default=func.now(), nullable=False)
    items: Mapped[list[SalesReturnItem]] = relationship(lazy="selectin")


class SalesReturnItem(Base):
    __tablename__ = "sales_return_items"
    __table_args__ = (UniqueConstraint("return_id", "order_item_id", name="uq_return_order_item"),)
    return_item_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    return_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("sales_returns.return_id"), nullable=False)
    order_item_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("sales_order_items.order_item_id"), nullable=False)
    quantity: Mapped[int] = mapped_column(Integer, nullable=False)
    refund_amount_vnd: Mapped[Decimal] = mapped_column(Numeric(14, 0), nullable=False)
    restockable: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)


class InventoryMovement(Base):
    __tablename__ = "inventory_movements"
    __table_args__ = (UniqueConstraint("idempotency_key", "store_id", "product_id", name="uq_movement_request_product"),)
    movement_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    operation_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    idempotency_key: Mapped[str] = mapped_column(String(200), nullable=False)
    store_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("stores.store_id"), nullable=False)
    product_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("products.product_id"), nullable=False)
    movement_type: Mapped[MovementTypeEnum] = mapped_column(
        Enum(MovementTypeEnum, name="movement_type_enum", values_callable=lambda e: [x.value for x in e]),
        nullable=False,
    )
    quantity_delta: Mapped[int] = mapped_column(Integer, nullable=False)
    order_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("sales_orders.order_id"))
    return_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("sales_returns.return_id"))
    occurred_at: Mapped[datetime] = mapped_column(TIMESTAMPTZ, server_default=func.now(), nullable=False)
    created_at: Mapped[datetime] = mapped_column(TIMESTAMPTZ, server_default=func.now(), nullable=False)


class IdempotencyKey(Base):
    __tablename__ = "idempotency_keys"
    scope: Mapped[str] = mapped_column(String(100), primary_key=True)
    key: Mapped[str] = mapped_column(String(200), primary_key=True)
    request_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(String(20), default="COMPLETED", nullable=False)
    result_type: Mapped[str | None] = mapped_column(String(50))
    result_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True))
    created_at: Mapped[datetime] = mapped_column(TIMESTAMPTZ, server_default=func.now(), nullable=False)


class InventoryAvailability(Base):
    __tablename__ = "inventory_availability"
    store_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True)
    product_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True)
    quantity: Mapped[int] = mapped_column(Integer, nullable=False)
    status: Mapped[str] = mapped_column(String(30), nullable=False)
    source_version: Mapped[int] = mapped_column(BigInteger, nullable=False)
    as_of: Mapped[datetime] = mapped_column(TIMESTAMPTZ, nullable=False)


class CustomerLoyaltyAccount(Base):
    __tablename__ = "customer_loyalty_accounts"
    customer_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True)
    total_points: Mapped[int] = mapped_column(BigInteger, nullable=False)
    tier: Mapped[str] = mapped_column(String(50), nullable=False)
    as_of: Mapped[datetime] = mapped_column(TIMESTAMPTZ, nullable=False)


class LowStockAlert(Base):
    __tablename__ = "low_stock_alerts"
    alert_id: Mapped[str] = mapped_column(String(100), primary_key=True)
    store_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    product_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    old_status: Mapped[str | None] = mapped_column(String(30))
    new_status: Mapped[str] = mapped_column(String(30), nullable=False)
    quantity: Mapped[int] = mapped_column(Integer, nullable=False)
    low_stock_threshold: Mapped[int] = mapped_column(Integer, nullable=False)
    alert_time: Mapped[datetime] = mapped_column(TIMESTAMPTZ, server_default=func.now(), nullable=False)


class LoyaltyOrderPoints(Base):
    __tablename__ = "loyalty_order_points"
    order_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True)
    customer_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    net_eligible_vnd: Mapped[Decimal] = mapped_column(Numeric(14, 0), nullable=False)
    points: Mapped[int] = mapped_column(BigInteger, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(TIMESTAMPTZ, server_default=func.now(), nullable=False)
