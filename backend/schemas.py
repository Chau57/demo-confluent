from __future__ import annotations

import uuid
from datetime import datetime
from decimal import Decimal
from typing import Annotated

from pydantic import BaseModel, Field, model_validator

PositiveQty = Annotated[int, Field(gt=0)]


class ErrorBody(BaseModel):
    code: str
    message: str
    details: dict | None = None


class CategoryResponse(BaseModel):
    category_id: uuid.UUID
    name: str
    model_config = {"from_attributes": True}


class ProductResponse(BaseModel):
    product_id: uuid.UUID
    sku: str
    category_id: uuid.UUID
    category: str
    name: str
    unit_price_vnd: Decimal
    low_stock_threshold: int
    active: bool


class StoreResponse(BaseModel):
    store_id: uuid.UUID
    code: str
    name: str
    location: str | None
    node_type: str = "STORE"
    active: bool
    model_config = {"from_attributes": True}


class CustomerResponse(BaseModel):
    customer_id: uuid.UUID
    email: str | None
    phone: str | None
    name: str
    active: bool
    model_config = {"from_attributes": True}


class CustomerWrite(BaseModel):
    name: str = Field(min_length=1, max_length=200)
    email: str | None = Field(None, max_length=320)
    phone: str | None = Field(None, max_length=30)

    @model_validator(mode="after")
    def contact_is_present(self) -> "CustomerWrite":
        self.name = self.name.strip()
        self.email = self.email.strip() if self.email else None
        self.phone = self.phone.strip() if self.phone else None
        if not self.email and not self.phone:
            raise ValueError("Email or phone is required")
        return self


class CustomerLoginRequest(BaseModel):
    contact: str = Field(min_length=1, max_length=320)

    @model_validator(mode="after")
    def normalize_contact(self) -> "CustomerLoginRequest":
        self.contact = self.contact.strip()
        return self


class StoreWrite(BaseModel):
    code: str = Field(min_length=1, max_length=30)
    name: str = Field(min_length=1, max_length=100)
    location: str | None = Field(None, max_length=200)
    node_type: str = Field("STORE", pattern="^(STORE|DC)$")


class ProductWrite(BaseModel):
    sku: str = Field(min_length=1, max_length=50)
    category_id: uuid.UUID
    name: str = Field(min_length=1)
    unit_price_vnd: Decimal = Field(ge=0)
    low_stock_threshold: int = Field(ge=0)


class InventoryBalanceResponse(BaseModel):
    store_id: uuid.UUID
    store_name: str
    product_id: uuid.UUID
    sku: str
    name: str
    quantity: int
    version: int
    updated_at: datetime
    consistency: str = "committed"


class OrderItemRequest(BaseModel):
    product_id: uuid.UUID
    quantity: PositiveQty


class CreateOrderRequest(BaseModel):
    store_id: uuid.UUID
    customer_id: uuid.UUID | None = None
    items: list[OrderItemRequest] = Field(min_length=1, max_length=50)

    @model_validator(mode="after")
    def products_are_unique(self) -> "CreateOrderRequest":
        ids = [line.product_id for line in self.items]
        if len(ids) != len(set(ids)):
            raise ValueError("Each product can appear only once")
        return self


class OrderItemResponse(BaseModel):
    order_item_id: uuid.UUID
    product_id: uuid.UUID
    sku: str
    name: str
    quantity: int
    unit_price_vnd: Decimal
    line_total_vnd: Decimal
    returned_quantity: int = 0
    eligible_return_quantity: int = 0


class OrderResponse(BaseModel):
    order_id: uuid.UUID
    customer_id: uuid.UUID | None
    store_id: uuid.UUID
    status: str
    total_vnd: Decimal
    created_at: datetime
    completed_at: datetime | None
    return_deadline: datetime | None = None
    items: list[OrderItemResponse]
    replayed: bool = False


class CompleteOrderResponse(OrderResponse):
    pass


class RestockRequest(BaseModel):
    store_id: uuid.UUID
    product_id: uuid.UUID
    quantity: PositiveQty


class RestockResponse(BaseModel):
    restock_id: uuid.UUID
    store_id: uuid.UUID
    product_id: uuid.UUID
    new_quantity: int
    version: int
    replayed: bool = False


class CreateTransferRequest(BaseModel):
    from_node_id: uuid.UUID
    to_node_id: uuid.UUID
    product_id: uuid.UUID
    quantity: PositiveQty

    @model_validator(mode="after")
    def nodes_differ(self) -> "CreateTransferRequest":
        if self.from_node_id == self.to_node_id:
            raise ValueError("from_node_id and to_node_id must differ")
        return self


class TransferResponse(BaseModel):
    transfer_id: uuid.UUID
    from_node_id: uuid.UUID
    to_node_id: uuid.UUID
    product_id: uuid.UUID
    quantity: int
    status: str
    version: int
    requested_at: datetime
    shipped_at: datetime | None = None
    received_at: datetime | None = None
    replayed: bool = False
    model_config = {"from_attributes": True}


class ReplenishmentRequest(BaseModel):
    """A signal to look at one store and product. It carries no quantity on purpose."""
    store_id: uuid.UUID
    product_id: uuid.UUID


class ReplenishmentResponse(BaseModel):
    outcome: str  # CREATED | EXISTING | NOT_NEEDED
    reason: str | None = None
    transfer: TransferResponse | None = None
    replayed: bool = False


class ReturnItemRequest(BaseModel):
    order_item_id: uuid.UUID
    quantity: PositiveQty
    restockable: bool = True


class CreateReturnRequest(BaseModel):
    items: list[ReturnItemRequest] = Field(min_length=1, max_length=50)

    @model_validator(mode="after")
    def order_items_are_unique(self) -> "CreateReturnRequest":
        ids = [line.order_item_id for line in self.items]
        if len(ids) != len(set(ids)):
            raise ValueError("Each order item can appear only once")
        return self


class ReturnItemResponse(BaseModel):
    return_item_id: uuid.UUID
    order_item_id: uuid.UUID
    quantity: int
    refund_amount_vnd: Decimal
    restockable: bool


class ReturnResponse(BaseModel):
    return_id: uuid.UUID
    order_id: uuid.UUID
    refund_total_vnd: Decimal
    created_at: datetime
    items: list[ReturnItemResponse]
    replayed: bool = False


class AvailabilityResponse(BaseModel):
    store_id: uuid.UUID
    product_id: uuid.UUID
    quantity: int
    status: str
    source_version: int
    as_of: datetime
    consistency: str = "eventual"
    model_config = {"from_attributes": True}


class LowStockAlertResponse(BaseModel):
    alert_id: str
    store_id: uuid.UUID
    product_id: uuid.UUID
    old_status: str | None = None
    new_status: str
    quantity: int
    low_stock_threshold: int
    alert_time: datetime
    consistency: str = "eventual"
    model_config = {"from_attributes": True}


class SourceView(BaseModel):
    quantity: int
    version: int
    updated_at: datetime


class ReplicaView(BaseModel):
    quantity: int
    version: int


class ServingView(BaseModel):
    quantity: int
    status: str
    source_version: int
    as_of: datetime


class ComparisonRow(BaseModel):
    product_id: uuid.UUID
    sku: str
    name: str
    source: SourceView
    replica: ReplicaView | None = None
    serving: ServingView | None = None
    replica_ok: bool | None = None
    serving_ok: bool | None = None
    # SYNCED | LAGGING | MISMATCH | MISSING | AHEAD | UNAVAILABLE
    replica_status: str | None = None
    serving_status: str | None = None


class ComparisonSummary(BaseModel):
    rows: int
    source_units: int
    replica_synced: int | None = None
    serving_synced: int | None = None
    fully_synced: int | None = None
    # Product ids present downstream but not in the source (EXTRA); None when the layer is unreadable.
    replica_extra: list[str] | None = None
    serving_extra: list[str] | None = None


class ComparisonLayers(BaseModel):
    """Which downstream layers could be read. A False value means "not observable now"."""
    replica: bool
    serving: bool


class InventoryComparisonResponse(BaseModel):
    store_id: uuid.UUID
    generated_at: datetime
    layers: ComparisonLayers
    summary: ComparisonSummary
    rows: list[ComparisonRow]

