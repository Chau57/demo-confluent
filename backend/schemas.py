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
    active: bool
    model_config = {"from_attributes": True}


class CustomerResponse(BaseModel):
    customer_id: uuid.UUID
    email: str | None
    phone: str | None
    name: str
    active: bool
    model_config = {"from_attributes": True}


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
    items: list[OrderItemResponse]
    replayed: bool = False


class CompleteOrderResponse(OrderResponse):
    pass


class RestockRequest(BaseModel):
    store_id: uuid.UUID
    product_id: uuid.UUID
    quantity: PositiveQty


class RestockResponse(BaseModel):
    movement_id: uuid.UUID
    store_id: uuid.UUID
    product_id: uuid.UUID
    new_quantity: int
    version: int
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


class LoyaltyResponse(BaseModel):
    customer_id: uuid.UUID
    total_points: int
    tier: str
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
