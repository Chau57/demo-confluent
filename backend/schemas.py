"""
backend/schemas.py
──────────────────
Pydantic v2 request / response models for all API endpoints.
"""

import uuid
from datetime import datetime
from typing import Annotated

from pydantic import BaseModel, Field, field_validator, model_validator


# ── Shared validators ─────────────────────────────────────────────────────────

PositiveQty = Annotated[int, Field(gt=0, description="Must be > 0")]


# ── Products ──────────────────────────────────────────────────────────────────

class ProductResponse(BaseModel):
    product_id: uuid.UUID
    sku: str
    name: str
    category: str | None
    unit_price: float

    model_config = {"from_attributes": True}


# ── Stores ────────────────────────────────────────────────────────────────────

class StoreResponse(BaseModel):
    store_id: uuid.UUID
    store_name: str
    location: str | None

    model_config = {"from_attributes": True}


# ── Inventory ─────────────────────────────────────────────────────────────────

class InventoryBalanceResponse(BaseModel):
    store_id: uuid.UUID
    store_name: str
    product_id: uuid.UUID
    sku: str
    name: str
    quantity: int
    version: int
    updated_at: datetime

    model_config = {"from_attributes": True}


# ── Mutation requests ─────────────────────────────────────────────────────────

class SellRequest(BaseModel):
    operation_id: uuid.UUID = Field(description="Client-supplied idempotency key")
    store_id: uuid.UUID
    product_id: uuid.UUID
    quantity: PositiveQty


class RestockRequest(BaseModel):
    operation_id: uuid.UUID
    store_id: uuid.UUID
    product_id: uuid.UUID
    quantity: PositiveQty


class TransferRequest(BaseModel):
    operation_id: uuid.UUID
    from_store_id: uuid.UUID
    to_store_id: uuid.UUID
    product_id: uuid.UUID
    quantity: PositiveQty

    @field_validator("to_store_id")
    @classmethod
    def stores_must_differ(cls, v: uuid.UUID, info) -> uuid.UUID:
        if "from_store_id" in info.data and v == info.data["from_store_id"]:
            raise ValueError("from_store_id and to_store_id must be different")
        return v


class ReturnRequest(BaseModel):
    operation_id: uuid.UUID
    store_id: uuid.UUID
    product_id: uuid.UUID
    quantity: PositiveQty


# ── Mutation responses ────────────────────────────────────────────────────────

class MutationResponse(BaseModel):
    movement_id: uuid.UUID
    new_quantity: int
    version: int


class TransferResponse(BaseModel):
    out_movement_id: uuid.UUID
    in_movement_id: uuid.UUID
    from_new_quantity: int
    to_new_quantity: int


class CheckoutItemRequest(BaseModel):
    product_id: uuid.UUID
    quantity: PositiveQty


class CheckoutRequest(BaseModel):
    operation_id: uuid.UUID = Field(description="Order id and idempotency key")
    store_id: uuid.UUID
    items: list[CheckoutItemRequest] = Field(min_length=1, max_length=50)

    @model_validator(mode="after")
    def product_ids_must_be_unique(self) -> "CheckoutRequest":
        product_ids = [item.product_id for item in self.items]
        if len(product_ids) != len(set(product_ids)):
            raise ValueError("Each product can appear only once in an order")
        return self


class CheckoutLineResponse(BaseModel):
    movement_id: uuid.UUID
    product_id: uuid.UUID
    quantity: int
    new_quantity: int
    version: int


class CheckoutResponse(BaseModel):
    order_id: uuid.UUID
    store_id: uuid.UUID
    item_count: int
    lines: list[CheckoutLineResponse]
