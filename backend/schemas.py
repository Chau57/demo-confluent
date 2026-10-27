"""
backend/schemas.py
──────────────────
Pydantic v2 request / response models for all API endpoints.
"""

import uuid
from datetime import datetime
from typing import Annotated, Literal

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


# ── Comparison ────────────────────────────────────────────────────────────────

class TargetState(BaseModel):
    """State of a single row in one of the target databases."""
    quantity: int
    version: int
    updated_at: datetime
    lag_ms: int = Field(description="Milliseconds behind source (0 = in sync)")


class ComparisonRow(BaseModel):
    store_id: uuid.UUID
    store_name: str
    product_id: uuid.UUID
    sku: str
    source: TargetState
    confluent_target: TargetState | None = None
    in_sync: bool


class ComparisonResponse(BaseModel):
    as_of: datetime
    rows: list[ComparisonRow]


# ── Phase 4: validation ───────────────────────────────────────────────────────

class ValidationRow(BaseModel):
    store_id: uuid.UUID
    product_id: uuid.UUID
    sku: str
    store_name: str
    source_qty: int
    confluent_qty: int | None = None
    confluent_delta: int | None = Field(None, description="confluent_qty - source_qty (null when pipeline unavailable)")


class ValidationResponse(BaseModel):
    validated_at: datetime
    total_rows: int
    in_sync_rows: int
    out_of_sync_rows: int
    all_in_sync: bool
    confluent_available: bool
    discrepancies: list[ValidationRow]


# ── Phase 4: lag history ──────────────────────────────────────────────────────

class LagDataPoint(BaseModel):
    timestamp: datetime
    confluent_lag_ms: int | None = None
    event: str


class LagHistoryResponse(BaseModel):
    series: list[LagDataPoint]


# ── Phase 4: load test ────────────────────────────────────────────────────────

class LoadTestStartRequest(BaseModel):
    rate: int = Field(ge=1, le=200, description="Events per second")
    total: int = Field(ge=1, le=10_000, description="Total events to replay")
    dataset: Literal["movements_seed"] = "movements_seed"


class LoadTestStartResponse(BaseModel):
    test_id: uuid.UUID
    started_at: datetime
    rate: int
    total: int


class LoadTestStatus(BaseModel):
    running: bool
    test_id: uuid.UUID | None = None
    events_sent: int = 0
    events_skipped: int = 0
    events_remaining: int = 0
    rate: int = 0
    elapsed_seconds: float = 0.0


class LagStats(BaseModel):
    samples: int = Field(description="Sampled events for which a lag value was measured")
    in_sync_count: int = Field(0, description="Sampled events where this target caught up in time")
    max_lag_ms: int | None = None
    avg_lag_ms: int | None = None
    p50_lag_ms: int | None = None
    p95_lag_ms: int | None = None


class LoadTestResults(BaseModel):
    test_id: uuid.UUID
    completed_at: datetime
    total_events: int
    events_skipped: int
    confluent: LagStats


class LoadTestStopResponse(BaseModel):
    stopped: bool
    events_sent_before_stop: int


# ── Phase 4: Flink ────────────────────────────────────────────────────────────

class FlinkAvailability(BaseModel):
    store_id: str
    product_id: str
    available_quantity: int
    last_updated: str | None = None


class FlinkAlert(BaseModel):
    store_id: str
    product_id: str
    store_name: str | None = None
    sku: str | None = None
    alert_type: str
    current_qty: int
    threshold: int
    alert_time: str | None = None


# ── Phase 4: demo ─────────────────────────────────────────────────────────────

class DemoRunRequest(BaseModel):
    scenario: str = "full_cycle"


class DemoRunResponse(BaseModel):
    demo_id: uuid.UUID
    started_at: datetime


class DemoStep(BaseModel):
    step: int
    operation: str
    description: str
    timestamp: datetime
    confluent_lag_ms: int | None = None
    in_sync: bool
    error: str | None = None


class DemoLogResponse(BaseModel):
    demo_id: uuid.UUID | None = None
    running: bool = False
    steps: list[DemoStep] = []
