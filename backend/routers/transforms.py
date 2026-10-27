"""API for five CDC routes; inventory has an optional Flink transform stage."""

from __future__ import annotations

import time
import uuid
from dataclasses import dataclass
from typing import Any

from fastapi import APIRouter, HTTPException, Response, status
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from database import ConfluentSession, SourceSession

router = APIRouter(prefix="/transforms", tags=["Real-time transformations"])


@dataclass(frozen=True)
class Pipeline:
    key: str
    title: str
    purpose: str
    source_table: str
    source_topic: str
    target_topic: str
    target_table: str
    mode: str
    transform: str
    samples: tuple[dict[str, Any], ...]

    @property
    def columns(self) -> tuple[str, ...]:
        return tuple(self.samples[0].keys())


PIPELINES: dict[str, Pipeline] = {
    "customers": Pipeline(
        "customers", "Customers", "Transport customer records unchanged",
        "raw_customers", "inventory.raw_customers", "inventory.raw_customers", "raw_customers",
        "replicate", "No transformation — direct JDBC sink",
        (
            {"full_name": "  Ada Lovelace  ", "email": "Ada.Lovelace@Example.COM", "loyalty_points": 1250},
            {"full_name": "grace hopper", "email": "grace@NAVY.MIL", "loyalty_points": 720},
        ),
    ),
    "sales": Pipeline(
        "sales", "Sales", "Transport sales records unchanged",
        "raw_sales", "inventory.raw_sales", "inventory.raw_sales", "raw_sales",
        "replicate", "No transformation — direct JDBC sink",
        (
            {"product_sku": " sku-104 ", "store_code": " hcm-01 ", "quantity": 3, "unit_price_cents": 2599, "discount_pct": 15},
            {"product_sku": "sku-205", "store_code": "hn-02", "quantity": 2, "unit_price_cents": 4200, "discount_pct": 10},
        ),
    ),
    "inventory": Pipeline(
        "inventory", "Inventory health", "Convert raw counts into an action signal",
        "raw_inventory", "inventory.raw_inventory", "transform.inventory", "inventory_health",
        "transform", "Flink classifies stock and calculates replenishment quantity",
        (
            {"product_sku": " sku-104 ", "store_code": " hcm-01 ", "quantity": 7, "reorder_level": 10},
            {"product_sku": "sku-205", "store_code": "hn-02", "quantity": 0, "reorder_level": 12},
        ),
    ),
    "shipments": Pipeline(
        "shipments", "Shipments", "Transport shipment records unchanged",
        "raw_shipments", "inventory.raw_shipments", "inventory.raw_shipments", "raw_shipments",
        "replicate", "No transformation — direct JDBC sink",
        (
            {"tracking_code": " vn-8842 ", "carrier": " viettel post ", "origin": " ho chi minh ", "destination": " da nang ", "status": "in transit"},
            {"tracking_code": "vn-9921", "carrier": "ghn", "origin": "ha noi", "destination": "can tho", "status": "delivered"},
        ),
    ),
    "sensors": Pipeline(
        "sensors", "Sensor readings", "Transport sensor readings unchanged",
        "raw_sensors", "inventory.raw_sensors", "inventory.raw_sensors", "raw_sensors",
        "replicate", "No transformation — direct JDBC sink",
        (
            {"device_id": " freezer-hcm-07 ", "temperature_c": 29.5, "humidity_pct": 76.0},
            {"device_id": "cooler-hn-03", "temperature_c": 22.0, "humidity_pct": 55.0},
        ),
    ),
}


def _public_pipeline(item: Pipeline) -> dict[str, Any]:
    return {
        "id": item.key,
        "title": item.title,
        "purpose": item.purpose,
        "source_table": item.source_table,
        "source_topic": item.source_topic,
        "target_topic": item.target_topic,
        "target_table": item.target_table,
        "mode": item.mode,
        "transform": item.transform,
    }


@router.get("/pipelines", summary="List five independent CDC routes")
async def list_pipelines() -> list[dict[str, Any]]:
    return [_public_pipeline(item) for item in PIPELINES.values()]


@router.post("/{pipeline_id}/emit", status_code=status.HTTP_202_ACCEPTED)
async def emit_sample(pipeline_id: str) -> dict[str, Any]:
    pipeline = PIPELINES.get(pipeline_id)
    if pipeline is None:
        raise HTTPException(status_code=404, detail="Unknown data pipeline")

    now_ms = int(time.time() * 1000)
    sample = dict(pipeline.samples[(now_ms // 1000) % len(pipeline.samples)])
    event_id = str(uuid.uuid4())
    record = {"event_id": event_id, **sample, "event_ts": now_ms}
    columns = ("event_id", *pipeline.columns, "event_ts")
    column_sql = ", ".join(columns)
    value_sql = ", ".join(f":{column}" for column in columns)

    try:
        async with SourceSession() as session:
            await session.execute(
                text(f"INSERT INTO {pipeline.source_table} ({column_sql}) VALUES ({value_sql})"),
                record,
            )
            await session.commit()
    except SQLAlchemyError as exc:
        raise HTTPException(
            status_code=503,
            detail="Source dataset is unavailable. Apply 003_transform_source.sql first.",
        ) from exc

    return {
        "event_id": event_id,
        "pipeline": _public_pipeline(pipeline),
        "source": record,
        "state": "source_committed",
    }


@router.get("/{pipeline_id}/events/{event_id}")
async def get_transformed_event(pipeline_id: str, event_id: str, response: Response) -> dict[str, Any]:
    pipeline = PIPELINES.get(pipeline_id)
    if pipeline is None:
        raise HTTPException(status_code=404, detail="Unknown data pipeline")

    try:
        async with ConfluentSession() as session:
            row = (
                await session.execute(
                    text(f"SELECT * FROM {pipeline.target_table} WHERE event_id = :event_id"),
                    {"event_id": event_id},
                )
            ).mappings().first()
    except SQLAlchemyError as exc:
        raise HTTPException(
            status_code=503,
            detail="Pipeline target is unavailable. Apply 003_transform_target.sql first.",
        ) from exc

    if row is None:
        response.status_code = status.HTTP_202_ACCEPTED
        return {"event_id": event_id, "state": "processing", "target": None}

    result = dict(row)
    source_ts = result.get("source_event_ts") or result.get("event_ts")
    final_state = "transformed" if pipeline.mode == "transform" else "replicated"
    return {
        "event_id": event_id,
        "state": final_state,
        "target": result,
        "end_to_end_ms": max(0, int(time.time() * 1000) - source_ts) if source_ts else None,
    }
