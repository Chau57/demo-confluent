"""
backend/routers/demo.py
───────────────────────
POST /api/demo/run       — start a scripted multi-step scenario in the background
GET  /api/demo/log       — step-by-step results of the current / last run
GET  /api/demo/scenarios — list all available scenarios loaded from data/scenarios/

Each step calls the operation functions in routers/operations.py directly (same
atomic code path as the public endpoints), then waits for the Confluent target to catch
up with sync_probe.measure_row_lag() and logs the observed lag.

Scenarios are loaded from data/scenarios/*.json at runtime via scenario_loader.
The legacy in-memory SCENARIOS dict is kept as a fallback if no files are found.
"""

import asyncio
import logging
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from fastapi import APIRouter, HTTPException
from sqlalchemy import text

import scenario_loader
from database import SourceSession
from routers.operations import restock, return_products, sell, transfer
from schemas import (
    DemoLogResponse,
    DemoRunRequest,
    DemoRunResponse,
    DemoStep,
    RestockRequest,
    ReturnRequest,
    SellRequest,
    TransferRequest,
)
from sync_probe import ProbeResult, _fetch_row, measure_row_lag

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/demo", tags=["Demo"])

SYNC_TIMEOUT_S = 30.0

# Legacy fallback — used only when no scenario files are found on disk
_FALLBACK_STEPS: list[dict[str, Any]] = [
    {"op": "sell",     "store": "London Flagship",  "sku": "85123A", "qty": 10},
    {"op": "restock",  "store": "London Flagship",  "sku": "85123A", "qty": 50},
    {"op": "transfer", "from": "London Flagship",   "to": "Manchester North", "sku": "85123A", "qty": 20},
    {"op": "sell",     "store": "Manchester North", "sku": "85123A", "qty": 5},
    {"op": "return",   "store": "Manchester North", "sku": "85123A", "qty": 2},
]


@dataclass
class _Run:
    demo_id: uuid.UUID | None = None
    running: bool = False
    steps: list[DemoStep] | None = None


# Module-level log — cleared on each new run
_run = _Run(steps=[])
_background_tasks: set[asyncio.Task] = set()


def _describe(step: dict, product_name: str) -> str:
    qty = step["qty"]
    op = step["op"]
    if op == "sell":
        return f"Selling {qty} units of {product_name} at {step['store']}"
    if op == "restock":
        return f"Restocking {qty} units of {product_name} at {step['store']}"
    if op == "return":
        return f"Customer returns {qty} units of {product_name} at {step['store']}"
    return f"Transferring {qty} units of {product_name} from {step['from']} to {step['to']}"


async def _lookup(sku: str, store_names: list[str]) -> tuple[uuid.UUID, str, dict[str, uuid.UUID]]:
    async with SourceSession() as db:
        prod = (
            await db.execute(
                text("SELECT product_id, name FROM products WHERE sku = :sku"), {"sku": sku}
            )
        ).first()
        if prod is None:
            raise LookupError(f"Product with SKU {sku} not found")
        rows = (
            await db.execute(
                text("SELECT store_id, store_name FROM stores WHERE store_name = ANY(:names)"),
                {"names": store_names},
            )
        ).all()
    stores = {r.store_name: r.store_id for r in rows}
    missing = [n for n in store_names if n not in stores]
    if missing:
        raise LookupError(f"Store(s) not found: {', '.join(missing)}")
    return prod.product_id, prod.name, stores


async def _execute(step: dict, product_id: uuid.UUID, stores: dict[str, uuid.UUID]) -> list[tuple[uuid.UUID, int]]:
    """Run one operation; return [(store_id, resulting_source_version), ...] to probe."""
    op = step["op"]
    qty = step["qty"]
    op_id = uuid.uuid4()

    async with SourceSession() as db:
        if op == "transfer":
            await transfer(
                TransferRequest(
                    operation_id=op_id,
                    from_store_id=stores[step["from"]],
                    to_store_id=stores[step["to"]],
                    product_id=product_id,
                    quantity=qty,
                ),
                db,
            )
            store_ids = [stores[step["from"]], stores[step["to"]]]
            targets = []
            for sid in store_ids:
                row = await _fetch_row(SourceSession, sid, product_id)
                if row is not None:
                    targets.append((sid, row["version"]))
            return targets

        store_id = stores[step["store"]]
        request_cls, fn = {
            "sell": (SellRequest, sell),
            "restock": (RestockRequest, restock),
            "return": (ReturnRequest, return_products),
        }[op]
        result = await fn(
            request_cls(operation_id=op_id, store_id=store_id, product_id=product_id, quantity=qty),
            db,
        )
        return [(store_id, result.version)]


def _combine(results: list[ProbeResult]) -> tuple[int | None, bool]:
    def worst(values: list[int | None]) -> int | None:
        present = [v for v in values if v is not None]
        return max(present) if present else None

    return worst([r.confluent_lag_ms for r in results]), bool(results) and all(r.in_sync for r in results)


async def run_demo_scenario(demo_id: uuid.UUID, steps: list[dict]) -> None:
    assert _run.steps is not None
    try:
        sku = steps[0]["sku"]
        names = sorted({n for s in steps for n in (s.get("store"), s.get("from"), s.get("to")) if n})
        product_id, product_name, stores = await _lookup(sku, names)

        for i, step in enumerate(steps, start=1):
            description = _describe(step, product_name)
            ts = datetime.now(timezone.utc)
            try:
                targets = await _execute(step, product_id, stores)
                probes = await asyncio.gather(
                    *(
                        measure_row_lag(sid, product_id, version, timeout_s=SYNC_TIMEOUT_S)
                        for sid, version in targets
                    )
                )
                conf_lag, in_sync = _combine(list(probes))
                _run.steps.append(
                    DemoStep(
                        step=i, operation=step["op"], description=description, timestamp=ts,
                        confluent_lag_ms=conf_lag, in_sync=in_sync,
                    )
                )
            except HTTPException as exc:
                # e.g. insufficient stock — record it and stop; later steps depend on this one
                _run.steps.append(
                    DemoStep(
                        step=i, operation=step["op"], description=description, timestamp=ts,
                        in_sync=False, error=str(exc.detail),
                    )
                )
                break
    except Exception:
        logger.exception("Demo scenario failed")
        _run.steps.append(
            DemoStep(
                step=len(_run.steps) + 1, operation="error",
                description="Demo scenario aborted", timestamp=datetime.now(timezone.utc),
                in_sync=False, error="Scenario failed; see backend logs",
            )
        )
    finally:
        if _run.demo_id == demo_id:
            _run.running = False


def _resolve_steps(scenario_id: str) -> list[dict[str, Any]]:
    """Return the step list for *scenario_id*.

    Resolution order:
      1. data/scenarios/*.json files loaded by scenario_loader
      2. Legacy fallback (full_cycle only)
    """
    scenario = scenario_loader.get(scenario_id)
    if scenario is not None:
        return scenario.steps

    # Legacy fallback
    if scenario_id == "full_cycle":
        logger.info("demo: using in-memory fallback for scenario %r", scenario_id)
        return _FALLBACK_STEPS

    raise HTTPException(status_code=404, detail=f"Scenario {scenario_id!r} not found")


@router.get(
    "/scenarios",
    summary="List available demo scenarios",
)
async def list_scenarios() -> list[dict[str, Any]]:
    """Return metadata for all scenarios loadable from data/scenarios/."""
    all_scenarios = scenario_loader.load_all()
    return [
        {
            "id": s.id,
            "title": s.title,
            "description": s.description,
            "sku": s.sku,
            "step_count": len(s.steps),
        }
        for s in all_scenarios.values()
    ]


@router.post(
    "/run",
    response_model=DemoRunResponse,
    summary="Run scripted demo scenario",
)
async def run_demo(body: DemoRunRequest) -> DemoRunResponse:
    if _run.running:
        raise HTTPException(status_code=409, detail="A demo scenario is already running")

    steps = _resolve_steps(body.scenario)

    demo_id = uuid.uuid4()
    _run.demo_id = demo_id
    _run.running = True
    _run.steps = []

    task = asyncio.create_task(run_demo_scenario(demo_id, steps))
    _background_tasks.add(task)
    task.add_done_callback(_background_tasks.discard)
    return DemoRunResponse(demo_id=demo_id, started_at=datetime.now(timezone.utc))


@router.get(
    "/log",
    response_model=DemoLogResponse,
    summary="Get demo scenario step log",
)
async def demo_log() -> DemoLogResponse:
    return DemoLogResponse(demo_id=_run.demo_id, running=_run.running, steps=list(_run.steps or []))
