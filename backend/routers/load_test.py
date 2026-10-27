"""
backend/routers/load_test.py
────────────────────────────
POST /api/load-test/start    — replay movements_seed.csv sales at a fixed rate
GET  /api/load-test/status   — live progress
GET  /api/load-test/results  — lag statistics after completion
POST /api/load-test/stop     — halt the generator

Events are applied by calling the sell endpoint function in routers/operations.py
directly (no HTTP round-trip) so network overhead never pollutes lag measurement.
Every event gets a fresh operation_id; the seed CSV's operation_id is never reused.

Lag sampling: probing every event at high rates would saturate the DB pools, so a
sample is taken every `rate // PROBES_PER_SECOND` events, with at most
MAX_CONCURRENT_PROBES in flight. Sampled lag still reflects true replication
latency because it is computed from DB-side timestamps (see sync_probe.py).
"""

import asyncio
import logging
import math
import random
import time
import uuid
from datetime import datetime, timezone

from fastapi import APIRouter, HTTPException

import lag_store
import load_test_state
from database import SourceSession
from movements_csv import load_movements
from routers.operations import sell
from schemas import (
    LagStats,
    LoadTestResults,
    LoadTestStartRequest,
    LoadTestStartResponse,
    LoadTestStatus,
    LoadTestStopResponse,
    SellRequest,
)
from sync_probe import ProbeResult, measure_row_lag

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/load-test", tags=["Load Test"])

# The three fixed store UUIDs created by db/seeds/seed.py
STORE_IDS = [
    uuid.UUID("00000000-0000-0000-0000-000000000001"),
    uuid.UUID("00000000-0000-0000-0000-000000000002"),
    uuid.UUID("00000000-0000-0000-0000-000000000003"),
]

PROBES_PER_SECOND = 5
MAX_CONCURRENT_PROBES = 5
RANDOM_SEED = 42  # deterministic store selection → reproducible runs

# Keep strong references so background tasks are not garbage-collected mid-run
_background_tasks: set[asyncio.Task] = set()


def _spawn(coro) -> asyncio.Task:
    task = asyncio.create_task(coro)
    _background_tasks.add(task)
    task.add_done_callback(_background_tasks.discard)
    return task


def _percentile(sorted_values: list[int], pct: float) -> int:
    """Nearest-rank percentile of an already-sorted, non-empty list."""
    rank = max(1, math.ceil(pct / 100 * len(sorted_values)))
    return sorted_values[rank - 1]


def _lag_stats(lags: list[int], in_sync_count: int) -> LagStats:
    if not lags:
        return LagStats(samples=0, in_sync_count=in_sync_count)
    ordered = sorted(lags)
    return LagStats(
        samples=len(ordered),
        in_sync_count=in_sync_count,
        max_lag_ms=ordered[-1],
        avg_lag_ms=round(sum(ordered) / len(ordered)),
        p50_lag_ms=_percentile(ordered, 50),
        p95_lag_ms=_percentile(ordered, 95),
    )


async def _probe_and_record(
    test_id: uuid.UUID,
    store_id: uuid.UUID,
    product_id: uuid.UUID,
    version: int,
    semaphore: asyncio.Semaphore,
    probes: list[ProbeResult],
) -> None:
    async with semaphore:
        try:
            result = await measure_row_lag(store_id, product_id, version)
        except Exception:
            logger.exception("Lag probe failed")
            return
    probes.append(result)
    if load_test_state.is_current(test_id):
        lag_store.append_lag_record(
            lag_store.LagRecord(
                timestamp=datetime.now(timezone.utc),
                confluent_lag_ms=result.confluent_lag_ms,
                event_type="sell",
            )
        )


async def run_load_test(
    test_id: uuid.UUID,
    events: list[dict],
    rate: int,
    total: int,
) -> None:
    rng = random.Random(RANDOM_SEED)
    interval = 1.0 / rate
    sample_every = max(1, rate // PROBES_PER_SECOND)
    semaphore = asyncio.Semaphore(MAX_CONCURRENT_PROBES)
    probes: list[ProbeResult] = []
    probe_tasks: list[asyncio.Task] = []

    next_slot = time.monotonic()
    try:
        for i, event in enumerate(events[:total]):
            if not load_test_state.is_active(test_id):
                break

            store_id = rng.choice(STORE_IDS)
            product_id = uuid.UUID(event["product_id"])
            body = SellRequest(
                operation_id=uuid.uuid4(),
                store_id=store_id,
                product_id=product_id,
                quantity=abs(event["quantity_delta"]),
            )
            try:
                async with SourceSession() as db:
                    result = await sell(body, db)
            except HTTPException as exc:
                # 422 insufficient stock (expected as stock depletes) or 404 unknown
                # product → skip, never abort (FR-308).
                load_test_state.mark_event_skipped()
                if exc.status_code not in (404, 422):
                    logger.warning("Load test event failed with HTTP %s", exc.status_code)
            except Exception:
                load_test_state.mark_event_skipped()
                logger.exception("Load test event failed")
            else:
                load_test_state.mark_event_sent()
                if i % sample_every == 0:
                    probe_tasks.append(
                        _spawn(
                            _probe_and_record(
                                test_id, store_id, product_id, result.version, semaphore, probes
                            )
                        )
                    )

            # Rate control: fixed schedule so processing time doesn't drift the rate
            next_slot += interval
            delay = next_slot - time.monotonic()
            if delay > 0:
                await asyncio.sleep(delay)
            else:
                next_slot = time.monotonic()  # fell behind; don't burst to catch up
    finally:
        if probe_tasks:
            await asyncio.gather(*probe_tasks, return_exceptions=True)

        conf_lags = [p.confluent_lag_ms for p in probes if p.confluent_lag_ms is not None]
        status = load_test_state.get_status()
        load_test_state.complete_test(
            {
                "test_id": test_id,
                "completed_at": datetime.now(timezone.utc),
                "total_events": status["events_sent"] + status["events_skipped"],
                "events_skipped": status["events_skipped"],
                "confluent": _lag_stats(conf_lags, sum(p.confluent_synced for p in probes)),
            }
        )


@router.post(
    "/start",
    response_model=LoadTestStartResponse,
    summary="Start load test replay",
    description="Replays sales from movements_seed.csv against the source DB at `rate` events/sec.",
)
async def start_load_test(body: LoadTestStartRequest) -> LoadTestStartResponse:
    try:
        events = await load_movements()
    except FileNotFoundError:
        logger.exception("movements_seed.csv missing")
        raise HTTPException(status_code=500, detail="Replay dataset is not available")

    total = min(body.total, len(events))
    test_id = uuid.uuid4()
    if not load_test_state.try_start_test(test_id, body.rate, total):
        raise HTTPException(status_code=409, detail="A load test is already running")

    lag_store.clear_lag_store()
    _spawn(run_load_test(test_id, events, body.rate, total))
    return LoadTestStartResponse(
        test_id=test_id,
        started_at=datetime.now(timezone.utc),
        rate=body.rate,
        total=total,
    )


@router.get(
    "/status",
    response_model=LoadTestStatus,
    summary="Get load test progress",
)
async def load_test_status() -> LoadTestStatus:
    return LoadTestStatus(**load_test_state.get_status())


@router.get(
    "/results",
    response_model=LoadTestResults,
    summary="Get load test lag statistics",
)
async def load_test_results() -> LoadTestResults:
    results = load_test_state.get_results()
    if results is None:
        raise HTTPException(status_code=404, detail="No completed test found")
    return LoadTestResults(**results)


@router.post(
    "/stop",
    response_model=LoadTestStopResponse,
    summary="Stop running load test",
)
async def stop_load_test() -> LoadTestStopResponse:
    was_running = load_test_state.get_status().get("running", False)
    sent = load_test_state.stop_test()
    return LoadTestStopResponse(stopped=bool(was_running), events_sent_before_stop=sent)
