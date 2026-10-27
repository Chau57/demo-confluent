"""Measure end-to-end Confluent replication lag for one inventory row."""

import asyncio
import time
import uuid
from dataclasses import dataclass
from datetime import datetime

from database import ConfluentSession, SourceSession
from routers.comparison import _query_balances

POLL_INTERVAL_S = 0.25


@dataclass
class ProbeResult:
    confluent_lag_ms: int | None
    confluent_synced: bool
    confluent_available: bool = True

    @property
    def in_sync(self) -> bool:
        return self.confluent_available and self.confluent_synced


async def _fetch_row(factory, store_id: uuid.UUID, product_id: uuid.UUID) -> dict | None:
    async with factory() as session:
        rows = await _query_balances(session, store_id, product_id, 1)
    return rows[0] if rows else None


async def measure_row_lag(
    store_id: uuid.UUID,
    product_id: uuid.UUID,
    expected_version: int,
    timeout_s: float = 15.0,
) -> ProbeResult:
    """Wait for the Confluent target to reach the expected row version."""
    source_updated_at: datetime | None = None
    lag_ms: int | None = None
    synced = False
    available = True
    deadline = time.monotonic() + timeout_s
    first_poll = True

    while time.monotonic() < deadline:
        source, target = await asyncio.gather(
            _fetch_row(SourceSession, store_id, product_id),
            _fetch_row(ConfluentSession, store_id, product_id),
        )
        if source and source["version"] == expected_version:
            source_updated_at = source["updated_at"]
        if first_poll and target is None:
            available = False
            break
        if target and target["version"] >= expected_version:
            synced = True
            if target["version"] == expected_version and source_updated_at is not None:
                lag_ms = max(
                    0,
                    int((target["applied_at"] - source_updated_at).total_seconds() * 1000),
                )
            break
        first_poll = False
        await asyncio.sleep(POLL_INTERVAL_S)

    return ProbeResult(
        confluent_lag_ms=lag_ms,
        confluent_synced=synced,
        confluent_available=available,
    )
