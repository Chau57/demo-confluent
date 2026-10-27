"""
backend/lag_store.py
────────────────────
In-memory circular buffer of lag samples collected during the most recent
load test. Not persisted — resets on backend restart or new load test.
"""

from collections import deque
from dataclasses import dataclass
from datetime import datetime
from typing import Literal

_MAX_POINTS = 10_000


@dataclass(frozen=True)
class LagRecord:
    timestamp: datetime
    confluent_lag_ms: int | None
    event_type: str


_lag_history: deque[LagRecord] = deque(maxlen=_MAX_POINTS)


def append_lag_record(record: LagRecord) -> None:
    _lag_history.append(record)


def get_lag_history(
    limit: int = 500,
    pipeline: Literal["confluent", "all"] = "all",
) -> list[LagRecord]:
    """Return the most recent `limit` records (oldest first).

    When a single pipeline is requested, records without a value for it are
    dropped and the other pipeline's lag is blanked out.
    """
    records = list(_lag_history)
    if pipeline == "confluent":
        records = [
            LagRecord(r.timestamp, r.confluent_lag_ms, r.event_type)
            for r in records
            if r.confluent_lag_ms is not None
        ]
    return records[-limit:]


def clear_lag_store() -> None:
    _lag_history.clear()
