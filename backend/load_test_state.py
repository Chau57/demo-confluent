"""
backend/load_test_state.py
──────────────────────────
Module-level singleton tracking the current / last load test.

All mutators are plain synchronous functions with no `await` inside, so on the
single asyncio event loop each call is atomic — no explicit lock is needed.
`try_start_test` performs the check-and-set for "already running" atomically.
"""

import time
from datetime import datetime, timezone
from typing import Any
from uuid import UUID

_state: dict[str, Any] = {
    "running": False,
    "test_id": None,
    "events_sent": 0,
    "events_skipped": 0,
    "total": 0,
    "rate": 0,
    "started_at": None,
    "started_monotonic": None,
    "ended_monotonic": None,
    "results": None,
}


def try_start_test(test_id: UUID, rate: int, total: int) -> bool:
    """Atomically mark a test as running. Returns False if one is already running."""
    if _state["running"]:
        return False
    _state.update(
        running=True,
        test_id=test_id,
        events_sent=0,
        events_skipped=0,
        total=total,
        rate=rate,
        started_at=datetime.now(timezone.utc),
        started_monotonic=time.monotonic(),
        ended_monotonic=None,
        results=None,
    )
    return True


def is_current(test_id: UUID) -> bool:
    """True if `test_id` is the most recently started test (running or finished)."""
    return _state["test_id"] == test_id


def is_active(test_id: UUID) -> bool:
    """True while `test_id` is the running test (False once stopped or superseded)."""
    return bool(_state["running"]) and _state["test_id"] == test_id


def mark_event_sent() -> None:
    _state["events_sent"] += 1


def mark_event_skipped() -> None:
    _state["events_skipped"] += 1


def stop_test() -> int:
    """Signal the background coroutine to stop. Returns events sent so far."""
    if _state["running"]:
        _state["running"] = False
        _state["ended_monotonic"] = time.monotonic()
    return int(_state["events_sent"])


def complete_test(results: dict[str, Any]) -> None:
    """Store results for the test named in results['test_id'].

    Ignored if a newer test has since started, so a stopped test finishing late
    cannot clobber the state of its successor.
    """
    if results["test_id"] != _state["test_id"]:
        return
    _state["running"] = False
    _state["ended_monotonic"] = time.monotonic()
    _state["results"] = results


def get_status() -> dict[str, Any]:
    started = _state["started_monotonic"]
    if started is None:
        return {"running": False}
    end = time.monotonic() if _state["running"] else (_state["ended_monotonic"] or started)
    done = _state["events_sent"] + _state["events_skipped"]
    return {
        "running": _state["running"],
        "test_id": _state["test_id"],
        "events_sent": _state["events_sent"],
        "events_skipped": _state["events_skipped"],
        "events_remaining": max(0, _state["total"] - done),
        "rate": _state["rate"],
        "elapsed_seconds": round(end - started, 2),
    }


def get_results() -> dict[str, Any] | None:
    return _state["results"]
