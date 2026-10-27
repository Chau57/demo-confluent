"""
backend/scenario_loader.py
──────────────────────────
Loads demo scenario files from data/scenarios/*.json.

Each file must follow this shape:
    {
      "id":          "unique_snake_case",
      "title":       "Human-readable title",
      "description": "What this scenario demonstrates",
      "sku":         "85123A",
      "steps": [
        {"op": "sell",     "store": "London Flagship",  "qty": 10},
        {"op": "restock",  "store": "London Flagship",  "qty": 50},
        {"op": "transfer", "from": "London Flagship",   "to": "Manchester North", "qty": 20},
        {"op": "return",   "store": "Manchester North", "qty": 2}
      ]
    }

Allowed ops: "sell" | "restock" | "return" | "transfer"
  sell / restock / return  require: "store", "qty"
  transfer                 requires: "from", "to", "qty"

The loader normalises each step by injecting the top-level "sku" so callers
receive a flat list of step dicts identical to the original FULL_CYCLE_STEPS
format used by routers/demo.py.
"""

import json
import logging
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

_HERE = Path(__file__).resolve().parent
_CANDIDATES = [
    _HERE / "data" / "scenarios",
    _HERE.parent / "data" / "scenarios",
]

_VALID_OPS = {"sell", "restock", "return", "transfer"}


@dataclass
class Scenario:
    id: str
    title: str
    description: str
    sku: str
    steps: list[dict[str, Any]] = field(default_factory=list)


def _scenarios_dir() -> Path | None:
    for path in _CANDIDATES:
        if path.is_dir():
            return path
    return None


def _validate_step(step: Any, sku: str, file: Path) -> dict[str, Any] | None:
    if not isinstance(step, dict):
        logger.warning("Scenario %s: step is not a dict, skipping", file.name)
        return None
    op = step.get("op")
    if op not in _VALID_OPS:
        logger.warning("Scenario %s: unknown op %r, skipping step", file.name, op)
        return None
    if op == "transfer":
        if not all(k in step for k in ("from", "to", "qty")):
            logger.warning("Scenario %s: transfer step missing from/to/qty", file.name)
            return None
    else:
        if not all(k in step for k in ("store", "qty")):
            logger.warning("Scenario %s: %s step missing store/qty", file.name, op)
            return None
    normalised = {**step, "sku": sku}
    return normalised


def _load_file(path: Path) -> Scenario | None:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError) as exc:
        logger.warning("Could not parse scenario file %s: %s", path.name, exc)
        return None

    for required in ("id", "title", "description", "sku", "steps"):
        if required not in data:
            logger.warning("Scenario %s missing required field %r", path.name, required)
            return None

    if not isinstance(data["steps"], list) or not data["steps"]:
        logger.warning("Scenario %s has no steps", path.name)
        return None

    steps = [_validate_step(s, data["sku"], path) for s in data["steps"]]
    steps = [s for s in steps if s is not None]
    if not steps:
        logger.warning("Scenario %s: all steps invalid", path.name)
        return None

    return Scenario(
        id=str(data["id"]),
        title=str(data["title"]),
        description=str(data["description"]),
        sku=str(data["sku"]),
        steps=steps,
    )


# Module-level cache populated once on first call
_cache: dict[str, Scenario] | None = None


def load_all() -> dict[str, Scenario]:
    """Return {scenario_id: Scenario} loaded from data/scenarios/*.json.

    Results are cached after the first call. Call reload() to invalidate.
    """
    global _cache
    if _cache is not None:
        return _cache

    directory = _scenarios_dir()
    if directory is None:
        logger.warning(
            "Scenarios directory not found. Looked in: %s",
            ", ".join(str(p) for p in _CANDIDATES),
        )
        _cache = {}
        return _cache

    loaded: dict[str, Scenario] = {}
    for json_file in sorted(directory.glob("*.json")):
        scenario = _load_file(json_file)
        if scenario is None:
            continue
        if scenario.id in loaded:
            logger.warning("Duplicate scenario id %r from %s, skipping", scenario.id, json_file.name)
            continue
        loaded[scenario.id] = scenario
        logger.info("Loaded scenario %r (%d steps) from %s", scenario.id, len(scenario.steps), json_file.name)

    _cache = loaded
    logger.info("Scenario loader: %d scenarios available", len(_cache))
    return _cache


def reload() -> dict[str, Scenario]:
    """Invalidate the cache and reload all scenario files from disk."""
    global _cache
    _cache = None
    return load_all()


def get(scenario_id: str) -> Scenario | None:
    """Return a single scenario by id, or None if not found."""
    return load_all().get(scenario_id)
