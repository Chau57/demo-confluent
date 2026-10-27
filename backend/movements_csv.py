"""
backend/movements_csv.py
────────────────────────
Loads data/processed/movements_seed.csv once into memory.

Inside Docker the ./data directory is mounted at /app/data; when running
locally from backend/ it lives one level up.
"""

import asyncio
import csv
from pathlib import Path

_HERE = Path(__file__).resolve().parent
_CANDIDATES = [
    _HERE / "data" / "processed" / "movements_seed.csv",
    _HERE.parent / "data" / "processed" / "movements_seed.csv",
]

_cache: list[dict] | None = None


def _read() -> list[dict]:
    for path in _CANDIDATES:
        if path.is_file():
            with path.open(newline="", encoding="utf-8") as fh:
                return [
                    {
                        "product_id": row["product_id"],
                        "movement_type": row["movement_type"],
                        "quantity_delta": int(row["quantity_delta"]),
                    }
                    for row in csv.DictReader(fh)
                ]
    raise FileNotFoundError(
        "movements_seed.csv not found. Looked in: "
        + ", ".join(str(p) for p in _CANDIDATES)
        + ". Generate it with the data preparation step and make sure ./data is mounted at /app/data."
    )


async def load_movements() -> list[dict]:
    """Return the movement events (read from disk on first call only)."""
    global _cache
    if _cache is None:
        _cache = await asyncio.to_thread(_read)
    return _cache
