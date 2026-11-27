"""Apply the customer order status enum migration to configured source and target DBs."""
from __future__ import annotations

import asyncio
import sys
from pathlib import Path

from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "backend"))

from config import settings  # noqa: E402
from database import _asyncpg_url  # noqa: E402

STATUSES = ("SHIPPING", "DELIVERED", "RECEIVED", "RETURNED")


async def apply(url: str, label: str) -> None:
    engine = create_async_engine(_asyncpg_url(url))
    try:
        # PostgreSQL requires each newly added enum value to be committed before use.
        for status in STATUSES:
            async with engine.begin() as connection:
                await connection.execute(text(
                    f"ALTER TYPE order_status_enum ADD VALUE IF NOT EXISTS '{status}'"
                ))
        async with engine.begin() as connection:
            await connection.execute(text(
                "ALTER TABLE sales_orders DROP CONSTRAINT IF EXISTS sales_orders_check"
            ))
            await connection.execute(text(
                "ALTER TABLE sales_orders DROP CONSTRAINT IF EXISTS ck_sales_orders_status"
            ))
            await connection.execute(text(
                "ALTER TABLE sales_orders ADD CONSTRAINT ck_sales_orders_status CHECK "
                "(status IN ('PENDING', 'SHIPPING', 'DELIVERED', 'COMPLETED', "
                "'RETURNED', 'CANCELLED'))"
            ))
        async with engine.connect() as connection:
            values = (await connection.execute(text(
                "SELECT enumlabel FROM pg_enum e "
                "JOIN pg_type t ON t.oid = e.enumtypid "
                "WHERE t.typname = 'order_status_enum' ORDER BY e.enumsortorder"
            ))).scalars().all()
            constraints = (await connection.execute(text(
                "SELECT pg_get_constraintdef(oid) FROM pg_constraint "
                "WHERE conrelid = 'sales_orders'::regclass AND conname = 'ck_sales_orders_status'"
            ))).scalars().all()
            counts = (await connection.execute(text(
                "SELECT status::text, count(*) FROM sales_orders "
                "GROUP BY status ORDER BY status::text"
            ))).all()
        print(f"{label}: {', '.join(values)}")
        print(f"{label} constraint: {constraints[0] if constraints else 'missing'}")
        print(f"{label} rows: {', '.join(f'{status}={count}' for status, count in counts) or 'empty'}")
    finally:
        await engine.dispose()


async def main() -> None:
    await apply(settings.source_db_url, "source")
    if settings.serving_db_url:
        await apply(settings.serving_db_url, "target")


if __name__ == "__main__":
    asyncio.run(main())
