
"""
backend/database.py
───────────────────
Source PostgreSQL engine and FastAPI session dependency.
"""

from collections.abc import AsyncGenerator

from sqlalchemy.ext.asyncio import (
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from config import settings

# ── Engines ───────────────────────────────────────────────────────────────────

_source_engine = create_async_engine(
    settings.source_db_url,
    pool_size=settings.db_pool_size,
    max_overflow=settings.db_max_overflow,
    echo=False,
)

# ── Session factories ─────────────────────────────────────────────────────────

_SourceSession = async_sessionmaker(_source_engine, expire_on_commit=False)

# ── FastAPI dependency functions ──────────────────────────────────────────────


async def get_source_db() -> AsyncGenerator[AsyncSession, None]:
    async with _SourceSession() as session:
        yield session


# ── Engine disposal (called from main.py lifespan) ────────────────────────────


async def dispose_all_engines() -> None:
    await _source_engine.dispose()
