
"""
backend/database.py
───────────────────
Two async SQLAlchemy engines (source and Confluent target)
and their corresponding FastAPI dependency factories.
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

_confluent_engine = create_async_engine(
    settings.confluent_target_db_url,
    pool_size=settings.db_pool_size,
    max_overflow=settings.db_max_overflow,
    echo=False,
)

# ── Session factories ─────────────────────────────────────────────────────────

_SourceSession = async_sessionmaker(_source_engine, expire_on_commit=False)
_ConfluentSession = async_sessionmaker(_confluent_engine, expire_on_commit=False)

# ── FastAPI dependency functions ──────────────────────────────────────────────


async def get_source_db() -> AsyncGenerator[AsyncSession, None]:
    async with _SourceSession() as session:
        yield session


async def get_confluent_db() -> AsyncGenerator[AsyncSession, None]:
    async with _ConfluentSession() as session:
        yield session


# ── Engine disposal (called from main.py lifespan) ────────────────────────────


async def dispose_all_engines() -> None:
    await _source_engine.dispose()
    await _confluent_engine.dispose()


# Expose engines for direct raw-SQL use (comparison router)
source_engine = _source_engine
confluent_engine = _confluent_engine

# Expose session factories for background tasks (load test, demo) that run
# outside a request and therefore cannot use the FastAPI dependencies above.
SourceSession = _SourceSession
ConfluentSession = _ConfluentSession
