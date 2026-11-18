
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
_serving_engine = (
    create_async_engine(settings.serving_db_url, pool_size=settings.db_pool_size, max_overflow=settings.db_max_overflow)
    if settings.serving_db_url else None
)
_ServingSession = async_sessionmaker(_serving_engine, expire_on_commit=False) if _serving_engine else None

# ── FastAPI dependency functions ──────────────────────────────────────────────


async def get_source_db() -> AsyncGenerator[AsyncSession, None]:
    async with _SourceSession() as session:
        yield session


async def get_serving_db() -> AsyncGenerator[AsyncSession, None]:
    if _ServingSession is None:
        from fastapi import HTTPException
        raise HTTPException(
            status_code=503,
            detail={"code": "DERIVED_DATA_UNAVAILABLE", "message": "Serving database is not configured"},
        )
    async with _ServingSession() as session:
        yield session


async def get_optional_serving_db() -> AsyncGenerator[AsyncSession | None, None]:
    """Like get_serving_db, but yields None when no serving database is configured."""
    if _ServingSession is None:
        yield None
        return
    async with _ServingSession() as session:
        yield session


# ── Engine disposal (called from main.py lifespan) ────────────────────────────


async def dispose_all_engines() -> None:
    await _source_engine.dispose()
    if _serving_engine:
        await _serving_engine.dispose()
