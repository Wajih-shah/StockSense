"""psycopg v3 AsyncConnectionPool lifecycle.

Connections are opened in **autocommit** mode so that every write is wrapped in an
explicit ``async with conn.transaction():`` block (BEGIN ... COMMIT / ROLLBACK).
Reads outside a transaction block simply auto-commit and never leave a connection
"idle in transaction".
"""

from __future__ import annotations

import asyncio
import logging
import sys
import warnings

from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from app.config import settings

if sys.platform == "win32":
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)
        if hasattr(asyncio, "WindowsSelectorEventLoopPolicy"):
            asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

log = logging.getLogger("stocksense.db")

_pool: AsyncConnectionPool | None = None


async def open_pool() -> AsyncConnectionPool:
    global _pool
    if _pool is not None:
        return _pool

    kwargs: dict = {"autocommit": True, "row_factory": dict_row}
    if settings.db_disable_prepare:
        kwargs["prepare_threshold"] = None

    _pool = AsyncConnectionPool(
        conninfo=settings.database_url,
        min_size=settings.db_pool_min,
        max_size=settings.db_pool_max,
        timeout=settings.db_pool_timeout,
        kwargs=kwargs,
        name="stocksense",
        open=False,
    )
    await _pool.open(wait=True, timeout=60)
    log.info("DB pool opened (min=%s max=%s)", settings.db_pool_min, settings.db_pool_max)
    return _pool


async def close_pool() -> None:
    global _pool
    if _pool is not None:
        await _pool.close()
        _pool = None


def get_pool() -> AsyncConnectionPool:
    """FastAPI dependency returning the process-wide pool."""
    if _pool is None:
        raise RuntimeError("Database pool is not initialised")
    return _pool
