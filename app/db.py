"""Connection pool, transaction helper and schema migration."""
from __future__ import annotations

import asyncio
import random
from pathlib import Path
from typing import Awaitable, Callable, TypeVar

import psycopg
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

T = TypeVar("T")
SCHEMA_SQL = (Path(__file__).parent / "schema.sql").read_text()
MIGRATION_LOCK_ID = 7_340_001


async def open_pool(url: str, max_size: int) -> AsyncConnectionPool:
    pool = AsyncConnectionPool(
        url,
        min_size=2,
        max_size=max_size,
        kwargs={"autocommit": True, "row_factory": dict_row},
        open=False,
    )
    await pool.open(wait=True, timeout=60)
    return pool


async def in_tx(
    pool: AsyncConnectionPool,
    fn: Callable[[psycopg.AsyncConnection], Awaitable[T]],
    *,
    retries: int = 5,
) -> T:
    """Run fn(conn) inside one READ COMMITTED transaction.

    Deadlocks should not happen (stock rows are always locked in (sku, node)
    order) but if Postgres ever picks us as a deadlock victim the whole
    transaction is rolled back, so re-running it is safe.
    """
    for attempt in range(retries):
        async with pool.connection() as conn:
            try:
                async with conn.transaction():
                    return await fn(conn)
            except (psycopg.errors.DeadlockDetected, psycopg.errors.SerializationFailure):
                if attempt == retries - 1:
                    raise
        await asyncio.sleep(random.uniform(0.005, 0.03) * (attempt + 1))
    raise AssertionError("unreachable")


async def migrate(pool: AsyncConnectionPool) -> None:
    """Apply schema.sql. The advisory lock stops two replicas racing on startup."""
    async with pool.connection() as conn:
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock(%s)", (MIGRATION_LOCK_ID,))
            await conn.execute(SCHEMA_SQL)
