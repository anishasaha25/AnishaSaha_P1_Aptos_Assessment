"""Background loops. Every replica runs both; there is no leader.

Coordination happens in Postgres: FOR UPDATE SKIP LOCKED splits the work, and
leases on orders say who is driving which saga.
"""
from __future__ import annotations

import asyncio
import logging
from typing import Awaitable, Callable

from app import checkout, reservations
from app.context import Ctx

log = logging.getLogger(__name__)


async def _every(interval_s: float, name: str, fn: Callable[[], Awaitable[object]]) -> None:
    while True:
        try:
            await fn()
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("%s failed; retrying in %.1fs", name, interval_s)
        await asyncio.sleep(interval_s)


async def sweep_expired(ctx: Ctx, batch: int = 100) -> int:
    total = 0
    while (n := await reservations.expire_due(ctx, batch)) > 0:
        total += n
        if n < batch:
            break
    return total


def start(ctx: Ctx) -> list[asyncio.Task]:
    s = ctx.settings
    return [
        asyncio.create_task(_every(s.sweep_interval_s, "expiry sweeper", lambda: sweep_expired(ctx))),
        asyncio.create_task(_every(s.resume_interval_s, "saga resumer", lambda: checkout.resume_due(ctx))),
    ]
