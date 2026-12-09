"""Idempotency keys.

Two shapes of write use this:

* Single-transaction writes (POST /reservations, DELETE /reservations/{id}):
  the key row is INSERTed at the start of the same transaction as the effect and
  marked DONE (with the response) at the end. Nobody ever sees it IN_PROGRESS.
  A concurrent duplicate's INSERT blocks on the primary-key index until the
  first transaction commits, then finds the row and replays the stored response.

* POST /checkout spans an external payment call, so the key is committed as
  IN_PROGRESS together with the order row (one transaction: no key can exist
  without its order, and vice versa). Whoever moves the saga to a state with a
  definite answer (CONFIRMED, PAYMENT_DECLINED, PAYMENT_FAILED, PAYMENT_UNKNOWN)
  stores the response in the same transaction as that state change. That may
  be the original request handler or another replica's resumer after a crash.
  A replay that finds IN_PROGRESS polls until the response appears.

The stored response body is returned byte-for-byte on every replay.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import time
from dataclasses import dataclass
from typing import Awaitable, Callable

import psycopg
from psycopg_pool import AsyncConnectionPool


@dataclass(frozen=True)
class StoredResponse:
    status_code: int
    body: str


class AlreadyClaimed(Exception):
    """Raised inside a transaction when the key already exists; the caller rolls back and replays."""


class KeyReusedWithDifferentRequest(Exception):
    pass


class StillInProgress(Exception):
    pass


def request_hash(payload: dict) -> str:
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


def dumps(body: dict) -> str:
    return json.dumps(body, sort_keys=True, separators=(",", ":"))


async def claim(conn: psycopg.AsyncConnection, endpoint: str, key: str, req_hash: str,
                resource_id=None) -> None:
    cur = await conn.execute(
        """INSERT INTO idempotency_keys (endpoint, key, request_hash, status, resource_id)
           VALUES (%s, %s, %s, 'IN_PROGRESS', %s)
           ON CONFLICT DO NOTHING RETURNING 1""",
        (endpoint, key, req_hash, resource_id),
    )
    if await cur.fetchone() is None:
        raise AlreadyClaimed()


async def complete(conn: psycopg.AsyncConnection, endpoint: str, key: str,
                   status_code: int, body: dict) -> None:
    """First answer wins: a key that is already DONE keeps its original response."""
    await conn.execute(
        """UPDATE idempotency_keys
           SET status = 'DONE', response_code = %s, response_body = %s, completed_at = now()
           WHERE endpoint = %s AND key = %s AND status = 'IN_PROGRESS'""",
        (status_code, dumps(body), endpoint, key),
    )


async def store(conn: psycopg.AsyncConnection, endpoint: str, key: str, req_hash: str,
                status_code: int, body: dict) -> StoredResponse:
    """Claim + complete in one go (for single-transaction writes)."""
    await claim(conn, endpoint, key, req_hash)
    await complete(conn, endpoint, key, status_code, body)
    return StoredResponse(status_code, dumps(body))


async def _lookup(pool: AsyncConnectionPool, endpoint: str, key: str) -> dict | None:
    async with pool.connection() as conn:
        cur = await conn.execute(
            """SELECT request_hash, status, response_code, response_body
               FROM idempotency_keys WHERE endpoint = %s AND key = %s""",
            (endpoint, key),
        )
        return await cur.fetchone()


async def stored_response(pool: AsyncConnectionPool, endpoint: str, key: str, req_hash: str,
                          wait_s: float) -> StoredResponse | None:
    """The stored response for this key; None if the key was never used.

    If the original call is still running, wait (polling) up to wait_s for it.
    """
    deadline = time.monotonic() + wait_s
    delay = 0.05
    while True:
        row = await _lookup(pool, endpoint, key)
        if row is None:
            return None
        if row["request_hash"] != req_hash:
            raise KeyReusedWithDifferentRequest()
        if row["status"] == "DONE":
            return StoredResponse(row["response_code"], row["response_body"])
        if time.monotonic() >= deadline:
            raise StillInProgress()
        await asyncio.sleep(delay)
        delay = min(delay * 1.5, 0.5)


async def run_idempotent(pool: AsyncConnectionPool, endpoint: str, key: str, req_hash: str,
                         wait_s: float,
                         process: Callable[[], Awaitable[StoredResponse]]) -> StoredResponse:
    """Replay if the key is known, otherwise run `process` (which claims the key itself)."""
    for _ in range(3):
        found = await stored_response(pool, endpoint, key, req_hash, wait_s)
        if found is not None:
            return found
        try:
            return await process()
        except AlreadyClaimed:
            continue  # a duplicate committed between our lookup and our claim: replay it
    raise StillInProgress()
