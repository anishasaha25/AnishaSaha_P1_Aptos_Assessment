"""Stock mutations. Every function here must be called inside a transaction.

Concurrency rule (the whole "zero oversell without a global lock" story):

    UPDATE stock SET available = available - q, reserved = reserved + q
    WHERE sku = $1 AND node_id = $2 AND available - safety_stock >= q

This is one atomic statement on one row. Under READ COMMITTED, when two
replicas race for the same row, the second waits for the first's row lock and
then RE-EVALUATES the WHERE clause against the committed row. If the first took
the last unit, the second matches 0 rows and we report out-of-stock. Only the
(sku, node) rows a cart touches are locked, and only until commit.

Rows are always locked in (sku, node_id) order so two multi-line carts can never
deadlock. The CHECK constraints on the table are a backstop: any bug that would
oversell fails the transaction instead.
"""
from __future__ import annotations

from collections import defaultdict
from typing import Iterable

import psycopg

Line = tuple[str, str, int]  # (sku, node_id, qty)


class InsufficientStock(Exception):
    def __init__(self, sku: str, node_id: str):
        super().__init__(f"not enough online stock of {sku} at {node_id}")
        self.sku, self.node_id = sku, node_id


class InvariantViolation(Exception):
    """A held/sold quantity we expected to exist is not there. Never expected."""


def _merged(lines: Iterable[Line]) -> list[Line]:
    total: dict[tuple[str, str], int] = defaultdict(int)
    for sku, node, qty in lines:
        total[(sku, node)] += qty
    return sorted((sku, node, qty) for (sku, node), qty in total.items())


async def hold(conn: psycopg.AsyncConnection, lines: Iterable[Line]) -> None:
    """available -> reserved, all-or-nothing (caller's transaction rolls back on failure)."""
    for sku, node, qty in _merged(lines):
        cur = await conn.execute(
            """UPDATE stock SET available = available - %(q)s, reserved = reserved + %(q)s
               WHERE sku = %(sku)s AND node_id = %(node)s AND available - safety_stock >= %(q)s""",
            {"q": qty, "sku": sku, "node": node},
        )
        if cur.rowcount != 1:
            raise InsufficientStock(sku, node)


async def release(conn: psycopg.AsyncConnection, lines: Iterable[Line]) -> None:
    """reserved -> available (cart expired, payment declined/failed, cart deleted)."""
    for sku, node, qty in _merged(lines):
        cur = await conn.execute(
            """UPDATE stock SET available = available + %(q)s, reserved = reserved - %(q)s
               WHERE sku = %(sku)s AND node_id = %(node)s AND reserved >= %(q)s""",
            {"q": qty, "sku": sku, "node": node},
        )
        if cur.rowcount != 1:
            raise InvariantViolation(f"release of {qty} x {sku}@{node} found no matching hold")


async def commit_sold(conn: psycopg.AsyncConnection, lines: Iterable[Line]) -> None:
    """reserved -> sold (the allocate step, after payment)."""
    for sku, node, qty in _merged(lines):
        cur = await conn.execute(
            """UPDATE stock SET reserved = reserved - %(q)s, sold = sold + %(q)s
               WHERE sku = %(sku)s AND node_id = %(node)s AND reserved >= %(q)s""",
            {"q": qty, "sku": sku, "node": node},
        )
        if cur.rowcount != 1:
            raise InvariantViolation(f"commit of {qty} x {sku}@{node} found no matching hold")


async def snapshot_for(conn: psycopg.AsyncConnection, skus: list[str]) -> list[dict]:
    """Rows the allocator needs: every node holding any unit of the cart's SKUs.

    Read without locks; if it is stale by the time we hold, `hold` fails and the
    caller re-plans from a fresh snapshot.
    """
    cur = await conn.execute(
        """SELECT s.sku, s.node_id, s.available, s.safety_stock, n.x_km, n.y_km
           FROM stock s JOIN nodes n ON n.id = s.node_id
           WHERE s.sku = ANY(%s) AND s.available > 0""",
        (skus,),
    )
    return await cur.fetchall()


async def reservation_lines(conn: psycopg.AsyncConnection, reservation_id) -> list[Line]:
    cur = await conn.execute(
        "SELECT sku, node_id, qty FROM reservation_lines WHERE reservation_id = %s ORDER BY sku, node_id",
        (reservation_id,),
    )
    return [(r["sku"], r["node_id"], r["qty"]) for r in await cur.fetchall()]
