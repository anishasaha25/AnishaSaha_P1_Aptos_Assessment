"""Reservations: choose nodes, hold units at those nodes, expire stale holds.

Holds are node-level and the fulfilment plan is chosen here, at reserve time.
That is deliberate: once the card is charged, the units are already set aside
at specific nodes, so the post-payment allocate step can never fail for lack
of stock (no "charged but nothing to ship").
"""
from __future__ import annotations

import math
import uuid
from typing import Awaitable, Callable, TypeVar

import psycopg
from psycopg.types.json import Jsonb

from app import allocation, idempotency, inventory, metrics
from app.allocation import Plan
from app.context import Ctx
from app.db import in_tx
from app.idempotency import StoredResponse

ENDPOINT_CREATE = "POST /reservations"
ENDPOINT_RELEASE = "DELETE /reservations"
PLAN_ATTEMPTS = 5   # re-plans when another request took the stock between our read and our hold
T = TypeVar("T")


def distance_m(x1: float, y1: float, x2: float, y2: float) -> int:
    return round(math.hypot(x1 - x2, y1 - y2) * 1000)


async def plan_for(ctx: Ctx, conn: psycopg.AsyncConnection, demand: dict[str, int],
                   customer: dict) -> tuple[Plan | None, dict]:
    rows = await inventory.snapshot_for(conn, sorted(demand))
    nodes: dict[str, dict] = {}
    for r in rows:
        info = nodes.setdefault(r["node_id"], {
            "distance_m": distance_m(r["x_km"], r["y_km"], customer["x_km"], customer["y_km"]),
            "stock": {},
        })
        info["stock"][r["sku"]] = [r["available"], r["safety_stock"]]
    alloc_input = {"demand": demand, "customer": customer, "nodes": nodes}
    d, offers, dist = allocation.offers_from_input(alloc_input)
    plan = allocation.solve(d, offers, dist,
                            max_expansions=ctx.settings.alloc_max_expansions,
                            time_budget_ms=ctx.settings.alloc_time_budget_ms)
    return plan, alloc_input


def out_of_stock_body(alloc_input: dict) -> dict:
    _, offers, _ = allocation.offers_from_input(alloc_input)
    shortages = []
    for sku, want in sorted(alloc_input["demand"].items()):
        usable = sum(o.get(sku, 0) for o in offers.values())
        if usable < want:
            shortages.append({"sku": sku, "requested": want, "available_online": usable})
    return {"error": "OUT_OF_STOCK", "shortages": shortages}


async def plan_and_hold(
    ctx: Ctx,
    demand: dict[str, int],
    customer: dict,
    write: Callable[[psycopg.AsyncConnection, Plan, dict], Awaitable[T]],
    out_of_stock: Callable[[psycopg.AsyncConnection, dict], Awaitable[T]],
) -> T:
    """Plan from a fresh snapshot, then run `write` (which holds the stock) in one transaction.

    If the hold fails because someone else got there first, the transaction
    rolls back and we re-plan. Never oversells; under extreme contention it can
    report out-of-stock after PLAN_ATTEMPTS lost races.
    """
    alloc_input: dict = {"demand": demand, "nodes": {}}
    for _ in range(PLAN_ATTEMPTS):
        async with ctx.pool.connection() as conn:
            plan, alloc_input = await plan_for(ctx, conn, demand, customer)
        if plan is None:
            break
        try:
            return await in_tx(ctx.pool, lambda conn: write(conn, plan, alloc_input))
        except inventory.InsufficientStock:
            metrics.inc("hold_conflicts_total")
            continue
    metrics.inc("out_of_stock_total")
    body = out_of_stock_body(alloc_input)
    return await in_tx(ctx.pool, lambda conn: out_of_stock(conn, body))


async def insert_reservation(conn: psycopg.AsyncConnection, ctx: Ctx, status: str,
                             customer: dict, plan: Plan, alloc_input: dict) -> tuple[uuid.UUID, str]:
    """Insert the reservation and its node-level lines. Does NOT touch stock: callers
    call inventory.hold() as the last statement of the transaction, so the hot
    stock rows stay locked for as short a time as possible."""
    rid = uuid.uuid4()
    cur = await conn.execute(
        """INSERT INTO reservations (id, status, customer_x, customer_y, expires_at, alloc_input)
           VALUES (%s, %s, %s, %s, now() + make_interval(secs => %s), %s)
           RETURNING expires_at""",
        (rid, status, customer["x_km"], customer["y_km"], ctx.settings.reservation_ttl_s, Jsonb(alloc_input)),
    )
    expires_at = (await cur.fetchone())["expires_at"]
    lines = plan.lines()
    async with conn.cursor() as c:
        await c.executemany(
            "INSERT INTO reservation_lines (reservation_id, sku, node_id, qty) VALUES (%s, %s, %s, %s)",
            [(rid, sku, node, qty) for sku, node, qty in lines],
        )
    return rid, expires_at.isoformat()


async def create(ctx: Ctx, demand: dict[str, int], customer: dict, key: str, req_hash: str) -> StoredResponse:
    async def write(conn, plan: Plan, alloc_input: dict) -> StoredResponse:
        await idempotency.claim(conn, ENDPOINT_CREATE, key, req_hash)
        rid, expires_at = await insert_reservation(conn, ctx, "ACTIVE", customer, plan, alloc_input)
        body = {
            "reservation_id": str(rid),
            "status": "ACTIVE",
            "expires_at": expires_at,
            "lines": [{"sku": s, "qty": q} for s, q in sorted(demand.items())],
            "allocation": plan.summary(),
        }
        await idempotency.complete(conn, ENDPOINT_CREATE, key, 201, body)
        await inventory.hold(conn, plan.lines())     # last: hot rows locked only until commit
        metrics.inc("reservations_total", result="created")
        return StoredResponse(201, idempotency.dumps(body))

    async def out_of_stock(conn, body: dict) -> StoredResponse:
        return await idempotency.store(conn, ENDPOINT_CREATE, key, req_hash, 409, body)

    return await idempotency.run_idempotent(
        ctx.pool, ENDPOINT_CREATE, key, req_hash, ctx.settings.idempotency_wait_s,
        lambda: plan_and_hold(ctx, demand, customer, write, out_of_stock),
    )


async def release(ctx: Ctx, reservation_id: uuid.UUID, key: str, req_hash: str) -> StoredResponse:
    """Shopper empties the cart: give the units back now instead of waiting for expiry."""
    async def body(conn) -> StoredResponse:
        await idempotency.claim(conn, ENDPOINT_RELEASE, key, req_hash)
        cur = await conn.execute(
            """UPDATE reservations SET status = 'RELEASED', updated_at = now()
               WHERE id = %s AND status = 'ACTIVE' RETURNING id""",
            (reservation_id,),
        )
        if await cur.fetchone():
            await inventory.release(conn, await inventory.reservation_lines(conn, reservation_id))
            code, resp = 200, {"reservation_id": str(reservation_id), "status": "RELEASED"}
        else:
            cur = await conn.execute("SELECT status FROM reservations WHERE id = %s", (reservation_id,))
            row = await cur.fetchone()
            code, resp = (404, {"error": "RESERVATION_NOT_FOUND"}) if row is None else \
                (409, {"error": "RESERVATION_NOT_ACTIVE", "reservation_status": row["status"]})
        await idempotency.complete(conn, ENDPOINT_RELEASE, key, code, resp)
        return StoredResponse(code, idempotency.dumps(resp))

    return await idempotency.run_idempotent(
        ctx.pool, ENDPOINT_RELEASE, key, req_hash, ctx.settings.idempotency_wait_s,
        lambda: in_tx(ctx.pool, body),
    )


async def expire_due(ctx: Ctx, limit: int = 100) -> int:
    """Expire ACTIVE holds past their deadline and return the units. Runs on every replica.

    SKIP LOCKED lets replicas share the work without a leader. Checkout's
    ACTIVE -> CHECKING_OUT update and this ACTIVE -> EXPIRED update lock the same
    reservation row and both re-check `status = 'ACTIVE'`, so exactly one wins.
    CHECKING_OUT reservations are never expired: the saga owns them.
    """
    async def body(conn) -> int:
        cur = await conn.execute(
            """WITH due AS (
                   SELECT id FROM reservations
                   WHERE status = 'ACTIVE' AND expires_at <= now()
                   ORDER BY expires_at LIMIT %s
                   FOR UPDATE SKIP LOCKED)
               UPDATE reservations r SET status = 'EXPIRED', updated_at = now()
               FROM due WHERE r.id = due.id
               RETURNING r.id""",
            (limit,),
        )
        ids = [r["id"] for r in await cur.fetchall()]
        if ids:
            cur = await conn.execute(
                "SELECT sku, node_id, qty FROM reservation_lines WHERE reservation_id = ANY(%s)", (ids,))
            await inventory.release(conn, [(r["sku"], r["node_id"], r["qty"]) for r in await cur.fetchall()])
        return len(ids)

    n = await in_tx(ctx.pool, body)
    if n:
        metrics.inc("reservations_expired_total", amount=n)
    return n


async def get(ctx: Ctx, reservation_id: uuid.UUID) -> dict | None:
    async with ctx.pool.connection() as conn:
        cur = await conn.execute(
            "SELECT id, status, expires_at, created_at, alloc_input FROM reservations WHERE id = %s",
            (reservation_id,))
        row = await cur.fetchone()
        if row is None:
            return None
        lines = await inventory.reservation_lines(conn, reservation_id)
    return {
        "reservation_id": str(row["id"]),
        "status": row["status"],
        "expires_at": row["expires_at"].isoformat(),
        "created_at": row["created_at"].isoformat(),
        "holds": [{"sku": s, "node_id": n, "qty": q} for s, n, q in lines],
        "_alloc_input": row["alloc_input"],
    }


def plan_from_holds(alloc_input: dict, holds: list[dict]) -> Plan:
    """Rebuild the recorded Plan from the hold rows (for the explanation API)."""
    by_node: dict[str, list[tuple[str, int]]] = {}
    for h in holds:
        by_node.setdefault(h["node_id"], []).append((h["sku"], h["qty"]))
    shipments = tuple(
        allocation.Shipment(n, alloc_input["nodes"][n]["distance_m"], tuple(sorted(items)))
        for n, items in sorted(by_node.items(), key=lambda kv: (alloc_input["nodes"][kv[0]]["distance_m"], kv[0]))
    )
    return Plan(shipments)
