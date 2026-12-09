"""Checkout saga.

    RESERVATION_CONFIRMED -> PAYMENT_PENDING -> PAID -> ALLOCATED -> CONFIRMED
                                   |
                                   +-> PAYMENT_DECLINED   (undo: release holds)
                                   +-> PAYMENT_UNKNOWN -> (cancel_or_get) -> PAID | PAYMENT_FAILED (undo: release holds)

Saga shape: the steps before payment are compensatable (releasing the holds
undoes them exactly). Payment is the pivot. Everything after a successful charge
is retriable and cannot fail for business reasons, because the units are already
held at specific nodes. So after the pivot we only ever retry forwards, never
refund.

Crash safety:
  * The state is written to Postgres before every external call. The payment
    provider is keyed by order id, so re-running any step is harmless.
  * Every transition is a compare-and-set on (state, lease_owner). If two
    runners ever touch the same order (e.g. a paused replica wakes up after its
    lease was taken), the stale one's update matches 0 rows and it stops.
  * The runner holds a lease (lease_until). A replica killed with -9 stops
    renewing it; resume_due() on any replica picks the order up after the lease
    expires and continues from the persisted state.
  * The time source is always Postgres now(), never a replica's clock.
"""
from __future__ import annotations

import asyncio
import logging
import random
import uuid

from psycopg.types.json import Jsonb

from app import idempotency, inventory, metrics, reservations
from app.context import Ctx
from app.db import in_tx
from app.idempotency import StoredResponse
from app.payments import Outcome, PaymentUnavailable

log = logging.getLogger(__name__)

ENDPOINT = "POST /checkout"
TERMINAL = ("CONFIRMED", "PAYMENT_DECLINED", "PAYMENT_FAILED")


class LostLease(Exception):
    """Another runner owns this order now; stop quietly."""


def new_owner(ctx: Ctx) -> str:
    return f"{ctx.replica_id}:{uuid.uuid4().hex[:8]}"


# --------------------------------------------------------------------------- entry point

async def checkout(ctx: Ctx, req: dict, key: str, req_hash: str) -> StoredResponse:
    """POST /checkout with either {"reservation_id"} or inline {"lines", "customer"}."""

    async def process() -> StoredResponse:
        owner = new_owner(ctx)
        if req.get("reservation_id"):
            rid = uuid.UUID(req["reservation_id"])
            opened = await in_tx(ctx.pool, lambda c: _open_from_reservation(c, ctx, rid, key, req_hash, owner))
        else:
            opened = await _open_inline(ctx, req, key, req_hash, owner)
        if isinstance(opened, StoredResponse):
            return opened  # rejected before any order existed (expired, out of stock, ...)
        await drive(ctx, opened, owner)
        found = await idempotency.stored_response(ctx.pool, ENDPOINT, key, req_hash,
                                                  ctx.settings.idempotency_wait_s)
        assert found is not None
        return found

    return await idempotency.run_idempotent(ctx.pool, ENDPOINT, key, req_hash,
                                            ctx.settings.idempotency_wait_s, process)


async def _open_from_reservation(conn, ctx: Ctx, rid: uuid.UUID, key: str, req_hash: str,
                                 owner: str) -> uuid.UUID | StoredResponse:
    """Saga step 1, confirm reservation: ACTIVE -> CHECKING_OUT, in the same transaction
    as the idempotency key and the order row."""
    await idempotency.claim(conn, ENDPOINT, key, req_hash)
    cur = await conn.execute(
        """UPDATE reservations SET status = 'CHECKING_OUT', updated_at = now()
           WHERE id = %s AND status = 'ACTIVE' AND expires_at > now() RETURNING id""",
        (rid,),
    )
    if await cur.fetchone() is None:
        cur = await conn.execute(
            "SELECT status, expires_at <= now() AS overdue FROM reservations WHERE id = %s", (rid,))
        row = await cur.fetchone()
        if row is None:
            code, body = 404, {"error": "RESERVATION_NOT_FOUND"}
        else:
            status = "EXPIRED" if row["status"] == "ACTIVE" and row["overdue"] else row["status"]
            code, body = 409, {"error": "RESERVATION_NOT_ACTIVE", "reservation_status": status}
        await idempotency.complete(conn, ENDPOINT, key, code, body)
        return StoredResponse(code, idempotency.dumps(body))
    return await _create_order(conn, ctx, rid, key, owner)


async def _open_inline(ctx: Ctx, req: dict, key: str, req_hash: str, owner: str) -> uuid.UUID | StoredResponse:
    """Reserve and confirm in one transaction (used by the 'last unit' race)."""
    demand = req["demand"]
    customer = req["customer"]

    async def write(conn, plan, alloc_input) -> uuid.UUID:
        await idempotency.claim(conn, ENDPOINT, key, req_hash)
        rid, _ = await reservations.insert_reservation(conn, ctx, "CHECKING_OUT", customer, plan, alloc_input)
        oid = await _create_order(conn, ctx, rid, key, owner)
        await inventory.hold(conn, plan.lines())     # last: hot rows locked only until commit
        return oid

    async def out_of_stock(conn, body: dict) -> StoredResponse:
        return await idempotency.store(conn, ENDPOINT, key, req_hash, 409, body)

    return await reservations.plan_and_hold(ctx, demand, customer, write, out_of_stock)


async def _create_order(conn, ctx: Ctx, rid: uuid.UUID, key: str, owner: str) -> uuid.UUID:
    oid = uuid.uuid4()
    cur = await conn.execute(
        """SELECT COALESCE(SUM(rl.qty * k.price_minor), 0) AS amount
           FROM reservation_lines rl JOIN skus k ON k.sku = rl.sku WHERE rl.reservation_id = %s""",
        (rid,),
    )
    amount = (await cur.fetchone())["amount"]
    await conn.execute(
        """INSERT INTO orders (id, reservation_id, state, amount_minor, idempotency_key, lease_owner, lease_until)
           VALUES (%s, %s, 'RESERVATION_CONFIRMED', %s, %s, %s, now() + make_interval(secs => %s))""",
        (oid, rid, amount, key, owner, ctx.settings.lease_s),
    )
    await conn.execute("UPDATE idempotency_keys SET resource_id = %s WHERE endpoint = %s AND key = %s",
                       (oid, ENDPOINT, key))
    await _log(conn, oid, None, "RESERVATION_CONFIRMED", ctx.replica_id, {"reservation_id": str(rid)})
    return oid


# --------------------------------------------------------------------------- the saga

async def drive(ctx: Ctx, order_id: uuid.UUID, owner: str) -> None:
    """Advance the saga until it finishes or has to wait (PAYMENT_UNKNOWN backs off)."""
    try:
        while True:
            order = await _load(ctx, order_id)
            if order["state"] in TERMINAL or order["lease_owner"] != owner:
                return
            if not await step(ctx, order, owner):
                return
    except LostLease:
        metrics.inc("saga_lost_lease_total")


async def step(ctx: Ctx, order: dict, owner: str) -> bool:
    """Run one saga step. Returns True if the caller should keep driving."""
    state = order["state"]
    if state == "RESERVATION_CONFIRMED":
        # Write-ahead: PAYMENT_PENDING is persisted *before* the charge is sent, so
        # after a crash we know a charge may exist and must be reconciled.
        await in_tx(ctx.pool, lambda c: _move(c, ctx, order, owner, "PAYMENT_PENDING"))
        outcome = await ctx.payments.charge(str(order["id"]), order["amount_minor"])
        metrics.inc("payment_charge_total", outcome=outcome.value)
        return await _apply_payment(ctx, {**order, "state": "PAYMENT_PENDING"}, owner, outcome)

    if state in ("PAYMENT_PENDING", "PAYMENT_UNKNOWN"):
        try:
            outcome = await ctx.payments.cancel_or_get(str(order["id"]))
        except PaymentUnavailable:
            outcome = Outcome.UNKNOWN
        metrics.inc("payment_reconcile_total", outcome=outcome.value)
        return await _apply_payment(ctx, order, owner, outcome)

    if state == "PAID":
        await in_tx(ctx.pool, lambda c: _allocate(c, ctx, order, owner))
        return True

    if state == "ALLOCATED":
        await in_tx(ctx.pool, lambda c: _confirm(c, ctx, order, owner))
        return False

    raise ValueError(f"no step for state {state}")


async def _apply_payment(ctx: Ctx, order: dict, owner: str, outcome: Outcome) -> bool:
    if outcome is Outcome.CHARGED:
        await in_tx(ctx.pool, lambda c: _move(c, ctx, order, owner, "PAID"))
        return True
    if outcome is Outcome.DECLINED:
        await in_tx(ctx.pool, lambda c: _undo(c, ctx, order, owner, "PAYMENT_DECLINED"))
        return False
    if outcome is Outcome.CANCELLED:
        await in_tx(ctx.pool, lambda c: _undo(c, ctx, order, owner, "PAYMENT_FAILED"))
        return False
    # UNKNOWN: keep the holds, do not confirm, answer 202 and reconcile later with backoff.
    await in_tx(ctx.pool, lambda c: _park_unknown(c, ctx, order, owner))
    return False


async def _park_unknown(conn, ctx: Ctx, order: dict, owner: str) -> None:
    delay = min(ctx.settings.reconcile_backoff_s * 2 ** order["attempts"], ctx.settings.reconcile_backoff_max_s)
    delay *= random.uniform(0.8, 1.2)
    await _move(conn, ctx, order, owner, "PAYMENT_UNKNOWN", keep_lease=False, retry_in_s=delay,
                count_attempt=True)
    await idempotency.complete(conn, ENDPOINT, order["idempotency_key"], 202,
                               _body(order, "PAYMENT_UNKNOWN"))


async def _undo(conn, ctx: Ctx, order: dict, owner: str, final_state: str) -> None:
    """Compensate everything before the pivot: release the holds, close the reservation."""
    await _move(conn, ctx, order, owner, final_state, keep_lease=False)
    cur = await conn.execute(
        """UPDATE reservations SET status = 'RELEASED', updated_at = now()
           WHERE id = %s AND status = 'CHECKING_OUT' RETURNING id""",
        (order["reservation_id"],),
    )
    if await cur.fetchone() is None:
        raise inventory.InvariantViolation(f"reservation of order {order['id']} not CHECKING_OUT")
    await inventory.release(conn, await inventory.reservation_lines(conn, order["reservation_id"]))
    await idempotency.complete(conn, ENDPOINT, order["idempotency_key"], 402, _body(order, final_state))


async def _allocate(conn, ctx: Ctx, order: dict, owner: str) -> None:
    """Turn the node-level holds into sold units and shipments."""
    await _move(conn, ctx, order, owner, "ALLOCATED")
    lines = await inventory.reservation_lines(conn, order["reservation_id"])
    await inventory.commit_sold(conn, lines)
    async with conn.cursor() as c:
        await c.executemany(
            "INSERT INTO shipments (order_id, node_id, sku, qty) VALUES (%s, %s, %s, %s)",
            [(order["id"], node, sku, qty) for sku, node, qty in lines],
        )
    cur = await conn.execute(
        """UPDATE reservations SET status = 'CONSUMED', updated_at = now()
           WHERE id = %s AND status = 'CHECKING_OUT' RETURNING id""",
        (order["reservation_id"],),
    )
    if await cur.fetchone() is None:
        raise inventory.InvariantViolation(f"reservation of order {order['id']} not CHECKING_OUT")


async def _confirm(conn, ctx: Ctx, order: dict, owner: str) -> None:
    await _move(conn, ctx, order, owner, "CONFIRMED", keep_lease=False)
    shipments = await _shipments(conn, order["id"])
    await idempotency.complete(conn, ENDPOINT, order["idempotency_key"], 201,
                               _body(order, "CONFIRMED", shipments))


async def _move(conn, ctx: Ctx, order: dict, owner: str, to_state: str, *,
                keep_lease: bool = True, retry_in_s: float = 0.0, count_attempt: bool = False) -> None:
    """Compare-and-set the saga state; renews (or gives up) the lease in the same statement."""
    cur = await conn.execute(
        """UPDATE orders SET
               state = %(to)s,
               updated_at = now(),
               lease_until = CASE WHEN %(keep)s THEN now() + make_interval(secs => %(lease)s) ELSE now() END,
               next_attempt_at = now() + make_interval(secs => %(retry)s),
               attempts = attempts + %(inc)s
           WHERE id = %(id)s AND state = %(from)s AND lease_owner = %(owner)s
           RETURNING id""",
        {"to": to_state, "keep": keep_lease, "lease": ctx.settings.lease_s, "retry": retry_in_s,
         "inc": 1 if count_attempt else 0, "id": order["id"], "from": order["state"], "owner": owner},
    )
    if await cur.fetchone() is None:
        raise LostLease()
    await _log(conn, order["id"], order["state"], to_state, ctx.replica_id)
    metrics.inc("saga_transitions_total", to=to_state)


# --------------------------------------------------------------------------- recovery

async def resume_due(ctx: Ctx, limit: int = 50) -> int:
    """Pick up open sagas whose lease has expired (crashed runner) or whose
    UNKNOWN payment is due for another reconcile, and drive them forward."""
    owner = new_owner(ctx)

    async def claim(conn) -> list[dict]:
        cur = await conn.execute(
            """WITH due AS (
                   SELECT id, state, lease_owner AS previous_owner FROM orders
                   WHERE state NOT IN ('CONFIRMED', 'PAYMENT_DECLINED', 'PAYMENT_FAILED')
                     AND lease_until < now() AND next_attempt_at <= now()
                   ORDER BY next_attempt_at LIMIT %s
                   FOR UPDATE SKIP LOCKED)
               UPDATE orders o SET lease_owner = %s, lease_until = now() + make_interval(secs => %s)
               FROM due WHERE o.id = due.id
               RETURNING o.id, due.state, due.previous_owner""",
            (limit, owner, ctx.settings.lease_s),
        )
        rows = await cur.fetchall()
        for r in rows:
            await _log(conn, r["id"], r["state"], r["state"], ctx.replica_id,
                       {"lease_acquired_from": r["previous_owner"]})
        return rows

    claimed = await in_tx(ctx.pool, claim)
    if not claimed:
        return 0
    metrics.inc("saga_resumed_total", amount=len(claimed))
    results = await asyncio.gather(*(drive(ctx, r["id"], owner) for r in claimed), return_exceptions=True)
    for r, res in zip(claimed, results):
        if isinstance(res, BaseException):
            log.error("resuming order %s failed: %r", r["id"], res)
    return len(claimed)


# --------------------------------------------------------------------------- reads & helpers

async def _load(ctx: Ctx, order_id: uuid.UUID) -> dict:
    async with ctx.pool.connection() as conn:
        cur = await conn.execute("SELECT * FROM orders WHERE id = %s", (order_id,))
        return await cur.fetchone()


async def _shipments(conn, order_id) -> list[dict]:
    cur = await conn.execute(
        "SELECT node_id, sku, qty FROM shipments WHERE order_id = %s ORDER BY node_id, sku", (order_id,))
    grouped: dict[str, list[dict]] = {}
    for r in await cur.fetchall():
        grouped.setdefault(r["node_id"], []).append({"sku": r["sku"], "qty": r["qty"]})
    return [{"node_id": n, "items": items} for n, items in grouped.items()]


def _body(order: dict, state: str, shipments: list[dict] | None = None) -> dict:
    body = {"order_id": str(order["id"]), "status": state, "amount_minor": order["amount_minor"]}
    if shipments is not None:
        body["shipments"] = shipments
    return body


async def _log(conn, order_id, from_state, to_state, replica, detail: dict | None = None) -> None:
    await conn.execute(
        "INSERT INTO order_events (order_id, from_state, to_state, replica, detail) VALUES (%s, %s, %s, %s, %s)",
        (order_id, from_state, to_state, replica, Jsonb(detail) if detail else None),
    )


async def get(ctx: Ctx, order_id: uuid.UUID) -> dict | None:
    async with ctx.pool.connection() as conn:
        cur = await conn.execute("SELECT * FROM orders WHERE id = %s", (order_id,))
        order = await cur.fetchone()
        if order is None:
            return None
        shipments = await _shipments(conn, order_id)
        cur = await conn.execute(
            "SELECT from_state, to_state, replica, detail, at FROM order_events WHERE order_id = %s ORDER BY id",
            (order_id,))
        events = await cur.fetchall()
    return {
        "order_id": str(order["id"]),
        "reservation_id": str(order["reservation_id"]),
        "status": order["state"],
        "amount_minor": order["amount_minor"],
        "shipments": shipments,
        "payment_attempts": order["attempts"],
        "events": [{**e, "at": e["at"].isoformat()} for e in events],
    }
