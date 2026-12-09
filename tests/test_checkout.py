"""Checkout saga: undo on decline, payment UNKNOWN, crash recovery, lease fencing."""
from __future__ import annotations

import asyncio
import json
import uuid

import pytest

from app import checkout, reservations, workers
from app.db import in_tx
from conftest import CUSTOMER, SimulatedCrash, assert_conservation, scalar, seed, stock_row

PRICE = 1000


async def _reserve(ctx, pool, qty=2, key="r1"):
    await seed(pool, {"W1": (1, 0)}, [("A", "W1", 10, 0)], price=PRICE)
    r = await reservations.create(ctx, {"A": qty}, CUSTOMER, key, "h-" + key)
    return json.loads(r.body)["reservation_id"]


async def _checkout(ctx, rid, key="c1"):
    resp = await checkout.checkout(ctx, {"reservation_id": rid}, key, "h-" + key)
    return resp, json.loads(resp.body)


async def _order_state(pool, order_id):
    return await scalar(pool, "SELECT state FROM orders WHERE id = %s", order_id)


async def test_happy_path_confirms_and_ships(ctx, pool, ledger):
    rid = await _reserve(ctx, pool)
    resp, body = await _checkout(ctx, rid)
    assert resp.status_code == 201 and body["status"] == "CONFIRMED"
    assert body["shipments"] == [{"node_id": "W1", "items": [{"sku": "A", "qty": 2}]}]
    assert await stock_row(pool, "A", "W1") == (8, 0, 2)
    assert ledger.get(body["order_id"]).status == "CHARGED"
    assert ledger.get(body["order_id"]).amount_minor == 2 * PRICE
    await assert_conservation(pool)


async def test_decline_undoes_exactly_what_was_done(ctx, pool, ledger):
    rid = await _reserve(ctx, pool)
    ledger.script.append("decline")
    resp, body = await _checkout(ctx, rid)
    assert resp.status_code == 402 and body["status"] == "PAYMENT_DECLINED"
    assert await stock_row(pool, "A", "W1") == (10, 0, 0)          # back to the prior level
    assert await scalar(pool, "SELECT status FROM reservations WHERE id = %s", rid) == "RELEASED"
    assert await scalar(pool, "SELECT count(*) FROM shipments") == 0


async def test_unknown_payment_keeps_holds_then_reconciles_to_charged(ctx, pool, ledger):
    rid = await _reserve(ctx, pool)
    ledger.script.append("timeout_charged")       # card charged, reply lost
    resp, body = await _checkout(ctx, rid)
    assert resp.status_code == 202 and body["status"] == "PAYMENT_UNKNOWN"
    assert await stock_row(pool, "A", "W1") == (8, 2, 0)            # not released, not sold

    assert await checkout.resume_due(ctx) == 1
    assert await _order_state(pool, body["order_id"]) == "CONFIRMED"
    assert await stock_row(pool, "A", "W1") == (8, 0, 2)
    # the original response stays the answer for this key
    again, _ = await _checkout(ctx, rid)
    assert again == resp
    await assert_conservation(pool)


async def test_unknown_payment_never_charged_is_released_and_failed(ctx, pool, ledger):
    rid = await _reserve(ctx, pool)
    ledger.script.append("timeout_lost")
    _, body = await _checkout(ctx, rid)
    await checkout.resume_due(ctx)
    assert await _order_state(pool, body["order_id"]) == "PAYMENT_FAILED"
    assert await stock_row(pool, "A", "W1") == (10, 0, 0)
    assert ledger.get(body["order_id"]).status == "CANCELLED"


async def test_late_charge_after_reconcile_is_fenced_off(ctx, pool, ledger):
    ledger.timeout_delay_s = 0.6
    rid = await _reserve(ctx, pool)
    ledger.script.append("timeout_slow")            # provider still working on it
    _, body = await _checkout(ctx, rid)
    await checkout.resume_due(ctx)                  # reconcile while the charge is in flight
    assert await _order_state(pool, body["order_id"]) == "PAYMENT_FAILED"
    await asyncio.sleep(0.8)                         # the slow charge finishes...
    assert ledger.get(body["order_id"]).status == "CANCELLED"   # ...but was refused: no money taken
    assert await stock_row(pool, "A", "W1") == (10, 0, 0)


async def test_late_charge_before_reconcile_is_honoured(ctx, pool, ledger):
    ledger.timeout_delay_s = 0.3
    rid = await _reserve(ctx, pool)
    ledger.script.append("timeout_slow")
    _, body = await _checkout(ctx, rid)
    await asyncio.sleep(0.5)                         # charge lands before we ask
    await checkout.resume_due(ctx)
    assert await _order_state(pool, body["order_id"]) == "CONFIRMED"
    assert ledger.get(body["order_id"]).status == "CHARGED"


async def test_unknown_hold_outlives_the_cart_ttl_until_resolved(make_ctx, pool, ledger, gateway):
    ctx = make_ctx(reservation_ttl_s=0.2)
    rid = await _reserve(ctx, pool)
    ledger.script.append("timeout_lost")
    _, body = await _checkout(ctx, rid)
    await asyncio.sleep(0.3)
    await workers.sweep_expired(ctx)
    assert await stock_row(pool, "A", "W1") == (8, 2, 0)            # sweeper must not touch it

    gateway.unavailable = True                                      # provider down: keep waiting
    await checkout.resume_due(ctx)
    assert await _order_state(pool, body["order_id"]) == "PAYMENT_UNKNOWN"
    assert await scalar(pool, "SELECT attempts FROM orders WHERE id = %s", body["order_id"]) == 2

    gateway.unavailable = False
    await checkout.resume_due(ctx)
    assert await _order_state(pool, body["order_id"]) == "PAYMENT_FAILED"
    assert await stock_row(pool, "A", "W1") == (10, 0, 0)


async def test_crash_after_provider_charged_is_finished_by_other_replica(ctx, ctx2, pool, ledger, gateway):
    rid = await _reserve(ctx, pool)
    gateway.crash_after_charge = True
    with pytest.raises(SimulatedCrash):
        await _checkout(ctx, rid)                    # replica r1 "dies" right after the charge
    gateway.crash_after_charge = False
    order_id = await scalar(pool, "SELECT id FROM orders")
    assert await _order_state(pool, order_id) == "PAYMENT_PENDING"
    assert ledger.get(str(order_id)).status == "CHARGED"

    assert await checkout.resume_due(ctx2) == 0      # lease still valid: nobody steals it early
    await asyncio.sleep(0.6)                         # r1's lease runs out
    assert await checkout.resume_due(ctx2) == 1
    assert await _order_state(pool, order_id) == "CONFIRMED"
    assert await stock_row(pool, "A", "W1") == (8, 0, 2)
    replicas = await scalar(pool, "SELECT array_agg(DISTINCT replica) FROM order_events WHERE order_id = %s",
                            order_id)
    assert set(replicas) == {"r1", "r2"}


async def test_crash_after_paid_before_allocation_is_recovered(ctx, ctx2, pool):
    rid = await _reserve(ctx, pool)
    owner = checkout.new_owner(ctx)
    order_id = await in_tx(pool, lambda c: checkout._open_from_reservation(
        c, ctx, uuid.UUID(rid), "c1", "h-c1", owner))
    order = await checkout._load(ctx, order_id)
    assert await checkout.step(ctx, order, owner) is True           # charged -> PAID
    assert await _order_state(pool, order_id) == "PAID"
    # ...and r1 is killed here, before allocation.

    await asyncio.sleep(0.6)
    assert await checkout.resume_due(ctx2) == 1
    assert await _order_state(pool, order_id) == "CONFIRMED"
    # the waiting client gets the result under its original key
    resp, body = await _checkout(ctx2, rid, key="c1")
    assert resp.status_code == 201 and body["order_id"] == str(order_id)
    await assert_conservation(pool)


async def test_stale_runner_cannot_double_apply(ctx, ctx2, pool):
    rid = await _reserve(ctx, pool)
    owner = checkout.new_owner(ctx)
    order_id = await in_tx(pool, lambda c: checkout._open_from_reservation(
        c, ctx, uuid.UUID(rid), "c1", "h-c1", owner))
    await checkout.step(ctx, await checkout._load(ctx, order_id), owner)   # -> PAID
    stale_snapshot = await checkout._load(ctx, order_id)

    await asyncio.sleep(0.6)                     # r1 pauses (GC, network) longer than its lease
    await checkout.resume_due(ctx2)              # r2 takes over and finishes
    with pytest.raises(checkout.LostLease):      # r1 wakes up and tries to allocate again
        await checkout.step(ctx, stale_snapshot, owner)
    assert await scalar(pool, "SELECT SUM(qty) FROM shipments") == 2
    await assert_conservation(pool)


async def test_two_resumers_never_drive_the_same_order(ctx, ctx2, pool):
    await seed(pool, {"W1": (1, 0)}, [("A", "W1", 100, 0)])
    order_ids = []
    for i in range(20):
        r = json.loads((await reservations.create(ctx, {"A": 1}, CUSTOMER, f"r{i}", f"h{i}")).body)
        owner = checkout.new_owner(ctx)
        oid = await in_tx(pool, lambda c: checkout._open_from_reservation(
            c, ctx, uuid.UUID(r["reservation_id"]), f"c{i}", f"hc{i}", owner))
        await checkout.step(ctx, await checkout._load(ctx, oid), owner)  # leave each at PAID
        order_ids.append(oid)
    await asyncio.sleep(0.6)

    a, b = await asyncio.gather(checkout.resume_due(ctx), checkout.resume_due(ctx2))
    assert a + b == 20
    assert await scalar(pool, "SELECT count(*) FROM orders WHERE state = 'CONFIRMED'") == 20
    allocations = await scalar(pool, "SELECT count(*) FROM order_events WHERE to_state = 'ALLOCATED'")
    assert allocations == 20                       # each order allocated exactly once
    await assert_conservation(pool)
