"""Holds, expiry and the concurrency rules that make oversell impossible."""
from __future__ import annotations

import asyncio
import json
import random
import uuid
from collections import Counter

import psycopg
import pytest

from app import checkout, reservations, workers
from conftest import CUSTOMER, assert_conservation, scalar, seed, stock_row


async def test_hold_then_expiry_returns_stock_without_any_api_call(make_ctx, pool):
    ctx = make_ctx(reservation_ttl_s=0.5)
    await seed(pool, {"W1": (1, 1)}, [("A", "W1", 10, 0)])

    r = await reservations.create(ctx, {"A": 3}, CUSTOMER, "k1", "h1")
    assert r.status_code == 201
    assert await stock_row(pool, "A", "W1") == (7, 3, 0)

    tasks = workers.start(ctx)          # the background loops a replica runs; nobody calls the API
    try:
        await asyncio.sleep(1.0)
    finally:
        for t in tasks:
            t.cancel()
    assert await stock_row(pool, "A", "W1") == (10, 0, 0)
    rid = json.loads(r.body)["reservation_id"]
    assert await scalar(pool, "SELECT status FROM reservations WHERE id = %s", rid) == "EXPIRED"


async def test_last_unit_race_across_two_replicas(ctx, ctx2, pool):
    await seed(pool, {"W1": (1, 1)}, [("B", "W1", 1, 0)])

    results = await asyncio.gather(*(
        reservations.create(ctx if i % 2 else ctx2, {"B": 1}, CUSTOMER, f"k{i}", f"h{i}")
        for i in range(60)
    ))

    assert Counter(r.status_code for r in results) == {201: 1, 409: 59}
    assert await stock_row(pool, "B", "W1") == (0, 1, 0)
    await assert_conservation(pool)


async def test_last_unit_checkout_race_one_201_one_409(ctx, ctx2, pool):
    # The brief's example: two shoppers, one per replica, same millisecond.
    await seed(pool, {"W1": (1, 1)}, [("B", "W1", 1, 0)])
    req = {"demand": {"B": 1}, "customer": CUSTOMER}

    a, b = await asyncio.gather(checkout.checkout(ctx, req, "c-1", "h1"),
                                checkout.checkout(ctx2, req, "c-2", "h2"))

    assert sorted([a.status_code, b.status_code]) == [201, 409]
    loser = a if a.status_code == 409 else b
    assert json.loads(loser.body)["error"] == "OUT_OF_STOCK"
    assert await stock_row(pool, "B", "W1") == (0, 0, 1)   # sold = 1, never 2
    await assert_conservation(pool)


async def test_flash_sale_never_oversells_and_never_deadlocks(ctx, ctx2, pool):
    nodes = {"W1": (10, 0), "W2": (40, 0), "S1": (2, 0), "S2": (3, 0)}
    stock = [(sku, node, 6, 1 if node.startswith("S") else 0) for sku in "ABC" for node in nodes]
    await seed(pool, nodes, stock)
    rng = random.Random(7)
    carts = [{s: rng.randint(1, 3) for s in rng.sample("ABC", rng.randint(1, 3))} for _ in range(150)]

    results = await asyncio.gather(*(
        reservations.create(ctx if i % 2 else ctx2, cart, CUSTOMER, f"k{i}", f"h{i}")
        for i, cart in enumerate(carts)
    ))

    assert {r.status_code for r in results} <= {201, 409}
    sellable = sum(6 - (1 if n.startswith("S") else 0) for _ in "ABC" for n in nodes)
    held = await scalar(pool, "SELECT SUM(reserved) FROM stock")
    granted = sum(sum(c.values()) for c, r in zip(carts, results) if r.status_code == 201)
    assert held == granted <= sellable
    await assert_conservation(pool)


async def test_safety_stock_is_never_sold_online(ctx, pool):
    # S7 is closest but only 1 of its 3 units is sellable online.
    await seed(pool, {"S7": (5, 0), "W1": (50, 0)}, [("A", "S7", 3, 2), ("A", "W1", 10, 0)])

    two = json.loads((await reservations.create(ctx, {"A": 2}, CUSTOMER, "k1", "h1")).body)
    assert [n["node_id"] for n in two["allocation"]["nodes"]] == ["W1"]

    one = json.loads((await reservations.create(ctx, {"A": 1}, CUSTOMER, "k2", "h2")).body)
    assert [n["node_id"] for n in one["allocation"]["nodes"]] == ["S7"]

    again = json.loads((await reservations.create(ctx, {"A": 1}, CUSTOMER, "k3", "h3")).body)
    assert [n["node_id"] for n in again["allocation"]["nodes"]] == ["W1"]
    assert await stock_row(pool, "A", "S7") == (2, 1, 0)    # 2 = safety stock, untouched


async def test_database_rejects_an_oversell_even_if_code_tried(pool):
    await seed(pool, {"S7": (5, 0)}, [("A", "S7", 3, 2)])
    async with pool.connection() as conn:
        with pytest.raises(psycopg.errors.CheckViolation):
            await conn.execute("UPDATE stock SET available = available - 2, sold = sold + 2 WHERE sku = 'A'")
        with pytest.raises(psycopg.errors.CheckViolation):
            await conn.execute("UPDATE stock SET sold = sold + 1 WHERE sku = 'A'")


async def test_expiry_and_checkout_race_exactly_one_wins(make_ctx, pool):
    ctx = make_ctx(reservation_ttl_s=0.3)
    await seed(pool, {"W1": (1, 0)}, [("A", "W1", 100, 0)])
    for i in range(25):
        r = json.loads((await reservations.create(ctx, {"A": 1}, CUSTOMER, f"r{i}", f"h{i}")).body)
        await asyncio.sleep(random.uniform(0.25, 0.35))
        co, _ = await asyncio.gather(
            checkout.checkout(ctx, {"reservation_id": r["reservation_id"]}, f"c{i}", f"hc{i}"),
            workers.sweep_expired(ctx),
        )
        status = await scalar(pool, "SELECT status FROM reservations WHERE id = %s", r["reservation_id"])
        orders = await scalar(pool, "SELECT count(*) FROM orders WHERE reservation_id = %s", r["reservation_id"])
        if co.status_code == 201:
            assert (status, orders) == ("CONSUMED", 1)
        else:
            assert co.status_code == 409 and (status, orders) == ("EXPIRED", 0)
    await assert_conservation(pool)
    assert await scalar(pool, "SELECT SUM(reserved) FROM stock") == 0


async def test_release_returns_units_and_is_idempotent(ctx, pool):
    await seed(pool, {"W1": (1, 0)}, [("A", "W1", 5, 0)])
    rid = json.loads((await reservations.create(ctx, {"A": 2}, CUSTOMER, "k", "h")).body)["reservation_id"]
    first = await reservations.release(ctx, uuid.UUID(rid), "del-1", "hd")
    again = await reservations.release(ctx, uuid.UUID(rid), "del-1", "hd")
    other = await reservations.release(ctx, uuid.UUID(rid), "del-2", "hd")
    assert first == again and first.status_code == 200
    assert other.status_code == 409
    assert await stock_row(pool, "A", "W1") == (5, 0, 0)
