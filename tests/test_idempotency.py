"""Idempotency keys: identical replays, concurrent duplicates, in-flight originals, the HTTP contract."""
from __future__ import annotations

import asyncio
import json

import httpx
import pytest

from app import checkout, idempotency, reservations
from app.idempotency import KeyReusedWithDifferentRequest
from app.main import create_app
from conftest import CUSTOMER, SimulatedCrash, assert_conservation, scalar, seed, stock_row


async def test_concurrent_duplicate_checkouts_create_one_order(ctx, ctx2, pool, ledger, gateway):
    await seed(pool, {"W1": (1, 0)}, [("A", "W1", 10, 0)])
    rid = json.loads((await reservations.create(ctx, {"A": 1}, CUSTOMER, "r", "h")).body)["reservation_id"]
    gateway.timeout_s = 1.0
    ledger.script.append("slow_charge")   # the first call is still running while the retries arrive

    results = await asyncio.gather(*(
        checkout.checkout(ctx if i % 2 else ctx2, {"reservation_id": rid}, "k-77", "same-body")
        for i in range(20)
    ))

    assert len(set(results)) == 1 and results[0].status_code == 201
    assert await scalar(pool, "SELECT count(*) FROM orders") == 1
    assert len([r for r in ledger.dump() if r["status"] == "CHARGED"]) == 1


async def test_concurrent_duplicate_reservations_hold_stock_once(ctx, ctx2, pool):
    await seed(pool, {"W1": (1, 0)}, [("A", "W1", 10, 0)])
    results = await asyncio.gather(*(
        reservations.create(ctx if i % 2 else ctx2, {"A": 3}, CUSTOMER, "same-key", "same-body")
        for i in range(20)
    ))
    assert len(set(results)) == 1
    assert await scalar(pool, "SELECT count(*) FROM reservations") == 1
    assert await stock_row(pool, "A", "W1") == (7, 3, 0)


async def test_failures_are_replayed_too(ctx, pool):
    await seed(pool, {"W1": (1, 0)}, [("A", "W1", 1, 0)])
    first = await reservations.create(ctx, {"A": 5}, CUSTOMER, "k", "h")
    async with pool.connection() as conn:   # restock: a *new* attempt would now succeed

        await conn.execute("UPDATE stock SET initial = 10, available = 10")
    again = await reservations.create(ctx, {"A": 5}, CUSTOMER, "k", "h")
    assert first == again and first.status_code == 409   # the original answer, not a new attempt


async def test_same_key_different_body_is_rejected(ctx, pool):
    await seed(pool, {"W1": (1, 0)}, [("A", "W1", 10, 0)])
    await reservations.create(ctx, {"A": 1}, CUSTOMER, "k", "body-1")
    with pytest.raises(KeyReusedWithDifferentRequest):
        await reservations.create(ctx, {"A": 2}, CUSTOMER, "k", "body-2")


async def test_replay_waits_for_an_original_whose_replica_died(ctx, ctx2, pool, gateway):
    await seed(pool, {"W1": (1, 0)}, [("A", "W1", 10, 0)])
    rid = json.loads((await reservations.create(ctx, {"A": 1}, CUSTOMER, "r", "h")).body)["reservation_id"]
    gateway.crash_after_charge = True
    with pytest.raises(SimulatedCrash):
        await checkout.checkout(ctx, {"reservation_id": rid}, "k", "h")
    gateway.crash_after_charge = False

    # The client retries on the other replica: the key is IN_PROGRESS, so it waits...
    retry = asyncio.create_task(checkout.checkout(ctx2, {"reservation_id": rid}, "k", "h"))
    await asyncio.sleep(0.2)
    assert not retry.done()
    # ...until r2's resumer finishes the saga once r1's lease has expired.
    await asyncio.sleep(0.5)
    await checkout.resume_due(ctx2)
    resp = await asyncio.wait_for(retry, 5)
    assert resp.status_code == 201
    assert await scalar(pool, "SELECT count(*) FROM orders") == 1
    await assert_conservation(pool)


# ------------------------------------------------------------------ HTTP contract

@pytest.fixture
def client(ctx):
    transport = httpx.ASGITransport(app=create_app(ctx))
    return httpx.AsyncClient(transport=transport, base_url="http://test")


async def test_http_requires_an_idempotency_key(client, pool):
    r = await client.post("/reservations", json={"lines": [{"sku": "A", "qty": 1}]})
    assert r.status_code == 400


async def test_http_replay_is_byte_identical_and_reuse_is_422(client, pool):
    await seed(pool, {"W1": (1, 0)}, [("A", "W1", 10, 0)])
    body = {"lines": [{"sku": "A", "qty": 2}], "customer": CUSTOMER}
    a = await client.post("/reservations", json=body, headers={"Idempotency-Key": "k1"})
    b = await client.post("/reservations", json=body, headers={"Idempotency-Key": "k1"})
    assert a.status_code == b.status_code == 201 and a.content == b.content

    c = await client.post("/checkout", json={"reservation_id": a.json()["reservation_id"]},
                          headers={"Idempotency-Key": "c1"})
    d = await client.post("/checkout", json={"reservation_id": a.json()["reservation_id"]},
                          headers={"Idempotency-Key": "c1"})
    assert c.status_code == d.status_code == 201 and c.content == d.content

    reused = await client.post("/reservations", json={"lines": [{"sku": "A", "qty": 1}]},
                               headers={"Idempotency-Key": "k1"})
    assert reused.status_code == 422

    explain = (await client.get(f"/orders/{c.json()['order_id']}/allocation/explain")).json()
    assert explain["plan"]["nodes"][0]["node_id"] == "W1"
    assert explain["replay_matches_recorded_plan"] is True


def test_request_hash_ignores_key_order():
    assert idempotency.request_hash({"a": 1, "b": 2}) == idempotency.request_hash({"b": 2, "a": 1})
