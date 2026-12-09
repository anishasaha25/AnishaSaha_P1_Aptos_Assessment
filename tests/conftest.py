"""Shared fixtures. Tests run against a real Postgres (TEST_DATABASE_URL).

The payment provider is the harness's own Ledger class, called in-process
through FakeGateway, so tests can script declines/timeouts/late charges and
simulate a replica dying at an exact point.
"""
from __future__ import annotations

import asyncio
import os
import sys
from pathlib import Path

import psycopg
import pytest
import pytest_asyncio

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "harness" / "mock_payment"))

from ledger import Ledger  # noqa: E402

from app import db  # noqa: E402
from app.config import Settings  # noqa: E402
from app.context import Ctx  # noqa: E402
from app.payments import Outcome, PaymentUnavailable  # noqa: E402

TEST_DB_URL = os.environ.get("TEST_DATABASE_URL",
                             "postgresql://inventory:inventory@localhost:55432/inventory_test")
CUSTOMER = {"x_km": 0.0, "y_km": 0.0}
TABLES = "order_events, shipments, orders, reservation_lines, reservations, idempotency_keys, stock, skus, nodes"


class SimulatedCrash(BaseException):
    """Stands in for kill -9: unwinds out of everything, no except-clause catches it."""


class FakeGateway:
    def __init__(self, ledger: Ledger, timeout_s: float = 0.2):
        self.ledger = ledger
        self.timeout_s = timeout_s
        self.crash_after_charge = False   # provider charges, then "our replica dies"
        self.unavailable = False          # cancel_or_get cannot reach the provider
        self._background: set[asyncio.Task] = set()

    async def charge(self, key: str, amount_minor: int) -> Outcome:
        # The provider keeps working after our client times out (that is what
        # makes a late charge possible), so shield the provider-side task.
        task = asyncio.create_task(self.ledger.charge(key, amount_minor))
        self._background.add(task)
        task.add_done_callback(self._background.discard)
        try:
            code, body = await asyncio.wait_for(asyncio.shield(task), self.timeout_s)
        except asyncio.TimeoutError:
            return Outcome.UNKNOWN
        if self.crash_after_charge:
            raise SimulatedCrash("replica died after the provider charged the card")
        if code == 200 and body["status"] == "CHARGED":
            return Outcome.CHARGED
        if code == 402:
            return Outcome.DECLINED
        return Outcome.UNKNOWN

    async def cancel_or_get(self, key: str) -> Outcome:
        if self.unavailable:
            raise PaymentUnavailable("provider unreachable")
        _, body = await self.ledger.cancel_or_get(key)
        return Outcome(body["status"])

    async def aclose(self) -> None:
        for t in list(self._background):
            t.cancel()


@pytest.fixture(scope="session", autouse=True)
def _database():
    admin = TEST_DB_URL.rsplit("/", 1)[0] + "/postgres"
    name = TEST_DB_URL.rsplit("/", 1)[1]
    with psycopg.connect(admin, autocommit=True) as conn:
        if conn.execute("SELECT 1 FROM pg_database WHERE datname = %s", (name,)).fetchone() is None:
            conn.execute(f'CREATE DATABASE "{name}"')
    with psycopg.connect(TEST_DB_URL, autocommit=True) as conn:
        conn.execute(db.SCHEMA_SQL)


@pytest_asyncio.fixture
async def pool():
    p = await db.open_pool(TEST_DB_URL, 20)
    async with p.connection() as conn:
        await conn.execute(f"TRUNCATE {TABLES}")
    yield p
    await p.close()


@pytest_asyncio.fixture
async def pool2():
    """A second connection pool: the second replica."""
    p = await db.open_pool(TEST_DB_URL, 20)
    yield p
    await p.close()


@pytest.fixture
def ledger():
    # Default: every charge succeeds. Tests script other outcomes explicitly.
    return Ledger(decline_rate=0.0, timeout_rate=0.0, timeout_delay_s=0.4, slow_delay_s=0.1)


@pytest_asyncio.fixture
async def gateway(ledger):
    g = FakeGateway(ledger)
    yield g
    await g.aclose()


def settings(replica: str = "r1", **overrides) -> Settings:
    values = dict(database_url=TEST_DB_URL, replica_id=replica, reservation_ttl_s=300.0,
                  lease_s=0.5, payment_timeout_s=0.2, reconcile_backoff_s=0.0,
                  reconcile_backoff_max_s=0.0, idempotency_wait_s=10.0, run_workers=False,
                  sweep_interval_s=0.1, resume_interval_s=0.1)
    values.update(overrides)
    return Settings(**values)


@pytest.fixture
def make_ctx(pool, pool2, gateway):
    def _make(replica: str = "r1", second_pool: bool = False, **overrides) -> Ctx:
        return Ctx(settings(replica, **overrides), pool2 if second_pool else pool, gateway)
    return _make


@pytest.fixture
def ctx(make_ctx) -> Ctx:
    return make_ctx("r1")


@pytest.fixture
def ctx2(make_ctx) -> Ctx:
    return make_ctx("r2", second_pool=True)


async def seed(pool, nodes: dict[str, tuple[float, float]], stock: list[tuple[str, str, int, int]],
               price: int = 1000) -> None:
    """nodes: {id: (x_km, y_km)}; stock: [(sku, node, initial, safety)]."""
    async with pool.connection() as conn:
        async with conn.transaction():
            for nid, (x, y) in nodes.items():
                kind = "WAREHOUSE" if nid.startswith("W") else "STORE"
                await conn.execute("INSERT INTO nodes VALUES (%s, %s, %s, %s)", (nid, kind, x, y))
            for sku in sorted({s for s, *_ in stock}):
                await conn.execute("INSERT INTO skus VALUES (%s, %s)", (sku, price))
            for sku, node, initial, safety in stock:
                await conn.execute(
                    "INSERT INTO stock (sku, node_id, initial, available, reserved, sold, safety_stock) "
                    "VALUES (%s, %s, %s, %s, 0, 0, %s)", (sku, node, initial, initial, safety))


async def stock_row(pool, sku: str, node: str) -> tuple[int, int, int]:
    """(available, reserved, sold)"""
    async with pool.connection() as conn:
        cur = await conn.execute("SELECT available, reserved, sold FROM stock WHERE sku = %s AND node_id = %s",
                                 (sku, node))
        r = await cur.fetchone()
    return r["available"], r["reserved"], r["sold"]


async def scalar(pool, sql: str, *params):
    async with pool.connection() as conn:
        cur = await conn.execute(sql, params)
        row = await cur.fetchone()
    return None if row is None else next(iter(row.values()))


async def assert_conservation(pool) -> None:
    async with pool.connection() as conn:
        cur = await conn.execute(
            "SELECT sku, node_id FROM stock WHERE available + reserved + sold <> initial "
            "OR reserved + sold > GREATEST(initial - safety_stock, 0) OR available < 0")
        bad = await cur.fetchall()
        cur = await conn.execute(
            """SELECT s.sku, s.node_id FROM stock s
               LEFT JOIN (SELECT rl.sku, rl.node_id, SUM(rl.qty) q FROM reservation_lines rl
                          JOIN reservations r ON r.id = rl.reservation_id
                          WHERE r.status IN ('ACTIVE', 'CHECKING_OUT') GROUP BY 1, 2) h
                 ON h.sku = s.sku AND h.node_id = s.node_id
               LEFT JOIN (SELECT sku, node_id, SUM(qty) q FROM shipments GROUP BY 1, 2) sh
                 ON sh.sku = s.sku AND sh.node_id = s.node_id
               WHERE s.reserved <> COALESCE(h.q, 0) OR s.sold <> COALESCE(sh.q, 0)""")
        bad += await cur.fetchall()
    assert not bad, f"stock invariant broken for {bad}"
