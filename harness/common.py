"""Shared harness helpers: endpoints, DB access, the flash-sale dataset, snapshots."""
from __future__ import annotations

import json
import os
import random
from pathlib import Path

import httpx
import psycopg
from psycopg.rows import dict_row

DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://inventory:inventory@localhost:55432/inventory")
API_URL = os.environ.get("API_URL", "http://localhost:8080")
APP1_URL = os.environ.get("APP1_URL", "http://localhost:8081")
APP2_URL = os.environ.get("APP2_URL", "http://localhost:8082")
PAYMENT_URL = os.environ.get("PAYMENT_URL", "http://localhost:9000")
OUT = Path(os.environ.get("HARNESS_OUT", Path(__file__).parent / "out"))
SNAPSHOT = OUT / "seed_snapshot.json"

WAREHOUSES = {"W1": (15.0, 15.0), "W2": (85.0, 15.0), "W3": (50.0, 50.0), "W4": (15.0, 85.0), "W5": (85.0, 85.0)}
APP_TABLES = "order_events, shipments, orders, reservation_lines, reservations, idempotency_keys, stock, skus, nodes"


def db() -> psycopg.Connection:
    return psycopg.connect(DATABASE_URL, autocommit=True, row_factory=dict_row)


def flash_sale_network(seed: int = 2026, n_skus: int = 50, n_stores: int = 200):
    """5 warehouses + 200 stores on a 100x100 km grid, 50 scarce SKUs (~1,200 sellable units).

    Each SKU sits in 2 random warehouses (4-8 units, no safety stock) and 8 random
    stores (1-3 units, safety stock 0-1). Returns (nodes, prices, stock) where
    stock rows are (sku, node, initial, safety).
    """
    rng = random.Random(seed)
    nodes = {n: ("WAREHOUSE", x, y) for n, (x, y) in WAREHOUSES.items()}
    for i in range(1, n_stores + 1):
        nodes[f"S{i:03d}"] = ("STORE", round(rng.uniform(0, 100), 2), round(rng.uniform(0, 100), 2))
    stores = [n for n in nodes if n.startswith("S")]
    prices = {f"SKU-{i:03d}": rng.randrange(999, 9999) for i in range(1, n_skus + 1)}
    stock = []
    for sku in prices:
        for w in rng.sample(sorted(WAREHOUSES), 2):
            stock.append((sku, w, rng.randint(4, 8), 0))
        for s in rng.sample(stores, 8):
            stock.append((sku, s, rng.randint(1, 3), rng.randint(0, 1)))
    return nodes, prices, stock


def sellable(stock) -> int:
    return sum(max(initial - safety, 0) for _, _, initial, safety in stock)


def load_snapshot() -> dict:
    return json.loads(SNAPSHOT.read_text())


def save_snapshot(snapshot: dict) -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    SNAPSHOT.write_text(json.dumps(snapshot, indent=1))


def add_stock(conn, nodes: dict, prices: dict, stock: list) -> None:
    with conn.transaction():
        for nid, (kind, x, y) in nodes.items():
            conn.execute("INSERT INTO nodes VALUES (%s, %s, %s, %s) ON CONFLICT DO NOTHING", (nid, kind, x, y))
        for sku, price in prices.items():
            conn.execute("INSERT INTO skus VALUES (%s, %s) ON CONFLICT DO NOTHING", (sku, price))
        with conn.cursor() as cur:
            cur.executemany(
                "INSERT INTO stock (sku, node_id, initial, available, reserved, sold, safety_stock) "
                "VALUES (%s, %s, %s, %s, 0, 0, %s)",
                [(sku, node, initial, initial, safety) for sku, node, initial, safety in stock])
    snap = load_snapshot() if SNAPSHOT.exists() else {"stock": []}
    snap["stock"] += [list(r) for r in stock]
    save_snapshot(snap)


def payment_post(path: str, body: dict | None = None) -> dict:
    r = httpx.post(PAYMENT_URL + path, json=body or {}, timeout=10)
    r.raise_for_status()
    return r.json()


def payment_config() -> dict:
    r = httpx.get(PAYMENT_URL + "/admin/config", timeout=10)
    r.raise_for_status()
    return r.json()


def payment_ledger() -> dict[str, dict]:
    r = httpx.get(PAYMENT_URL + "/ledger", timeout=30)
    r.raise_for_status()
    return {rec["key"]: rec for rec in r.json()["records"]}


def percentile(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    return s[min(len(s) - 1, int(round(p / 100 * (len(s) - 1))))]
