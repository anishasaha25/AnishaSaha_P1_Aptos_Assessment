"""Last-unit race, straight at both replicas (bypassing the load balancer).

Each round creates a fresh SKU with exactly 1 unit, then two shoppers check out
in the same instant: one on app1, one on app2. Exactly one must get 201 and the
other 409 OUT_OF_STOCK; sold must be 1, never 2.
Payments are forced to succeed for this test so the only variable is the race.
"""
from __future__ import annotations

import argparse
import asyncio
import sys
import time
from collections import Counter

import httpx

from common import APP1_URL, APP2_URL, add_stock, db, payment_config, payment_post


async def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rounds", type=int, default=50)
    args = ap.parse_args()

    tag = time.strftime("%H%M%S")
    skus = [f"RACE-{tag}-{i:03d}" for i in range(args.rounds)]
    with db() as conn:
        add_stock(conn, {}, {s: 1999 for s in skus}, [(s, "W3", 1, 0) for s in skus])

    previous = payment_config()
    payment_post("/admin/config", {"decline_rate": 0, "timeout_rate": 0})
    results: Counter = Counter()
    bad_rounds = []
    try:
        async with httpx.AsyncClient(timeout=30) as client:
            for i, sku in enumerate(skus):
                body = {"lines": [{"sku": sku, "qty": 1}], "customer": {"x_km": 50, "y_km": 50}}
                go = asyncio.Event()

                async def shopper(url: str, n: int):
                    await go.wait()
                    return await client.post(f"{url}/checkout", json=body,
                                             headers={"Idempotency-Key": f"race-{tag}-{i}-{n}"})
                tasks = [asyncio.create_task(shopper(APP1_URL, 1)), asyncio.create_task(shopper(APP2_URL, 2))]
                await asyncio.sleep(0)
                go.set()
                a, b = await asyncio.gather(*tasks)
                codes = sorted([a.status_code, b.status_code])
                results[tuple(codes)] += 1
                if codes != [201, 409]:
                    bad_rounds.append((sku, codes))
    finally:
        payment_post("/admin/config", {"decline_rate": previous["decline_rate"],
                                       "timeout_rate": previous["timeout_rate"]})

    with db() as conn:
        oversold = conn.execute(
            "SELECT sku, sold FROM stock WHERE sku = ANY(%s) AND sold + reserved > 1", (skus,)).fetchall()
        sold = conn.execute("SELECT COALESCE(SUM(sold),0) AS n FROM stock WHERE sku = ANY(%s)", (skus,)).fetchone()["n"]

    print(f"race: {args.rounds} rounds, one shopper on each replica per round")
    for codes, n in sorted(results.items()):
        print(f"  responses {list(codes)}: {n} rounds")
    print(f"  units sold: {sold} of {args.rounds} (one per round); oversold SKUs: {len(oversold)}")
    ok = not bad_rounds and not oversold and sold == args.rounds
    print("  RESULT:", "PASS" if ok else f"FAIL {bad_rounds[:5]} {oversold[:5]}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
