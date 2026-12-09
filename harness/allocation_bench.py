"""Split-shipment benchmark: the app's allocator vs the naive greedy baseline.

The allocation set:
  * 2,000 random flash-sale carts (2-4 SKUs) against the full 205-node network
  * 300 adversarial carts built like the brief's example: near nodes each hold
    part of the cart, one farther node holds all of it
Every cart is evaluated against the same full inventory (no depletion), so the
comparison isolates allocation quality.

Greedy and the brute-force oracle are implemented here, independently of the
app, so the app is not grading itself.
"""
from __future__ import annotations

import argparse
import math
import random
import sys
import time
from itertools import combinations

from app.allocation import solve
from common import flash_sale_network, percentile


def greedy(demand, offers, dist):
    """Nearest node per line (split nearest-first if no node has the full quantity)."""
    left_at = {n: dict(o) for n, o in offers.items()}
    used = set()
    for sku, qty in demand.items():
        nodes = sorted((n for n in offers if left_at[n].get(sku, 0) > 0), key=lambda n: (dist[n], n))
        whole = next((n for n in nodes if left_at[n][sku] >= qty), None)
        for n in ([whole] if whole else nodes):
            take = min(qty, left_at[n][sku])
            left_at[n][sku] -= take
            qty -= take
            used.add(n)
            if not qty:
                break
        if qty:
            return None
    return len(used), sum(dist[n] for n in used)


def oracle(demand, offers, dist, max_k=3):
    """Exhaustive search over node subsets up to size max_k."""
    nodes = [n for n in offers if any(offers[n].get(s, 0) for s in demand)]
    for k in range(1, max_k + 1):
        best = None
        for combo in combinations(nodes, k):
            if all(sum(offers[n].get(s, 0) for n in combo) >= q for s, q in demand.items()):
                d = sum(dist[n] for n in combo)
                best = d if best is None or d < best else best
        if best is not None:
            return k, best
    return None


def flash_carts(n, seed):
    nodes, _, stock = flash_sale_network()
    offers: dict[str, dict[str, int]] = {}
    for sku, node, initial, safety in stock:
        if initial - safety > 0:
            offers.setdefault(node, {})[sku] = initial - safety
    skus = sorted({s for s, *_ in stock})
    rng = random.Random(seed)
    for _ in range(n):
        cx, cy = rng.uniform(0, 100), rng.uniform(0, 100)
        dist = {nid: round(math.hypot(x - cx, y - cy) * 1000) for nid, (_, x, y) in nodes.items()}
        demand = {s: rng.randint(1, 2) for s in rng.sample(skus, rng.randint(2, 4))}
        yield demand, offers, dist


def adversarial_carts(n, seed):
    rng = random.Random(seed)
    for _ in range(n):
        skus = [f"X{i}" for i in range(rng.randint(3, 5))]
        demand = {s: 1 for s in skus}
        offers, dist = {}, {}
        for i, s in enumerate(skus):                       # near stores, each with one or two SKUs
            node = f"S{i}"
            offers[node] = {s: 3, **({skus[(i + 1) % len(skus)]: 3} if rng.random() < 0.5 else {})}
            dist[node] = rng.randint(2, 15) * 1000
        offers["FAR"] = {s: 3 for s in skus}               # one farther warehouse with everything
        dist["FAR"] = rng.randint(30, 80) * 1000
        yield demand, offers, dist


def run(name, carts, check_oracle):
    rows = []
    for demand, offers, dist in carts:
        g = greedy(demand, offers, dist)
        if g is None:
            continue
        t = time.perf_counter()
        plan = solve(demand, offers, dist)
        ms = (time.perf_counter() - t) * 1000
        rows.append((g, (plan.shipment_count, plan.total_distance_m), ms, plan.stats.optimal,
                     (demand, offers, dist)))
    n = len(rows)
    g_split = sum(1 for g, *_ in rows if g[0] > 1) / n
    o_split = sum(1 for _, o, *_ in rows if o[0] > 1) / n
    times = [r[2] for r in rows]
    agree = checked = 0
    for g, o, _, _, inst in rows[:check_oracle]:
        best = oracle(*inst)
        if best is not None:
            checked += 1
            agree += best == o
    print(f"\n{name}: {n} carts")
    print(f"  {'':24}{'greedy (nearest/line)':>24}{'this engine':>16}")
    print(f"  {'split-shipment rate':24}{100 * g_split:>23.1f}%{100 * o_split:>15.1f}%")
    print(f"  {'avg shipments/order':24}{sum(g[0] for g, *_ in rows) / n:>24.2f}"
          f"{sum(o[0] for _, o, *_ in rows) / n:>16.2f}")
    print(f"  {'avg total km/order':24}{sum(g[1] for g, *_ in rows) / n / 1000:>24.1f}"
          f"{sum(o[1] for _, o, *_ in rows) / n / 1000:>16.1f}")
    print(f"  solve time ms: p50 {percentile(times, 50):.2f}  p95 {percentile(times, 95):.2f}  "
          f"p99 {percentile(times, 99):.2f}  max {max(times):.2f}; "
          f"hit search budget: {sum(1 for r in rows if not r[3])}")
    print(f"  brute-force oracle agrees on {agree}/{checked} sampled carts (shipments and km)")
    return g_split, o_split, agree == checked


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--carts", type=int, default=2000)
    ap.add_argument("--oracle-sample", type=int, default=150)
    args = ap.parse_args()
    g1, o1, ok1 = run("flash-sale carts", flash_carts(args.carts, 11), args.oracle_sample)
    g2, o2, ok2 = run("adversarial carts", adversarial_carts(300, 12), args.oracle_sample)
    ok = o1 < g1 and o2 < g2 and ok1 and ok2
    print("\n  RESULT:", "PASS (split rate strictly below greedy, matches oracle)" if ok else "FAIL")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
