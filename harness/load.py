"""Flash-sale load through the load balancer.

Two modes:

  --mode checkouts  (default; the brief's Definition of Done)
      Exactly --shoppers (5,000) concurrent POST /checkout calls, one per
      shopper, each a 1-3 line cart over the 50 SKUs (popularity is skewed so a
      few SKUs are hot). Interleaved with them, --abandoned (500) extra shoppers
      only POST /reservations and walk away, so the same run also proves that
      holds expire on their own.

  --mode mixed
      Each shopper picks a realistic flow: reserve then checkout by
      reservation_id (70%), reserve and abandon (10%), inline checkout (20%).

Like a real client, every shopper retries on transport errors / 5xx / "key in
progress" with the SAME Idempotency-Key, so a replica killed mid-request is safe.
Every final response is recorded to out/load_<run>.jsonl for replay.py.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import random
import time
from collections import Counter
from concurrent.futures import ProcessPoolExecutor

import httpx

from common import API_URL, OUT, percentile

RETRYABLE_STATUS = {500, 502, 503, 504}
CONNECTIONS_PER_CLIENT = 100
SKUS = [f"SKU-{i:03d}" for i in range(1, 51)]
WEIGHTS = [1 / (rank ** 0.8) for rank in range(1, 51)]   # a few hot SKUs, a long tail


async def send(client: httpx.AsyncClient, method: str, path: str, key: str, body: dict | None,
               log: list, latencies: dict) -> httpx.Response | None:
    started = time.perf_counter()
    for attempt in range(15):
        try:
            r = await client.request(method, path, json=body, headers={"Idempotency-Key": key})
        except httpx.TransportError:
            r = None
        in_progress = r is not None and r.status_code == 409 and r.json().get("error") == "IDEMPOTENCY_KEY_IN_PROGRESS"
        if r is None or r.status_code in RETRYABLE_STATUS or in_progress:
            await asyncio.sleep(min(0.2 * 2 ** attempt, 3.0) * random.uniform(0.5, 1.0))
            continue
        latencies.setdefault(path.split("/")[1], []).append((time.perf_counter() - started) * 1000)
        log.append({"method": method, "path": path, "key": key, "body": body,
                    "status": r.status_code, "response": r.text, "attempts": attempt + 1})
        return r
    log.append({"method": method, "path": path, "key": key, "body": body, "status": None,
                "response": None, "attempts": 15})
    return None


async def shopper(i: int, flow: str, run: str, rng: random.Random, client: httpx.AsyncClient,
                  sem: asyncio.Semaphore, log: list, latencies: dict, outcome: Counter) -> None:
    lines = [{"sku": s, "qty": rng.randint(1, 2)}
             for s in sorted(set(rng.choices(SKUS, WEIGHTS, k=rng.randint(1, 3))))]
    customer = {"x_km": round(rng.uniform(0, 100), 2), "y_km": round(rng.uniform(0, 100), 2)}
    cart = {"lines": lines, "customer": customer}
    async with sem:
        if flow == "inline":
            r = await send(client, "POST", "/checkout", f"{run}-c-{i}", cart, log, latencies)
            outcome[f"checkout (inline cart)      -> {_label(r)}"] += 1
            return
        r = await send(client, "POST", "/reservations", f"{run}-r-{i}", cart, log, latencies)
        if flow == "abandon":
            outcome[f"reserve then abandon        -> {_label(r)}"] += 1
            return
        if r is None or r.status_code != 201:
            outcome[f"reserve (no checkout)       -> {_label(r)}"] += 1
            return
        c = await send(client, "POST", "/checkout", f"{run}-c-{i}",
                       {"reservation_id": r.json()["reservation_id"]}, log, latencies)
        outcome[f"checkout (by reservation)   -> {_label(c)}"] += 1


def _label(r: httpx.Response | None) -> str:
    if r is None:
        return "gave up"
    try:
        body = r.json()
    except ValueError:
        return str(r.status_code)
    return f"{r.status_code} {body.get('status') or body.get('error') or ''}".strip()


def plan_flows(mode: str, shoppers: int, abandoned: int, seed: int) -> list[tuple[int, str]]:
    """(shopper id, flow) for every shopper, in a deterministic interleaved order."""
    rng = random.Random(seed)
    if mode == "checkouts":
        flows = [(i, "inline") for i in range(shoppers)] + \
                [(shoppers + j, "abandon") for j in range(abandoned)]
        rng.shuffle(flows)
        return flows
    return [(i, rng.choices(["two_step", "abandon", "inline"], [70, 10, 20])[0]) for i in range(shoppers)]


async def run_slice(run: str, seed: int, flows: list[tuple[int, str]], concurrency: int):
    """One worker process: its share of shoppers on its own event loop."""
    log: list = []
    latencies: dict[str, list[float]] = {}
    outcome: Counter = Counter()
    sem = asyncio.Semaphore(concurrency)
    # httpx's pool does work proportional to its open connections on every
    # request, so one client with thousands of connections pins the CPU. Many
    # small clients (<= 100 connections each) keep the generator out of the way.
    n_clients = max(1, -(-min(concurrency, len(flows)) // CONNECTIONS_PER_CLIENT))
    limits = httpx.Limits(max_connections=CONNECTIONS_PER_CLIENT, max_keepalive_connections=CONNECTIONS_PER_CLIENT)
    clients = [httpx.AsyncClient(base_url=API_URL, timeout=120, limits=limits) for _ in range(n_clients)]
    try:
        await asyncio.gather(*(
            shopper(i, flow, run, random.Random(seed * 1_000_003 + i), clients[n % n_clients], sem, log,
                    latencies, outcome)
            for n, (i, flow) in enumerate(flows)))
    finally:
        await asyncio.gather(*(c.aclose() for c in clients))
    return log, latencies, outcome


def _slice(run: str, seed: int, flows: list[tuple[int, str]], concurrency: int):
    return asyncio.run(run_slice(run, seed, flows, concurrency))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["checkouts", "mixed"], default="checkouts")
    ap.add_argument("--shoppers", type=int, default=5000,
                    help="checkouts mode: exactly this many POST /checkout calls")
    ap.add_argument("--abandoned", type=int, default=500,
                    help="checkouts mode: extra carts that reserve and walk away (tests expiry)")
    ap.add_argument("--concurrency", type=int, default=0,
                    help="requests in flight across all processes (0 = everyone at once)")
    ap.add_argument("--procs", type=int, default=4, help="load-generator processes (one Python process saturates)")
    ap.add_argument("--run", default=time.strftime("run%H%M%S"))
    ap.add_argument("--seed", type=int, default=1)
    args = ap.parse_args()

    flows = plan_flows(args.mode, args.shoppers, args.abandoned if args.mode == "checkouts" else 0, args.seed)
    concurrency = args.concurrency or len(flows)

    log: list = []
    latencies: dict[str, list[float]] = {}
    outcome: Counter = Counter()
    started = time.perf_counter()
    with ProcessPoolExecutor(args.procs) as pool:
        futures = [pool.submit(_slice, args.run, args.seed, flows[p::args.procs],
                               max(1, concurrency // args.procs)) for p in range(args.procs)]
        for f in futures:
            part_log, part_lat, part_outcome = f.result()
            log += part_log
            outcome += part_outcome
            for ep, vals in part_lat.items():
                latencies.setdefault(ep, []).extend(vals)
    elapsed = time.perf_counter() - started

    OUT.mkdir(parents=True, exist_ok=True)
    path = OUT / f"load_{args.run}.jsonl"
    with path.open("w") as f:
        for rec in log:
            f.write(json.dumps(rec) + "\n")
    (OUT / "last_load_run.txt").write_text(path.name)

    checkouts = len({r["key"] for r in log if r["path"] == "/checkout"})
    reservations = len({r["key"] for r in log if r["path"] == "/reservations"})
    print(f"load ({args.mode} mode): {len(flows)} shoppers, {concurrency} in flight over {args.procs} processes, "
          f"{elapsed:.1f}s, {len(log) / elapsed:.0f} requests/s")
    print(f"  POST /checkout calls: {checkouts}   POST /reservations calls: {reservations}")
    for k, v in sorted(outcome.items()):
        print(f"  {k:<58} {v:>6}")
    for ep, vals in sorted(latencies.items()):
        print(f"  latency /{ep:<12} p50 {percentile(vals, 50):7.1f} ms   p95 {percentile(vals, 95):7.1f} ms   "
              f"p99 {percentile(vals, 99):7.1f} ms")
    retried = sum(1 for r in log if r["attempts"] > 1)
    gave_up = sum(1 for r in log if r["status"] is None)
    print(f"  requests retried with the same key: {retried}; gave up: {gave_up}")
    print(f"  responses saved to {path}")


if __name__ == "__main__":
    main()
