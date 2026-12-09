# P1: Omnichannel inventory reservation & allocation engine

**Candidate:** Anisha Saha (23BCE1541) · Aptos Intern Hiring 2027 · Problem 1

**Repository (full commit history):** https://github.com/anishasaha25/AnishaSaha_P1_Aptos_Assessment

A checkout engine for flash sales. It does four things:
- holds a cart's stock for 5 minutes;
- charges through a payment provider that declines or times out;
- ships each order from the fewest warehouses or stores, then the shortest distance;
- never oversells across two replicas, even when one is `kill -9`'d mid-checkout.

| Deliverable | Where |
|---|---|
| Design doc (component diagram, data model, consistency model, failure modes, what was left out) | [docs/DESIGN.md](docs/DESIGN.md) |
| Code | [app/](app/) (about 1,650 lines of Python, including docstrings) |
| Automated tests for the hard core | [tests/](tests/): 38 tests against a real Postgres |
| Harness: data generator, mock payment provider, load script, invariant checker, chaos | [harness/](harness/) |
| Deployment | [docker-compose.yml](docker-compose.yml): `docker compose up` |

## Quick start

Requirements: Docker with Compose v2. Free ports: 8080 (load balancer), 8081/8082 (replicas), 9000 (mock payment provider), 55432 (Postgres).

```bash
docker compose up -d          # postgres, payment-mock, app1, app2, nginx; seeds the dataset on first start
curl localhost:8080/stats     # stock totals, orders and reservations by state
```

`docker compose up` starts the following:

| Service | What it is |
|---|---|
| `postgres` | the single source of truth |
| `payment-mock` | the mock payment provider: 80% charge, 15% decline, 5% timeout |
| `app1`, `app2` | two replicas of the engine |
| `lb` | nginx, round-robin, on :8080 |
| `seed` | a one-shot job that loads the flash-sale dataset: 5 warehouses + 200 stores, 50 SKUs, 1,199 sellable units |

Try it:

```bash
# hold a cart for 5 minutes (the response shows which node(s) will ship it)
curl -s -XPOST localhost:8080/reservations -H 'Idempotency-Key: demo-r1' -H 'content-type: application/json' \
  -d '{"lines":[{"sku":"SKU-001","qty":1},{"sku":"SKU-002","qty":1}],"customer":{"x_km":20,"y_km":30}}'

# check out: 201 CONFIRMED | 402 PAYMENT_DECLINED | 202 PAYMENT_UNKNOWN | 409
curl -s -XPOST localhost:8080/checkout -H 'Idempotency-Key: demo-c1' -H 'content-type: application/json' \
  -d '{"reservation_id":"<id from above>"}'

# why were these nodes chosen?
curl -s localhost:8080/orders/<order_id>/allocation/explain
```

## Run the tests

```bash
docker compose run --rm tests        # 38 tests, ~20 s, against a real Postgres (database inventory_test)
```

The tests target the risky parts, not the happy path:
- **[test_reservations.py](tests/test_reservations.py):**
  - last-unit race across two replicas (60 concurrent requests for 1 unit → exactly one 201);
  - a 150-cart flash sale with no oversell and no deadlock;
  - expiry racing checkout, where exactly one wins;
  - safety stock is never sold online;
  - the database itself rejects an oversell.
- **[test_checkout.py](tests/test_checkout.py):**
  - a decline undoes exactly what was done;
  - an unknown payment that turns out charged continues to allocation;
  - an unknown payment that was never charged is released;
  - a late charge after reconcile is fenced off;
  - an unknown hold outlives the cart's expiry until resolved;
  - a crash after the charge, and a crash after PAID, are both finished by the other replica;
  - a stale runner cannot apply twice;
  - two resumers never drive the same order.
- **[test_idempotency.py](tests/test_idempotency.py):**
  - 20 concurrent duplicate checkouts across replicas create 1 order and 1 charge;
  - a replay waits for an original whose replica died;
  - failed requests are replayed too;
  - replays are byte-identical, and a reused key with a different body gets 422.
- **[test_allocation.py](tests/test_allocation.py):**
  - property tests (Hypothesis, 400 cases each): the result equals a brute-force optimum and is never worse than greedy;
  - the brief's W1/S7/W2 example;
  - ties are deterministic over 1,000 runs;
  - a valid plan comes back when the search budget runs out.

## Run the harness

The stack must be up (`docker compose up -d`). The harness tools run in their own container.

```bash
harness/run_all.sh                       # seed → race → 5,000 concurrent checkouts → replay 500 keys → allocation benchmark → invariants
harness/chaos.sh kill-during-load        # same load, kill -9 app1 once 100 orders exist, restart it, replay, wait ≤ 7 min, check invariants
harness/chaos.sh kill-payment-provider   # kill -9 the payment provider mid-sale, restart it 10 s later; money must still add up
harness/chaos.sh crash-mid-saga          # the brief's example: app1 dies after the charge, before allocation; app2 finishes it
```

Abandoned carts take the full 5-minute TTL to expire, so the final drain check waits up to about 6 minutes. For a quick run:
```bash
RESERVATION_TTL_S=30 docker compose up -d && DRAIN_WAIT=120 harness/run_all.sh
```

| Script | What it does |
|---|---|
| `seed.py` | wipes app tables and the payment ledger, loads the flash-sale dataset, writes `out/seed_snapshot.json` |
| `load.py` | Default `--mode checkouts` (the brief's Definition of Done): exactly **5,000 `POST /checkout` calls, all in flight at once**, plus 500 extra carts that reserve and walk away, so expiry is tested in the same run. Carts are 1–3 lines with skewed SKU popularity (a few hot SKUs). `--mode mixed` simulates realistic flows instead: 70% reserve then checkout by `reservation_id`, 10% abandon, 20% inline checkout. Either way it retries with the **same key** on 5xx or transport errors and records every answer. |
| `replay.py` | re-sends 500 random recorded requests; requires byte-identical answers and no new orders or reservations |
| `race.py` | 50 rounds: one unit, one shopper on each replica at the same instant → expects exactly `[201, 409]` |
| `check_invariants.py` | conservation per SKU/node against the seed snapshot; safety stock; reserved = open holds; sold = shipped; one order per reservation; **money against the provider's ledger**; `--wait-drain` adds "reserved = 0, no open sagas" |
| `allocation_bench.py` | split-shipment rate of the engine vs nearest-node greedy on 2,000 flash-sale + 300 adversarial carts, checked against a brute-force oracle |
| `mock_payment/` | The payment provider. It is idempotent per key, has 3 kinds of timeout (charged but reply lost / never processed / charges late), and offers an atomic cancel-or-get. Like a real provider it never forgets a decision: every change goes to a journal on a Docker volume before it replies, and the journal is replayed on restart, so even a `kill -9` of the provider loses no charge. |

### Results from my runs (MacBook, Docker Desktop, 10 vCPU)

| Check | Result |
|---|---|
| Last-unit race, 50 rounds | 50 × `[201, 409]`; sold 50, never 2 per unit |
| 5,000 concurrent checkouts (+500 abandoned carts), all in flight at once | Exactly 5,000 `POST /checkout` calls, finished in about 5 s at about 1,100 req/s. Latency p50 ≈ 2.1 s and p99 ≈ 3.1 s; this is mostly queueing, since all 5,500 requests arrive together. About 1,200 sellable units, so about 530 orders confirm and the rest get 409 OUT_OF_STOCK. No retries needed, no 5xx. |
| Replay 500 keys | 500/500 identical; orders and reservations unchanged |
| Invariants after drain | all PASS: stock conserved for all 550 SKU/node rows, money matches the provider, reserved = 0 |
| Allocation, 2,000 flash-sale carts | split-shipment rate **96.3% → 59.8%** (greedy → engine); shipments/order 2.76 → 1.60; km/order 59.1 → 57.0; solve p99 0.16 ms |
| Allocation, 300 adversarial carts | split-shipment rate **100% → 0%**; matches the brute-force oracle 150/150 |
| `kill -9` app1 mid-run (after 167 orders), default 5-minute TTL, then restart | 93 checkouts were in flight on app1, at every saga stage. app2 finished all of them after the 10 s lease. 42 were at RESERVATION_CONFIRMED, 37 at PAYMENT_PENDING, 11 at PAID (the brief's "paid, not yet allocated" case) and 3 at ALLOCATED. Exactly 5,000 checkouts completed; 500/500 replays identical. Reserved stock reached 0 about 5 min 16 s after the kill, inside the 6-minute window, and all 7 invariants PASS. |
| `kill -9` the payment provider mid-sale (after 129 orders), restart 10 s later | Exactly 5,000 checkouts. All 40 charges made before the crash survived it (journal replayed): 37 orders had already confirmed, and 3 were charged as the provider died, with the reply lost; reconcile found them CHARGED and confirmed them. The 474 checkouts made during the outage got 202 PAYMENT_UNKNOWN, were reconciled once the provider was back, and ended PAYMENT_FAILED with no charge and their stock released. 500/500 replays identical; all 7 invariants PASS, including money against the provider. |
| Crash mid-saga demo | the retrying client gets `201 CONFIRMED` after about 10 s (the lease length); the saga log shows app1 → app2 |

## API

Every write needs an `Idempotency-Key` header.

| Endpoint | Result |
|---|---|
| `POST /reservations` `{"lines":[{"sku","qty"}], "customer":{"x_km","y_km"}}` | Plans nodes and holds the stock for `RESERVATION_TTL_S`. Returns **201** (with the plan) or **409 OUT_OF_STOCK**. |
| `POST /checkout` `{"reservation_id"}` or inline `{"lines", "customer"}` | Runs the saga. Returns **201 CONFIRMED** (with shipments), **402 PAYMENT_DECLINED / PAYMENT_FAILED**, **202 PAYMENT_UNKNOWN**, **409** OUT_OF_STOCK / RESERVATION_NOT_ACTIVE, or **404**. |
| `DELETE /reservations/{id}` | Releases a cart early. Returns 200, or 409 if the reservation is no longer active. |
| `GET /orders/{id}` | Current state, shipments, and the saga log (every transition with its replica). |
| `GET /orders/{id}/allocation/explain` (also `/reservations/{id}/…`) | Why each node was chosen or rejected, the greedy plan for comparison, and search stats. |
| `GET /reservations/{id}`, `GET /stock/{sku}`, `GET /stats`, `GET /healthz`, `GET /metrics` | Reads and operations. |

Idempotency errors:
- The same key with a different body returns **422 IDEMPOTENCY_KEY_REUSED**.
- If the original call is still running after 30 s, the response is **409 IDEMPOTENCY_KEY_IN_PROGRESS** with `Retry-After`.

## Configuration (environment)

| Variable | Default | Meaning |
|---|---|---|
| `RESERVATION_TTL_S` | 300 | cart hold time |
| `LEASE_S` | 10 | how long a silent replica keeps its sagas before another takes over |
| `PAYMENT_TIMEOUT_S` | 2 | after this, a charge is UNKNOWN |
| `DB_POOL_MAX` | 40 | connections per replica |
| `ALLOC_TIME_BUDGET_MS` / `ALLOC_MAX_EXPANSIONS` | 50 / 200000 | allocator search bound |
| payment-mock `DECLINE_RATE` / `TIMEOUT_RATE` | 0.15 / 0.05 | failure injection |

## Layout

```
app/
  main.py          HTTP layer only: validation, Idempotency-Key, routing
  reservations.py  plan + hold + expiry
  checkout.py      the saga: steps, compensation, leases, resume_due
  inventory.py     the three stock mutations (hold / release / commit_sold) — the oversell rule lives here
  allocation.py    branch-and-bound allocator, greedy baseline, explanations (pure, no I/O)
  idempotency.py   claim / complete / replay
  payments.py      provider client: charge, cancel_or_get
  workers.py       expiry sweeper + saga resumer loops
  schema.sql       tables + CHECK constraints
tests/             pytest suite (real Postgres, in-process fake provider built on the harness ledger)
harness/           seed, load, replay, race, invariant checker, allocation bench, chaos, mock payment provider
deploy/nginx.conf  load balancer
docs/DESIGN.md     design document
```

## Known limits

- **Single Postgres and single nginx.** Each is a single point of failure. Losing Postgres stops writes but loses nothing, because every step is one transaction.
- **Contention can give a false out-of-stock.** Under extreme contention on one row, a request that loses 5 re-plan races gets 409 even if stock reappears later. It never oversells.
- **Crash recovery takes up to one lease.** Recovery after a crash takes up to `LEASE_S` (10 s) plus about 1 s for the resumer interval. A client retrying meanwhile waits on its key.
- **Unknown payments can hold stock while the provider is down.** If the provider is unreachable, those holds stay held. This is deliberate, but the stock is unavailable until the provider answers.
- **The plan is fixed at reserve time.** Stock freed later (expired carts) isn't used to improve an existing reservation's plan.
- **The search budget can make plans differ.** If the allocator hits its budget (never seen in the harness), the plan is the best found and is flagged `optimal=false`; the explain API's replay may then differ.
- **A payment-provider outage fails the checkouts made during it.** Charges that never reached the provider are cancelled when it comes back, so those orders end as PAYMENT_FAILED and their stock is released. Nobody is charged. Retrying those charges later could charge a customer long after they left.
- **Throughput is bounded by Python, not the database.** During the sale, at most 2 Postgres sessions were ever waiting on a row lock, and about 70 of 80 connections were idle. The limit is request handling in the two single-process replicas. These are laptop numbers.

## What I would do with another week

1. **Hot-SKU sharding (Level 3).** Split a hot `(sku, node)` row into N shard rows. A hold tries a random shard first, then the others, and `available` is the sum over shards. Measure reservations/s for one SKU with 1 vs 8 shards under the same load. The invariant becomes a sum per (sku, node), which the checker already computes.
2. Postgres high availability (a synchronous replica), and running two nginx instances.
3. Push instead of poll: LISTEN/NOTIFY to wake waiting replays and resumers instead of polling every 50–500 ms or 1 s.
4. A provider webhook (`charge.succeeded`) to resolve UNKNOWN faster, keeping cancel-or-get as the backstop.
5. Re-plan open reservations when better stock frees up, before payment only.
6. Observability: Prometheus and Grafana, and alerts on saga age and UNKNOWN count.
7. More throughput per replica: several uvicorn workers per container (the database has headroom), and admission control that answers 503 + Retry-After under overload instead of queueing every request.
