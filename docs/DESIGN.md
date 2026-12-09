# Design: Omnichannel inventory reservation & allocation (P1)

**Candidate:** Anisha Saha (23BCE1541)

## Hard core

1. Zero oversell across two replicas without a global lock.
2. Payment "unknown" (a timeout is neither success nor failure).
3. Allocation is set cover; greedy splits shipments.
4. Saga recovery after `kill -9`.

One rule set covers all four. Each step is one Postgres transaction. Each state change is a conditional update. Time always comes from the database clock (`now()`), never a replica's clock.

**Assumptions**
- Shipments = distinct nodes, and a line may split across nodes.
- Distance = straight-line km from the customer's `(x_km, y_km)`.
- Online orders may use only `initial − safety_stock`, with no restocks during a run.
- Amounts are integer minor units, computed on the server.
- The payment provider is idempotent per key and offers an atomic cancel-or-get (as Stripe and Adyen cancel by reference).
- A replay returns the *original* response; current state comes from `GET /orders/{id}`.

## Components (exactly what `docker compose up` runs)

```
 client / harness ──► nginx :8080 (round robin; fails over on connect errors)
                ┌───────▼───────┐    ┌───────▼───────┐   same image, no leader
                │ app1          │    │ app2          │
                │  HTTP API     │    │  HTTP API     │
                │  expiry sweep │    │  expiry sweep │   every 1 s, SKIP LOCKED
                │  saga resumer │    │  saga resumer │   every 1 s: expired leases, UNKNOWN payments
                └───┬───────┬───┘    └───┬───────┬───┘
            PostgreSQL 16 ◄─┘            └──► payment-mock (harness/): charge, cancel_or_get
```

## Data model

| Table | Key columns |
|---|---|
| `stock (sku, node_id)` | `initial, available, reserved, sold, safety_stock`. **CHECK** `available+reserved+sold = initial`; **CHECK** `reserved+sold ≤ max(initial−safety, 0)` |
| `reservations` / `reservation_lines` | `status` (ACTIVE → CHECKING_OUT → CONSUMED, or RELEASED / EXPIRED), `expires_at`, `alloc_input` (the optimiser's input). Lines are **node-level holds** `(sku, node, qty)` |
| `orders` | saga `state`, `lease_owner`, `lease_until`, `next_attempt_at`, `attempts`; `reservation_id` UNIQUE |
| `shipments`, `order_events` | allocated units; an append-only log of every transition and its replica |
| `idempotency_keys (endpoint, key)` | `request_hash`, IN_PROGRESS or DONE, stored status code and body |

## Consistency model

**Stock.** A hold is one statement per row: `UPDATE stock SET available=available−q, reserved=reserved+q WHERE sku=$1 AND node_id=$2 AND available−safety_stock ≥ q`.
- Under READ COMMITTED, a racing replica waits for the row lock and then re-evaluates the WHERE clause against the committed row. If the first replica took the last unit, the second matches 0 rows and gets 409.
- Only the cart's rows are locked, in `(sku, node)` order, so there are no deadlocks. They are updated last in the transaction, so hot rows stay locked only briefly.
- The plan is made from an unlocked snapshot. If the hold then fails, we roll back and re-plan (up to 5 times).
- The CHECK constraints are a backstop: a bug aborts the transaction instead of overselling.
- Rejected alternatives: Redis counters would create a second source of truth; SERIALIZABLE adds retries without adding safety here.

**Holds are node-level, and the plan is chosen at reserve time.** So after a charge, allocation cannot fail for lack of stock.

**Expiry.** A sweeper on each replica expires overdue `ACTIVE` holds (`SKIP LOCKED`) and returns their units in the same transaction. Checkout's `ACTIVE→CHECKING_OUT` and the sweeper's `ACTIVE→EXPIRED` are both conditional on `ACTIVE`, so exactly one wins. `CHECKING_OUT` holds are never expired.

**Idempotency.**
- For single-transaction writes, the key row is inserted at the start of the transaction and completed at its end. A concurrent duplicate blocks on the primary key, then replays the stored bytes.
- For checkout, the key (IN_PROGRESS), the order row and the reservation confirm commit together. Whoever reaches an answerable state stores the response in that same transaction. That can be the handler or the other replica's resumer.
- A replay arriving mid-flight polls until the response exists. The same key with a different body returns 422.

## Saga and crash recovery

```
RESERVATION_CONFIRMED → PAYMENT_PENDING → PAID → ALLOCATED → CONFIRMED                  201
                             ├─ declined → PAYMENT_DECLINED, release holds              402
                             └─ timeout/5xx → PAYMENT_UNKNOWN (202) ─cancel_or_get─┬→ PAID → …
                                                                                    └→ PAYMENT_FAILED, release holds
```

- **Saga shape.** The steps before payment are compensatable: releasing the holds undoes them exactly. Payment is the **pivot**. The steps after it are retriable and cannot fail for business reasons, so after a charge we only retry forwards and never refund.
- **What is persisted.** `orders.state` is written *before* every external call (`PAYMENT_PENDING` = "a charge may exist"). Also persisted: the lease, the backoff time, the holds and the idempotency record.
- **Who resumes.** Every replica runs `resume_due()` each second. It claims open orders whose lease has expired (`FOR UPDATE SKIP LOCKED`) and continues from the stored state. The runner renews its 10 s lease on every transition, so a killed replica's sagas move to the survivor, or back to itself after a restart.
- **No double execution.** Every transition is a compare-and-set on `(state, lease_owner)`, so a stale runner matches 0 rows and stops. Payment is keyed by order id, so repeating a charge is harmless.

## Payment "unknown"

A timeout, a connection error or a 5xx means `PAYMENT_UNKNOWN`. We keep the holds, don't confirm, and answer 202. A resumer then calls **cancel-or-get**, with backoff from 1 s doubling up to 30 s. The call is atomic at the provider:
- It returns **CHARGED**, and we continue to allocation.
- Or it records **CANCELLED**, which also refuses a charge still in flight. We then release the holds and fail.

A plain status query would race with that late charge; the fence makes the answer final. A crash while in `PAYMENT_PENDING` goes down the same path. If the provider is down, we keep holding, because releasing stock that may have been paid for is worse.

## Allocation (fewest shipments, then shortest distance, then lowest node ids)

The search is exact branch-and-bound:
1. Keep only nodes that can supply some unit of the cart.
2. Drop *dominated* nodes: those where a no-farther node can ship, in full, every cart SKU they have.
3. Iterative deepening on k = 1, 2, … shipments, so the first feasible k is the minimum.
4. Within a k, depth-first search in distance order, with three prunes:
   - add only nodes that supply something still missing;
   - stop when partial distance plus the next node's distance exceeds the best found;
   - cut off when the remaining demand exceeds what later nodes can supply.

**Cost.** The worst case is C(n, k). It is bounded by 200,000 expansions or 50 ms; past that it returns the best plan so far (k is still minimal) or greedy, flagged `optimal=false`. Measured on the 205-node network:
- Dominance cuts the median of 24 candidates to 5. The median search is 5.5 expansions, and p99 solve time is 0.16 ms.
- Split-shipment rate falls from **96.3% to 59.8%** against nearest-node greedy (2.76 to 1.60 shipments per order), and from **100% to 0%** on adversarial carts.
- The result equals a brute-force oracle on every sampled cart.

`GET /orders/{id}/allocation/explain` replays the search on the stored input. It shows, for each nearer node, why it lost (safety stock, dominated, "needs 2 shipments instead of 1"), plus the greedy plan for comparison.

## Failure modes

| Failure | Handling |
|---|---|
| `kill -9` during a reservation | The transaction rolls back. The client retries the same key and it is applied once. |
| `kill -9` mid-checkout | State is persisted. The 10 s lease expires and the other replica resumes. A retrying client waits on its key. |
| Payment timeout or late charge | UNKNOWN, then cancel-or-get; a late charge is fenced. If the provider is down: back off and keep holding. |
| A paused replica wakes after its lease was taken | The CAS on `(state, lease_owner)` fails and it stops. |
| Expiry races checkout | Both updates are conditional on `ACTIVE`; exactly one wins. |
| Hot-row contention | Requests queue on the row lock. After 5 lost re-plans: 409. Never oversells. |
| Deadlock or Postgres down | Lock order prevents deadlocks (retried if ever chosen as victim). With Postgres down: 5xx, nothing is half-applied, and the loops retry. |

## Deliberately left out

- **Hot-SKU sharded counters (Level 3).** I sampled `pg_stat_activity` during the 5,000-checkout sale: at most 2 sessions were ever waiting on a row lock, and most connections were idle. Row contention is not the limit (Python request handling is), so sharding would add invariant complexity (a sum over shards) for no gain. A sketch is in the README.
- **Re-optimising allocation after payment.** It adds a failure mode after the pivot.
- **High availability for Postgres and nginx.** Each is a single point of failure.
- **Not modelled:** auth, real geography, returns, backorders, and persistence for the mock ledger.
