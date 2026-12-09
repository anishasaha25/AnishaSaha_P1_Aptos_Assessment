"""Invariant checker. Exit code 0 = every invariant holds.

Checks against independent sources, not just the app's own columns:
  * the seed snapshot (out/seed_snapshot.json) for initial stock
  * the payment provider's ledger for money

  1. conservation      for every SKU and node: sold + reserved + available = initial (from the snapshot)
  2. safety stock      reserved + sold never eats into safety stock
  3. holds match       reserved == sum of open holds (ACTIVE / CHECKING_OUT reservations)
  4. sold matches      sold == sum of shipment lines; every shipment belongs to an allocated order
  5. order integrity   one order per reservation; a confirmed order ships exactly what it reserved
  6. money             every charge belongs to a paid order with the same amount; no confirmed
                       order without a charge; no declined/failed order was charged
  7. drained           (--wait-drain) reserved = 0, no open sagas, no ACTIVE carts
"""
from __future__ import annotations

import argparse
import sys
import time

from common import db, load_snapshot, payment_ledger

OPEN_STATES = ("RESERVATION_CONFIRMED", "PAYMENT_PENDING", "PAYMENT_UNKNOWN", "PAID", "ALLOCATED")
PAID_STATES = ("PAID", "ALLOCATED", "CONFIRMED")


def drained(conn) -> tuple[bool, str]:
    reserved = conn.execute("SELECT COALESCE(SUM(reserved),0) AS n FROM stock").fetchone()["n"]
    open_orders = conn.execute("SELECT count(*) AS n FROM orders WHERE state = ANY(%s)",
                               (list(OPEN_STATES),)).fetchone()["n"]
    active = conn.execute("SELECT count(*) AS n FROM reservations WHERE status = 'ACTIVE'").fetchone()["n"]
    return reserved == 0 and open_orders == 0 and active == 0, \
        f"reserved units {reserved}, open sagas {open_orders}, active carts {active}"


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--wait-drain", type=float, default=0,
                    help="seconds to wait for every hold/saga to resolve, then also require a drained system")
    args = ap.parse_args()

    results: list[tuple[str, bool, str]] = []

    def check(name: str, ok: bool, detail: str = "") -> None:
        results.append((name, ok, detail))

    snapshot = {(s, n): (initial, safety) for s, n, initial, safety in load_snapshot()["stock"]}

    with db() as conn:
        if args.wait_drain:
            deadline = time.monotonic() + args.wait_drain
            started = time.monotonic()
            while True:
                ok, why = drained(conn)
                if ok or time.monotonic() > deadline:
                    break
                print(f"  waiting for drain ({time.monotonic() - started:4.0f}s): {why}", flush=True)
                time.sleep(10)
            check("7. drained: no reserved stock, no open sagas, no active carts", ok,
                  f"after {time.monotonic() - started:.0f}s: {why}")

        rows = {(r["sku"], r["node_id"]): r for r in conn.execute("SELECT * FROM stock").fetchall()}

        broken = [k for k, (initial, _) in snapshot.items()
                  if k not in rows or rows[k]["initial"] != initial
                  or rows[k]["available"] + rows[k]["reserved"] + rows[k]["sold"] != initial]
        extra = [k for k in rows if k not in snapshot]
        check("1. sold + reserved + available = initial for every SKU/node", not broken and not extra,
              f"{len(snapshot)} rows checked; broken {broken[:5]} unknown {extra[:5]}")

        below = [k for k, (initial, safety) in snapshot.items()
                 if k in rows and (rows[k]["reserved"] + rows[k]["sold"] > max(initial - safety, 0)
                                   or min(rows[k]["available"], rows[k]["reserved"], rows[k]["sold"]) < 0)]
        check("2. no node below safety stock, nothing negative", not below, f"violations {below[:5]}")

        holds = {(r["sku"], r["node_id"]): r["q"] for r in conn.execute(
            """SELECT rl.sku, rl.node_id, SUM(rl.qty) AS q FROM reservation_lines rl
               JOIN reservations r ON r.id = rl.reservation_id
               WHERE r.status IN ('ACTIVE', 'CHECKING_OUT') GROUP BY 1, 2""").fetchall()}
        mismatch = [k for k, r in rows.items() if r["reserved"] != holds.get(k, 0)]
        check("3. reserved = open holds", not mismatch, f"mismatches {mismatch[:5]}")

        shipped = {(r["sku"], r["node_id"]): r["q"] for r in conn.execute(
            "SELECT sku, node_id, SUM(qty) AS q FROM shipments GROUP BY 1, 2").fetchall()}
        mismatch = [k for k, r in rows.items() if r["sold"] != shipped.get(k, 0)]
        orphan = conn.execute(
            """SELECT count(*) AS n FROM shipments s JOIN orders o ON o.id = s.order_id
               WHERE o.state NOT IN ('ALLOCATED', 'CONFIRMED')""").fetchone()["n"]
        check("4. sold = shipped units; shipments only for allocated orders", not mismatch and orphan == 0,
              f"mismatches {mismatch[:5]}, shipments on unallocated orders {orphan}")

        dup = conn.execute(
            "SELECT count(*) AS n FROM (SELECT reservation_id FROM orders GROUP BY 1 HAVING count(*) > 1) d"
        ).fetchone()["n"]
        wrong = conn.execute(
            """SELECT count(*) AS n FROM orders o
               WHERE o.state = 'CONFIRMED' AND
                 (SELECT COALESCE(SUM(qty),0) FROM shipments s WHERE s.order_id = o.id) <>
                 (SELECT COALESCE(SUM(qty),0) FROM reservation_lines rl WHERE rl.reservation_id = o.reservation_id)
            """).fetchone()["n"]
        check("5. one order per reservation; confirmed orders ship exactly what was reserved",
              dup == 0 and wrong == 0, f"duplicate orders {dup}, wrong shipments {wrong}")

        orders = {str(r["id"]): r for r in conn.execute("SELECT id, state, amount_minor FROM orders").fetchall()}
        by_state: dict[str, int] = {}
        for o in orders.values():
            by_state[o["state"]] = by_state.get(o["state"], 0) + 1
        split = conn.execute(
            """SELECT count(*) FILTER (WHERE n > 1) AS split, count(*) AS total FROM
               (SELECT o.id, count(DISTINCT s.node_id) AS n FROM orders o JOIN shipments s ON s.order_id = o.id
                WHERE o.state = 'CONFIRMED' GROUP BY o.id) x""").fetchone()
        totals = conn.execute("SELECT SUM(initial) i, SUM(available) a, SUM(reserved) r, SUM(sold) s FROM stock"
                              ).fetchone()

    ledger = payment_ledger()
    charged = {k: v for k, v in ledger.items() if v["status"] == "CHARGED"}
    allowed = PAID_STATES if args.wait_drain else PAID_STATES + ("PAYMENT_PENDING", "PAYMENT_UNKNOWN")
    stray = [k for k in charged if k not in orders or orders[k]["state"] not in allowed]
    wrong_amount = [k for k, v in charged.items() if k in orders and orders[k]["amount_minor"] != v["amount_minor"]]
    unpaid = [k for k, o in orders.items() if o["state"] in PAID_STATES and k not in charged]
    check("6. money: charges == paid orders, amounts match",
          not stray and not wrong_amount and not unpaid,
          f"{len(charged)} charges; charged-but-not-paid {stray[:3]}, wrong amount {wrong_amount[:3]}, "
          f"paid-without-charge {unpaid[:3]}")

    results.sort(key=lambda r: r[0])
    print("invariants:")
    for name, ok, detail in results:
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}")
        if detail:
            print(f"         {detail}")
    print(f"  stock totals: initial {totals['i']}, available {totals['a']}, reserved {totals['r']}, sold {totals['s']}")
    print(f"  orders by state: {dict(sorted(by_state.items()))}")
    if split["total"]:
        print(f"  confirmed orders shipped in >1 parcel: {split['split']}/{split['total']} "
              f"({100 * split['split'] / split['total']:.1f}%)")
    all_ok = all(ok for _, ok, _ in results)
    print("  RESULT:", "PASS" if all_ok else "FAIL")
    return 0 if all_ok else 1


if __name__ == "__main__":
    sys.exit(main())
