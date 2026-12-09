"""Reset the system and load the flash-sale dataset.

    python seed.py              wipe all app tables + payment ledger, load the dataset
    python seed.py --if-empty   only load if there is no stock yet (used by `docker compose up`)

Writes out/seed_snapshot.json: the initial stock the invariant checker compares against.
"""
from __future__ import annotations

import argparse
import time

from common import APP_TABLES, SNAPSHOT, add_stock, db, flash_sale_network, payment_post, sellable


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--if-empty", action="store_true")
    ap.add_argument("--seed", type=int, default=2026)
    args = ap.parse_args()

    with db() as conn:
        for _ in range(60):   # the app replicas create the schema on startup
            if conn.execute("SELECT to_regclass('public.stock') AS t").fetchone()["t"]:
                break
            time.sleep(1)
        if args.if_empty and conn.execute("SELECT count(*) AS n FROM stock").fetchone()["n"]:
            print("seed: stock already present, leaving it alone")
            return
        conn.execute(f"TRUNCATE {APP_TABLES}")
        SNAPSHOT.unlink(missing_ok=True)
        payment_post("/admin/reset")
        payment_post("/admin/config", {"decline_rate": 0.15, "timeout_rate": 0.05})
        nodes, prices, stock = flash_sale_network(args.seed)
        add_stock(conn, nodes, prices, stock)

    print(f"seed: {len(nodes)} nodes ({sum(1 for n in nodes if n.startswith('W'))} warehouses), "
          f"{len(prices)} SKUs, {len(stock)} stock rows, {sum(r[2] for r in stock)} units on hand, "
          f"{sellable(stock)} sellable online (rest is safety stock)")


if __name__ == "__main__":
    main()
