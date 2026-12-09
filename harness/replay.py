"""Replay random idempotency keys from a load run and demand identical answers.

Sends the exact same request (method, path, body, key) again and checks:
  * status code and response body are byte-identical to the first answer
  * no new orders or reservations were created
"""
from __future__ import annotations

import argparse
import asyncio
import json
import random
import sys

import httpx

from common import API_URL, OUT, db


def counts() -> tuple[int, int]:
    with db() as conn:
        o = conn.execute("SELECT count(*) AS n FROM orders").fetchone()["n"]
        r = conn.execute("SELECT count(*) AS n FROM reservations").fetchone()["n"]
    return o, r


async def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--keys", type=int, default=500)
    ap.add_argument("--file", help="load_<run>.jsonl (default: the last load run)")
    args = ap.parse_args()

    path = OUT / (args.file or (OUT / "last_load_run.txt").read_text().strip())
    records = [json.loads(line) for line in path.open() if line.strip()]
    records = [r for r in records if r["status"] is not None]
    sample = random.Random(99).sample(records, min(args.keys, len(records)))

    before = counts()
    mismatches = []
    async with httpx.AsyncClient(base_url=API_URL, timeout=60) as client:
        async def replay(rec):
            for _ in range(10):
                try:
                    r = await client.request(rec["method"], rec["path"], json=rec["body"],
                                             headers={"Idempotency-Key": rec["key"]})
                except httpx.TransportError:
                    await asyncio.sleep(0.5)
                    continue
                if r.status_code in (502, 503, 504):
                    await asyncio.sleep(0.5)
                    continue
                if (r.status_code, r.text) != (rec["status"], rec["response"]):
                    mismatches.append((rec["key"], rec["status"], r.status_code))
                return
            mismatches.append((rec["key"], rec["status"], "unreachable"))
        await asyncio.gather(*(replay(r) for r in sample))
    after = counts()

    by_status = {}
    for r in sample:
        by_status[r["status"]] = by_status.get(r["status"], 0) + 1
    print(f"replay: {len(sample)} keys from {path.name} (original statuses {dict(sorted(by_status.items()))})")
    print(f"  identical responses: {len(sample) - len(mismatches)}/{len(sample)}")
    print(f"  orders before/after: {before[0]}/{after[0]}   reservations before/after: {before[1]}/{after[1]}")
    ok = not mismatches and before == after
    for m in mismatches[:10]:
        print(f"  MISMATCH key={m[0]} first={m[1]} replay={m[2]}")
    print("  RESULT:", "PASS" if ok else "FAIL")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
