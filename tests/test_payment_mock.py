"""The mock provider must never forget a decision: the harness money check depends on it."""
from __future__ import annotations

import asyncio
import contextlib

from ledger import Ledger


def snapshot(ledger: Ledger) -> dict:
    return {k: (r.status, r.amount_minor) for k, r in ledger.records.items()}


async def test_decisions_survive_the_provider_being_killed(tmp_path):
    path = str(tmp_path / "ledger.jsonl")
    before = Ledger(timeout_delay_s=0.5, journal_path=path)
    before.script.extend(["charge", "decline", "timeout_charged", "timeout_slow"])
    await before.charge("k1", 100)
    await before.charge("k2", 200)
    in_flight = [asyncio.create_task(before.charge("k3", 300)), asyncio.create_task(before.charge("k4", 400))]
    await asyncio.sleep(0.05)
    for t in in_flight:                      # "kill -9": the provider dies mid-request
        t.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await t

    after = Ledger(journal_path=path)        # restarted provider replays its journal
    assert snapshot(after) == {"k1": ("CHARGED", 100), "k2": ("DECLINED", 200),
                               "k3": ("CHARGED", 300),   # charged, reply lost: still charged
                               "k4": ("PENDING", 400)}   # still processing when it died
    # The in-flight charge is fenced, never charged later; decided charges are reported as-is.
    assert (await after.cancel_or_get("k4"))[1]["status"] == "CANCELLED"
    assert (await after.cancel_or_get("k3"))[1]["status"] == "CHARGED"
    assert (await after.charge("k1", 100))[1]["status"] == "CHARGED"     # idempotent after restart
    assert snapshot(Ledger(journal_path=path))["k4"] == ("CANCELLED", 400)


async def test_reset_clears_the_journal(tmp_path):
    path = str(tmp_path / "ledger.jsonl")
    ledger = Ledger(decline_rate=0, timeout_rate=0, journal_path=path)
    await ledger.charge("k1", 100)
    ledger.reset()
    await ledger.charge("k2", 200)
    assert snapshot(Ledger(journal_path=path)) == {"k2": ("CHARGED", 200)}
