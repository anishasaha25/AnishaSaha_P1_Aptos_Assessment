"""Payment provider (the "mock external service").

Behaviour per charge key (our order id):
  * 80% charge, 15% decline, 5% timeout (rates configurable).
  * A timeout is one of three realistic cases, so both reconcile branches get exercised:
      timeout_charged - card charged, but the reply is lost       -> reconcile must say CHARGED
      timeout_lost    - request never processed                   -> reconcile must say CANCELLED
      timeout_slow    - still processing; charges after the delay  -> a late charge, unless fenced first
  * Idempotent by key: a repeated charge returns the stored result.
  * cancel_or_get(key) is atomic: returns CHARGED/DECLINED if decided, otherwise
    records CANCELLED, which also stops a slow in-flight charge from landing.

Durability: like a real provider, a decision is never forgotten. With a
journal_path, every change is appended to a JSON-lines journal (and flushed)
*before* the caller is answered, and the journal is replayed on start-up. So
killing the provider (even kill -9) mid-sale loses no charge, and the money
check still adds up. A charge that was still in flight when the provider died
stays PENDING; cancel_or_get then fences it, exactly as for a live slow charge.

Outcomes are a deterministic function of (seed, key) unless a test scripts them.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
from collections import Counter, defaultdict, deque
from dataclasses import dataclass
from pathlib import Path


@dataclass
class Record:
    status: str          # PENDING | CHARGED | DECLINED | CANCELLED
    amount_minor: int


class Ledger:
    def __init__(self, *, seed: str = "42", decline_rate: float = 0.15, timeout_rate: float = 0.05,
                 timeout_delay_s: float = 3.0, slow_delay_s: float = 1.0, journal_path: str | None = None):
        self.seed = seed
        self.decline_rate = decline_rate
        self.timeout_rate = timeout_rate
        self.timeout_delay_s = timeout_delay_s
        self.slow_delay_s = slow_delay_s
        self.records: dict[str, Record] = {}
        self.script: deque[str] = deque()
        self.outcomes: Counter[str] = Counter()
        self._locks: defaultdict[str, asyncio.Lock] = defaultdict(asyncio.Lock)
        self._journal_path = Path(journal_path) if journal_path else None
        self._journal = None
        if self._journal_path:
            self._journal_path.parent.mkdir(parents=True, exist_ok=True)
            if self._journal_path.exists():
                for line in self._journal_path.read_text().splitlines():
                    if line.strip():
                        e = json.loads(line)
                        self.records[e["key"]] = Record(e["status"], e["amount_minor"])
            self._journal = self._journal_path.open("a")

    def _set(self, key: str, status: str, amount_minor: int) -> Record:
        """The only way a record changes: journal first, then memory."""
        if self._journal:
            self._journal.write(json.dumps({"key": key, "status": status, "amount_minor": amount_minor}) + "\n")
            self._journal.flush()   # in the OS page cache: survives the provider process being killed
        rec = self.records[key] = Record(status, amount_minor)
        return rec

    def configure(self, **settings) -> None:
        for name, value in settings.items():
            if value is not None:
                setattr(self, name, type(getattr(self, name))(value))

    def reset(self) -> None:
        self.records.clear()
        self.script.clear()
        self.outcomes.clear()
        if self._journal:
            self._journal.truncate(0)
            self._journal.flush()

    def _roll(self, key: str) -> str:
        if self.script:
            return self.script.popleft()
        digest = hashlib.sha256(f"{self.seed}:{key}".encode()).digest()
        u = int.from_bytes(digest[:8], "big") / 2**64
        if u < self.decline_rate:
            return "decline"
        if u < self.decline_rate + self.timeout_rate:
            v = (u - self.decline_rate) / self.timeout_rate
            return "timeout_charged" if v < 0.4 else ("timeout_lost" if v < 0.7 else "timeout_slow")
        return "charge"

    @staticmethod
    def _reply(rec: Record) -> tuple[int, dict]:
        code = {"CHARGED": 200, "DECLINED": 402}.get(rec.status, 409)
        return code, {"status": rec.status}

    async def charge(self, key: str, amount_minor: int) -> tuple[int, dict]:
        async with self._locks[key]:
            rec = self.records.get(key)
            if rec is not None:
                return self._reply(rec)
            outcome = self._roll(key)
            self.outcomes[outcome] += 1
            if outcome == "charge":
                return self._reply(self._set(key, "CHARGED", amount_minor))
            if outcome == "decline":
                return self._reply(self._set(key, "DECLINED", amount_minor))
            if outcome in ("timeout_charged", "slow_charge"):
                self._set(key, "CHARGED", amount_minor)
            elif outcome == "timeout_slow":
                self._set(key, "PENDING", amount_minor)
            # timeout_lost: nothing is recorded

        if outcome == "slow_charge":       # charged at once, reply delayed (used by the crash demo)
            await asyncio.sleep(self.slow_delay_s)
            return self._reply(self.records[key])

        await asyncio.sleep(self.timeout_delay_s)
        if outcome == "timeout_slow":
            async with self._locks[key]:
                rec = self.records.get(key)
                if rec is not None and rec.status == "PENDING":
                    self._set(key, "CHARGED", rec.amount_minor)   # the late charge lands, unless fenced
        return 504, {"status": "TIMEOUT"}

    async def cancel_or_get(self, key: str) -> tuple[int, dict]:
        async with self._locks[key]:
            rec = self.records.get(key)
            if rec is None:
                rec = self._set(key, "CANCELLED", 0)
            elif rec.status == "PENDING":
                rec = self._set(key, "CANCELLED", rec.amount_minor)
            return 200, {"status": rec.status}

    def get(self, key: str) -> Record | None:
        return self.records.get(key)

    def dump(self) -> list[dict]:
        return [{"key": k, "status": r.status, "amount_minor": r.amount_minor} for k, r in self.records.items()]
