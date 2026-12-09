"""Runtime settings, read once from the environment."""
from __future__ import annotations

import os
from dataclasses import dataclass, fields


@dataclass(frozen=True)
class Settings:
    database_url: str = "postgresql://inventory:inventory@localhost:5432/inventory"
    payment_url: str = "http://localhost:9000"
    replica_id: str = "local"

    reservation_ttl_s: float = 300.0      # cart hold: 5 minutes
    sweep_interval_s: float = 1.0         # how often expired holds are returned
    resume_interval_s: float = 1.0        # how often open sagas are looked for
    lease_s: float = 10.0                 # a replica silent for this long loses its sagas
    payment_timeout_s: float = 2.0        # after this the charge result is UNKNOWN
    reconcile_backoff_s: float = 1.0      # first retry delay for an UNKNOWN payment
    reconcile_backoff_max_s: float = 30.0
    idempotency_wait_s: float = 30.0      # how long a replay waits for an in-flight original

    alloc_time_budget_ms: float = 50.0    # search bound for the allocator
    alloc_max_expansions: int = 200_000

    db_pool_max: int = 20
    run_workers: bool = True

    @classmethod
    def from_env(cls) -> "Settings":
        values = {}
        for f in fields(cls):
            raw = os.environ.get(f.name.upper())
            if raw is None:
                continue
            if f.type in ("float", float):
                values[f.name] = float(raw)
            elif f.type in ("int", int):
                values[f.name] = int(raw)
            elif f.type in ("bool", bool):
                values[f.name] = raw.lower() in ("1", "true", "yes")
            else:
                values[f.name] = raw
        return cls(**values)
