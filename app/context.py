"""Everything a request or background worker needs, passed explicitly (no globals)."""
from __future__ import annotations

from dataclasses import dataclass

from psycopg_pool import AsyncConnectionPool

from app.config import Settings
from app.payments import PaymentGateway


@dataclass
class Ctx:
    settings: Settings
    pool: AsyncConnectionPool
    payments: PaymentGateway

    @property
    def replica_id(self) -> str:
        return self.settings.replica_id
