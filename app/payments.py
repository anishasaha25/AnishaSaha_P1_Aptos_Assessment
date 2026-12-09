"""Client for the payment provider.

The provider is keyed by our order id, which doubles as the idempotency key:
sending the same charge twice can never charge twice.

Two calls are used:

* charge(key, amount) -> CHARGED | DECLINED | UNKNOWN
  UNKNOWN covers timeouts, connection errors and 5xx: the provider may or may
  not have charged the card. We never guess.

* cancel_or_get(key) -> CHARGED | DECLINED | CANCELLED
  Resolves UNKNOWN. Atomic at the provider: if the charge went through it says
  CHARGED; otherwise it records the key as CANCELLED, so a charge that is still
  in flight (or arrives late) is refused. A plain "GET status" would race with
  such a late charge; the fence closes that race, so the answer is final.
"""
from __future__ import annotations

from enum import Enum
from typing import Protocol

import httpx


class Outcome(str, Enum):
    CHARGED = "CHARGED"
    DECLINED = "DECLINED"
    UNKNOWN = "UNKNOWN"
    CANCELLED = "CANCELLED"


class PaymentUnavailable(Exception):
    """The provider could not be asked. Retry later; nothing has been decided."""


class PaymentGateway(Protocol):
    async def charge(self, key: str, amount_minor: int) -> Outcome: ...
    async def cancel_or_get(self, key: str) -> Outcome: ...
    async def aclose(self) -> None: ...


class HttpPaymentGateway:
    def __init__(self, base_url: str, timeout_s: float):
        self._client = httpx.AsyncClient(base_url=base_url, timeout=timeout_s)

    async def charge(self, key: str, amount_minor: int) -> Outcome:
        try:
            r = await self._client.post("/charges", json={"key": key, "amount_minor": amount_minor})
        except httpx.HTTPError:
            return Outcome.UNKNOWN
        if r.status_code == 200 and r.json().get("status") == "CHARGED":
            return Outcome.CHARGED
        if r.status_code == 402:
            return Outcome.DECLINED
        return Outcome.UNKNOWN

    async def cancel_or_get(self, key: str) -> Outcome:
        try:
            r = await self._client.post(f"/charges/{key}/cancel")
        except httpx.HTTPError as e:
            raise PaymentUnavailable(str(e)) from e
        if r.status_code != 200:
            raise PaymentUnavailable(f"provider answered {r.status_code}")
        status = r.json()["status"]
        if status not in ("CHARGED", "DECLINED", "CANCELLED"):
            raise PaymentUnavailable(f"unexpected status {status}")
        return Outcome(status)

    async def aclose(self) -> None:
        await self._client.aclose()
