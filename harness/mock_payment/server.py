"""HTTP wrapper around Ledger. Runs as the `payment-mock` service in docker compose."""
from __future__ import annotations

import os

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from ledger import Ledger

ledger = Ledger(
    seed=os.environ.get("SEED", "42"),
    decline_rate=float(os.environ.get("DECLINE_RATE", "0.15")),
    timeout_rate=float(os.environ.get("TIMEOUT_RATE", "0.05")),
    timeout_delay_s=float(os.environ.get("TIMEOUT_DELAY_SECONDS", "3")),
    slow_delay_s=float(os.environ.get("SLOW_DELAY_SECONDS", "1")),
    journal_path=os.environ.get("LEDGER_PATH"),   # durable across restarts / kill -9
)
app = FastAPI(title="Mock payment provider")


class ChargeRequest(BaseModel):
    key: str
    amount_minor: int


class Config(BaseModel):
    decline_rate: float | None = None
    timeout_rate: float | None = None
    timeout_delay_s: float | None = None
    slow_delay_s: float | None = None


class Script(BaseModel):
    outcomes: list[str]


@app.post("/charges")
async def charge(req: ChargeRequest):
    code, body = await ledger.charge(req.key, req.amount_minor)
    return JSONResponse(body, status_code=code)


@app.post("/charges/{key}/cancel")
async def cancel_or_get(key: str):
    code, body = await ledger.cancel_or_get(key)
    return JSONResponse(body, status_code=code)


@app.get("/charges/{key}")
async def get_charge(key: str):
    rec = ledger.get(key)
    if rec is None:
        return JSONResponse({"status": "NOT_FOUND"}, status_code=404)
    return {"status": rec.status, "amount_minor": rec.amount_minor}


@app.get("/ledger")
async def dump():
    return {"records": ledger.dump(), "outcomes": dict(ledger.outcomes)}


@app.post("/admin/reset")
async def reset():
    ledger.reset()
    return {"ok": True}


@app.post("/admin/config")
async def configure(cfg: Config):
    ledger.configure(**cfg.model_dump())
    return await current_config()


@app.get("/admin/config")
async def current_config():
    return {"decline_rate": ledger.decline_rate, "timeout_rate": ledger.timeout_rate,
            "timeout_delay_s": ledger.timeout_delay_s, "slow_delay_s": ledger.slow_delay_s}


@app.post("/admin/script")
async def script(s: Script):
    ledger.script.extend(s.outcomes)
    return {"queued": len(ledger.script)}


@app.get("/healthz")
async def healthz():
    return {"status": "ok"}
