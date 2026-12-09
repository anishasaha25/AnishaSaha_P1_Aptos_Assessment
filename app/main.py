"""HTTP layer: validation, Idempotency-Key handling, and routing. No business logic here."""
from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager
from uuid import UUID

from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse, PlainTextResponse, Response
from pydantic import BaseModel, Field, model_validator

from app import allocation, checkout, db, idempotency, metrics, reservations, workers
from app.config import Settings
from app.context import Ctx
from app.idempotency import KeyReusedWithDifferentRequest, StillInProgress, StoredResponse
from app.payments import HttpPaymentGateway

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")


class Line(BaseModel):
    sku: str = Field(min_length=1, max_length=64)
    qty: int = Field(ge=1, le=100)


class Customer(BaseModel):
    x_km: float = Field(default=50.0, ge=-10_000, le=10_000)
    y_km: float = Field(default=50.0, ge=-10_000, le=10_000)


class ReservationRequest(BaseModel):
    lines: list[Line] = Field(min_length=1, max_length=50)
    customer: Customer = Customer()


class CheckoutRequest(BaseModel):
    reservation_id: UUID | None = None
    lines: list[Line] | None = Field(default=None, min_length=1, max_length=50)
    customer: Customer | None = None

    @model_validator(mode="after")
    def one_source(self) -> "CheckoutRequest":
        if (self.reservation_id is None) == (self.lines is None):
            raise ValueError("send exactly one of reservation_id or lines")
        return self


def _demand(lines: list[Line]) -> dict[str, int]:
    demand: dict[str, int] = {}
    for line in lines:
        demand[line.sku] = demand.get(line.sku, 0) + line.qty
    return demand


def _require_key(key: str | None) -> str:
    if not key or len(key) > 200:
        raise HTTPException(400, detail="Idempotency-Key header is required (max 200 chars)")
    return key


def _respond(stored: StoredResponse) -> Response:
    return Response(content=stored.body, status_code=stored.status_code, media_type="application/json")


async def _ctx_from_env() -> Ctx:
    settings = Settings.from_env()
    pool = await db.open_pool(settings.database_url, settings.db_pool_max)
    return Ctx(settings, pool, HttpPaymentGateway(settings.payment_url, settings.payment_timeout_s))


def create_app(ctx: Ctx | None = None) -> FastAPI:
    """Pass a ready Ctx in tests; in production the context is built from the environment."""

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        owned = ctx is None
        if owned:
            app.state.ctx = await _ctx_from_env()
        c: Ctx = app.state.ctx
        await db.migrate(c.pool)
        tasks = workers.start(c) if c.settings.run_workers else []
        yield
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if owned:
            await c.payments.aclose()
            await c.pool.close()

    app = FastAPI(title="Inventory reservation & allocation engine", lifespan=lifespan)
    if ctx is not None:
        app.state.ctx = ctx

    def get_ctx(request: Request) -> Ctx:
        return request.app.state.ctx

    @app.exception_handler(KeyReusedWithDifferentRequest)
    async def _reused(_: Request, __: Exception):
        return JSONResponse({"error": "IDEMPOTENCY_KEY_REUSED",
                             "detail": "this key was used with a different request body"}, status_code=422)

    @app.exception_handler(StillInProgress)
    async def _in_progress(_: Request, __: Exception):
        return JSONResponse({"error": "IDEMPOTENCY_KEY_IN_PROGRESS"}, status_code=409,
                            headers={"Retry-After": "1"})

    # ------------------------------------------------------------------ writes

    @app.post("/reservations")
    async def create_reservation(body: ReservationRequest, request: Request,
                                 idempotency_key: str | None = Header(default=None)):
        key = _require_key(idempotency_key)
        req_hash = idempotency.request_hash(body.model_dump(mode="json"))
        stored = await reservations.create(get_ctx(request), _demand(body.lines),
                                           body.customer.model_dump(), key, req_hash)
        return _respond(stored)

    @app.delete("/reservations/{reservation_id}")
    async def release_reservation(reservation_id: UUID, request: Request,
                                  idempotency_key: str | None = Header(default=None)):
        key = _require_key(idempotency_key)
        req_hash = idempotency.request_hash({"reservation_id": str(reservation_id)})
        return _respond(await reservations.release(get_ctx(request), reservation_id, key, req_hash))

    @app.post("/checkout")
    async def post_checkout(body: CheckoutRequest, request: Request,
                            idempotency_key: str | None = Header(default=None)):
        key = _require_key(idempotency_key)
        req_hash = idempotency.request_hash(body.model_dump(mode="json"))
        if body.reservation_id is not None:
            req = {"reservation_id": str(body.reservation_id)}
        else:
            req = {"demand": _demand(body.lines), "customer": (body.customer or Customer()).model_dump()}
        return _respond(await checkout.checkout(get_ctx(request), req, key, req_hash))

    # ------------------------------------------------------------------ reads

    @app.get("/reservations/{reservation_id}")
    async def get_reservation(reservation_id: UUID, request: Request):
        r = await reservations.get(get_ctx(request), reservation_id)
        if r is None:
            raise HTTPException(404, detail="reservation not found")
        r.pop("_alloc_input")
        return r

    @app.get("/orders/{order_id}")
    async def get_order(order_id: UUID, request: Request):
        o = await checkout.get(get_ctx(request), order_id)
        if o is None:
            raise HTTPException(404, detail="order not found")
        return o

    async def _explain(c: Ctx, reservation_id: UUID) -> dict:
        r = await reservations.get(c, reservation_id)
        if r is None:
            raise HTTPException(404, detail="reservation not found")
        chosen = reservations.plan_from_holds(r["_alloc_input"], r["holds"])
        return {"reservation_id": r["reservation_id"],
                **allocation.explain(r["_alloc_input"], chosen,
                                     max_expansions=c.settings.alloc_max_expansions,
                                     time_budget_ms=c.settings.alloc_time_budget_ms)}

    @app.get("/reservations/{reservation_id}/allocation/explain")
    async def explain_reservation(reservation_id: UUID, request: Request):
        return await _explain(get_ctx(request), reservation_id)

    @app.get("/orders/{order_id}/allocation/explain")
    async def explain_order(order_id: UUID, request: Request):
        c = get_ctx(request)
        o = await checkout.get(c, order_id)
        if o is None:
            raise HTTPException(404, detail="order not found")
        return {"order_id": o["order_id"], **await _explain(c, UUID(o["reservation_id"]))}

    @app.get("/stock/{sku}")
    async def get_stock(sku: str, request: Request):
        async with get_ctx(request).pool.connection() as conn:
            cur = await conn.execute(
                """SELECT node_id, initial, available, reserved, sold, safety_stock,
                          GREATEST(available - safety_stock, 0) AS online_available
                   FROM stock WHERE sku = %s ORDER BY node_id""", (sku,))
            rows = await cur.fetchall()
        if not rows:
            raise HTTPException(404, detail="unknown sku")
        totals = {k: sum(r[k] for r in rows) for k in ("initial", "available", "reserved", "sold", "online_available")}
        return {"sku": sku, "totals": totals, "nodes": rows}

    @app.get("/stats")
    async def stats(request: Request):
        async with get_ctx(request).pool.connection() as conn:
            cur = await conn.execute(
                """SELECT COALESCE(SUM(initial),0) AS initial, COALESCE(SUM(available),0) AS available,
                          COALESCE(SUM(reserved),0) AS reserved, COALESCE(SUM(sold),0) AS sold FROM stock""")
            stock = await cur.fetchone()
            cur = await conn.execute("SELECT state, count(*) AS n FROM orders GROUP BY state ORDER BY state")
            orders = {r["state"]: r["n"] for r in await cur.fetchall()}
            cur = await conn.execute("SELECT status, count(*) AS n FROM reservations GROUP BY status ORDER BY status")
            res = {r["status"]: r["n"] for r in await cur.fetchall()}
        return {"stock": stock, "orders": orders, "reservations": res}

    @app.get("/healthz")
    async def healthz(request: Request):
        c = get_ctx(request)
        async with c.pool.connection() as conn:
            await conn.execute("SELECT 1")
        return {"status": "ok", "replica": c.replica_id}

    @app.get("/metrics", response_class=PlainTextResponse)
    async def get_metrics(request: Request):
        return metrics.render(get_ctx(request).replica_id)

    return app


app = create_app()
