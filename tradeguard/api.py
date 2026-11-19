"""HTTP API (strategy-facing order entry plus operator/admin endpoints)."""

from __future__ import annotations

import hmac
import threading
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any, Literal

from fastapi import Depends, FastAPI, Header, HTTPException, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import BaseModel, Field, model_validator

from tradeguard.config import LIMIT_FIELDS, Settings
from tradeguard.db import make_engine, verify_chain
from tradeguard.service import Conflict, NotFound, OrderRequest, Service
from tradeguard.store import MemoryStore, StateStore, StoreError
from tradeguard.venue import SimVenue


class OrderIn(BaseModel):
    client_order_id: str = Field(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9._:-]+$")
    symbol: str = Field(min_length=1, max_length=32)
    side: Literal["BUY", "SELL"]
    type: Literal["LIMIT", "MARKET"]
    qty: int = Field(gt=0, le=10**9)
    price: int | None = Field(default=None, gt=0, le=10**12, description="minor units")

    @model_validator(mode="after")
    def _price_matches_type(self) -> OrderIn:
        if (self.type == "LIMIT") != (self.price is not None):
            raise ValueError("LIMIT orders need a price; MARKET orders must not have one")
        return self


class KillIn(BaseModel):
    reason: str = Field(min_length=1, max_length=48)


class LimitsIn(BaseModel):
    limits: dict[str, int]


def build_service(s: Settings) -> tuple[Service, SimVenue]:
    store: StateStore
    if s.redis_url:
        import redis

        from tradeguard.store import RedisStore

        store = RedisStore(redis.Redis.from_url(s.redis_url, socket_timeout=0.5))
    else:
        store = MemoryStore()
    venue = SimVenue(s.symbol_map(), seed=s.sim_seed, state_path=s.sim_state_path or None)
    return Service(s, make_engine(s.database_url), store, venue), venue


def create_app(
    svc: Service | None = None, venue: SimVenue | None = None, settings: Settings | None = None
) -> FastAPI:
    s = settings or Settings()
    if svc is None:
        svc, venue = build_service(s)
    stop = threading.Event()

    def loop() -> None:
        while not stop.wait(s.pump_interval_s):
            if venue is not None:
                venue.step()
            svc.pump()

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        svc.reconcile()  # crash recovery: resolve UNKNOWN orders before accepting any
        th = threading.Thread(target=loop, daemon=True) if s.run_pump else None
        if th:
            th.start()
        yield
        stop.set()
        if th:
            th.join(timeout=5)

    app = FastAPI(
        title="TradeGuard",
        version="0.1.0",
        lifespan=lifespan,
        description="Execution and risk control against a simulated paper venue. "
        "Not for real funds.",
    )
    app.state.svc = svc

    def admin(x_admin_token: str = Header(default="")) -> str:
        if not s.admin_token or not hmac.compare_digest(x_admin_token, s.admin_token):
            raise HTTPException(401, "admin token required")
        return "admin"

    @app.get("/healthz")
    def healthz() -> dict[str, Any]:
        return {
            "status": "ok",
            "venue_connected": svc.venue.connected,
            "reconciled": svc.recon_ok,
            "kill_switch": svc.kill_status() is not None,
        }

    @app.get("/metrics")
    def metrics() -> Response:
        return Response(generate_latest(svc.registry), media_type=CONTENT_TYPE_LATEST)

    @app.post("/orders", status_code=201)
    def submit(o: OrderIn, response: Response) -> dict[str, Any]:
        try:
            order, created = svc.submit(OrderRequest(**o.model_dump()))
        except Conflict as e:
            raise HTTPException(409, f"client_order_id {e} reused with a different body") from e
        if not created:
            response.status_code = 200
        return order

    @app.get("/orders/{order_id}")
    def get_order(order_id: str) -> dict[str, Any]:
        try:
            return svc.get_order(order_id)
        except NotFound as e:
            raise HTTPException(404, "order not found") from e

    @app.post("/orders/{order_id}/cancel")
    def cancel(order_id: str) -> dict[str, Any]:
        try:
            return svc.cancel(order_id)
        except NotFound as e:
            raise HTTPException(404, "order not found") from e

    @app.get("/orders/{order_id}/audit")
    def order_audit(order_id: str) -> list[dict[str, Any]]:
        return svc.audit_trail(order_id)

    @app.get("/positions")
    def positions() -> dict[str, Any]:
        return svc.positions_view()

    @app.get("/kill-switch")
    def kill_get() -> dict[str, Any]:
        k = svc.kill_status()
        return {"engaged": k is not None, **(k or {})}

    @app.post("/kill-switch", dependencies=[Depends(admin)])
    def kill_on(body: KillIn) -> dict[str, Any]:
        return svc.engage_kill(f"manual:{body.reason}", "operator")

    @app.delete("/kill-switch", dependencies=[Depends(admin)])
    def kill_off() -> dict[str, Any]:
        try:
            return svc.release_kill("operator")
        except Conflict as e:
            raise HTTPException(409, str(e)) from e
        except StoreError as e:
            raise HTTPException(503, "state store unavailable; kill switch stays on") from e

    @app.get("/limits")
    def limits_get() -> dict[str, int]:
        return svc.limits()

    @app.put("/limits", dependencies=[Depends(admin)])
    def limits_put(body: LimitsIn) -> dict[str, int]:
        bad = set(body.limits) - set(LIMIT_FIELDS)
        if bad or any(v <= 0 for v in body.limits.values()):
            raise HTTPException(422, f"unknown or non-positive limits: {sorted(bad) or 'values'}")
        try:
            svc.store.set_overrides({**svc.store.get_overrides(), **body.limits})
        except StoreError as e:
            raise HTTPException(503, "state store unavailable") from e
        return svc.limits()

    @app.post("/reconcile", dependencies=[Depends(admin)])
    def reconcile() -> dict[str, Any]:
        return svc.reconcile()

    @app.get("/audit/verify")
    def audit_verify() -> dict[str, Any]:
        with svc.engine.connect() as c:
            ok, bad = verify_chain(c)
        return {"ok": ok, "first_bad_row": bad}

    return app
