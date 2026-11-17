from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pytest

from tradeguard.clock import FakeClock
from tradeguard.config import Settings
from tradeguard.db import make_engine
from tradeguard.service import OrderRequest, Service
from tradeguard.store import MemoryStore
from tradeguard.venue import Faults, SimVenue


class Harness:
    def __init__(
        self,
        tmp: Any,
        faults: Faults | None = None,
        db: str = "sqlite://",
        state: str = "",
        **limits: Any,
    ) -> None:
        self.clock = FakeClock()
        self.settings = Settings(
            database_url=db,
            sim_state_path=state,
            run_pump=False,
            admin_token="test-token",
            recon_interval_ms=10**9,
            **limits,
        )
        self.store = MemoryStore()
        self.venue = SimVenue(
            self.settings.symbol_map(),
            seed=7,
            faults=faults or Faults(),
            clock=self.clock,
            state_path=state or None,
        )
        self.svc = Service(self.settings, make_engine(db), self.store, self.venue, self.clock)
        self.svc.reconcile()
        self.step()  # first ticks so risk has reference prices

    def step(self, n: int = 1, ms: int = 200) -> None:
        for _ in range(n):
            self.clock.advance(ms)
            self.venue.step()
            self.svc.pump()

    def order(
        self,
        coid: str,
        side: str = "BUY",
        qty: int = 5,
        price: int | None = None,
        symbol: str = "SIM-A",
        type_: str | None = None,
    ) -> dict[str, Any]:
        if price is None and type_ != "MARKET":
            price = self.venue.prices[symbol] + (100 if side == "BUY" else -100)
        t = type_ or "LIMIT"
        return self.svc.submit(
            OrderRequest(coid, symbol, side, t, qty, None if t == "MARKET" else price)
        )[0]


@pytest.fixture
def harness(tmp_path: Any) -> Callable[..., Harness]:
    return lambda **kw: Harness(tmp_path, **kw)


@pytest.fixture
def h() -> Harness:
    return Harness(None)
