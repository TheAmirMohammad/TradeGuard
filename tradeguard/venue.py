"""Venue interface and the fault-injecting simulated (paper) venue. Never touches real money.

SimVenue models a remote exchange: its order book state survives a TradeGuard restart (optionally
persisted to a JSON file) while in-flight network messages do not (`reconnect()` drops them, like
a new TCP session). Fault knobs act on messages from venue to client:
drop, duplicate, delay (which causes reordering), reject, tick sequence gaps, feed stall,
clock drift, and a hard disconnect where messages emitted during the outage are lost.
"""

from __future__ import annotations

import json
import random
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol

from tradeguard.clock import Clock, now_ms
from tradeguard.models import (
    Kind,
    Tick,
    VenueEvent,
    VenueFill,
    VenueOrder,
    VenueOrderView,
    VenueSnapshot,
)


class VenueDisconnected(Exception):
    pass


class Venue(Protocol):
    connected: bool

    def send(self, order: VenueOrder) -> None: ...
    def cancel(self, client_order_id: str) -> None: ...
    def poll(self) -> tuple[list[VenueEvent], list[Tick]]: ...
    def snapshot(self) -> VenueSnapshot: ...
    def reconnect(self) -> None: ...


@dataclass
class Faults:
    drop_p: float = 0.0  # lose an event message
    dup_p: float = 0.0  # deliver an event twice
    max_delay: int = 0  # delay events 0..N steps; unequal delays reorder them
    reject_p: float = 0.0  # venue rejects an order it receives
    tick_gap_p: float = 0.0  # lose a tick (sequence number is consumed)
    stall: bool = False  # market data stops
    clock_drift_ms: int = 0  # venue clock offset from ours


@dataclass
class _Ord:
    symbol: str
    side: str
    type: str
    qty: int
    price: int | None
    status: str = "ACCEPTED"
    fills: list[dict[str, int | str]] = field(default_factory=list)

    @property
    def cum(self) -> int:
        return sum(int(f["qty"]) for f in self.fills)


class SimVenue:
    def __init__(
        self,
        symbols: dict[str, int],
        seed: int = 7,
        faults: Faults | None = None,
        clock: Clock = now_ms,
        state_path: str | None = None,
    ) -> None:
        self.seed, self.faults, self.clock = seed, faults or Faults(), clock
        self.path = Path(state_path) if state_path else None
        self.connected = True
        self.outage = False
        self.step_no = 0
        self.prices = dict(symbols)
        self.seq = dict.fromkeys(symbols, 0)
        self.orders: dict[str, _Ord] = {}
        self._out: list[tuple[int, int, VenueEvent | Tick]] = []
        self._n = 0
        if self.path and self.path.exists():
            self._load()

    # ---- client-facing API -------------------------------------------------------------
    def send(self, order: VenueOrder) -> None:
        self._need_link()
        if order.client_order_id in self.orders:
            return  # idempotent on client order id, like a real venue's ClOrdID check
        rng = random.Random(f"{self.seed}:send:{order.client_order_id}")
        o = _Ord(order.symbol, order.side, order.type, order.qty, order.price)
        self.orders[order.client_order_id] = o
        bad = order.symbol not in self.prices or order.qty <= 0
        if bad or rng.random() < self.faults.reject_p:
            o.status = "REJECTED"
            self._emit(
                VenueEvent(
                    Kind.REJECT,
                    order.client_order_id,
                    self._ts(),
                    reason="invalid" if bad else "venue_reject",
                ),
                rng,
            )
        else:
            self._emit(VenueEvent(Kind.ACK, order.client_order_id, self._ts()), rng)
        self._save()

    def cancel(self, client_order_id: str) -> None:
        self._need_link()
        o = self.orders.get(client_order_id)
        if o and o.status == "ACCEPTED":
            o.status = "CANCELLED"
            rng = random.Random(f"{self.seed}:cancel:{client_order_id}")
            self._emit(VenueEvent(Kind.CANCEL_ACK, client_order_id, self._ts()), rng)
            self._save()

    def poll(self) -> tuple[list[VenueEvent], list[Tick]]:
        self._need_link()
        due = sorted((m for m in self._out if m[0] <= self.step_no), key=lambda m: (m[0], m[1]))
        self._out = [m for m in self._out if m[0] > self.step_no]
        evs = [m[2] for m in due if isinstance(m[2], VenueEvent)]
        ticks = [m[2] for m in due if isinstance(m[2], Tick)]
        return evs, ticks  # type: ignore[return-value]

    def snapshot(self) -> VenueSnapshot:
        self._need_link()
        views: dict[str, VenueOrderView] = {}
        pos: dict[str, int] = {}
        for coid, o in self.orders.items():
            fills = tuple(
                VenueFill(str(f["exec_id"]), int(f["qty"]), int(f["price"]), int(f["venue_ts"]))
                for f in o.fills
            )
            status = "FILLED" if o.cum == o.qty and o.status == "ACCEPTED" else o.status
            views[coid] = VenueOrderView(status, o.qty, o.cum, fills, o.side, o.symbol)
            pos[o.symbol] = pos.get(o.symbol, 0) + (o.cum if o.side == "BUY" else -o.cum)
        ticks = {s: Tick(s, p, self.seq[s], self._ts()) for s, p in self.prices.items()}
        return VenueSnapshot(views, pos, ticks)

    def reconnect(self) -> None:
        if self.outage:
            raise VenueDisconnected("venue unreachable")
        self.connected = True
        self._out.clear()  # a new session does not replay old in-flight messages

    # ---- simulation control ------------------------------------------------------------
    def disconnect(self) -> None:
        self.connected, self.outage = False, True

    def restore_link(self) -> None:
        self.outage = False

    def step(self) -> None:
        """Advance market time: move prices, emit ticks, fill working orders."""
        self.step_no += 1
        rng = random.Random(f"{self.seed}:step:{self.step_no}")
        for sym in list(self.prices):
            p = self.prices[sym]
            self.prices[sym] = max(1, p + int(p * rng.gauss(0, 0.002)))
            self.seq[sym] += 1
            if not self.faults.stall and rng.random() >= self.faults.tick_gap_p:
                self._emit(Tick(sym, self.prices[sym], self.seq[sym], self._ts()), rng, tick=True)
        for coid, o in self.orders.items():
            if o.status != "ACCEPTED" or o.cum >= o.qty:
                continue
            px = self.prices[o.symbol]
            if (
                o.type == "LIMIT"
                and o.price is not None
                and ((o.side == "BUY" and px > o.price) or (o.side == "SELL" and px < o.price))
            ):
                continue
            rest = o.qty - o.cum
            q = rest if rng.random() < 0.5 else rng.randint(1, rest)
            fill_px = o.price if o.type == "LIMIT" and o.price is not None else px
            ex = f"{coid}:{len(o.fills) + 1}"
            o.fills.append({"exec_id": ex, "qty": q, "price": fill_px, "venue_ts": self._ts()})
            self._emit(VenueEvent(Kind.FILL, coid, self._ts(), ex, q, fill_px), rng)
        self._save()

    # ---- internals ---------------------------------------------------------------------
    def _ts(self) -> int:
        return self.clock() + self.faults.clock_drift_ms

    def _need_link(self) -> None:
        if not self.connected:
            raise VenueDisconnected("link down")

    def _emit(self, msg: VenueEvent | Tick, rng: random.Random, tick: bool = False) -> None:
        if not self.connected:
            return  # lost during the outage
        f = self.faults
        if not tick and rng.random() < f.drop_p:
            return
        copies = 2 if (not tick and rng.random() < f.dup_p) else 1
        for _ in range(copies):
            self._n += 1
            delay = rng.randint(0, f.max_delay) if (f.max_delay and not tick) else 0
            self._out.append((self.step_no + delay, self._n, msg))

    def _save(self) -> None:
        if not self.path:
            return
        data: dict[str, Any] = {
            "step_no": self.step_no,
            "prices": self.prices,
            "seq": self.seq,
            "orders": {k: o.__dict__ for k, o in self.orders.items()},
        }
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(data))
        tmp.replace(self.path)

    def _load(self) -> None:
        assert self.path
        d = json.loads(self.path.read_text())
        self.step_no, self.prices, self.seq = d["step_no"], d["prices"], d["seq"]
        self.orders = {k: _Ord(**v) for k, v in d["orders"].items()}
