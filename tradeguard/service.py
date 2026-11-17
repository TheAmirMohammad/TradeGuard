"""The order/risk/position service. Everything that mutates state goes through here.

One process-wide lock serialises submits, venue events, reconciliation and the kill switch, so
the audit hash chain has a single writer and each decision sees a consistent view.
Every state change and its audit row commit in the same database transaction.
"""

from __future__ import annotations

import hashlib
import json
import threading
import time
import uuid
from dataclasses import asdict, dataclass
from typing import Any

import sqlalchemy as sa
import structlog
from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram
from sqlalchemy.engine import Connection, Engine

from tradeguard import fsm
from tradeguard.clock import Clock, now_ms
from tradeguard.config import Settings
from tradeguard.db import append_audit, audit, fills, init_schema, kill_state, orders, positions
from tradeguard.marketdata import FeedMonitor
from tradeguard.models import OPEN, TERMINAL, Kind, State, VenueEvent, VenueOrder
from tradeguard.positions import Position, apply_fill
from tradeguard.risk import RiskContext, as_dicts, evaluate, first_failure
from tradeguard.store import StateStore, StoreError
from tradeguard.venue import Venue, VenueDisconnected

log = structlog.get_logger()

# Rejections that say nothing about the strategy misbehaving do not count toward the streak.
_NO_STREAK = {"KILL_SWITCH", "STORE_UNAVAILABLE", "VENUE_DOWN", "RECON_PENDING"}


class Conflict(Exception):
    """Same client_order_id reused with a different request body."""


class NotFound(Exception):
    pass


@dataclass(frozen=True)
class OrderRequest:
    client_order_id: str
    symbol: str
    side: str  # BUY | SELL
    type: str  # LIMIT | MARKET
    qty: int
    price: int | None = None

    def digest(self) -> str:
        body = json.dumps(asdict(self), sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(body.encode()).hexdigest()


class Metrics:
    def __init__(self, registry: CollectorRegistry) -> None:
        r = registry
        self.orders = Counter(
            "tradeguard_orders_total", "Order submissions", ["outcome"], registry=r
        )
        self.rejects = Counter(
            "tradeguard_risk_rejects_total", "Risk rejections", ["rule"], registry=r
        )
        self.events = Counter(
            "tradeguard_venue_events_total", "Venue messages", ["kind", "outcome"], registry=r
        )
        self.submit_latency = Histogram(
            "tradeguard_submit_seconds",
            "Submit latency (risk + persist + send)",
            registry=r,
            buckets=(0.0005, 0.001, 0.002, 0.005, 0.01, 0.02, 0.05, 0.1, 0.5),
        )
        self.kill = Gauge("tradeguard_kill_switch_engaged", "1 when trading is halted", registry=r)
        self.kill_events = Counter(
            "tradeguard_kill_switch_events_total",
            "Kill switch engages",
            ["source", "reason"],
            registry=r,
        )
        self.feed_age = Gauge(
            "tradeguard_feed_age_ms", "Age of last fresh tick", ["symbol"], registry=r
        )
        self.feed_issues = Counter(
            "tradeguard_feed_issues_total", "Feed gaps and bad ticks", ["kind"], registry=r
        )
        self.limit_usage = Gauge(
            "tradeguard_limit_usage_ratio", "Usage of a limit (1 = at limit)", ["limit"], registry=r
        )
        self.recon = Counter(
            "tradeguard_reconciliations_total", "Reconciliation runs", ["result"], registry=r
        )
        self.recon_diffs = Counter(
            "tradeguard_reconciliation_diffs_total",
            "Differences found by reconciliation",
            ["kind"],
            registry=r,
        )
        self.venue_up = Gauge(
            "tradeguard_venue_connected", "1 when the venue link is up", registry=r
        )


class Service:
    def __init__(
        self,
        settings: Settings,
        engine: Engine,
        store: StateStore,
        venue: Venue,
        clock: Clock = now_ms,
        registry: CollectorRegistry | None = None,
    ) -> None:
        self.s, self.engine, self.store, self.venue, self.clock = (
            settings,
            engine,
            store,
            venue,
            clock,
        )
        self.registry = registry or CollectorRegistry()
        self.m = Metrics(self.registry)
        self.lock = threading.RLock()
        self.symbols = settings.symbol_map()
        self.feed = FeedMonitor(list(self.symbols))
        self.recon_ok = False  # nothing trades until the first clean reconciliation
        self.reject_streak = 0
        self.last_recon_ms = 0
        init_schema(engine)
        t = clock()
        with engine.begin() as c:
            # Anything in flight when we last stopped has an unknown venue state.
            stuck = [
                r.id for r in c.execute(sa.select(orders.c.id).where(orders.c.state == State.SENT))
            ]
            if stuck:
                c.execute(
                    orders.update()
                    .where(orders.c.id.in_(stuck))
                    .values(state=State.UNKNOWN, updated_ts=t)
                )
            ks = c.execute(sa.select(kill_state).where(kill_state.c.id == 1)).first()
            self.kill_db: dict[str, Any] | None = (
                {"reason": ks.reason, "source": ks.source, "ts": ks.ts}
                if ks and ks.engaged
                else None
            )
            append_audit(
                c,
                t,
                "startup",
                {"orders_marked_unknown": stuck, "kill_engaged": self.kill_db is not None},
            )
        self.m.kill.set(1 if self.kill_db else 0)

    # ---- queries ------------------------------------------------------------------------
    def limits(self) -> dict[str, int]:
        return {**self.s.limits(), **self.store.get_overrides()}

    def kill_status(self) -> dict[str, Any] | None:
        try:
            k = self.store.get_kill()
        except StoreError:
            k = None
        return k or self.kill_db

    def get_order(self, order_id: str) -> dict[str, Any]:
        with self.engine.connect() as c:
            row = c.execute(sa.select(orders).where(orders.c.id == order_id)).first()
            if row is None:
                raise NotFound(order_id)
            return _view(row)

    def audit_trail(self, order_id: str) -> list[dict[str, Any]]:
        with self.engine.connect() as c:
            rows = c.execute(
                sa.select(audit).where(audit.c.order_id == order_id).order_by(audit.c.id)
            )
            return [
                {
                    "id": r.id,
                    "ts": r.ts,
                    "kind": r.kind,
                    "payload": json.loads(r.payload),
                    "hash": r.hash,
                }
                for r in rows
            ]

    def positions_view(self) -> dict[str, Any]:
        t = self.clock()
        lim = self.limits()
        with self.engine.connect() as c:
            pos = self._positions(c)
            exposure = self._exposure(c, pos)
        out = []
        pnl = 0
        for sym in self.symbols:
            p = pos.get(sym, Position())
            mark = self.feed.last_price.get(sym)
            unreal = p.unrealized(mark) if mark is not None else None
            pnl += p.realized + (unreal or 0)
            out.append(
                {
                    "symbol": sym,
                    "net_qty": p.net_qty,
                    "cost": p.cost,
                    "realized": p.realized,
                    "mark": mark,
                    "unrealized": unreal,
                    "feed_age_ms": self.feed.age_ms(sym, t),
                    "position_usage": abs(p.net_qty) / lim["max_position_qty"],
                }
            )
        usage = {
            "max_total_notional": exposure / lim["max_total_notional"],
            "max_loss": max(0, -pnl) / lim["max_loss"],
            "reject_streak": self.reject_streak / lim["reject_streak"],
        }
        for k, v in usage.items():
            self.m.limit_usage.labels(k).set(v)
        return {
            "positions": out,
            "total_pnl": pnl,
            "exposure": exposure,
            "limit_usage": usage,
            "limits": lim,
        }

    # ---- order entry --------------------------------------------------------------------
    def submit(self, req: OrderRequest) -> tuple[dict[str, Any], bool]:
        """Returns (order, created). Replays with the same body return the stored order."""
        started = time.perf_counter()
        with self.lock:
            t = self.clock()
            h = req.digest()
            with self.engine.connect() as c:
                row = c.execute(
                    sa.select(orders).where(orders.c.client_order_id == req.client_order_id)
                ).first()
            if row is not None:
                if row.request_hash != h:
                    raise Conflict(req.client_order_id)
                self.m.orders.labels("replay").inc()
                return _view(row), False

            oid = uuid.uuid4().hex
            vo = VenueOrder(oid, req.symbol, req.side, req.type, req.qty, req.price)
            try:
                kill, lim, rate, store_ok = self.store.get_kill(), self.limits(), 0, True
                rate = self.store.incr_window(1, t)
            except StoreError:
                kill, lim, store_ok = None, self.s.limits(), False
            kill = kill or self.kill_db
            known = req.symbol in self.symbols
            ref, why = (
                self.feed.reference(req.symbol, t, lim["stale_after_ms"]) if known else (None, "")
            )
            with self.engine.connect() as c:
                pos = self._positions(c)
                open_buy, open_sell = self._open_qty(c, req.symbol)
                exposure = self._exposure(c, pos)
            ctx = RiskContext(
                store_ok=store_ok,
                kill_engaged=kill is not None,
                kill_reason=(kill or {}).get("reason", ""),
                venue_connected=self.venue.connected,
                recon_ok=self.recon_ok,
                known_symbol=known,
                ref_price=ref,
                feed_detail=why,
                net_qty=pos.get(req.symbol, Position()).net_qty,
                open_buy_qty=open_buy,
                open_sell_qty=open_sell,
                total_notional=exposure,
                rate_count=rate,
            )
            results = evaluate(vo, ctx, lim)
            fail = first_failure(results)
            with self.engine.begin() as c:
                c.execute(
                    orders.insert().values(
                        id=oid,
                        client_order_id=req.client_order_id,
                        request_hash=h,
                        symbol=req.symbol,
                        side=req.side,
                        type=req.type,
                        qty=req.qty,
                        price=req.price,
                        state=State.REJECTED if fail else State.NEW,
                        cum_qty=0,
                        reject_rule=fail.rule if fail else None,
                        reject_detail=fail.detail if fail else None,
                        created_ts=t,
                        updated_ts=t,
                    )
                )
                append_audit(
                    c,
                    t,
                    "risk_check",
                    {
                        "request": asdict(req),
                        "ref_price": ref,
                        "passed": fail is None,
                        "rules": as_dicts(results),
                    },
                    oid,
                )
                if fail:
                    append_audit(c, t, "rejected", {"rule": fail.rule, "detail": fail.detail}, oid)
                else:
                    c.execute(
                        orders.update()
                        .where(orders.c.id == oid)
                        .values(state=State.SENT, sent_ts=t)
                    )
                    append_audit(c, t, "sent", {}, oid)
            if fail:
                self.m.rejects.labels(fail.rule).inc()
                self.m.orders.labels("rejected").inc()
                if fail.rule not in _NO_STREAK:
                    self._count_reject(t, f"risk:{fail.rule}")
            else:
                try:
                    self.venue.send(vo)
                    self.m.orders.labels("sent").inc()
                except VenueDisconnected:
                    self._link_lost(t)  # the order may or may not have reached the venue
                    self.m.orders.labels("unknown").inc()
            self.m.submit_latency.observe(time.perf_counter() - started)
            return self.get_order(oid), True

    def cancel(self, order_id: str) -> dict[str, Any]:
        with self.lock:
            o = self.get_order(order_id)
            if State(o["state"]) in TERMINAL:
                return o
            t = self.clock()
            try:
                self.venue.cancel(order_id)
                sent = True
            except VenueDisconnected:
                self._link_lost(t)
                sent = False
            with self.engine.begin() as c:
                append_audit(c, t, "cancel_requested", {"delivered": sent}, order_id)
            return {**self.get_order(order_id), "cancel_delivered": sent}

    # ---- venue messages -----------------------------------------------------------------
    def pump(self) -> None:
        """Drain venue messages and run the watchdogs. Called by the background loop."""
        with self.lock:
            t = self.clock()
            if not self.venue.connected:
                try:
                    self.venue.reconnect()
                except VenueDisconnected:
                    self.m.venue_up.set(0)
                    self._watchdogs(t)
                    return
                with self.engine.begin() as c:
                    append_audit(c, t, "venue_reconnected", {})
                self.reconcile()
            try:
                events, ticks = self.venue.poll()
            except VenueDisconnected:
                self._link_lost(t)
                events, ticks = [], []
            self.m.venue_up.set(1 if self.venue.connected else 0)
            lag = self.limits()["max_tick_lag_ms"]
            for tick in ticks:
                status = self.feed.on_tick(tick, t, lag)
                if status != "ok":
                    self.m.feed_issues.labels(status).inc()
                if status == "gap":
                    self._resync_feed(t)
            for ev in events:
                self.on_event(ev)
            if t - self.last_recon_ms >= self.s.recon_interval_ms:
                self.reconcile()
            self._watchdogs(t)

    def on_event(self, ev: VenueEvent) -> str:
        with self.lock:
            t = self.clock()
            with self.engine.begin() as c:
                row = c.execute(sa.select(orders).where(orders.c.id == ev.client_order_id)).first()
                if row is None:
                    self.m.events.labels(ev.kind, fsm.ANOMALY).inc()
                    append_audit(c, t, "venue_unknown_order", _ev(ev))
                    return fsm.ANOMALY
                cur = fsm.OrderState(
                    State(row.state), row.qty, row.cum_qty, frozenset(self._exec_ids(c, row.id))
                )
                new, outcome = fsm.apply(cur, ev)
                self.m.events.labels(ev.kind, outcome).inc()
                append_audit(
                    c,
                    t,
                    f"venue_{ev.kind.lower()}",
                    {**_ev(ev), "outcome": outcome, "from": cur.state, "to": new.state},
                    row.id,
                )
                if outcome != fsm.APPLIED:
                    return outcome
                c.execute(
                    orders.update()
                    .where(orders.c.id == row.id)
                    .values(state=new.state, cum_qty=new.cum_qty, updated_ts=t)
                )
                if ev.kind is Kind.FILL:
                    assert ev.exec_id is not None
                    self._book_fill(c, row, ev.exec_id, ev.qty, ev.price, ev.venue_ts, t)
            if ev.kind is Kind.REJECT:
                self._count_reject(t, f"venue:{ev.reason}")
            elif ev.kind is Kind.FILL:
                self.reject_streak = 0
            return outcome

    # ---- reconciliation -----------------------------------------------------------------
    def reconcile(self) -> dict[str, Any]:
        """Make internal orders and fills match the venue (the source of truth for what
        happened there) and flag anything that cannot be explained."""
        with self.lock:
            t = self.clock()
            self.last_recon_ms = t
            try:
                snap = self.venue.snapshot()
            except VenueDisconnected:
                self._link_lost(t)
                self.m.recon.labels("venue_down").inc()
                return {"ok": False, "diffs": [{"kind": "venue_down"}]}
            fixed: list[dict[str, Any]] = []
            flagged: list[dict[str, Any]] = []
            with self.engine.begin() as c:
                rows = list(c.execute(sa.select(orders).where(orders.c.sent_ts.is_not(None))))
                ours = {r.id for r in rows}
                for r in rows:
                    v = snap.orders.get(r.id)
                    have = self._exec_ids(c, r.id)
                    if v is None:
                        if State(r.state) in OPEN:  # never reached the venue
                            self._set(c, r.id, State.CANCELLED, r.cum_qty, t)
                            fixed.append({"kind": "not_at_venue", "order": r.id})
                        continue
                    for f in v.fills:
                        if f.exec_id not in have:
                            self._book_fill(c, r, f.exec_id, f.qty, f.price, f.venue_ts, t)
                            fixed.append(
                                {"kind": "missed_fill", "order": r.id, "exec_id": f.exec_id}
                            )
                    extra = have - {f.exec_id for f in v.fills}
                    if extra:
                        flagged.append(
                            {"kind": "fill_not_at_venue", "order": r.id, "exec_ids": sorted(extra)}
                        )
                    want = _venue_state(v.status, v.cum_qty)
                    if want != State(r.state) or v.cum_qty != r.cum_qty:
                        self._set(c, r.id, want, v.cum_qty, t)
                        fixed.append({"kind": "state", "order": r.id, "from": r.state, "to": want})
                for coid in snap.orders.keys() - ours:
                    flagged.append({"kind": "unknown_venue_order", "order": coid})
                pos = self._positions(c)
                for sym in set(pos) | set(snap.positions):
                    mine = pos.get(sym, Position()).net_qty
                    theirs = snap.positions.get(sym, 0)
                    if mine != theirs:
                        flagged.append(
                            {
                                "kind": "position_mismatch",
                                "symbol": sym,
                                "internal": mine,
                                "venue": theirs,
                            }
                        )
                ok = not flagged
                append_audit(c, t, "reconciliation", {"ok": ok, "fixed": fixed, "flagged": flagged})
            for d in fixed + flagged:
                self.m.recon_diffs.labels(d["kind"]).inc()
            for tick in snap.prices.values():
                if tick.symbol in self.feed.gapped or tick.symbol not in self.feed.last_price:
                    self.feed.resync(tick, t)
            self.recon_ok = ok
            self.m.recon.labels("clean" if ok else "flagged").inc()
            if flagged:
                log.warning("reconciliation_flagged", flagged=flagged)
            return {"ok": ok, "fixed": fixed, "flagged": flagged}

    # ---- kill switch --------------------------------------------------------------------
    def engage_kill(self, reason: str, source: str) -> dict[str, Any]:
        with self.lock:
            t = self.clock()
            r, src = reason[:64], source[:32]
            val = {"reason": r, "source": src, "ts": t}
            try:
                self.store.set_kill(val)
            except StoreError:
                pass  # the database copy below still halts trading
            self.kill_db = val
            with self.engine.begin() as c:
                self._save_kill(c, True, r, src, t)
                append_audit(c, t, "kill_engaged", val)
                open_ids = [
                    r.id
                    for r in c.execute(sa.select(orders.c.id).where(orders.c.state.in_(list(OPEN))))
                ]
            cancelled = []
            for oid in open_ids:
                try:
                    self.venue.cancel(oid)
                    cancelled.append(oid)
                except VenueDisconnected:
                    self._link_lost(t)
                    break
            with self.engine.begin() as c:
                append_audit(c, t, "kill_cancel_sent", {"orders": cancelled, "open": open_ids})
            self.m.kill.set(1)
            self.m.kill_events.labels(source, reason.split(":")[0]).inc()
            log.warning(
                "kill_switch_engaged", reason=reason, source=source, cancelled=len(cancelled)
            )
            return {"engaged": True, **val, "cancel_sent": cancelled}

    def release_kill(self, who: str) -> dict[str, Any]:
        with self.lock:
            t = self.clock()
            if not self.recon_ok:
                raise Conflict("reconciliation is not clean; refusing to resume trading")
            self.store.set_kill(None)  # StoreError propagates: we cannot confirm the release
            self.kill_db = None
            self.reject_streak = 0
            with self.engine.begin() as c:
                self._save_kill(c, False, "released", who, t)
                append_audit(c, t, "kill_released", {"by": who})
            self.m.kill.set(0)
            log.info("kill_switch_released", by=who)
            return {"engaged": False}

    # ---- internals ----------------------------------------------------------------------
    def _watchdogs(self, t: int) -> None:
        if self.kill_status() is not None:
            return
        lim = self.limits()
        for sym in self.symbols:
            age = self.feed.age_ms(sym, t)
            if age is not None:
                self.m.feed_age.labels(sym).set(age)
            if self.feed.seen_data and (age is None or age > lim["stale_kill_after_ms"]):
                self.engage_kill(f"stale_data:{sym}", "auto")
                return
        pnl = self.positions_view()["total_pnl"]
        if pnl <= -lim["max_loss"]:
            self.engage_kill(f"loss_limit:{pnl}", "auto")

    def _count_reject(self, t: int, why: str) -> None:
        self.reject_streak += 1
        lim = self.limits()
        if self.reject_streak >= lim["reject_streak"] and self.kill_status() is None:
            self.engage_kill(f"reject_streak:{self.reject_streak}:{why}", "auto")

    def _link_lost(self, t: int) -> None:
        self.recon_ok = False
        self.m.venue_up.set(0)
        with self.engine.begin() as c:
            sent = [
                r.id for r in c.execute(sa.select(orders.c.id).where(orders.c.state == State.SENT))
            ]
            if sent:
                c.execute(
                    orders.update()
                    .where(orders.c.id.in_(sent))
                    .values(state=State.UNKNOWN, updated_ts=t)
                )
            append_audit(c, t, "venue_link_lost", {"orders_marked_unknown": sent})

    def _resync_feed(self, t: int) -> None:
        try:
            snap = self.venue.snapshot()
        except VenueDisconnected:
            return  # stays gapped, so STALE_DATA blocks trading in that symbol
        for tick in snap.prices.values():
            if tick.symbol in self.feed.gapped:
                self.feed.resync(tick, t)

    def _book_fill(
        self, c: Connection, row: Any, exec_id: str, qty: int, price: int, venue_ts: int, t: int
    ) -> None:
        c.execute(
            fills.insert().values(
                exec_id=exec_id,
                order_id=row.id,
                symbol=row.symbol,
                side=row.side,
                qty=qty,
                price=price,
                venue_ts=venue_ts,
                recv_ts=t,
            )
        )
        cur = self._positions(c)
        n = apply_fill(cur.get(row.symbol, Position()), row.side, qty, price)
        vals = {"net_qty": n.net_qty, "cost": n.cost, "realized": n.realized}
        if row.symbol in cur:
            c.execute(positions.update().where(positions.c.symbol == row.symbol).values(**vals))
        else:
            c.execute(positions.insert().values(symbol=row.symbol, **vals))

    def _set(self, c: Connection, oid: str, st: State, cum: int, t: int) -> None:
        c.execute(
            orders.update().where(orders.c.id == oid).values(state=st, cum_qty=cum, updated_ts=t)
        )
        append_audit(c, t, "reconciled", {"state": st, "cum_qty": cum}, oid)

    def _save_kill(self, c: Connection, engaged: bool, reason: str, src: str, t: int) -> None:
        vals = {"engaged": engaged, "reason": reason, "source": src, "ts": t}
        if c.execute(sa.select(kill_state.c.id).where(kill_state.c.id == 1)).first():
            c.execute(kill_state.update().where(kill_state.c.id == 1).values(**vals))
        else:
            c.execute(kill_state.insert().values(id=1, **vals))

    @staticmethod
    def _exec_ids(c: Connection, oid: str) -> set[str]:
        return {r[0] for r in c.execute(sa.select(fills.c.exec_id).where(fills.c.order_id == oid))}

    @staticmethod
    def _positions(c: Connection) -> dict[str, Position]:
        return {
            r.symbol: Position(r.net_qty, r.cost, r.realized)
            for r in c.execute(sa.select(positions))
        }

    @staticmethod
    def _open_qty(c: Connection, symbol: str) -> tuple[int, int]:
        out = {"BUY": 0, "SELL": 0}
        q = (
            sa.select(orders.c.side, sa.func.sum(orders.c.qty - orders.c.cum_qty))
            .where(orders.c.symbol == symbol, orders.c.state.in_(list(OPEN)))
            .group_by(orders.c.side)
        )
        for side, rest in c.execute(q):
            out[side] = int(rest or 0)
        return out["BUY"], out["SELL"]

    def _exposure(self, c: Connection, pos: dict[str, Position]) -> int:
        """|position| at mark plus the notional of working orders' remaining quantity."""
        total = 0
        for sym, p in pos.items():
            mark = self.feed.last_price.get(sym, self.symbols.get(sym, 0))
            total += abs(p.net_qty) * mark
        q = sa.select(orders.c.symbol, orders.c.price, orders.c.qty - orders.c.cum_qty).where(
            orders.c.state.in_(list(OPEN))
        )
        for sym, px, rest in c.execute(q):
            total += int(rest) * (px or self.feed.last_price.get(sym, self.symbols.get(sym, 0)))
        return total


def _venue_state(status: str, cum: int) -> State:
    if status == "FILLED":
        return State.FILLED
    if status == "CANCELLED":
        return State.CANCELLED
    if status == "REJECTED":
        return State.REJECTED
    return State.PARTIAL if cum else State.ACKED


def _ev(ev: VenueEvent) -> dict[str, Any]:
    return {
        "kind": ev.kind,
        "exec_id": ev.exec_id,
        "qty": ev.qty,
        "price": ev.price,
        "venue_ts": ev.venue_ts,
        "reason": ev.reason,
    }


def _view(row: Any) -> dict[str, Any]:
    return {
        k: getattr(row, k)
        for k in (
            "id",
            "client_order_id",
            "symbol",
            "side",
            "type",
            "qty",
            "price",
            "state",
            "cum_qty",
            "reject_rule",
            "reject_detail",
            "created_ts",
            "updated_ts",
        )
    }
