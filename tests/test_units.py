"""Risk engine, position accounting and feed monitor in isolation."""

from __future__ import annotations

import dataclasses

from hypothesis import given, settings
from hypothesis import strategies as st

from tradeguard.config import Settings
from tradeguard.marketdata import FeedMonitor
from tradeguard.models import Tick, VenueOrder
from tradeguard.positions import Position, apply_fill
from tradeguard.risk import RiskContext, evaluate, first_failure

LIM = Settings().limits()
OK = RiskContext(
    store_ok=True,
    kill_engaged=False,
    kill_reason="",
    venue_connected=True,
    recon_ok=True,
    known_symbol=True,
    ref_price=10_000,
    feed_detail="",
    net_qty=0,
    open_buy_qty=0,
    open_sell_qty=0,
    total_notional=0,
    rate_count=1,
)


def rule(o: VenueOrder, **ctx: object) -> str | None:
    f = first_failure(evaluate(o, dataclasses.replace(OK, **ctx), LIM))  # type: ignore[arg-type]
    return f.rule if f else None


def order(qty: int = 10, price: int | None = 10_000, side: str = "BUY") -> VenueOrder:
    return VenueOrder("x", "SIM-A", side, "LIMIT" if price else "MARKET", qty, price)


def test_clean_order_passes() -> None:
    assert rule(order()) is None


def test_gates_in_priority_order() -> None:
    assert rule(order(), store_ok=False, kill_engaged=True) == "STORE_UNAVAILABLE"
    assert rule(order(), kill_engaged=True, venue_connected=False) == "KILL_SWITCH"
    assert rule(order(), venue_connected=False) == "VENUE_DOWN"
    assert rule(order(), recon_ok=False) == "RECON_PENDING"
    assert rule(order(), known_symbol=False) == "UNKNOWN_SYMBOL"
    assert rule(order(), ref_price=None, feed_detail="stale") == "STALE_DATA"


def test_limits() -> None:
    assert rule(order(qty=101)) == "MAX_ORDER_SIZE"
    assert rule(order(qty=100, price=10_100)) == "MAX_ORDER_NOTIONAL"
    assert rule(order(), net_qty=495) == "MAX_POSITION"
    assert rule(order(side="SELL"), net_qty=-480, open_sell_qty=15) == "MAX_POSITION"
    assert rule(order(), total_notional=4_950_000) == "MAX_TOTAL_NOTIONAL"
    assert rule(order(price=10_600)) == "PRICE_BAND"
    assert rule(order(price=10_500)) is None  # exactly on the band edge
    assert rule(order(), rate_count=21) == "RATE_LIMIT"


def test_market_order_uses_reference_price_for_notional() -> None:
    assert rule(order(qty=100, price=None), ref_price=10_001) == "MAX_ORDER_NOTIONAL"
    assert rule(order(qty=100, price=None)) is None


def test_all_limit_rules_are_reported() -> None:
    res = evaluate(order(qty=500, price=20_000), OK, LIM)
    failed = {r.rule for r in res if not r.passed}
    assert {"MAX_ORDER_SIZE", "MAX_ORDER_NOTIONAL", "PRICE_BAND"} <= failed


def test_position_round_trip_and_flip() -> None:
    p = apply_fill(Position(), "BUY", 10, 100)
    p = apply_fill(p, "SELL", 4, 110)
    assert p == Position(6, 600, 40)
    p = apply_fill(p, "SELL", 10, 90)  # close 6 (-60 realized), open short 4 at 90
    assert p == Position(-4, -360, -20)
    assert p.unrealized(80) == 40


trades = st.lists(
    st.tuples(st.sampled_from(["BUY", "SELL"]), st.integers(1, 50), st.integers(1, 1000)),
    max_size=30,
)


@settings(max_examples=300, deadline=None)
@given(trades)
def test_pnl_conservation(ts: list[tuple[str, int, int]]) -> None:
    """realized + unrealized at any mark == cash flow + position value (exact, integer)."""
    p, cash = Position(), 0
    for side, q, px in ts:
        p = apply_fill(p, side, q, px)
        cash += -q * px if side == "BUY" else q * px
    net = sum(q if s == "BUY" else -q for s, q, _ in ts)
    assert p.net_qty == net
    for mark in (1, 500, 1000):
        assert p.realized + p.unrealized(mark) == cash + net * mark


def test_feed_gap_and_resync() -> None:
    f = FeedMonitor(["A"])
    assert f.on_tick(Tick("A", 100, 1, 0), 10, 2000) == "ok"
    assert f.on_tick(Tick("A", 101, 3, 0), 20, 2000) == "gap"
    assert f.reference("A", 20, 3000)[0] is None
    f.resync(Tick("A", 102, 3, 0), 30)
    assert f.reference("A", 30, 3000) == (102, "")
    assert f.on_tick(Tick("A", 99, 2, 0), 40, 2000) == "out_of_order"


def test_feed_staleness_and_drift() -> None:
    f = FeedMonitor(["A"])
    # Constant venue clock offset of +5s is learned, not treated as lag.
    for i in range(1, 5):
        assert f.on_tick(Tick("A", 100, i, i * 100 + 5000), i * 100, 2000) == "ok"
    assert f.on_tick(Tick("A", 100, 5, 500 + 5000 - 3000), 500, 2000) == "old_tick"
    assert f.reference("A", 400 + 3001, 3000)[0] is None  # no fresh tick for > 3 s


def test_redis_store_round_trip_and_outage() -> None:
    import fakeredis
    import pytest

    from tradeguard.store import RedisStore, StoreError

    srv = fakeredis.FakeServer()
    s = RedisStore(fakeredis.FakeRedis(server=srv))
    assert s.get_kill() is None and s.get_overrides() == {}
    s.set_kill({"reason": "drill"})
    s.set_overrides({"max_order_qty": 7})
    assert s.get_kill() == {"reason": "drill"} and s.get_overrides() == {"max_order_qty": 7}
    assert [s.incr_window(1, 1500), s.incr_window(1, 1999), s.incr_window(1, 2000)] == [1, 2, 1]
    s.set_kill(None)
    assert s.get_kill() is None
    srv.connected = False
    with pytest.raises(StoreError):
        s.get_kill()
