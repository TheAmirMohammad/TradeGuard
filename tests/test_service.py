"""Service behaviour: idempotency, kill switch, failure injection, reconciliation, recovery."""

from __future__ import annotations

import pytest
import sqlalchemy as sa

from tradeguard.db import audit, make_engine, verify_chain
from tradeguard.models import OPEN, State
from tradeguard.service import Conflict
from tradeguard.store import StoreError
from tradeguard.venue import Faults, VenueDisconnected


def test_order_fills_and_books_position(h) -> None:
    o = h.order("c1", qty=5)
    assert o["state"] == "SENT"
    h.step(5)
    o = h.svc.get_order(o["id"])
    assert o["state"] == "FILLED" and o["cum_qty"] == 5
    pos = {p["symbol"]: p for p in h.svc.positions_view()["positions"]}
    assert pos["SIM-A"]["net_qty"] == 5


def test_idempotent_submit_and_conflict(h) -> None:
    a = h.order("same", qty=3, price=10_050)
    b = h.order("same", qty=3, price=10_050)
    assert a["id"] == b["id"]
    with pytest.raises(Conflict):
        h.order("same", qty=4, price=10_050)
    assert len(h.venue.orders) == 1  # the replay never reached the venue twice


def test_risk_rejection_is_persisted_and_audited(h) -> None:
    o = h.order("big", qty=1000)
    assert (o["state"], o["reject_rule"]) == ("REJECTED", "MAX_ORDER_SIZE")
    kinds = [a["kind"] for a in h.svc.audit_trail(o["id"])]
    assert kinds == ["risk_check", "rejected"]
    assert o["id"] not in h.venue.orders


def test_rate_limit(harness) -> None:
    hh = harness(rate_limit=3, reject_streak=100)
    states = [hh.order(f"r{i}", qty=1)["reject_rule"] for i in range(5)]
    assert states == [None, None, None, "RATE_LIMIT", "RATE_LIMIT"]


def test_manual_kill_cancels_open_orders_and_blocks(h) -> None:
    o = h.order("far", qty=5, price=h.venue.prices["SIM-A"] - 400)  # rests, unlikely to fill
    h.svc.engage_kill("manual:test", "operator")
    h.step(2)
    assert h.svc.get_order(o["id"])["state"] in ("CANCELLED", "FILLED")
    assert h.order("after", qty=1)["reject_rule"] == "KILL_SWITCH"
    h.svc.release_kill("operator")
    assert h.order("resumed", qty=1)["reject_rule"] is None


def test_reject_streak_trips_kill(harness) -> None:
    hh = harness(reject_streak=3)
    for i in range(3):
        hh.order(f"bad{i}", qty=10_000)
    k = hh.svc.kill_status()
    assert k is not None and k["reason"].startswith("reject_streak")


def test_venue_rejects_count_toward_streak(harness) -> None:
    hh = harness(faults=Faults(reject_p=1.0), reject_streak=2)
    hh.order("v1", qty=1)
    hh.order("v2", qty=1)
    hh.step(1)
    assert hh.svc.kill_status() is not None


def test_stale_feed_blocks_then_kills(harness) -> None:
    hh = harness(faults=Faults(), stale_after_ms=1000, stale_kill_after_ms=3000)
    hh.venue.faults.stall = True
    hh.step(6)  # 1.2 s without ticks
    assert hh.order("s1", qty=1)["reject_rule"] == "STALE_DATA"
    assert hh.svc.kill_status() is None
    hh.step(10)
    k = hh.svc.kill_status()
    assert k is not None and k["reason"].startswith("stale_data")


def test_loss_limit_trips_kill(harness) -> None:
    hh = harness(max_loss=50)
    hh.order("l1", qty=50, type_="MARKET")
    hh.step(1)
    for _ in range(200):
        if hh.svc.kill_status():
            break
        hh.venue.prices["SIM-A"] -= 20
        hh.step(1)
    k = hh.svc.kill_status()
    assert k is not None and k["reason"].startswith("loss_limit")


def test_store_outage_fails_closed(h) -> None:
    def boom(*a, **k):
        raise StoreError("down")

    h.store.incr_window = boom  # type: ignore[method-assign]
    assert h.order("x", qty=1)["reject_rule"] == "STORE_UNAVAILABLE"


def test_release_refused_until_reconciled(h) -> None:
    h.svc.engage_kill("manual:t", "operator")
    h.svc.recon_ok = False
    with pytest.raises(Conflict):
        h.svc.release_kill("operator")


@pytest.mark.parametrize(
    "seed_faults",
    [
        Faults(drop_p=0.3),
        Faults(dup_p=0.5),
        Faults(max_delay=4),
        Faults(drop_p=0.2, dup_p=0.3, max_delay=3, reject_p=0.1),
    ],
)
def test_faulty_link_converges_after_reconciliation(harness, seed_faults) -> None:
    """Lost, duplicated and reordered venue messages: after reconciliation the books match."""
    hh = harness(
        faults=seed_faults,
        reject_streak=10**6,
        rate_limit=10**6,
        max_position_qty=10**6,
        max_total_notional=10**12,
    )
    for i in range(40):
        side = "BUY" if i % 3 else "SELL"
        hh.order(f"f{i}", side=side, qty=1 + i % 7)
        hh.step(1)
    hh.step(10)
    res = hh.svc.reconcile()
    assert res["ok"], res["flagged"]
    snap = hh.venue.snapshot()
    with hh.svc.engine.connect() as c:
        for oid, v in snap.orders.items():
            st, cum = c.execute(
                sa.text("select state, cum_qty from orders where id=:i"), {"i": oid}
            ).one()
            assert cum == v.cum_qty
        n_fills = c.execute(sa.text("select count(*) from fills")).scalar()
        assert n_fills == sum(len(v.fills) for v in snap.orders.values())
    for p in hh.svc.positions_view()["positions"]:
        assert p["net_qty"] == snap.positions.get(p["symbol"], 0)
    with hh.svc.engine.connect() as c:
        assert verify_chain(c) == (True, None)


def test_disconnect_blocks_then_reconnect_reconciles(h) -> None:
    h.venue.disconnect()
    assert h.order("d1", qty=1)["reject_rule"] == "VENUE_DOWN"
    h.step(1)  # reconnect attempt fails, still down
    assert not h.venue.connected
    h.venue.restore_link()
    h.step(1)  # reconnects, reconciles
    assert h.venue.connected and h.svc.recon_ok
    assert h.order("d2", qty=1)["reject_rule"] is None


def test_send_lost_mid_flight_is_unknown_until_reconciled(h) -> None:
    def drop(_order):
        h.venue.disconnect()
        raise VenueDisconnected("mid-send")

    real_send = h.venue.send
    h.venue.send = drop  # type: ignore[method-assign]
    o = h.order("d2", qty=1)
    assert o["state"] == "UNKNOWN" and not h.svc.recon_ok
    h.venue.send = real_send  # type: ignore[method-assign]
    h.venue.restore_link()
    h.step(1)
    assert h.svc.get_order(o["id"])["state"] == "CANCELLED"  # it never reached the venue
    assert h.svc.recon_ok


def test_crash_recovery_from_disk(tmp_path, harness) -> None:
    db = f"sqlite:///{tmp_path}/tg.db"
    state = str(tmp_path / "sim.json")
    hh = harness(db=db, state=state, faults=Faults(drop_p=1.0))  # every venue message lost
    ids = [hh.order(f"k{i}", qty=2)["id"] for i in range(3)]
    hh.step(5)
    assert all(hh.svc.get_order(i)["state"] == "SENT" for i in ids)
    hh.svc.engage_kill("manual:before-crash", "operator")
    del hh  # "crash": no shutdown hook runs

    h2 = harness(db=db, state=state)  # new process, same disk
    assert h2.svc.kill_status() is not None  # kill switch survives restart via the DB copy
    for i in ids:
        o = h2.svc.get_order(i)
        assert o["state"] in ("FILLED", "CANCELLED") and o["state"] not in OPEN
    snap = h2.venue.snapshot()
    pos = {p["symbol"]: p["net_qty"] for p in h2.svc.positions_view()["positions"]}
    assert pos["SIM-A"] == snap.positions["SIM-A"]
    with h2.svc.engine.connect() as c:
        kinds = [r[0] for r in c.execute(sa.select(audit.c.kind))]
    assert "startup" in kinds and "reconciliation" in kinds


def test_audit_tamper_detected(h) -> None:
    h.order("t1", qty=1)
    with pytest.raises(sa.exc.IntegrityError, match="append-only"), h.svc.engine.begin() as c:
        c.execute(audit.update().where(audit.c.id == 2).values(payload='{"forged":true}'))
    with h.svc.engine.begin() as c:  # an attacker with DDL rights drops the guard
        c.execute(sa.text("DROP TRIGGER audit_no_update"))
        c.execute(audit.update().where(audit.c.id == 2).values(payload='{"forged":true}'))
    with h.svc.engine.connect() as c:
        assert verify_chain(c) == (False, 2)


def test_unknown_venue_order_is_flagged(h) -> None:
    from tradeguard.models import VenueOrder

    h.venue.send(VenueOrder("ghost", "SIM-A", "BUY", "MARKET", 1, None))
    res = h.svc.reconcile()
    assert not res["ok"]
    assert {d["kind"] for d in res["flagged"]} >= {"unknown_venue_order"}
    assert h.order("blocked", qty=1)["reject_rule"] == "RECON_PENDING"


def test_unrelated_engine(tmp_path) -> None:
    # make_engine works for a file URL (used by docker/compose).
    e = make_engine(f"sqlite:///{tmp_path}/x.db")
    assert e.dialect.name == "sqlite"


def test_states_after_many_steps_are_consistent(h) -> None:
    for i in range(20):
        h.order(f"m{i}", qty=1 + i % 3)
        h.step(1)
    h.step(5)
    with h.svc.engine.connect() as c:
        for st, qty, cum in c.execute(sa.text("select state, qty, cum_qty from orders")):
            assert 0 <= cum <= qty
            if st == State.FILLED:
                assert cum == qty
