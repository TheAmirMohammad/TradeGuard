"""Order state machine: transitions, idempotency, and order-independence (property tests)."""

from __future__ import annotations

import itertools

from hypothesis import given, settings
from hypothesis import strategies as st

from tradeguard import fsm
from tradeguard.models import TERMINAL, Kind, State, VenueEvent


def ev(kind: Kind, exec_id: str | None = None, qty: int = 0) -> VenueEvent:
    return VenueEvent(kind, "o1", 0, exec_id, qty, 100)


def run(events: list[VenueEvent], qty: int = 10) -> fsm.OrderState:
    s = fsm.OrderState(State.SENT, qty)
    for e in events:
        s, _ = fsm.apply(s, e)
    return s


def test_happy_path() -> None:
    s = fsm.OrderState(State.SENT, 10)
    s, o = fsm.apply(s, ev(Kind.ACK))
    assert (s.state, o) == (State.ACKED, fsm.APPLIED)
    s, _ = fsm.apply(s, ev(Kind.FILL, "e1", 4))
    assert (s.state, s.cum_qty) == (State.PARTIAL, 4)
    s, _ = fsm.apply(s, ev(Kind.FILL, "e2", 6))
    assert (s.state, s.cum_qty) == (State.FILLED, 10)


def test_duplicate_fill_is_ignored() -> None:
    s = run([ev(Kind.ACK), ev(Kind.FILL, "e1", 4)])
    s2, o = fsm.apply(s, ev(Kind.FILL, "e1", 4))
    assert o == fsm.DUPLICATE and s2 == s


def test_overfill_is_anomaly_not_applied() -> None:
    s = run([ev(Kind.FILL, "e1", 8)])
    s2, o = fsm.apply(s, ev(Kind.FILL, "e2", 5))
    assert o == fsm.ANOMALY and s2.cum_qty == 8


def test_fill_before_ack_and_late_ack_is_stale() -> None:
    s = run([ev(Kind.FILL, "e1", 10)])
    assert s.state is State.FILLED
    _, o = fsm.apply(s, ev(Kind.ACK))
    assert o == fsm.STALE


def test_fill_after_cancel_is_kept() -> None:
    # A fill can race the cancel; money changed hands, so it must be booked.
    s = run([ev(Kind.ACK), ev(Kind.CANCEL_ACK), ev(Kind.FILL, "e1", 3)])
    assert (s.state, s.cum_qty) == (State.CANCELLED, 3)


def test_reject_after_fill_is_anomaly() -> None:
    s = run([ev(Kind.FILL, "e1", 3)])
    _, o = fsm.apply(s, ev(Kind.REJECT))
    assert o == fsm.ANOMALY


def test_terminal_states_never_reopen() -> None:
    for kinds in itertools.product(list(Kind), repeat=3):
        s = run([ev(Kind.REJECT)])
        for k in kinds:
            s, _ = fsm.apply(s, ev(k, "x", 1) if k is Kind.FILL else ev(k))
        assert s.state is State.REJECTED and s.cum_qty == 0


fills = st.lists(st.integers(1, 5), min_size=1, max_size=6)


@settings(max_examples=300, deadline=None)
@given(fills, st.randoms(use_true_random=False), st.integers(0, 3))
def test_any_delivery_order_with_duplicates_converges(qs: list[int], rnd, dups: int) -> None:
    """Same set of messages, any order, any duplicates: same cum_qty and booked exec ids."""
    total = sum(qs)
    msgs = [ev(Kind.ACK)] + [ev(Kind.FILL, f"e{i}", q) for i, q in enumerate(qs)]
    msgs += [rnd.choice(msgs) for _ in range(dups)]
    shuffled = msgs[:]
    rnd.shuffle(shuffled)
    a, b = run(msgs, total), run(shuffled, total)
    assert a.cum_qty == b.cum_qty == total
    assert a.exec_ids == b.exec_ids
    assert a.state is b.state is State.FILLED


@settings(max_examples=300, deadline=None)
@given(
    st.lists(
        st.tuples(st.sampled_from(list(Kind)), st.integers(0, 4), st.integers(-1, 6)), max_size=20
    )
)
def test_invariants_hold_for_arbitrary_streams(stream: list[tuple[Kind, int, int]]) -> None:
    s = fsm.OrderState(State.SENT, 10)
    for kind, eid, q in stream:
        prev = s
        s, outcome = fsm.apply(s, ev(kind, f"e{eid}", q))
        assert 0 <= s.cum_qty <= s.qty
        assert s.cum_qty >= prev.cum_qty  # fills are never un-booked
        assert outcome in (fsm.APPLIED, fsm.DUPLICATE, fsm.STALE, fsm.ANOMALY)
        if outcome != fsm.APPLIED:
            assert s == prev
        if prev.state in TERMINAL and prev.state is not State.CANCELLED:
            assert s.state is prev.state
        if s.state is State.FILLED:
            assert s.cum_qty == s.qty
