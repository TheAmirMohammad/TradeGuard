"""Order state machine as a pure function. Every venue message is idempotent and order-tolerant.

Rules (see docs/decisions/0002-order-fsm.md):
* A FILL is identified by `exec_id`; a repeated exec_id is a duplicate and changes nothing.
* A fill may arrive before the ACK (reordering) or after a CANCEL_ACK (cancel/fill race).
  Fills never exceed order qty; an overfill is an anomaly, not applied, and flagged.
* ACK / REJECT / CANCEL_ACK that no longer make sense (order already moved on) are `stale`.
* FILLED and REJECTED are sticky; CANCELLED accepts late fills only.
"""

from __future__ import annotations

from dataclasses import dataclass, field, replace

from tradeguard.models import Kind, State, VenueEvent

APPLIED, DUPLICATE, STALE, ANOMALY = "applied", "duplicate", "stale", "anomaly"
_LIVE_FOR_FILL = {State.SENT, State.ACKED, State.PARTIAL, State.UNKNOWN, State.CANCELLED}


@dataclass(frozen=True)
class OrderState:
    state: State
    qty: int
    cum_qty: int = 0
    exec_ids: frozenset[str] = field(default_factory=frozenset)


def apply(o: OrderState, ev: VenueEvent) -> tuple[OrderState, str]:
    """Return (new_state, outcome). Never raises on bad input; bad input is an outcome."""
    if ev.kind is Kind.FILL:
        if ev.exec_id is None or ev.qty <= 0:
            return o, ANOMALY
        if ev.exec_id in o.exec_ids:
            return o, DUPLICATE
        if o.state not in _LIVE_FOR_FILL or o.cum_qty + ev.qty > o.qty:
            return o, ANOMALY
        cum = o.cum_qty + ev.qty
        if cum == o.qty:
            st = State.FILLED
        elif o.state is State.CANCELLED:
            st = State.CANCELLED
        else:
            st = State.PARTIAL
        return replace(o, state=st, cum_qty=cum, exec_ids=o.exec_ids | {ev.exec_id}), APPLIED
    if ev.kind is Kind.ACK:
        if o.state in (State.SENT, State.UNKNOWN):
            return replace(o, state=State.ACKED), APPLIED
        return o, STALE
    if ev.kind is Kind.REJECT:
        if o.state in (State.SENT, State.UNKNOWN):
            return replace(o, state=State.REJECTED), APPLIED
        if o.state is State.REJECTED:
            return o, DUPLICATE
        return o, ANOMALY  # venue rejecting an order it already acked/filled
    if ev.kind is Kind.CANCEL_ACK:
        if o.state in (State.SENT, State.ACKED, State.PARTIAL, State.UNKNOWN):
            return replace(o, state=State.CANCELLED), APPLIED
        return o, STALE
    return o, ANOMALY
