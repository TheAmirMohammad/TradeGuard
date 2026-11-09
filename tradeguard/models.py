"""Shared value types. All prices are integer minor units (cents), all quantities integers.

Time is always UTC epoch milliseconds (int); no local time zones anywhere.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum


class State(StrEnum):
    NEW = "NEW"
    SENT = "SENT"
    ACKED = "ACKED"
    PARTIAL = "PARTIAL"
    FILLED = "FILLED"
    CANCELLED = "CANCELLED"
    REJECTED = "REJECTED"
    UNKNOWN = "UNKNOWN"  # in flight when the link dropped; unresolved until reconciled


TERMINAL = frozenset({State.FILLED, State.CANCELLED, State.REJECTED})
OPEN = frozenset({State.SENT, State.ACKED, State.PARTIAL, State.UNKNOWN})


class Kind(StrEnum):
    ACK = "ACK"
    REJECT = "REJECT"
    FILL = "FILL"
    CANCEL_ACK = "CANCEL_ACK"


@dataclass(frozen=True)
class VenueEvent:
    kind: Kind
    client_order_id: str
    venue_ts: int
    exec_id: str | None = None  # FILL only; globally unique, the idempotency key
    qty: int = 0
    price: int = 0
    reason: str = ""


@dataclass(frozen=True)
class Tick:
    symbol: str
    price: int
    seq: int  # per-symbol, consecutive; a jump means messages were lost
    venue_ts: int


@dataclass(frozen=True)
class VenueOrder:
    client_order_id: str
    symbol: str
    side: str  # BUY | SELL
    type: str  # LIMIT | MARKET
    qty: int
    price: int | None


@dataclass(frozen=True)
class VenueFill:
    exec_id: str
    qty: int
    price: int
    venue_ts: int


@dataclass(frozen=True)
class VenueOrderView:
    status: str  # ACCEPTED | REJECTED | CANCELLED | FILLED
    qty: int
    cum_qty: int
    fills: tuple[VenueFill, ...]
    side: str
    symbol: str


@dataclass(frozen=True)
class VenueSnapshot:
    orders: dict[str, VenueOrderView]
    positions: dict[str, int]
    prices: dict[str, Tick]
