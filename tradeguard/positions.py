"""Integer position accounting: net quantity, signed cost basis, realized PnL.

`cost` is the signed cost basis of the open quantity (negative for shorts). Closing a slice
removes a proportional slice of cost with floor division, so realized PnL is exact to one minor
unit per closing fill. No floats anywhere.
"""

from __future__ import annotations

from typing import NamedTuple


class Position(NamedTuple):
    net_qty: int = 0
    cost: int = 0
    realized: int = 0

    def unrealized(self, mark: int) -> int:
        return self.net_qty * mark - self.cost


def apply_fill(p: Position, side: str, qty: int, price: int) -> Position:
    q = qty if side == "BUY" else -qty
    n, c, r = p
    if n == 0 or (n > 0) == (q > 0):
        return Position(n + q, c + q * price, r)
    s = 1 if n > 0 else -1
    closing = min(qty, abs(n))
    removed = c * closing // abs(n)
    r += s * price * closing - removed
    n2, c2 = n - s * closing, c - removed
    rest = qty - closing
    if rest:  # flipped through zero: the remainder opens a new position at the fill price
        n2 += -s * rest
        c2 += -s * rest * price
    return Position(n2, c2, r)
