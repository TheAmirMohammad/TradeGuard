"""Market-data health: sequence gaps, exchange timestamps, clock drift, staleness.

Staleness uses local receive time (immune to a drifting exchange clock). Separately, each tick's
exchange timestamp is compared to a drift-corrected clock: offset = min over a window of
(local_now - venue_ts), the standard min-filter estimate of clock offset plus minimum latency.
A tick whose lag beyond that offset exceeds max_tick_lag_ms is old data and does not count as
fresh, even though it just arrived.
"""

from __future__ import annotations

from collections import deque

from tradeguard.models import Tick


class FeedMonitor:
    def __init__(self, symbols: list[str], window: int = 64) -> None:
        self.last_price: dict[str, int] = {}
        self.last_seq: dict[str, int] = {}
        self.last_fresh_ms: dict[str, int] = {}  # local time of last *fresh* tick
        self.gapped: set[str] = set()
        self._diffs: dict[str, deque[int]] = {s: deque(maxlen=window) for s in symbols}
        self.counters = {"gap": 0, "out_of_order": 0, "old_tick": 0}
        self.seen_data = False

    def on_tick(self, t: Tick, now_ms: int, max_lag_ms: int) -> str:
        """Returns one of: ok, gap, out_of_order, old_tick."""
        if t.symbol not in self._diffs:
            return "out_of_order"
        last = self.last_seq.get(t.symbol)
        if last is not None and t.seq <= last:
            self.counters["out_of_order"] += 1
            return "out_of_order"
        status = "ok"
        if last is not None and t.seq != last + 1:
            self.gapped.add(t.symbol)
            self.counters["gap"] += 1
            status = "gap"
        self.last_seq[t.symbol] = t.seq
        d = self._diffs[t.symbol]
        d.append(now_ms - t.venue_ts)
        lag = (now_ms - t.venue_ts) - min(d)
        if lag > max_lag_ms:
            self.counters["old_tick"] += 1
            return "old_tick"
        self.last_price[t.symbol] = t.price
        self.last_fresh_ms[t.symbol] = now_ms
        self.seen_data = True
        return status

    def resync(self, t: Tick, now_ms: int) -> None:
        """Adopt a snapshot price/seq after a gap (the gap is closed by authoritative state)."""
        self.last_seq[t.symbol] = t.seq
        self.last_price[t.symbol] = t.price
        self.last_fresh_ms[t.symbol] = now_ms
        self.gapped.discard(t.symbol)

    def age_ms(self, symbol: str, now_ms: int) -> int | None:
        ts = self.last_fresh_ms.get(symbol)
        return None if ts is None else now_ms - ts

    def reference(self, symbol: str, now_ms: int, stale_after_ms: int) -> tuple[int | None, str]:
        """Reference price for risk checks, or (None, why) when we must not trade on it."""
        if symbol in self.gapped:
            return None, f"{symbol}: sequence gap, awaiting resync"
        age = self.age_ms(symbol, now_ms)
        if age is None:
            return None, f"{symbol}: no market data yet"
        if age > stale_after_ms:
            return None, f"{symbol}: data stale {age} ms > {stale_after_ms} ms"
        return self.last_price[symbol], ""
