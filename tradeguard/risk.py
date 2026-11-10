"""Pre-trade risk engine: a separate module, pure given a context. No I/O, no clock.

Gate rules short-circuit (nothing else is meaningful if the system is halted or blind).
Limit rules all run, so the audit trail shows every limit an order would have broken.
The first failing rule names the rejection.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass

from tradeguard.models import VenueOrder


@dataclass(frozen=True)
class RuleResult:
    rule: str
    passed: bool
    detail: str = ""


@dataclass(frozen=True)
class RiskContext:
    store_ok: bool
    kill_engaged: bool
    kill_reason: str
    venue_connected: bool
    recon_ok: bool
    known_symbol: bool
    ref_price: int | None  # last fresh price; None when feed stale/gapped/never seen
    feed_detail: str
    net_qty: int  # current position in this symbol
    open_buy_qty: int  # remaining qty of working BUY orders in this symbol
    open_sell_qty: int
    total_notional: int  # sum over symbols of |net| * mark plus working order notional
    rate_count: int  # attempts in the current window including this one


def evaluate(o: VenueOrder, c: RiskContext, lim: dict[str, int]) -> list[RuleResult]:
    out: list[RuleResult] = []

    def gate(rule: str, ok: bool, detail: str = "") -> bool:
        out.append(RuleResult(rule, ok, "" if ok else detail))
        return ok

    if not gate("STORE_UNAVAILABLE", c.store_ok, "state store unreachable; failing closed"):
        return out
    if not gate("KILL_SWITCH", not c.kill_engaged, f"trading halted: {c.kill_reason}"):
        return out
    if not gate("VENUE_DOWN", c.venue_connected, "venue disconnected"):
        return out
    if not gate("RECON_PENDING", c.recon_ok, "reconciliation not yet clean"):
        return out
    if not gate("UNKNOWN_SYMBOL", c.known_symbol, f"symbol {o.symbol} not tradable"):
        return out
    if not gate("STALE_DATA", c.ref_price is not None, c.feed_detail):
        return out
    ref = c.ref_price or 0

    def rule(name: str, ok: bool, detail: str) -> None:
        out.append(RuleResult(name, ok, "" if ok else detail))

    rule(
        "MAX_ORDER_SIZE",
        o.qty <= lim["max_order_qty"],
        f"qty {o.qty} > max_order_qty {lim['max_order_qty']}",
    )
    px = o.price if o.price is not None else ref
    notional = o.qty * px
    rule(
        "MAX_ORDER_NOTIONAL",
        notional <= lim["max_order_notional"],
        f"notional {notional} > {lim['max_order_notional']}",
    )
    # Worst case: every working order on this side fills.
    signed = o.qty if o.side == "BUY" else -o.qty
    worst_long = c.net_qty + c.open_buy_qty + (signed if signed > 0 else 0)
    worst_short = c.net_qty - c.open_sell_qty + (signed if signed < 0 else 0)
    worst = max(abs(worst_long), abs(worst_short))
    rule(
        "MAX_POSITION",
        worst <= lim["max_position_qty"],
        f"worst-case position {worst} > max_position_qty {lim['max_position_qty']}",
    )
    rule(
        "MAX_TOTAL_NOTIONAL",
        c.total_notional + notional <= lim["max_total_notional"],
        f"exposure {c.total_notional + notional} > {lim['max_total_notional']}",
    )
    if o.price is not None:  # market orders carry no price to sanity-check
        dev_bps = abs(o.price - ref) * 10_000 // ref if ref else 10**9
        rule(
            "PRICE_BAND",
            dev_bps <= lim["price_band_bps"],
            f"limit price {o.price} is {dev_bps} bps from ref {ref}, band {lim['price_band_bps']}",
        )
    rule(
        "RATE_LIMIT",
        c.rate_count <= lim["rate_limit"],
        f"{c.rate_count} attempts this second > {lim['rate_limit']}",
    )
    return out


def first_failure(results: list[RuleResult]) -> RuleResult | None:
    return next((r for r in results if not r.passed), None)


def as_dicts(results: list[RuleResult]) -> list[dict[str, object]]:
    return [asdict(r) for r in results]
