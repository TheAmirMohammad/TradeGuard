from __future__ import annotations

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

LIMIT_FIELDS = (
    "max_order_qty",
    "max_position_qty",
    "max_order_notional",
    "max_total_notional",
    "price_band_bps",
    "rate_limit",
    "max_loss",
    "reject_streak",
    "stale_after_ms",
    "stale_kill_after_ms",
    "max_tick_lag_ms",
)


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="TRADEGUARD_", env_file=".env", extra="ignore")

    database_url: str = "sqlite:///tradeguard.db"
    redis_url: str = ""  # empty: in-memory state store (tests, quick local run)
    admin_token: str = Field(default="")  # empty: admin endpoints disabled (fail closed)
    symbols: str = "SIM-A:10000,SIM-B:2500"  # name:start_price_in_cents
    sim_state_path: str = "sim_state.json"
    sim_seed: int = 7
    run_pump: bool = True
    pump_interval_s: float = 0.2
    recon_interval_ms: int = 5_000

    # Live limits (overridable at runtime through PUT /limits, stored in the state store)
    max_order_qty: int = 100
    max_position_qty: int = 500
    max_order_notional: int = 1_000_000  # minor units
    max_total_notional: int = 5_000_000
    price_band_bps: int = 500  # limit price must be within this many bps of the reference price
    rate_limit: int = 20  # order attempts per second
    max_loss: int = 100_000  # realized + unrealized loss that trips the kill switch
    reject_streak: int = 5
    stale_after_ms: int = 3_000  # block new orders
    stale_kill_after_ms: int = 10_000  # kill switch
    max_tick_lag_ms: int = 2_000  # tick older than this (exchange time, drift-corrected) is stale

    def symbol_map(self) -> dict[str, int]:
        out: dict[str, int] = {}
        for part in self.symbols.split(","):
            if part.strip():
                name, _, px = part.partition(":")
                out[name.strip()] = int(px)
        return out

    def limits(self) -> dict[str, int]:
        return {k: getattr(self, k) for k in LIMIT_FIELDS}
