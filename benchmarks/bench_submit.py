"""Measure in-process order submit latency (risk checks + persist + audit + paper venue send).

Run: uv run python benchmarks/bench_submit.py [N]
Uses a file-backed SQLite database in a temp dir and the in-memory state store.
"""

from __future__ import annotations

import statistics
import sys
import tempfile
import time
from pathlib import Path

from tradeguard.clock import FakeClock
from tradeguard.config import Settings
from tradeguard.db import make_engine
from tradeguard.service import OrderRequest, Service
from tradeguard.store import MemoryStore
from tradeguard.venue import SimVenue


def main(n: int) -> None:
    with tempfile.TemporaryDirectory() as d:
        db = f"sqlite:///{Path(d) / 'bench.db'}"
        clock = FakeClock()
        s = Settings(
            database_url=db,
            sim_state_path="",
            run_pump=False,
            rate_limit=10**9,
            max_total_notional=10**15,
            max_position_qty=10**9,
        )
        venue = SimVenue(s.symbol_map(), seed=7, clock=clock)
        svc = Service(s, make_engine(db), MemoryStore(), venue, clock)
        svc.reconcile()
        clock.advance(200)
        venue.step()
        svc.pump()
        lat = []
        rejected = 0
        for i in range(n):
            side = "BUY" if i % 2 == 0 else "SELL"
            px = venue.prices["SIM-A"] + (-50 if side == "BUY" else 50)  # passive, rests
            req = OrderRequest(f"b{i}", "SIM-A", side, "LIMIT", 1, px)
            t0 = time.perf_counter()
            o, _ = svc.submit(req)
            lat.append((time.perf_counter() - t0) * 1000)
            rejected += o["reject_rule"] is not None
            if i % 50 == 49:  # keep the feed fresh so the staleness gate does not trip
                clock.advance(200)
                venue.step()
                svc.pump()
        lat.sort()
        q = statistics.quantiles(lat, n=100)
        print(f"orders={n} rejected={rejected}")
        print(f"submit p50={q[49]:.3f}ms p95={q[94]:.3f}ms p99={q[98]:.3f}ms max={lat[-1]:.3f}ms")
        print(f"throughput={n / (sum(lat) / 1000):.0f} orders/s (serial)")


if __name__ == "__main__":
    main(int(sys.argv[1]) if len(sys.argv) > 1 else 2000)
