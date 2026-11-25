# TradeGuard

[![CI](https://github.com/TheAmirMohammad/TradeGuard/actions/workflows/ci.yml/badge.svg)](https://github.com/TheAmirMohammad/TradeGuard/actions/workflows/ci.yml)

An execution and risk-control service for a trading strategy: order state machine, pre-trade risk
checks, kill switch, position/PnL accounting, crash recovery and reconciliation, against a
**simulated paper venue** that injects faults (dropped, duplicated and reordered messages, rejects,
tick gaps, stalls, clock drift, disconnects).

> **Paper trading simulator only. Not financial advice. Not for real funds.** There is no real
> exchange connectivity, no API keys and no real money anywhere in this repo.

## The problem

The hard part of automated trading is not the signal, it is the plumbing that must stay correct
when the venue misbehaves:

- a fill arrives twice, or before the order's ACK, or after the cancel was confirmed;
- the process dies between sending an order and recording the reply;
- the market-data feed goes quiet and limit checks run against a stale price;
- a burst of rejects or a loss means something is wrong and trading should stop *now*;
- Redis is down, so the kill-switch flag cannot be read.

Each of these is a test in this repo.

## Architecture

```mermaid
flowchart LR
    C[Client / strategy] -->|POST /orders<br/>client_order_id| API[FastAPI]
    Op[Operator] -->|kill switch, limits<br/>X-Admin-Token| API
    API --> S[Service]
    S --> R[Risk engine<br/>pure gates + limits]
    S --> F[Order FSM<br/>pure, idempotent]
    S --> P[Positions / PnL]
    S <-->|kill flag, overrides,<br/>rate window| ST[(State store<br/>Redis or memory)]
    S -->|orders, fills, positions,<br/>hash-chained audit| DB[(SQLite / Postgres)]
    S <-->|send / cancel / events / snapshot| V[SimVenue<br/>paper exchange + fault injection]
    V -->|ticks| M[Feed monitor<br/>gap / drift / staleness]
    M --> S
    S --> PR[/metrics/] --> G[Prometheus + Grafana]
```

- **Risk** (`tradeguard/risk.py`): gates `STORE_UNAVAILABLE`, `KILL_SWITCH`, `VENUE_DOWN`,
  `RECON_PENDING`, `UNKNOWN_SYMBOL`, `STALE_DATA`, then limits `MAX_ORDER_SIZE`,
  `MAX_ORDER_NOTIONAL`, `MAX_POSITION` (including open orders), `MAX_TOTAL_NOTIONAL`, `PRICE_BAND`,
  `RATE_LIMIT`. Every decision is in the audit log with the rule and the numbers.
- **FSM** (`tradeguard/fsm.py`, [ADR-0002](docs/decisions/0002-order-fsm.md)): `NEW → SENT →
  ACKED → PARTIAL → FILLED`, plus `CANCELLED`, `REJECTED` and `UNKNOWN`. Duplicates by `exec_id`
  are no-ops, overfills are flagged, never applied.
- **Kill switch**: manual, or automatic on max loss, a streak of rejects, or a feed stale for too
  long. Engaging cancels open orders. Stored in Redis *and* the database; release is manual.
- **Recovery** ([ADR-0005](docs/decisions/0005-reconciliation-and-kill-switch.md)): on start,
  orders left `SENT` become `UNKNOWN`; trading is blocked until reconciliation against the venue
  snapshot books missed fills and fixes states.
- **Audit** ([ADR-0004](docs/decisions/0004-hash-chained-audit.md)): append-only (DB triggers),
  hash-chained, verifiable through `GET /audit/verify`.

Prices and notionals are integers in minor units. Decisions: [docs/decisions](docs/decisions).

## Quickstart

```bash
uv sync
cp .env.example .env          # set TRADEGUARD_ADMIN_TOKEN
uv run tradeguard serve       # http://127.0.0.1:8000/docs

curl -s localhost:8000/healthz
curl -s -XPOST localhost:8000/orders -H 'content-type: application/json' \
  -d '{"client_order_id":"o1","symbol":"SIM-A","side":"BUY","type":"MARKET","qty":5}'
curl -s localhost:8000/positions
curl -s -XPOST localhost:8000/kill-switch -H 'X-Admin-Token: change-me' \
  -H 'content-type: application/json' -d '{"reason":"drill"}'
curl -s localhost:8000/audit/verify
```

With Docker (API + Redis + Prometheus + Grafana):

```bash
docker compose up --build     # API :8000, Prometheus :9090, Grafana :3000 (dashboard "TradeGuard")
```

Endpoints: `POST /orders`, `GET /orders/{id}`, `POST /orders/{id}/cancel`,
`GET /orders/{id}/audit`, `GET /positions`, `GET|POST|DELETE /kill-switch`, `GET|PUT /limits`,
`POST /reconcile`, `GET /audit/verify`, `GET /healthz`, `GET /metrics`. The spec is committed at
[docs/openapi.json](docs/openapi.json); a test fails if it drifts from the code.

## Tests

```bash
uv run pytest -q                                  # 56 tests
uv run ruff check . && uv run ruff format --check .
uv run mypy tradeguard
uv run tradeguard openapi --check
```

- `tests/test_fsm.py`: transition table plus Hypothesis property tests: random fill streams,
  duplicated and shuffled, never overfill, never double-count, converge to the same state.
- `tests/test_service.py`: risk limits, idempotent replays and 409 on a changed body, kill switch
  (manual, loss, reject streak, stale feed), positions and PnL, venue faults (drop/dup/reorder),
  disconnect and reconnect, link lost mid-send (`UNKNOWN` until reconciled), crash recovery from
  the on-disk database and venue state, store outage fails closed, audit tamper detection.
- `tests/test_api.py`: HTTP contract, admin auth, metrics, OpenAPI drift.

## Benchmark

```bash
uv run python benchmarks/bench_submit.py 2000
```

Serial in-process submits (risk checks + DB insert + audit rows + paper-venue send), file-backed
SQLite, in-memory state store. Measured on an Apple M2 Pro, Python 3.12.0, three runs:

| p50 | p95 | p99 | max | throughput |
|---|---|---|---|---|
| 1.94–1.98 ms | 2.40–2.48 ms | 2.67–2.74 ms | 7.9–8.3 ms | 513–521 orders/s |

This is not an HTTP benchmark and does not include Redis or Postgres round trips.

## Limitations

- **Paper trading simulator only, not financial advice, not for real funds.** The venue is a
  random-walk simulator; fills, liquidity and latency are not realistic.
- Single process: one global lock serialises submits and venue events. Fine for one strategy, not
  for many.
- Rate limit is a fixed 1-second window (up to 2x burst across a boundary).
- The audit chain detects edits after the triggers are dropped, but not a full rewrite of the chain;
  the head hash is not anchored anywhere external.
- Postgres and Redis paths are written and the Redis store is tested with fakeredis, but CI runs
  against SQLite; the Docker image and compose stack were not run while writing this.
- Admin auth is one shared token.

## What I would do next

- A real venue adapter behind the same interface, with contract tests against an exchange
  testnet, never mainnet.
- Run the test suite against Postgres and Redis in CI (service containers).
- Per-account locks and an async venue loop instead of the global lock.
- Anchor the audit head hash periodically (e.g. to object storage with retention lock).
- Load test the HTTP path with k6 and publish those numbers next to the in-process ones.

## License

MIT, see [LICENSE](LICENSE).
