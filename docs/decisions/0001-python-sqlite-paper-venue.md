# 0001: Python + SQL database + an in-process paper venue

## Status
Accepted

## Context
The original plan was Go + Postgres + Redis with a testnet adapter for a real exchange. The goal of
the project is the control logic (state machine, risk gates, kill switch, reconciliation), and that
logic must be testable under faults that a real testnet cannot produce on demand.

## Decision
- Python 3.12, FastAPI, SQLAlchemy Core. SQLite by default, Postgres through the same code
  (`TRADEGUARD_DATABASE_URL`, psycopg driver installed).
- The only venue is `SimVenue`: a seeded, in-process paper exchange with fault injection (drop,
  duplicate, delay/reorder, reject, tick gaps, stalls, clock drift, disconnects). No real exchange
  connectivity, no API keys, no real money.
- Prices and notionals are integer minor units; no floats in money paths.

## Consequences
Every fault scenario is a deterministic unit test. Nothing here proves behaviour against a real
venue's quirks (rate limits, partial outages, message formats); a real adapter would need its own
contract tests against a testnet.
