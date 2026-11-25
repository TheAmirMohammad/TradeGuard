# 0003: Live controls in a state store that fails closed

## Status
Accepted

## Context
The kill switch, runtime limit overrides and the order rate window need to be shared and fast to
read. Redis is the usual tool, but Redis can be down.

## Decision
- `StateStore` protocol with `MemoryStore` (tests, single process) and `RedisStore`.
- Any store error makes the `STORE_UNAVAILABLE` risk gate fail: new orders are rejected.
- The kill switch is written to the store *and* to the database; either copy halts trading, so a
  Redis outage or flush cannot silently re-enable trading.

## Consequences
A Redis outage stops trading rather than trading blind. Rate limiting is a fixed 1 s window, which
allows a burst of up to 2x the limit across a window boundary.
