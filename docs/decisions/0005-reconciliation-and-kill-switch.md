# 0005: Venue is the source of truth; reconcile, and halt when unsure

## Status
Accepted

## Context
After a disconnect or restart the service's view of orders and fills can be wrong.

## Decision
- On startup, reconnect and on a timer, `reconcile()` compares every sent order with the venue
  snapshot: missing fills are booked, states are corrected, orders the venue never saw are
  cancelled. Fills we have but the venue does not, and venue orders we do not know, are flagged and
  not auto-fixed.
- Until a reconciliation succeeds, the `RECON_PENDING` gate rejects new orders.
- The kill switch engages manually (admin token) or automatically on max loss, a streak of risk
  rejects, or a stale feed. Engaging cancels all open orders. Release is manual only.

## Consequences
The service prefers being flat and halted over being fast. Flagged diffs need a human.
