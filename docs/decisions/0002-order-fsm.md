# 0002: Order state machine is a pure, idempotent function

## Status
Accepted

## Context
Venue messages can be duplicated, reordered, delayed or lost. Fills can race cancels. A process can
crash between sending an order and recording the reply.

## Decision
- `fsm.apply(order, event) -> (order, outcome)` is pure; outcome is `applied`, `duplicate`,
  `stale` or `anomaly`. It never raises on bad input.
- Fills are keyed by `exec_id`; a repeated id changes nothing. Fills may arrive before the ACK and
  after a CANCEL_ACK. Cumulative qty can never exceed order qty: an overfill is an anomaly, not
  applied, and is flagged.
- FILLED and REJECTED are sticky. CANCELLED accepts late fills only.
- An order whose send outcome is unknown (link lost mid-send, or SENT at restart) goes to `UNKNOWN`
  and trading is blocked until reconciliation resolves it.
- Client requests are idempotent on `client_order_id`: the same body returns the stored order, a
  different body under the same id is a 409.

## Consequences
Property tests (Hypothesis) drive random duplicated/shuffled event streams and check the
invariants. The price of purity is that the service has to load and store the order around every
event.
