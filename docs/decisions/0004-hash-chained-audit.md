# 0004: Append-only, hash-chained audit log

## Status
Accepted

## Context
After an incident we need to know exactly which order did what and why it was allowed or rejected,
and to notice if that record was edited.

## Decision
- Every risk decision, state transition, fill, kill-switch change, venue link change and reconciliation
  is an `audit` row in the same transaction as the change it describes.
- Each row stores `sha256(prev_hash + payload)`. `GET /audit/verify` recomputes the chain.
- Database triggers (SQLite and Postgres) reject UPDATE and DELETE on `audit`.

## Consequences
Tampering by someone who can drop the triggers is detected by the chain, not prevented (tested). A
writer who rewrites the whole chain from the edited row onward is not detected; anchoring the head
hash externally would close that.
