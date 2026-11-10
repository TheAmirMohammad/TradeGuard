"""Schema and the append-only, hash-chained audit log (ADR-0004)."""

from __future__ import annotations

import hashlib
import json
from typing import Any

import sqlalchemy as sa
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.pool import StaticPool

md = sa.MetaData()

orders = sa.Table(
    "orders",
    md,
    sa.Column("id", sa.String(32), primary_key=True),
    sa.Column("client_order_id", sa.String(64), nullable=False, unique=True),
    sa.Column("request_hash", sa.String(64), nullable=False),
    sa.Column("symbol", sa.String(32), nullable=False),
    sa.Column("side", sa.String(4), nullable=False),
    sa.Column("type", sa.String(6), nullable=False),
    sa.Column("qty", sa.BigInteger, nullable=False),
    sa.Column("price", sa.BigInteger),
    sa.Column("state", sa.String(12), nullable=False),
    sa.Column("cum_qty", sa.BigInteger, nullable=False, default=0),
    sa.Column("reject_rule", sa.String(32)),
    sa.Column("reject_detail", sa.Text),
    sa.Column("created_ts", sa.BigInteger, nullable=False),
    sa.Column("updated_ts", sa.BigInteger, nullable=False),
    sa.Column("sent_ts", sa.BigInteger),
)
fills = sa.Table(
    "fills",
    md,
    sa.Column("exec_id", sa.String(96), primary_key=True),  # idempotency key
    sa.Column("order_id", sa.String(32), sa.ForeignKey("orders.id"), nullable=False, index=True),
    sa.Column("symbol", sa.String(32), nullable=False),
    sa.Column("side", sa.String(4), nullable=False),
    sa.Column("qty", sa.BigInteger, nullable=False),
    sa.Column("price", sa.BigInteger, nullable=False),
    sa.Column("venue_ts", sa.BigInteger, nullable=False),
    sa.Column("recv_ts", sa.BigInteger, nullable=False),
)
positions = sa.Table(
    "positions",
    md,
    sa.Column("symbol", sa.String(32), primary_key=True),
    sa.Column("net_qty", sa.BigInteger, nullable=False),
    sa.Column("cost", sa.BigInteger, nullable=False),
    sa.Column("realized", sa.BigInteger, nullable=False),
)
kill_state = sa.Table(
    "kill_state",
    md,
    sa.Column("id", sa.Integer, primary_key=True),
    sa.Column("engaged", sa.Boolean, nullable=False),
    sa.Column("reason", sa.String(64), nullable=False),
    sa.Column("source", sa.String(32), nullable=False),
    sa.Column("ts", sa.BigInteger, nullable=False),
)
audit = sa.Table(
    "audit",
    md,
    sa.Column("id", sa.Integer, primary_key=True, autoincrement=True),
    sa.Column("ts", sa.BigInteger, nullable=False),
    sa.Column("order_id", sa.String(32), index=True),
    sa.Column("kind", sa.String(32), nullable=False),
    sa.Column("payload", sa.Text, nullable=False),
    sa.Column("prev_hash", sa.String(64), nullable=False),
    sa.Column("hash", sa.String(64), nullable=False),
)

GENESIS = "0" * 64


def make_engine(url: str) -> Engine:
    if url.startswith("sqlite"):
        kw: dict[str, Any] = {"connect_args": {"check_same_thread": False}}
        if url in ("sqlite://", "sqlite:///:memory:"):
            kw["poolclass"] = StaticPool
        return sa.create_engine(url, **kw)
    return sa.create_engine(url, pool_pre_ping=True)


_PG_FN = """
CREATE OR REPLACE FUNCTION audit_immutable() RETURNS trigger AS $$
BEGIN RAISE EXCEPTION 'audit is append-only'; END; $$ LANGUAGE plpgsql;
"""


def init_schema(engine: Engine) -> None:
    md.create_all(engine)
    with engine.begin() as c:
        if engine.dialect.name == "sqlite":
            for op in ("UPDATE", "DELETE"):
                c.exec_driver_sql(
                    f"CREATE TRIGGER IF NOT EXISTS audit_no_{op.lower()} BEFORE {op} ON audit "
                    "BEGIN SELECT RAISE(ABORT, 'audit is append-only'); END;"
                )
        elif engine.dialect.name == "postgresql":
            c.exec_driver_sql(_PG_FN)
            c.exec_driver_sql("DROP TRIGGER IF EXISTS audit_immutable_t ON audit")
            c.exec_driver_sql(
                "CREATE TRIGGER audit_immutable_t BEFORE UPDATE OR DELETE ON audit "
                "FOR EACH ROW EXECUTE FUNCTION audit_immutable()"
            )


def _digest(prev: str, ts: int, order_id: str | None, kind: str, payload: str) -> str:
    return hashlib.sha256(f"{prev}|{ts}|{order_id or ''}|{kind}|{payload}".encode()).hexdigest()


def append_audit(
    conn: Connection, ts: int, kind: str, payload: dict[str, Any], order_id: str | None = None
) -> None:
    """Append one chained row. Callers hold the service lock, so the chain has one writer."""
    prev = conn.execute(sa.select(audit.c.hash).order_by(audit.c.id.desc()).limit(1)).scalar()
    prev = prev or GENESIS
    body = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    conn.execute(
        audit.insert().values(
            ts=ts,
            order_id=order_id,
            kind=kind,
            payload=body,
            prev_hash=prev,
            hash=_digest(prev, ts, order_id, kind, body),
        )
    )


def verify_chain(conn: Connection) -> tuple[bool, int | None]:
    """Recompute the chain. Returns (ok, first_bad_row_id)."""
    prev = GENESIS
    for r in conn.execute(sa.select(audit).order_by(audit.c.id)):
        if r.prev_hash != prev or r.hash != _digest(prev, r.ts, r.order_id, r.kind, r.payload):
            return False, r.id
        prev = r.hash
    return True, None
