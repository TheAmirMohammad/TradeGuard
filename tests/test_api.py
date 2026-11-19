"""HTTP contract: validation, auth, idempotent replay, metrics, OpenAPI drift."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from tradeguard.api import create_app
from tradeguard.cli import openapi_json

ADMIN = {"X-Admin-Token": "test-token"}


@pytest.fixture
def client(h) -> Iterator[TestClient]:
    app = create_app(h.svc, h.venue, h.settings)
    with TestClient(app) as c:
        c.h = h  # type: ignore[attr-defined]
        yield c


def body(coid: str = "a1", **kw: object) -> dict[str, object]:
    return {
        "client_order_id": coid,
        "symbol": "SIM-A",
        "side": "BUY",
        "type": "LIMIT",
        "qty": 2,
        "price": 10_050,
        **kw,
    }


def test_healthz(client) -> None:
    assert client.get("/healthz").json()["status"] == "ok"


def test_submit_replay_conflict(client) -> None:
    r = client.post("/orders", json=body())
    assert r.status_code == 201
    r2 = client.post("/orders", json=body())
    assert r2.status_code == 200 and r2.json()["id"] == r.json()["id"]
    assert client.post("/orders", json=body(qty=3)).status_code == 409
    oid = r.json()["id"]
    assert client.get(f"/orders/{oid}").json()["client_order_id"] == "a1"
    assert [a["kind"] for a in client.get(f"/orders/{oid}/audit").json()][:2] == [
        "risk_check",
        "sent",
    ]


@pytest.mark.parametrize(
    "bad",
    [
        {"qty": 0},
        {"qty": -1},
        {"side": "HOLD"},
        {"price": None},
        {"type": "MARKET"},
        {"client_order_id": "has space"},
        {"price": 0},
    ],
)
def test_validation(client, bad) -> None:
    assert client.post("/orders", json=body(**bad)).status_code == 422


def test_rejection_is_200_level_with_reason(client) -> None:
    r = client.post("/orders", json=body(qty=5000))
    assert r.status_code == 201 and r.json()["reject_rule"] == "MAX_ORDER_SIZE"


def test_admin_auth(client) -> None:
    assert client.post("/kill-switch", json={"reason": "x"}).status_code == 401
    assert (
        client.post(
            "/kill-switch", json={"reason": "x"}, headers={"X-Admin-Token": "wrong"}
        ).status_code
        == 401
    )
    assert client.post("/kill-switch", json={"reason": "x"}, headers=ADMIN).status_code == 200
    assert client.get("/kill-switch").json()["engaged"] is True
    assert client.post("/orders", json=body()).json()["reject_rule"] == "KILL_SWITCH"
    assert client.delete("/kill-switch", headers=ADMIN).json() == {"engaged": False}


def test_empty_admin_token_disables_admin(h) -> None:
    s = h.settings.model_copy(update={"admin_token": ""})
    with TestClient(create_app(h.svc, h.venue, s)) as c:
        assert (
            c.post("/kill-switch", json={"reason": "x"}, headers={"X-Admin-Token": ""}).status_code
            == 401
        )


def test_limits_override(client) -> None:
    r = client.put("/limits", json={"limits": {"max_order_qty": 1}}, headers=ADMIN)
    assert r.json()["max_order_qty"] == 1
    assert client.post("/orders", json=body()).json()["reject_rule"] == "MAX_ORDER_SIZE"
    assert client.put("/limits", json={"limits": {"nope": 1}}, headers=ADMIN).status_code == 422
    assert (
        client.put("/limits", json={"limits": {"rate_limit": 0}}, headers=ADMIN).status_code == 422
    )


def test_positions_and_metrics(client) -> None:
    client.post("/orders", json=body())
    client.h.step(5)
    p = client.get("/positions").json()
    assert p["positions"][0]["net_qty"] == 2
    m = client.get("/metrics").text
    assert 'tradeguard_orders_total{outcome="sent"} 1.0' in m
    assert "tradeguard_submit_seconds_bucket" in m
    assert client.get("/audit/verify").json() == {"ok": True, "first_bad_row": None}


def test_openapi_is_committed_and_current() -> None:
    committed = Path(__file__).parent.parent / "docs" / "openapi.json"
    assert committed.read_text() == openapi_json(), "run `tradeguard openapi`"
