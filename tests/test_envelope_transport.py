"""Transport layer + error-envelope consistency tests.

Covers Action 3 (shared transport, no fail-quiet fallbacks) and Action 4 (one
error envelope, ok = semantic success). The headline regression: a relay 403
must surface LOUD, not masquerade as "all flat" / "no P&L".
"""

from __future__ import annotations

import pytest

import traderspost_mcp as m
from conftest import FakeTransport, ok_result, parse, transport_fail

pytestmark = pytest.mark.asyncio


# --- the masquerade bug: 403 must NOT look like "all flat" ------------------


async def test_positions_403_is_loud(fake_http: FakeTransport, monkeypatch):
    monkeypatch.setenv(
        "RELAY_URL", "https://relay.example.test"
    )  # no state files in standalone
    fake_http.result = ok_result(403, {"detail": "forbidden"})
    out = parse(await m.tp_get_positions())
    assert out["ok"] is False
    assert out["code"] == "relay_auth_failed"
    assert out["http_status"] == 403


async def test_positions_not_configured_is_clean(fake_http: FakeTransport):
    # No RELAY_URL, no state files: genuinely nothing to report — NOT an error.
    out = parse(await m.tp_get_positions())
    assert out["ok"] is True
    assert out["data"]["positions"] == {}


async def test_positions_unreachable_is_loud(fake_http: FakeTransport, monkeypatch):
    monkeypatch.setenv("RELAY_URL", "https://relay.example.test")
    fake_http.result = transport_fail("request_failed", "Connection refused")
    out = parse(await m.tp_get_positions())
    assert out["ok"] is False
    assert out["code"] == "request_failed"


async def test_daily_pnl_403_is_loud(fake_http: FakeTransport, monkeypatch):
    monkeypatch.setenv("RELAY_URL", "https://relay.example.test")
    fake_http.result = ok_result(403, {})
    out = parse(await m.tp_get_daily_pnl())
    assert out["ok"] is False
    assert out["code"] == "relay_auth_failed"


async def test_daily_pnl_ok(fake_http: FakeTransport, monkeypatch):
    monkeypatch.setenv("RELAY_URL", "https://relay.example.test")
    fake_http.result = ok_result(200, {"daily_pnl": {"ACCT1": {"pnl_today": -120}}})
    out = parse(await m.tp_get_daily_pnl())
    assert out["ok"] is True
    assert out["data"]["pnl"]["ACCT1"]["pnl_today"] == -120


# --- relay health envelope ---------------------------------------------------


async def test_relay_health_not_configured(fake_http: FakeTransport):
    out = parse(await m.tp_get_relay_health())
    assert out["ok"] is False
    assert out["code"] == "not_configured"


async def test_relay_health_403_loud(fake_http: FakeTransport, monkeypatch):
    monkeypatch.setenv("RELAY_URL", "https://relay.example.test")
    fake_http.result = ok_result(403, {})
    out = parse(await m.tp_get_relay_health())
    assert out["ok"] is False
    assert out["code"] == "relay_auth_failed"


async def test_relay_health_ok(fake_http: FakeTransport, monkeypatch):
    monkeypatch.setenv("RELAY_URL", "https://relay.example.test")
    fake_http.result = ok_result(200, {"status": "healthy", "version": "1.2.3"})
    out = parse(await m.tp_get_relay_health())
    assert out["ok"] is True
    assert out["data"]["version"] == "1.2.3"


# --- transport seam: auth header injection ----------------------------------


async def test_relay_auth_header_injected(fake_http: FakeTransport, monkeypatch):
    monkeypatch.setenv("RELAY_URL", "https://relay.example.test")
    monkeypatch.setenv("CONTROL_SECRET", "s3cr3t")
    fake_http.result = ok_result(200, {"status": "healthy"})
    await m.tp_get_relay_health()
    assert fake_http.calls[0]["headers"].get("X-Control-Secret") == "s3cr3t"


async def test_webhook_has_no_auth_header(
    fake_http: FakeTransport, attempt_log, monkeypatch
):
    monkeypatch.setenv(
        "CONTROL_SECRET", "s3cr3t"
    )  # must NOT leak onto the webhook call
    await m.tp_send_signal(strategy="teststrat", ticker="MNQ", action="buy", quantity=1)
    assert "X-Control-Secret" not in fake_http.calls[0]["headers"]


# --- envelope consistency ----------------------------------------------------


async def test_list_strategies_envelope(fake_http: FakeTransport):
    out = parse(await m.tp_list_strategies())
    assert out["ok"] is True
    assert "data" in out


async def test_get_strategy_missing_envelope(fake_http: FakeTransport):
    # Standalone (no config) -> no_config error in the unified shape.
    out = parse(await m.tp_get_strategy(strategy="nope"))
    assert out["ok"] is False
    assert out["code"] in ("no_config", "strategy_not_found")
    assert "detail" in out


async def test_recent_trades_db_missing_envelope(fake_http: FakeTransport):
    out = parse(await m.tp_get_recent_trades(limit=5))
    assert out["ok"] is False
    assert out["code"] == "db_not_found"


async def test_no_themostboringdomain_leak_in_source():
    """The public docstring leak must stay scrubbed."""
    src = m.__file__
    with open(src) as f:
        content = f.read()
    assert "themostboringdomain" not in content
