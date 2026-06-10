"""EXITS ARE SACRED — the hard invariant.

An exit signal must:
  1. NEVER be blocked by the duplicate guard.
  2. NEVER be blocked by the disabled-strategy check.
  3. ALWAYS fail LOUD when rejected — never be silently swallowed.

These tests are written adversarially: they try to find a path where an exit
rejection is hidden (returns ok=true, or is dropped without surfacing an error).
"""

from __future__ import annotations

import pytest

import traderspost_mcp as m
from conftest import (
    FakeTransport,
    disabled_strategy_config,
    ok_result,
    parse,
    transport_fail,
)

pytestmark = pytest.mark.asyncio


async def _exit(**kw):
    base = dict(
        strategy="teststrat", ticker="MNQ", action="exit", quantity=5, live=True
    )
    base.update(kw)
    return parse(await m.tp_send_signal(**base))


# --- (1) exits are never deduplicated ---------------------------------------


async def test_exit_is_never_deduped(fake_http: FakeTransport, attempt_log):
    a = await _exit()
    b = await _exit()  # identical, immediately — would be refused if it were an entry
    assert a["ok"] is True and b["ok"] is True
    assert len(fake_http.calls) == 2  # BOTH exits actually posted


async def test_cancel_is_never_deduped(fake_http: FakeTransport, attempt_log):
    a = await _exit(action="cancel")
    b = await _exit(action="cancel")
    assert a["ok"] is True and b["ok"] is True
    assert len(fake_http.calls) == 2


# --- (2) exits fire even when the strategy is disabled ----------------------


async def test_exit_allowed_on_disabled_strategy(
    fake_http: FakeTransport, attempt_log, monkeypatch
):
    monkeypatch.setattr(m, "_load_config", disabled_strategy_config("teststrat"))
    out = await _exit()
    assert out["ok"] is True
    assert len(fake_http.calls) == 1
    assert any("sacred" in w.lower() for w in out.get("warnings", []))


async def test_entry_blocked_on_disabled_strategy(
    fake_http: FakeTransport, attempt_log, monkeypatch
):
    # Control: an ENTRY on the same disabled strategy IS blocked.
    monkeypatch.setattr(m, "_load_config", disabled_strategy_config("teststrat"))
    out = parse(
        await m.tp_send_signal(
            strategy="teststrat", ticker="MNQ", action="buy", quantity=1, live=True
        )
    )
    assert out["ok"] is False
    assert out["code"] == "strategy_disabled"
    assert len(fake_http.calls) == 0


# --- (3) a rejected exit ALWAYS fails loud (never swallowed) -----------------


async def test_rejected_exit_fails_loud_success_false(
    fake_http: FakeTransport, attempt_log
):
    fake_http.result = ok_result(
        200, {"success": False, "errors": ["no position to close"]}
    )
    out = await _exit()
    assert out["ok"] is False
    assert out["code"] == "rejected_by_traderspost"
    assert out["accepted"] is False


async def test_rejected_exit_fails_loud_http_error(
    fake_http: FakeTransport, attempt_log
):
    fake_http.result = ok_result(503, {"error": "broker down"})
    out = await _exit()
    assert out["ok"] is False
    assert out["code"] == "http_error"


async def test_rejected_exit_fails_loud_timeout(fake_http: FakeTransport, attempt_log):
    fake_http.result = transport_fail("timeout", "No response within 15s")
    out = await _exit()
    assert out["ok"] is False
    assert out["code"] == "timeout"


async def test_rejected_exit_fails_loud_connection(
    fake_http: FakeTransport, attempt_log
):
    fake_http.result = transport_fail("request_failed", "Connection refused")
    out = await _exit()
    assert out["ok"] is False
    assert out["code"] == "request_failed"


@pytest.mark.parametrize(
    "result",
    [
        ok_result(200, {"success": False}),
        ok_result(400, {"success": False}),
        ok_result(401, {}),
        ok_result(403, {}),
        ok_result(500, {}),
        ok_result(502, {"raw": "Bad Gateway"}),
        transport_fail("timeout", "slow"),
        transport_fail("request_failed", "dns"),
    ],
)
async def test_no_failure_mode_ever_swallows_an_exit(
    result, fake_http: FakeTransport, attempt_log
):
    """Adversarial sweep: for EVERY failure mode, a failed exit returns ok=false."""
    fake_http.result = result
    out = await _exit()
    assert out["ok"] is False, f"exit silently swallowed for result={result}"
    assert "code" in out and out["code"]


async def test_exit_attempt_is_logged_even_on_failure(
    fake_http: FakeTransport, attempt_log
):
    fake_http.result = transport_fail("timeout", "slow")
    out = await _exit()
    assert out["ok"] is False
    assert attempt_log.exists()
    assert out["signal_hash"] in attempt_log.read_text()


# --- control-path exits (flatten) also fail loud ----------------------------


async def test_flatten_all_not_configured_is_loud(fake_http: FakeTransport):
    out = parse(await m.tp_flatten_all())
    assert out["ok"] is False
    assert out["code"] == "not_configured"


async def test_flatten_all_http_error_is_loud(fake_http: FakeTransport, monkeypatch):
    monkeypatch.setenv("RELAY_URL", "https://relay.example.test")
    fake_http.result = ok_result(500, {"error": "boom"})
    out = parse(await m.tp_flatten_all())
    assert out["ok"] is False
    assert out["code"] == "control_http_error"


async def test_flatten_all_unreachable_is_loud(fake_http: FakeTransport, monkeypatch):
    monkeypatch.setenv("RELAY_URL", "https://relay.example.test")
    fake_http.result = transport_fail("request_failed", "Connection refused")
    out = parse(await m.tp_flatten_all())
    assert out["ok"] is False
    assert out["code"] == "request_failed"


async def test_flatten_all_success(fake_http: FakeTransport, monkeypatch):
    monkeypatch.setenv("RELAY_URL", "https://relay.example.test")
    fake_http.result = ok_result(200, {"flattened": ["mnq"]})
    out = parse(await m.tp_flatten_all())
    assert out["ok"] is True
    assert out["via"] == "relay"


async def test_flatten_falls_through_to_relay_when_forge_errors(
    fake_http: FakeTransport, monkeypatch
):
    monkeypatch.setenv("FORGE_CONSOLE_URL", "https://forge.example.test")
    monkeypatch.setenv("RELAY_URL", "https://relay.example.test")

    def per_call(method, url, json_body):
        if "forge.example.test" in url:
            return ok_result(500, {"error": "forge down"})
        return ok_result(200, {"flattened": True})

    fake_http.result = per_call
    out = parse(await m.tp_flatten_all())
    assert out["ok"] is True
    assert out["via"] == "relay"  # forge failed, relay succeeded


# --- control-path: HTTP 200 that REJECTS must fail loud (the body.success hole) ---


async def test_flatten_200_success_false_is_loud(fake_http: FakeTransport, monkeypatch):
    """An HTTP 200 with success=false is a REJECTED flatten, not a closed position."""
    monkeypatch.setenv("RELAY_URL", "https://relay.example.test")
    fake_http.result = ok_result(
        200, {"success": False, "error": "broker session expired"}
    )
    out = parse(await m.tp_flatten_all())
    assert out["ok"] is False
    assert out["code"] == "control_rejected"


async def test_flatten_200_ok_false_is_loud(fake_http: FakeTransport, monkeypatch):
    monkeypatch.setenv("RELAY_URL", "https://relay.example.test")
    fake_http.result = ok_result(200, {"ok": False})
    out = parse(await m.tp_flatten_all())
    assert out["ok"] is False
    assert out["code"] == "control_rejected"


async def test_flatten_200_failed_items_is_loud(fake_http: FakeTransport, monkeypatch):
    monkeypatch.setenv("RELAY_URL", "https://relay.example.test")
    fake_http.result = ok_result(200, {"flattened": [], "failed": ["mnq"]})
    out = parse(await m.tp_flatten_all())
    assert out["ok"] is False
    assert out["code"] == "control_rejected"


async def test_flatten_200_non_json_body_is_loud(fake_http: FakeTransport, monkeypatch):
    """A non-JSON 200 (proxy/LB error page) is unconfirmed for an emergency exit."""
    monkeypatch.setenv("RELAY_URL", "https://relay.example.test")
    fake_http.result = ok_result(200, {"raw": "502 Bad Gateway"})
    out = parse(await m.tp_flatten_all())
    assert out["ok"] is False
    assert out["code"] == "control_rejected"


async def test_flatten_forge_rejects_falls_through_to_relay(
    fake_http: FakeTransport, monkeypatch
):
    """Forge 200+success:false must NOT short-circuit — relay still gets a chance."""
    monkeypatch.setenv("FORGE_CONSOLE_URL", "https://forge.example.test")
    monkeypatch.setenv("RELAY_URL", "https://relay.example.test")

    def per_call(method, url, json_body):
        if "forge.example.test" in url:
            return ok_result(200, {"success": False})
        return ok_result(200, {"success": True, "flattened": ["mnq"]})

    fake_http.result = per_call
    out = parse(await m.tp_flatten_all())
    assert out["ok"] is True
    assert out["via"] == "relay"


@pytest.mark.parametrize(
    "result",
    [
        ok_result(200, {"success": False}),
        ok_result(200, {"ok": False}),
        ok_result(200, {"error": "broker down"}),
        ok_result(200, {"failed": ["mnq", "sil"]}),
        ok_result(200, {"raw": "Bad Gateway"}),
        ok_result(400, {}),
        ok_result(403, {}),
        ok_result(500, {}),
        transport_fail("timeout", "slow"),
        transport_fail("request_failed", "dns"),
    ],
)
async def test_no_failure_mode_ever_swallows_a_flatten(
    result, fake_http: FakeTransport, monkeypatch
):
    """Adversarial sweep over the CONTROL exit path (tp_flatten_all)."""
    monkeypatch.setenv("RELAY_URL", "https://relay.example.test")
    fake_http.result = result
    out = parse(await m.tp_flatten_all())
    assert out["ok"] is False, f"flatten silently swallowed for result={result}"
    assert out.get("code")
