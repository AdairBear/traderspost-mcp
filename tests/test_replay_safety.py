"""Replay-safety tests for tp_send_signal.

Covers the live-money failure class named in the Fable review: a timeout-retry
producing a duplicate live order. Proves the duplicate guard, the test=True
default, the attempt log written BEFORE the POST, and body.success parsing.
"""

from __future__ import annotations

import json

import pytest

import traderspost_mcp as m
from conftest import FakeTransport, ok_result, parse, transport_fail

pytestmark = pytest.mark.asyncio


async def _send(**kw):
    base = dict(strategy="teststrat", ticker="MNQ", action="buy", quantity=1)
    base.update(kw)
    return parse(await m.tp_send_signal(**base))


# --- execution gating --------------------------------------------------------


async def test_default_is_dry_run(fake_http: FakeTransport, attempt_log):
    out = await _send()  # no live flag
    assert out["ok"] is True
    assert out["dry_run"] is True
    assert out["intent"] == "test"
    # The payload actually POSTed to TradersPost must carry test=true.
    assert fake_http.calls[0]["json"]["test"] is True


async def test_live_requires_explicit_flag(fake_http: FakeTransport, attempt_log):
    out = await _send(live=True)
    assert out["dry_run"] is False
    assert out["intent"] == "live"
    # A live order must NOT carry the test flag.
    assert "test" not in fake_http.calls[0]["json"]


async def test_explicit_test_overrides_live(fake_http: FakeTransport, attempt_log):
    out = await _send(live=True, test=True)
    assert out["dry_run"] is True  # safety wins
    assert fake_http.calls[0]["json"]["test"] is True


# --- duplicate guard (LIVE ENTRIES ONLY) ------------------------------------


async def test_duplicate_live_entry_refused(fake_http: FakeTransport, attempt_log):
    first = await _send(live=True)
    assert first["ok"] is True
    second = await _send(live=True)  # identical, within window
    assert second["ok"] is False
    assert second["code"] == "duplicate_signal"
    # Critically: the duplicate must NOT have been POSTed.
    assert len(fake_http.calls) == 1
    assert "first_attempt_at" in second


async def test_dry_run_entries_are_not_deduped(fake_http: FakeTransport, attempt_log):
    await _send()
    await _send()
    # Both dry-runs reach TradersPost — dedup applies to LIVE entries only.
    assert len(fake_http.calls) == 2


async def test_different_quantity_is_not_a_duplicate(
    fake_http: FakeTransport, attempt_log
):
    a = await _send(live=True, quantity=1)
    b = await _send(live=True, quantity=2)
    assert a["ok"] is True and b["ok"] is True
    assert len(fake_http.calls) == 2


async def test_dedup_window_zero_disables_guard(
    fake_http: FakeTransport, attempt_log, monkeypatch
):
    monkeypatch.setenv("TP_DEDUP_WINDOW_SEC", "0")
    await _send(live=True)
    out = await _send(live=True)
    assert out["ok"] is True
    assert len(fake_http.calls) == 2


# --- attempt log written BEFORE the POST ------------------------------------


async def test_attempt_log_written(fake_http: FakeTransport, attempt_log):
    out = await _send(live=True)
    assert attempt_log.exists()
    rec = json.loads(attempt_log.read_text().splitlines()[-1])
    assert rec["intent"] == "live"
    assert rec["action"] == "buy"
    assert rec["strategy"] == "teststrat"
    assert rec["signal_hash"] == out["signal_hash"]


async def test_attempt_log_written_even_when_post_fails(
    fake_http: FakeTransport, attempt_log
):
    # The "we tried" record must exist even if the POST itself dies — that record
    # is exactly what makes a duplicate-order post-mortem possible.
    fake_http.result = transport_fail("timeout", "No response within 15s")
    out = await _send(live=True)
    assert out["ok"] is False
    assert out["code"] == "timeout"
    assert attempt_log.exists()
    rec = json.loads(attempt_log.read_text().splitlines()[-1])
    assert rec["signal_hash"] == out["signal_hash"]


# --- body.success parsing (HTTP 200 + success:false == REJECTED) ------------


async def test_http200_success_false_is_rejection(
    fake_http: FakeTransport, attempt_log
):
    fake_http.result = ok_result(
        200, {"success": False, "errors": ["strategy disabled on TP"]}
    )
    out = await _send(live=True)
    assert out["ok"] is False
    assert out["code"] == "rejected_by_traderspost"
    assert out["accepted"] is False


async def test_http_error_is_loud(fake_http: FakeTransport, attempt_log):
    fake_http.result = ok_result(500, {"error": "internal"})
    out = await _send(live=True)
    assert out["ok"] is False
    assert out["code"] == "http_error"
    assert out["accepted"] is False


async def test_timeout_is_loud(fake_http: FakeTransport, attempt_log):
    fake_http.result = transport_fail("timeout", "No response within 15s")
    out = await _send(live=True)
    assert out["ok"] is False
    assert out["code"] == "timeout"


async def test_success_true_accepted(fake_http: FakeTransport, attempt_log):
    fake_http.result = ok_result(200, {"success": True, "id": "abc"})
    out = await _send(live=True)
    assert out["ok"] is True
    assert out["accepted"] is True


# --- relay-bypass warning ----------------------------------------------------


async def test_live_send_warns_on_relay_bypass(
    fake_http: FakeTransport, attempt_log, monkeypatch
):
    monkeypatch.setenv("RELAY_URL", "https://relay.example.test")
    out = await _send(live=True)
    assert out["ok"] is True
    assert any("direct_webhook_bypass" in w for w in out.get("warnings", []))


async def test_dry_run_does_not_warn_bypass(
    fake_http: FakeTransport, attempt_log, monkeypatch
):
    monkeypatch.setenv("RELAY_URL", "https://relay.example.test")
    out = await _send()  # dry-run
    assert not any("direct_webhook_bypass" in w for w in out.get("warnings", []))


# --- input validation --------------------------------------------------------


async def test_invalid_action_rejected(fake_http: FakeTransport, attempt_log):
    out = await _send(action="yolo")
    assert out["ok"] is False
    assert out["code"] == "invalid_argument"
    assert len(fake_http.calls) == 0
