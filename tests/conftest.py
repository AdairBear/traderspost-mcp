"""Shared pytest fixtures for the TradersPost MCP test suite.

The single network seam is ``traderspost_mcp._transport.request``. All backend
clients (relay/forge/webhook) share that one object, so patching its ``request``
method intercepts every outbound HTTP call in one place.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Callable

import pytest

import traderspost_mcp as m


def parse(result: str) -> dict[str, Any]:
    """Tools return JSON strings; decode to a dict for assertions."""
    return json.loads(result)


class FakeTransport:
    """Records outbound requests and returns a programmable transport result.

    Set ``.result`` to a dict (the normalized transport-result shape) or to a
    callable ``(method, url, json_body) -> dict`` for per-call behaviour.
    """

    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []
        self.result: Any = {
            "transport_ok": True,
            "status_code": 200,
            "body": {"success": True, "id": "sig-test"},
            "error": None,
            "error_code": None,
        }

    async def request(
        self,
        method: str,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        json_body: Any = None,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        self.calls.append(
            {
                "method": method,
                "url": url,
                "headers": headers or {},
                "json": json_body,
                "timeout": timeout,
            }
        )
        if callable(self.result):
            return self.result(method, url, json_body)
        return self.result


def ok_result(status: int = 200, body: Any = None) -> dict[str, Any]:
    return {
        "transport_ok": True,
        "status_code": status,
        "body": body if body is not None else {"success": True, "id": "sig-test"},
        "error": None,
        "error_code": None,
    }


def transport_fail(
    error_code: str = "timeout", error: str = "No response"
) -> dict[str, Any]:
    return {
        "transport_ok": False,
        "status_code": None,
        "body": None,
        "error": error,
        "error_code": error_code,
    }


@pytest.fixture
def fake_http(monkeypatch: pytest.MonkeyPatch) -> FakeTransport:
    """Patch the shared transport seam and return the recorder."""
    fake = FakeTransport()
    monkeypatch.setattr(m._transport, "request", fake.request)
    return fake


@pytest.fixture
def attempt_log(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Point the attempt log at a temp file and return its path."""
    path = tmp_path / "attempts.jsonl"
    monkeypatch.setenv("TP_ATTEMPT_LOG", str(path))
    return path


@pytest.fixture(autouse=True)
def standalone_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Default every test to standalone mode with a known webhook env var.

    Strategy key ``teststrat`` resolves to ``TP_WEBHOOK_TESTSTRAT``.
    """
    monkeypatch.delenv("RELAY_DIR", raising=False)
    monkeypatch.delenv("RELAY_URL", raising=False)
    monkeypatch.delenv("CONTROL_SECRET", raising=False)
    monkeypatch.delenv("FORGE_CONSOLE_URL", raising=False)
    monkeypatch.delenv("CONSOLE_TOKEN", raising=False)
    monkeypatch.setenv("TP_WEBHOOK_TESTSTRAT", "https://webhooks.example.test/abc123")
    monkeypatch.setenv("TP_DEDUP_WINDOW_SEC", "30")


def disabled_strategy_config(key: str = "teststrat") -> Callable[[], dict[str, Any]]:
    """Return a fake _load_config that reports `key` as a DISABLED strategy."""

    def _cfg() -> dict[str, Any]:
        return {
            "strategies": {
                key: {
                    "enabled": False,
                    "webhook_ref": f"TP_WEBHOOK_{key.upper()}",
                    "ticker": "MNQ",
                    "accountId": "ACCT1",
                }
            },
            "accounts": {"ACCT1": {"name": "Eval", "equity": 50000}},
            "aliases": {},
        }

    return _cfg
