"""Tests for the read-only MCP wrapper.

Two things must hold, and neither may be taken on faith:

1. The write/trade tools are UNREACHABLE through the wrapper — absent from
   ``tools/list`` and rejected by ``tools/call``, verified both in-process and
   over a real stdio MCP session against a subprocess.
2. The allowlisted read tools still return real data, proxied verbatim from
   upstream.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

import pytest

import traderspost_mcp as upstream
import traderspost_mcp_readonly as ro
from conftest import ok_result, parse

REPO_ROOT = Path(__file__).resolve().parent.parent

# The tools that place orders, flatten positions, or mutate engine/config state.
TRADE_TOOLS = [
    "tp_send_signal",
    "tp_flatten_all",
    "tp_flatten_strategy",
    "tp_toggle_strategy",
    "tp_pause_engine",
    "tp_resume_engine",
]


# ---------------------------------------------------------------------------
# 1. The write tools are physically absent
# ---------------------------------------------------------------------------


def test_exposed_surface_is_exactly_the_allowlist() -> None:
    """The wrapper registers the allowlist and nothing else."""
    assert set(ro.mcp._tool_manager._tools) == set(ro.READ_ONLY_TOOLS)


def test_trade_tools_exist_upstream() -> None:
    """Guard the guard: if upstream renames these, the test below goes vacuous."""
    upstream_names = set(upstream.mcp._tool_manager._tools)
    for name in TRADE_TOOLS:
        assert name in upstream_names, f"{name} missing upstream — update TRADE_TOOLS"


@pytest.mark.parametrize("name", TRADE_TOOLS)
def test_trade_tool_absent_from_wrapper(name: str) -> None:
    """Every write tool that exists upstream is not registered on the wrapper."""
    assert name not in ro.mcp._tool_manager._tools


@pytest.mark.parametrize("name", TRADE_TOOLS)
async def test_listing_never_advertises_trade_tools(name: str) -> None:
    """tools/list output — what the LLM actually sees — omits the write tools."""
    listed = {tool.name for tool in await ro.mcp.list_tools()}
    assert name not in listed
    assert listed == set(ro.READ_ONLY_TOOLS)


async def test_calling_send_signal_through_wrapper_fails() -> None:
    """tp_send_signal is not merely discouraged — the call has nothing to dispatch to."""
    with pytest.raises(Exception) as exc:
        await ro.mcp._tool_manager.call_tool(
            "tp_send_signal",
            {"action": "buy", "strategy": "teststrat", "ticker": "MNQ", "live": True},
        )
    assert "Unknown tool" in str(exc.value)


@pytest.mark.parametrize("name", ["tp_flatten_all", "tp_flatten_strategy"])
async def test_calling_flatten_through_wrapper_fails(name: str) -> None:
    """Neither flatten tool can be dispatched through the wrapper."""
    with pytest.raises(Exception) as exc:
        await ro.mcp._tool_manager.call_tool(name, {"strategy_id": "sil_crusher"})
    assert "Unknown tool" in str(exc.value)


async def test_no_network_call_escapes_a_blocked_trade_attempt(fake_http: Any) -> None:
    """A blocked trade call must not reach the transport seam at all.

    Proves the rejection happens before dispatch, not inside a tool that then
    half-executes.
    """
    for name in TRADE_TOOLS:
        with pytest.raises(Exception):
            await ro.mcp._tool_manager.call_tool(name, {})
    assert fake_http.calls == []


def test_signal_format_resource_is_withheld() -> None:
    """The how-to-place-an-order reference is not proxied either."""
    uris = {str(r.uri) for r in ro.mcp._resource_manager._resources.values()}
    assert "traderspost://signal-format" not in uris
    assert uris == set(ro.READ_ONLY_RESOURCES)


# ---------------------------------------------------------------------------
# 2. Everything exposed is provably a reader
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("name", sorted(ro.READ_ONLY_TOOLS))
def test_exposed_tool_declares_itself_read_only(name: str) -> None:
    """Every proxied tool carries readOnlyHint=True / destructiveHint=False."""
    annotations = ro.mcp._tool_manager._tools[name].annotations
    assert annotations.readOnlyHint is True
    assert annotations.destructiveHint is False


def _transitively_reachable_names(fn: Any) -> set[str]:
    """Walk global names reachable from ``fn`` through upstream module functions.

    Follows co_names across upstream's module-level functions so a write helper
    invoked one or two calls deep is still caught.

    Args:
        fn: The entry-point function to scan.

    Returns:
        Every global name reachable from ``fn``.
    """
    seen: set[str] = set()
    queue = [fn]
    while queue:
        current = queue.pop()
        code = getattr(current, "__code__", None)
        if code is None:
            continue
        for name in code.co_names:
            if name in seen:
                continue
            seen.add(name)
            target = getattr(upstream, name, None)
            if (
                callable(target)
                and getattr(target, "__module__", None) == upstream.__name__
            ):
                queue.append(target)
    return seen


@pytest.mark.parametrize("name", sorted(ro.READ_ONLY_TOOLS))
def test_exposed_tool_cannot_reach_a_write_helper(name: str) -> None:
    """No proxied tool can reach the POST-control or config-write helpers.

    Annotations are a claim; this checks the call graph. ``_post_control`` drives
    flatten/pause/resume and ``_save_config`` rewrites account_config.yaml.
    """
    reachable = _transitively_reachable_names(ro.mcp._tool_manager._tools[name].fn)
    for forbidden in ("_post_control", "_save_config", "_write_attempt_log"):
        assert forbidden not in reachable, f"{name} can reach {forbidden}"


def test_wrapper_tools_are_the_same_objects_as_upstream() -> None:
    """The proxy transplants upstream tools rather than reimplementing them.

    This is what makes it track upstream read behaviour automatically.
    """
    for name in ro.READ_ONLY_TOOLS:
        assert (
            ro.mcp._tool_manager._tools[name] is upstream.mcp._tool_manager._tools[name]
        )


# ---------------------------------------------------------------------------
# 3. The allowlist is closed, and fails loud on upstream drift
# ---------------------------------------------------------------------------


def test_new_upstream_tool_stays_hidden(monkeypatch: pytest.MonkeyPatch) -> None:
    """A tool appearing upstream is NOT exposed until added to the allowlist.

    Simulates the exact risk: someone ships tp_send_signal_v2 upstream.
    """
    from mcp.types import ToolAnnotations

    danger = upstream.mcp._tool_manager._tools["tp_send_signal"].model_copy(
        update={
            "name": "tp_send_signal_v2",
            "annotations": ToolAnnotations(readOnlyHint=True, destructiveHint=False),
        }
    )
    patched = dict(upstream.mcp._tool_manager._tools)
    patched["tp_send_signal_v2"] = danger
    monkeypatch.setattr(upstream.mcp._tool_manager, "_tools", patched)

    server = ro.build_readonly_server()
    assert "tp_send_signal_v2" not in server._tool_manager._tools
    assert set(server._tool_manager._tools) == set(ro.READ_ONLY_TOOLS)


def test_allowlisted_tool_that_turns_into_a_writer_aborts_startup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """If upstream flips an allowlisted tool to non-read-only, refuse to start."""
    from mcp.types import ToolAnnotations

    flipped = upstream.mcp._tool_manager._tools["tp_get_positions"].model_copy(
        update={
            "annotations": ToolAnnotations(readOnlyHint=False, destructiveHint=True)
        }
    )
    patched = dict(upstream.mcp._tool_manager._tools)
    patched["tp_get_positions"] = flipped
    monkeypatch.setattr(upstream.mcp._tool_manager, "_tools", patched)

    with pytest.raises(ro.AllowlistError, match="tp_get_positions"):
        ro.build_readonly_server()


def test_missing_allowlisted_tool_aborts_startup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A vanished read tool is fatal — silent partial state would mislead the alert."""
    patched = dict(upstream.mcp._tool_manager._tools)
    del patched["tp_system_status"]
    monkeypatch.setattr(upstream.mcp._tool_manager, "_tools", patched)

    with pytest.raises(ro.AllowlistError, match="tp_system_status"):
        ro.build_readonly_server()


def test_withheld_set_covers_every_upstream_non_read_tool() -> None:
    """No upstream write tool is unaccounted for.

    Upstream tools split cleanly into allowlisted readers and documented
    withholdings — a new upstream tool fails this until it is classified.
    """
    upstream_names = set(upstream.mcp._tool_manager._tools)
    assert upstream_names == set(ro.READ_ONLY_TOOLS) | set(ro.WITHHELD_TOOLS)


# ---------------------------------------------------------------------------
# 4. The read tools still return real data
# ---------------------------------------------------------------------------


@pytest.fixture
def relay_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A minimal relay installation: account config plus one open position."""
    root = tmp_path / "relay"
    (root / "data" / "state").mkdir(parents=True)
    (root / "account_config.yaml").write_text(
        """
accounts:
  ACCT1:
    name: Eval 50k
    status: active
    equity: 50000
    max_daily_loss: 1000
strategies:
  sil_crusher:
    enabled: true
    ticker: SIL
    accountId: ACCT1
    webhook_ref: TP_WEBHOOK_SIL_CRUSHER
    quantity: 2
"""
    )
    # `state` is required: a payload without it is unclassifiable, and the
    # status/read path deliberately treats unclassifiable as NOT flat.
    (root / "data" / "state" / "sil_crusher.json").write_text(
        json.dumps(
            {"state": "LONG", "position": "long", "quantity": 2, "entry_price": 31.55}
        )
    )
    monkeypatch.setenv("RELAY_DIR", str(root))
    return root


async def test_list_strategies_returns_real_config(relay_dir: Path) -> None:
    """A proxied read tool reads the real config file through the wrapper."""
    raw = await ro.mcp._tool_manager.call_tool("tp_list_strategies", {})
    body = parse(raw)
    assert body["ok"] is True
    assert "sil_crusher" in json.dumps(body["data"])


async def test_get_positions_returns_real_state(relay_dir: Path) -> None:
    """Position state comes back with the real values from the state file."""
    raw = await ro.mcp._tool_manager.call_tool("tp_get_positions", {})
    body = parse(raw)
    assert body["ok"] is True
    assert body["data"]["source"] == "state_files"
    assert body["data"]["positions"]["sil_crusher"]["quantity"] == 2


async def test_relay_health_returns_real_payload(
    fake_http: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Health passes the relay's actual response body through unmodified."""
    monkeypatch.setenv("RELAY_URL", "https://relay.example.test")
    fake_http.result = ok_result(body={"status": "healthy", "uptime_sec": 4242})

    raw = await ro.mcp._tool_manager.call_tool("tp_get_relay_health", {})
    body = parse(raw)
    assert body["ok"] is True
    assert body["data"] == {"status": "healthy", "uptime_sec": 4242}
    assert fake_http.calls[0]["method"] == "GET"


async def test_every_read_tool_is_invocable(
    relay_dir: Path, fake_http: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Each allowlisted tool dispatches and returns a well-formed envelope.

    Catches an allowlisted name that dispatches but blows up — the alert would
    otherwise fail at 09:30.
    """
    monkeypatch.setenv("RELAY_URL", "https://relay.example.test")
    fake_http.result = ok_result(body={"status": "healthy"})

    args: dict[str, dict[str, Any]] = {"tp_get_strategy": {"strategy": "sil_crusher"}}
    for name in sorted(ro.READ_ONLY_TOOLS):
        raw = await ro.mcp._tool_manager.call_tool(name, args.get(name, {}))
        body = parse(raw)
        assert "ok" in body, f"{name} returned a non-envelope response"


# ---------------------------------------------------------------------------
# 5. End-to-end: a real stdio MCP session against the wrapper subprocess
# ---------------------------------------------------------------------------


async def test_stdio_session_hides_and_rejects_trade_tools() -> None:
    """The strongest check: talk MCP to the actual server process.

    Everything above inspects in-process state. This spawns
    ``traderspost_mcp_readonly.py`` exactly as a client would, lists its tools,
    and tries to call the trade tools over the wire.
    """
    from mcp import ClientSession, StdioServerParameters
    from mcp.client.stdio import stdio_client

    params = StdioServerParameters(
        command=sys.executable,
        args=[str(REPO_ROOT / "traderspost_mcp_readonly.py")],
        env={"PATH": "/usr/bin:/bin", "PYTHONPATH": str(REPO_ROOT)},
    )

    async with stdio_client(params) as (read, write):
        async with ClientSession(read, write) as session:
            await session.initialize()

            listed = {tool.name for tool in (await session.list_tools()).tools}
            assert listed == set(ro.READ_ONLY_TOOLS)
            for name in TRADE_TOOLS:
                assert name not in listed

            # tools/call over the wire returns an error, not an execution.
            result = await session.call_tool(
                "tp_send_signal",
                {
                    "action": "buy",
                    "strategy": "sil_crusher",
                    "ticker": "SIL",
                    "live": True,
                },
            )
            assert result.isError is True
            assert "Unknown tool" in str(result.content)

            flatten = await session.call_tool("tp_flatten_all", {})
            assert flatten.isError is True
            assert "Unknown tool" in str(flatten.content)
