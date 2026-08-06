#!/usr/bin/env python3
"""TradersPost MCP Server — READ-ONLY wrapper.

A thin proxy over ``traderspost_mcp`` that surfaces ONLY read/status tools.

Why this exists
---------------
The full server exposes tools that place live orders and flatten live positions
(``tp_send_signal``, ``tp_flatten_all``, ``tp_flatten_strategy``) plus tools that
mutate engine/config state (``tp_toggle_strategy``, ``tp_pause_engine``,
``tp_resume_engine``). An LLM-driven consumer that only needs to *observe* the
system — e.g. the NY-Open GO/NO-GO alert — must not be able to reach any of them.

The guarantee
-------------
This module registers a hard ALLOWLIST of tool names onto a fresh ``FastMCP``
instance. Tools outside the allowlist are never registered, so they are absent
from ``tools/list`` and ``tools/call`` returns "Unknown tool". This is physical
omission, not a policy the model is asked to respect.

The allowlist is closed by default: a new tool appearing upstream — write or
read — stays hidden until its name is explicitly added here.

Defense in depth
----------------
Registration is gated on upstream's own MCP annotations. If an allowlisted name
ever reports ``readOnlyHint != True`` or ``destructiveHint == True`` upstream,
startup aborts loudly rather than silently proxying a tool that turned into a
writer. A missing allowlisted tool is likewise fatal — a silently shrinking read
surface would make the alert report stale or partial state.

Usage:
    python traderspost_mcp_readonly.py

    Or via the wrapper script:
    ./run_mcp_readonly.sh

Environment variables:
    Identical to ``traderspost_mcp`` — this module adds none and reads none of
    its own. Env resolution happens in the upstream tool bodies at call time.

    Note that ``TP_WEBHOOK_*`` is not required by any allowlisted tool; a
    read-only deployment can safely omit every webhook URL from its environment.
"""

from __future__ import annotations

import sys

from mcp.server.fastmcp import FastMCP

import traderspost_mcp as upstream

# ---------------------------------------------------------------------------
# The allowlist
# ---------------------------------------------------------------------------
#
# Every name here MUST be a pure reader: no HTTP POST, no config write, no
# broker-visible side effect. Verified against upstream at import time by
# _build_readonly_server() below, and asserted structurally by the test suite.
#
# Adding a name to this set is a live-money decision. Do not add one without
# reading the upstream tool body and confirming it neither calls
# _post_control() / _save_config() nor POSTs a webhook.

READ_ONLY_TOOLS: frozenset[str] = frozenset(
    {
        # --- strategy configuration (read) ---
        "tp_list_strategies",
        "tp_get_strategy",
        # --- trade history / analytics (SQLite reads) ---
        "tp_get_recent_trades",
        "tp_get_fills",
        "tp_get_trade_stats",
        # --- live account state ---
        "tp_get_positions",
        "tp_get_daily_pnl",
        "tp_eval_status",
        # --- health / connectivity ---
        "tp_get_relay_health",
        "tp_get_strategy_health",
        "tp_system_status",
    }
)

# Resources are static context, not actions — but the signal-format reference is
# a how-to-place-an-order document. It has no value for a status alert, so it is
# omitted too. Only the account-configuration summary is proxied.
READ_ONLY_RESOURCES: frozenset[str] = frozenset({"traderspost://active-accounts"})

# Named here only so the test suite can assert they are unreachable, and so a
# reader of this file can see exactly what is being withheld. Nothing in this
# module ever registers a name from this set.
WITHHELD_TOOLS: frozenset[str] = frozenset(
    {
        "tp_send_signal",  # places a live order via TradersPost webhook
        "tp_flatten_all",  # flattens every open position
        "tp_flatten_strategy",  # flattens one strategy's positions
        "tp_toggle_strategy",  # writes account_config.yaml
        "tp_pause_engine",  # mutates engine run state
        "tp_resume_engine",  # mutates engine run state
    }
)


class AllowlistError(RuntimeError):
    """Raised when upstream's tool surface no longer matches the allowlist.

    Fatal by design. A read-only proxy that cannot prove a tool is read-only
    must not start.
    """


def _assert_read_only(name: str, tool: object) -> None:
    """Verify an upstream tool still declares itself read-only and non-destructive.

    Args:
        name: The tool name, used in error messages.
        tool: The upstream ``Tool`` object to inspect.

    Raises:
        AllowlistError: If the tool's MCP annotations indicate it can write.
    """
    annotations = getattr(tool, "annotations", None)
    read_only = getattr(annotations, "readOnlyHint", None)
    destructive = getattr(annotations, "destructiveHint", None)

    if read_only is not True:
        raise AllowlistError(
            f"Allowlisted tool {name!r} declares readOnlyHint={read_only!r} upstream "
            f"(expected True). Upstream may have turned a reader into a writer. "
            f"Refusing to proxy it."
        )
    if destructive is True:
        raise AllowlistError(
            f"Allowlisted tool {name!r} declares destructiveHint=True upstream. "
            f"Refusing to proxy it."
        )


def build_readonly_server(name: str = "traderspost-readonly") -> FastMCP:
    """Build a FastMCP server exposing only the allowlisted read tools.

    Upstream ``Tool`` objects are transplanted verbatim, so behaviour, JSON
    schema, and docstrings track upstream without reimplementation.

    Args:
        name: Server name advertised over MCP.

    Returns:
        A FastMCP instance whose tool registry contains exactly READ_ONLY_TOOLS.

    Raises:
        AllowlistError: If an allowlisted tool is missing upstream, or no longer
            declares itself read-only and non-destructive.
    """
    server = FastMCP(name)

    upstream_tools = upstream.mcp._tool_manager._tools
    missing = READ_ONLY_TOOLS - set(upstream_tools)
    if missing:
        raise AllowlistError(
            f"Allowlisted tools missing from upstream: {sorted(missing)}. "
            f"Upstream tool surface changed; the read-only proxy would silently "
            f"report partial state. Refusing to start."
        )

    for tool_name in sorted(READ_ONLY_TOOLS):
        tool = upstream_tools[tool_name]
        _assert_read_only(tool_name, tool)
        # Transplant the Tool object itself rather than re-deriving it from the
        # function: preserves the exact parameter schema and metadata upstream
        # built, so the proxy cannot drift from upstream's contract.
        server._tool_manager._tools[tool_name] = tool

    for resource in upstream.mcp._resource_manager._resources.values():
        if str(resource.uri) in READ_ONLY_RESOURCES:
            server._resource_manager.add_resource(resource)

    return server


mcp = build_readonly_server()


def main() -> None:
    """Run the read-only proxy over stdio."""
    # Belt and braces: prove the withheld set really is absent before serving.
    # If this ever trips, a registration bug has exposed a write tool.
    exposed = set(mcp._tool_manager._tools)
    leaked = exposed & WITHHELD_TOOLS
    if leaked:  # pragma: no cover - unreachable unless build_readonly_server breaks
        print(
            f"FATAL: write tools leaked into the read-only proxy: {sorted(leaked)}",
            file=sys.stderr,
        )
        raise SystemExit(1)

    mcp.run(transport="stdio")


if __name__ == "__main__":
    main()
