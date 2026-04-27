#!/usr/bin/env python3
"""TradersPost MCP Server — webhook trading integration for Claude Code and Claude Desktop.

Gives Claude direct access to TradersPost webhook trading: send signals, view strategy
config, query trade history from SQLite, and check relay health — all without leaving
your editor.

Works in two modes:
  1. With a local prop_futures_relay installation (RELAY_DIR env var):
     Reads account_config.yaml, state JSON files, and trading_system.db.
  2. Standalone (webhook-only mode):
     Set TP_WEBHOOK_* env vars directly. Strategy management tools return
     empty results; signal sending works via the env var URLs.

Setup:
    pip install -r requirements.txt

    In .claude/settings.json (Claude Code):
    {
      "mcpServers": {
        "traderspost": {
          "command": "python",
          "args": ["/path/to/traderspost-mcp/traderspost_mcp.py"]
        }
      }
    }

    Or if using a local relay installation:
    {
      "mcpServers": {
        "traderspost": {
          "command": "python",
          "args": ["/path/to/traderspost-mcp/traderspost_mcp.py"],
          "env": {
            "RELAY_DIR": "/path/to/prop_futures_relay"
          }
        }
      }
    }

Environment variables:
    RELAY_DIR              Path to a local prop_futures_relay installation (optional).
                           When set, reads account_config.yaml, state files, and SQLite DB.
    TP_WEBHOOK_*           TradersPost webhook URLs — one per strategy (required for trading).
                           In relay mode, strategy webhook_ref fields name these vars.
                           In standalone mode, set TP_WEBHOOK_<STRATEGY> directly.
    RELAY_URL              URL of the running relay for health checks (optional).
                           Example: https://relay.themostboringdomain.app
"""

from __future__ import annotations

import json
import logging
import os
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Optional

import httpx
import yaml
from mcp.server.fastmcp import FastMCP
from pydantic import BaseModel, ConfigDict, Field, field_validator

# ---------------------------------------------------------------------------
# Bootstrap
# ---------------------------------------------------------------------------

# Try to load .env if python-dotenv is available (best-effort)
try:
    from dotenv import load_dotenv

    # In relay mode, load from relay dir first; then local dir
    _relay_dir = os.environ.get("RELAY_DIR")
    if _relay_dir:
        _env_path = Path(_relay_dir) / ".env"
        if _env_path.exists():
            load_dotenv(_env_path)

    # Also load local .env (won't overwrite already-set vars)
    _local_env = Path(__file__).parent / ".env"
    if _local_env.exists():
        load_dotenv(_local_env, override=False)
except ImportError:
    pass

logging.basicConfig(level=logging.WARNING, format="%(levelname)s %(name)s %(message)s")
logger = logging.getLogger(__name__)

mcp = FastMCP("traderspost")

# ---------------------------------------------------------------------------
# Path Resolution
# ---------------------------------------------------------------------------

def _relay_root() -> Path | None:
    """Return the relay installation root, or None in standalone mode."""
    relay_dir = os.environ.get("RELAY_DIR")
    if relay_dir:
        p = Path(relay_dir)
        if p.exists():
            return p
    return None


def _account_config_path() -> Path | None:
    root = _relay_root()
    if root is None:
        return None
    # Check both root and config/ subdirectory
    for candidate in [root / "account_config.yaml", root / "config" / "account_config.yaml"]:
        if candidate.exists():
            return candidate
    return None


def _state_dir() -> Path | None:
    root = _relay_root()
    if root is None:
        return None
    p = root / "data" / "state"
    return p if p.exists() else None


def _db_path() -> Path | None:
    """Return the first SQLite DB that exists in the relay installation."""
    root = _relay_root()
    if root is None:
        return None
    for candidate in [
        root / "trading_system.db",
        root / "data" / "db" / "trading_system.db",
    ]:
        if candidate.exists():
            return candidate
    return None


def _daily_pnl_path() -> Path | None:
    root = _relay_root()
    if root is None:
        return None
    p = root / "daily_pnl_state.json"
    return p if p.exists() else None


# Resolved at call-time so dynamic env injection works in all MCP runner setups.
def _relay_url() -> str:
    return os.environ.get("RELAY_URL", "")


def _relay_auth_headers() -> dict[str, str]:
    secret = os.environ.get("CONTROL_SECRET", "")
    return {"X-Control-Secret": secret} if secret else {}


def _forge_console_url() -> str:
    """Return Trident Forge console URL (e.g. http://localhost:8090) if configured."""
    return os.environ.get("FORGE_CONSOLE_URL", "")


def _forge_auth_headers() -> dict[str, str]:
    token = os.environ.get("CONSOLE_TOKEN", "")
    return {"X-Console-Token": token} if token else {}


# ---------------------------------------------------------------------------
# Config I/O
# ---------------------------------------------------------------------------

def _load_config() -> dict[str, Any]:
    """Load account_config.yaml. Returns empty dict if not available."""
    path = _account_config_path()
    if path is None:
        return {}
    try:
        with open(path) as f:
            return yaml.safe_load(f) or {}
    except Exception as e:
        logger.warning("config_load_failed: %s", e)
        return {}


def _save_config(cfg: dict[str, Any]) -> None:
    """Write config back to account_config.yaml."""
    path = _account_config_path()
    if path is None:
        raise RuntimeError(
            "No account_config.yaml found. Set RELAY_DIR to a valid prop_futures_relay installation."
        )
    with open(path, "w") as f:
        yaml.dump(cfg, f, default_flow_style=False, allow_unicode=True, sort_keys=False)


def _json(data: object) -> str:
    return json.dumps(data, indent=2, default=str)


# ---------------------------------------------------------------------------
# Pydantic Input Models
# ---------------------------------------------------------------------------

class SendSignalInput(BaseModel):
    """Input for sending a trade signal to TradersPost."""
    model_config = ConfigDict(str_strip_whitespace=True, extra="forbid")

    strategy: str = Field(
        ...,
        description=(
            "Strategy key from account_config.yaml — e.g. 'sil_crusher_tradovate_44942793'. "
            "Use tp_list_strategies to see valid names. "
            "In standalone mode, this becomes the env var suffix: TP_WEBHOOK_<STRATEGY>."
        ),
        min_length=1,
        max_length=100,
    )
    ticker: str = Field(
        ...,
        description="Instrument ticker — e.g. 'MNQ', 'SIL', 'MGC', 'ES'",
        min_length=1,
        max_length=20,
    )
    action: str = Field(
        ...,
        description="Signal action: 'buy', 'sell', 'exit', 'cancel'",
    )
    quantity: int = Field(
        default=1,
        description="Number of contracts (default: 1)",
        ge=1,
        le=50,
    )
    sentiment: Optional[str] = Field(
        default=None,
        description="Signal sentiment: 'bullish', 'bearish', or 'flat'",
    )
    order_type: Optional[str] = Field(
        default=None,
        description="Order type: 'market', 'limit', 'stop'",
    )
    take_profit: Optional[float] = Field(
        default=None,
        description="Take profit price level (optional)",
        gt=0,
    )
    stop_loss: Optional[float] = Field(
        default=None,
        description="Stop loss price level (optional)",
        gt=0,
    )
    test: bool = Field(
        default=False,
        description=(
            "If True, sends a dry-run signal to TradersPost. "
            "Returns the trade plan without executing orders. STRONGLY recommended before live use."
        ),
    )

    @field_validator("action")
    @classmethod
    def validate_action(cls, v: str) -> str:
        allowed = {"buy", "sell", "exit", "cancel"}
        v = v.lower()
        if v not in allowed:
            raise ValueError(f"action must be one of {sorted(allowed)}, got '{v}'")
        return v

    @field_validator("sentiment")
    @classmethod
    def validate_sentiment(cls, v: str | None) -> str | None:
        if v is None:
            return v
        allowed = {"bullish", "bearish", "flat"}
        v = v.lower()
        if v not in allowed:
            raise ValueError(f"sentiment must be one of {sorted(allowed)}, got '{v}'")
        return v

    @field_validator("order_type")
    @classmethod
    def validate_order_type(cls, v: str | None) -> str | None:
        if v is None:
            return v
        allowed = {"market", "limit", "stop"}
        v = v.lower()
        if v not in allowed:
            raise ValueError(f"order_type must be one of {sorted(allowed)}, got '{v}'")
        return v


class GetTradesInput(BaseModel):
    """Input for querying recent trades."""
    model_config = ConfigDict(extra="forbid")

    limit: int = Field(default=20, description="Max records to return (1-100)", ge=1, le=100)
    strategy: Optional[str] = Field(default=None, description="Filter by strategy name (optional)")
    account_id: Optional[str] = Field(default=None, description="Filter by account ID (optional)")
    days: Optional[int] = Field(default=None, description="Lookback window in days (optional)", ge=1, le=365)


class GetStatsInput(BaseModel):
    """Input for trade statistics."""
    model_config = ConfigDict(extra="forbid")

    strategy: Optional[str] = Field(default=None, description="Filter by strategy (optional)")
    account_id: Optional[str] = Field(default=None, description="Filter by account ID (optional)")
    days: int = Field(default=30, description="Lookback period in days", ge=1, le=365)


class ToggleStrategyInput(BaseModel):
    """Input for toggling a strategy on/off."""
    model_config = ConfigDict(str_strip_whitespace=True, extra="forbid")

    strategy: str = Field(
        ...,
        description="Full strategy key from account_config.yaml — e.g. 'sil_crusher_tradovate_44942793'",
        min_length=1,
        max_length=100,
    )
    enabled: bool = Field(..., description="True to enable, False to disable")


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _resolve_webhook_url(strategy_key: str, cfg: dict[str, Any]) -> str | None:
    """Look up the TradersPost webhook URL for a strategy.

    In relay mode: uses the strategy's webhook_ref field to name the env var.
    In standalone mode: falls back to TP_WEBHOOK_<STRATEGY_KEY_UPPER>.
    Never logs or returns the URL value.
    """
    strategies = cfg.get("strategies", {})
    strategy_cfg = strategies.get(strategy_key)

    if strategy_cfg:
        webhook_ref = strategy_cfg.get("webhook_ref", "")
        if webhook_ref:
            url = os.environ.get(webhook_ref, "")
            if url:
                return url

    # Standalone fallback: TP_WEBHOOK_<STRATEGY_UPPER>
    env_key = f"TP_WEBHOOK_{strategy_key.upper()}"
    url = os.environ.get(env_key, "")
    return url if url else None


def _format_strategy_summary(key: str, s: dict[str, Any], cfg: dict[str, Any]) -> dict[str, Any]:
    """Format a strategy config entry for API output, masking webhook URLs."""
    webhook_ref = s.get("webhook_ref", "")
    has_webhook = bool(os.environ.get(webhook_ref, "")) if webhook_ref else False
    # Also check standalone env var
    if not has_webhook:
        has_webhook = bool(os.environ.get(f"TP_WEBHOOK_{key.upper()}", ""))
    return {
        "key": key,
        "description": s.get("description", ""),
        "ticker": s.get("ticker", ""),
        "account_id": s.get("accountId", ""),
        "default_quantity": s.get("default_quantity", 1),
        "enabled": s.get("enabled", True),
        "status": s.get("status", ""),
        "position_type": s.get("position_type", ""),
        "webhook_ref": webhook_ref,
        "webhook_configured": has_webhook,
    }


def _db_query(sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    """Execute a read-only query against trading_system.db. Returns [] if DB missing."""
    db = _db_path()
    if db is None:
        return []
    try:
        conn = sqlite3.connect(str(db), check_same_thread=False)
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()
        cur.execute(sql, params)
        rows = [dict(r) for r in cur.fetchall()]
        conn.close()
        return rows
    except Exception as e:
        logger.warning("db_query_failed: %s", e)
        return []


def _read_state_files() -> dict[str, Any]:
    """Read all JSON files from data/state/ directory."""
    result: dict[str, Any] = {}
    state_dir = _state_dir()
    if state_dir is None:
        return result
    for f in state_dir.glob("*.json"):
        try:
            result[f.stem] = json.loads(f.read_text())
        except Exception:
            pass
    return result


def _build_where_clause(
    strategy: str | None,
    account_id: str | None,
    days: int | None,
    table_alias: str = "",
) -> tuple[str, list[Any]]:
    """Build WHERE clause and params for trade queries."""
    prefix = f"{table_alias}." if table_alias else ""
    conditions: list[str] = []
    params: list[Any] = []

    if strategy:
        conditions.append(f"{prefix}strategy = ?")
        params.append(strategy)
    if account_id:
        conditions.append(f"{prefix}account_id = ?")
        params.append(account_id)
    if days:
        cutoff = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()
        conditions.append(f"{prefix}sent_at >= ?")
        params.append(cutoff)

    where = ("WHERE " + " AND ".join(conditions)) if conditions else ""
    return where, params


def _mode_note() -> str:
    """Return a note about the current operating mode."""
    root = _relay_root()
    if root:
        return f"relay_mode (RELAY_DIR={root})"
    return "standalone_mode (set RELAY_DIR for full config access)"


# ---------------------------------------------------------------------------
# Tools — Strategy Management
# ---------------------------------------------------------------------------

@mcp.tool(
    name="tp_list_strategies",
    annotations={
        "title": "List TradersPost Strategies",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": False,
    },
)
async def tp_list_strategies() -> str:
    """List all configured strategies with their status, ticker, account, and webhook configuration.

    In relay mode (RELAY_DIR set): reads account_config.yaml for full strategy details.
    In standalone mode: returns empty list with a note to set RELAY_DIR.

    Shows whether each strategy's webhook URL is set in the environment (webhook_configured).
    Does NOT expose the actual webhook URL values.

    Returns:
        JSON with list of strategies and their key config fields:
        - key: strategy identifier used in other tools
        - description: human-readable description
        - ticker: instrument (MNQ, SIL, MGC, ES, etc.)
        - account_id: broker account number
        - default_quantity: contract count
        - enabled: whether strategy accepts signals
        - status: LIVE / DISABLED / etc.
        - webhook_ref: env var name that holds the URL
        - webhook_configured: True if the env var is set
    """
    cfg = _load_config()
    strategies = cfg.get("strategies", {})
    result = [_format_strategy_summary(k, v, cfg) for k, v in strategies.items()]
    accounts = cfg.get("accounts", {})
    aliases = cfg.get("aliases", {})
    return _json({
        "mode": _mode_note(),
        "strategies": result,
        "total": len(result),
        "accounts": {
            aid: {"name": a.get("name", ""), "equity": a.get("equity", 0), "status": a.get("status", "")}
            for aid, a in accounts.items()
        },
        "aliases": aliases,
        "note": (
            None if _relay_root()
            else "Set RELAY_DIR env var to point to your prop_futures_relay installation for full strategy config."
        ),
    })


@mcp.tool(
    name="tp_get_strategy",
    annotations={
        "title": "Get Strategy Details",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": False,
    },
)
async def tp_get_strategy(strategy: str) -> str:
    """Get full configuration for a specific strategy.

    Args:
        strategy: Strategy key (e.g. 'sil_crusher_tradovate_44942793'). Use tp_list_strategies to find keys.

    Returns:
        JSON with strategy config, account info, session window, and webhook status.
        The actual webhook URL is never exposed — only whether it's configured.

    Examples:
        - tp_get_strategy("sil_crusher_tradovate_44942793")
        - tp_get_strategy("coord_mnq_gmr_tradovate_44942793")
    """
    cfg = _load_config()
    if not cfg:
        return _json({
            "error": "no_config",
            "detail": "Set RELAY_DIR to your prop_futures_relay installation to use strategy management tools.",
        })

    strategies = cfg.get("strategies", {})
    strategy_key = cfg.get("aliases", {}).get(strategy, strategy)
    s = strategies.get(strategy_key)
    if s is None:
        return _json({"error": f"Strategy '{strategy}' not found. Use tp_list_strategies to see valid keys."})

    account_id = s.get("accountId", "")
    account_cfg = cfg.get("accounts", {}).get(account_id, {})
    session_key = f"{strategy_key}"
    session = cfg.get("session_windows", {}).get(session_key)

    result = _format_strategy_summary(strategy_key, s, cfg)
    result["account_config"] = {
        "name": account_cfg.get("name", ""),
        "equity": account_cfg.get("equity", 0),
        "max_daily_loss": account_cfg.get("max_daily_loss", 0),
        "status": account_cfg.get("status", ""),
        "trailing_dd": account_cfg.get("trailing_dd", {}),
    }
    if session:
        result["session_window"] = session
    return _json(result)


@mcp.tool(
    name="tp_toggle_strategy",
    annotations={
        "title": "Toggle Strategy Enabled/Disabled",
        "readOnlyHint": False,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": False,
    },
)
async def tp_toggle_strategy(params: ToggleStrategyInput) -> str:
    """Enable or disable a strategy in account_config.yaml.

    This modifies the local account_config.yaml. The relay must be restarted
    (or the config reloaded) for the change to take effect on the VPS.

    Requires RELAY_DIR to be set — cannot modify config in standalone mode.

    Args:
        params.strategy: Full strategy key (e.g. 'sil_crusher_tradovate_44942793')
        params.enabled: True to enable, False to disable

    Returns:
        JSON confirming the change with previous and new state.

    WARNING: Does NOT affect the running relay process — deploy to VPS separately.
    """
    cfg = _load_config()
    if not cfg:
        return _json({
            "error": "no_config",
            "detail": "Set RELAY_DIR to your prop_futures_relay installation to use strategy management tools.",
        })

    strategies = cfg.get("strategies", {})
    strategy_key = cfg.get("aliases", {}).get(params.strategy, params.strategy)
    if strategy_key not in strategies:
        return _json({"error": f"Strategy '{params.strategy}' not found. Use tp_list_strategies to see valid keys."})

    prev = strategies[strategy_key].get("enabled", True)
    strategies[strategy_key]["enabled"] = params.enabled
    cfg["strategies"] = strategies

    try:
        _save_config(cfg)
    except Exception as e:
        return _json({"error": f"Failed to save config: {e}"})

    return _json({
        "ok": True,
        "strategy": strategy_key,
        "previous_enabled": prev,
        "new_enabled": params.enabled,
        "note": "account_config.yaml updated locally. Restart relay or deploy to VPS for changes to take effect.",
    })


# ---------------------------------------------------------------------------
# Tools — Signal Submission
# ---------------------------------------------------------------------------

@mcp.tool(
    name="tp_send_signal",
    annotations={
        "title": "Send Trade Signal to TradersPost",
        "readOnlyHint": False,
        "destructiveHint": True,
        "idempotentHint": False,
        "openWorldHint": True,
    },
)
async def tp_send_signal(params: SendSignalInput) -> str:
    """Send a trade signal directly to a TradersPost webhook URL.

    IMPORTANT: By default this sends LIVE signals that will execute real trades.
    Always use test=True first to preview the trade plan without executing.

    The webhook URL is loaded from the environment variable named in the strategy's
    'webhook_ref' field (relay mode) or TP_WEBHOOK_<STRATEGY_KEY> (standalone mode).
    The URL is never logged or included in any response.

    Args:
        params.strategy: Strategy key from account_config.yaml (or standalone env var suffix)
        params.ticker: Instrument (e.g. 'MNQ', 'SIL', 'MGC', 'ES')
        params.action: 'buy', 'sell', 'exit', or 'cancel'
        params.quantity: Number of contracts (default: 1)
        params.sentiment: 'bullish', 'bearish', or 'flat' (optional)
        params.order_type: 'market', 'limit', or 'stop' (optional)
        params.take_profit: Take profit price (optional)
        params.stop_loss: Stop loss price (optional)
        params.test: True for dry-run, False for live execution (default: False)

    Returns:
        JSON with TradersPost response including trade plan details.
        The webhook URL is NOT included in the response.

    Error conditions:
        - "webhook_not_configured": env var for this strategy is not set
        - "strategy_not_found": strategy key doesn't exist in config
        - "strategy_disabled": strategy is currently disabled
        - HTTP error from TradersPost

    Examples:
        - Dry-run: tp_send_signal(strategy="sil_crusher_tradovate_44942793", ticker="SIL",
            action="buy", quantity=1, test=True)
        - Live exit: tp_send_signal(strategy="coord_mnq_gmr_tradovate_44942793", ticker="MNQ",
            action="exit", quantity=5)
        - Standalone: tp_send_signal(strategy="my_strategy", ticker="ES", action="buy",
            quantity=1, test=True)  # requires TP_WEBHOOK_MY_STRATEGY env var
    """
    cfg = _load_config()
    strategies = cfg.get("strategies", {})

    strategy_key = cfg.get("aliases", {}).get(params.strategy, params.strategy)
    s = strategies.get(strategy_key)

    # In relay mode, check if strategy exists and is enabled
    if cfg and s is None:
        return _json({"error": "strategy_not_found", "detail": f"'{params.strategy}' not in account_config.yaml"})

    if s is not None and not s.get("enabled", True):
        return _json({
            "error": "strategy_disabled",
            "detail": f"Strategy '{strategy_key}' is disabled. Use tp_toggle_strategy to enable it.",
        })

    url = _resolve_webhook_url(strategy_key, cfg)
    if not url:
        # Describe how to fix based on mode
        if _relay_root() and s:
            webhook_ref = s.get("webhook_ref", f"TP_WEBHOOK_{strategy_key.upper()}")
            detail = f"Env var '{webhook_ref}' is not set. Add it to your .env file."
        else:
            env_key = f"TP_WEBHOOK_{strategy_key.upper()}"
            detail = (
                f"Env var '{env_key}' is not set. "
                "In standalone mode, set TP_WEBHOOK_<STRATEGY_UPPER> to your TradersPost webhook URL."
            )
        return _json({
            "error": "webhook_not_configured",
            "detail": detail,
        })

    # Build TradersPost payload
    payload: dict[str, Any] = {
        "ticker": params.ticker.upper(),
        "action": params.action,
        "quantity": params.quantity,
    }
    if params.sentiment:
        payload["sentiment"] = params.sentiment
    if params.order_type:
        payload["orderType"] = params.order_type
    if params.take_profit is not None:
        payload["takeProfit"] = {"type": "price", "value": params.take_profit}
    if params.stop_loss is not None:
        payload["stopLoss"] = {"type": "price", "value": params.stop_loss}
    if params.test:
        payload["test"] = True

    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            resp = await client.post(url, json=payload)
            status_code = resp.status_code
            try:
                body = resp.json()
            except Exception:
                body = {"raw": resp.text[:500]}
    except httpx.TimeoutException:
        return _json({"error": "timeout", "detail": "TradersPost did not respond within 15s"})
    except httpx.RequestError as e:
        return _json({"error": "request_failed", "detail": str(e)})

    return _json({
        "ok": status_code < 400,
        "test_mode": params.test,
        "strategy": strategy_key,
        "http_status": status_code,
        "payload_sent": {k: v for k, v in payload.items() if k != "test"},
        "traderspost_response": body,
    })


# ---------------------------------------------------------------------------
# Tools — Trade History
# ---------------------------------------------------------------------------

@mcp.tool(
    name="tp_get_recent_trades",
    annotations={
        "title": "Get Recent Trade Signals",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": False,
    },
)
async def tp_get_recent_trades(params: GetTradesInput) -> str:
    """Query recent trade signals and TradersPost responses from local SQLite.

    Reads the webhook_responses table in trading_system.db which logs every
    signal sent to TradersPost along with the HTTP response.

    Requires RELAY_DIR to point to a prop_futures_relay installation with a
    trading_system.db file.

    Args:
        params.limit: Max records (1-100, default 20)
        params.strategy: Filter by strategy name (optional)
        params.account_id: Filter by account ID (optional)
        params.days: Lookback window in days (optional)

    Returns:
        JSON with list of trade records including:
        - sent_at: Timestamp
        - strategy, symbol, action, quantity
        - signal_price: Price when alert fired
        - response_status: HTTP status from TradersPost
        - success: Whether TradersPost accepted the signal
        - tp_signal_id: TradersPost signal ID for tracking
        - error_message: Any error details
    """
    db = _db_path()
    if db is None:
        return _json({
            "error": "db_not_found",
            "detail": (
                "trading_system.db not found. "
                "Set RELAY_DIR to your prop_futures_relay installation, or no signals have been sent yet."
            ),
        })

    where, p = _build_where_clause(params.strategy, params.account_id, params.days)
    p.append(params.limit)

    rows = _db_query(
        f"""
        SELECT id, trace_id, account_id, strategy, symbol, action, quantity,
               signal_price, webhook_url_hash, response_status, tp_signal_id,
               success, error_message, sent_at
        FROM webhook_responses
        {where}
        ORDER BY sent_at DESC
        LIMIT ?
        """,
        tuple(p),
    )

    for r in rows:
        r["success"] = bool(r.get("success"))

    return _json({
        "total_returned": len(rows),
        "filters": {
            "strategy": params.strategy,
            "account_id": params.account_id,
            "days": params.days,
        },
        "trades": rows,
    })


@mcp.tool(
    name="tp_get_fills",
    annotations={
        "title": "Get Fill Execution Data",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": False,
    },
)
async def tp_get_fills(params: GetTradesInput) -> str:
    """Query actual fill data (execution prices, slippage) from local SQLite.

    Reads the fills table which contains broker execution data imported via
    TradersPost CSV export or direct fill recording.

    Requires RELAY_DIR to point to a prop_futures_relay installation.

    Args:
        params.limit: Max records (1-100, default 20)
        params.strategy: Filter by strategy (optional)
        params.account_id: Filter by account ID (optional)
        params.days: Lookback window in days (optional)

    Returns:
        JSON with fill records including:
        - signal_price: Price when alert fired
        - fill_price: Actual broker execution price
        - slippage_ticks: Ticks of slippage (positive = adverse)
        - slippage_dollars: Dollar cost of slippage
    """
    db = _db_path()
    if db is None:
        return _json({
            "fills": [],
            "note": "Set RELAY_DIR to your prop_futures_relay installation to access fill data.",
        })

    where_parts: list[str] = []
    p: list[Any] = []
    if params.strategy:
        where_parts.append("strategy = ?")
        p.append(params.strategy)
    if params.account_id:
        where_parts.append("account_id = ?")
        p.append(params.account_id)
    if params.days:
        cutoff = (datetime.now(timezone.utc) - timedelta(days=params.days)).isoformat()
        where_parts.append("fill_time >= ?")
        p.append(cutoff)
    p.append(params.limit)

    where = ("WHERE " + " AND ".join(where_parts)) if where_parts else ""
    rows = _db_query(
        f"""
        SELECT id, trace_id, tp_signal_id, account_id, strategy, symbol, action,
               quantity, signal_price, fill_price, slippage_ticks, slippage_dollars,
               fill_time, source
        FROM fills
        {where}
        ORDER BY fill_time DESC
        LIMIT ?
        """,
        tuple(p),
    )

    return _json({
        "total_returned": len(rows),
        "filters": {"strategy": params.strategy, "account_id": params.account_id, "days": params.days},
        "fills": rows,
        "note": "Import TradersPost CSV with fill_tracker.py to populate this table." if not rows else None,
    })


@mcp.tool(
    name="tp_get_trade_stats",
    annotations={
        "title": "Get Trade Statistics",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": False,
    },
)
async def tp_get_trade_stats(params: GetStatsInput) -> str:
    """Aggregate trade statistics — signal success rate, fill slippage, per-strategy breakdown.

    Requires RELAY_DIR pointing to a relay installation with trading_system.db.

    Args:
        params.strategy: Filter by strategy (optional)
        params.account_id: Filter by account ID (optional)
        params.days: Lookback period in days (default 30)

    Returns:
        JSON with:
        - webhook_stats: Signal delivery success/failure rate to TradersPost
        - fill_stats: Slippage summary (avg ticks, dollar cost, adverse vs favorable)
        - by_strategy: Per-strategy signal counts and success rates
        - by_account: Per-account breakdown
    """
    db = _db_path()
    if db is None:
        return _json({
            "error": "db_not_found",
            "detail": "Set RELAY_DIR to your prop_futures_relay installation to access trade statistics.",
        })

    cutoff = (datetime.now(timezone.utc) - timedelta(days=params.days)).isoformat()
    extra_conds: list[str] = ["sent_at >= ?"]
    extra_params: list[Any] = [cutoff]
    if params.strategy:
        extra_conds.append("strategy = ?")
        extra_params.append(params.strategy)
    if params.account_id:
        extra_conds.append("account_id = ?")
        extra_params.append(params.account_id)
    where = "WHERE " + " AND ".join(extra_conds)

    webhook_rows = _db_query(
        f"""
        SELECT COUNT(*) as total,
               SUM(CASE WHEN success=1 THEN 1 ELSE 0 END) as successes,
               SUM(CASE WHEN success=0 THEN 1 ELSE 0 END) as failures
        FROM webhook_responses {where}
        """,
        tuple(extra_params),
    )
    wh = webhook_rows[0] if webhook_rows else {}
    total = wh.get("total", 0) or 0
    webhook_stats = {
        "total_signals": total,
        "successes": wh.get("successes", 0) or 0,
        "failures": wh.get("failures", 0) or 0,
        "success_rate_pct": round((wh.get("successes", 0) or 0) / total * 100, 1) if total else None,
        "period_days": params.days,
    }

    by_strat = _db_query(
        f"""
        SELECT strategy,
               COUNT(*) as total,
               SUM(CASE WHEN success=1 THEN 1 ELSE 0 END) as successes,
               MAX(sent_at) as last_signal
        FROM webhook_responses {where}
        GROUP BY strategy ORDER BY total DESC
        """,
        tuple(extra_params),
    )

    by_account = _db_query(
        f"""
        SELECT account_id,
               COUNT(*) as total,
               SUM(CASE WHEN success=1 THEN 1 ELSE 0 END) as successes
        FROM webhook_responses {where}
        GROUP BY account_id ORDER BY total DESC
        """,
        tuple(extra_params),
    )

    # Use fill_time (not imported_at) to match the fills table schema
    fill_conds = ["fill_time >= ?"]
    fill_params = [cutoff]
    if params.strategy:
        fill_conds.append("strategy = ?")
        fill_params.append(params.strategy)
    if params.account_id:
        fill_conds.append("account_id = ?")
        fill_params.append(params.account_id)
    fill_where = "WHERE " + " AND ".join(fill_conds)

    fill_rows = _db_query(
        f"""
        SELECT COUNT(*) as total,
               AVG(slippage_ticks) as avg_ticks,
               AVG(slippage_dollars) as avg_dollars,
               SUM(slippage_dollars) as total_cost,
               MAX(slippage_ticks) as worst_adverse,
               MIN(slippage_ticks) as best_favorable,
               SUM(CASE WHEN slippage_ticks > 0.01 THEN 1 ELSE 0 END) as adverse_count
        FROM fills {fill_where}
        """,
        tuple(fill_params),
    )
    fr = fill_rows[0] if fill_rows else {}
    fill_total = fr.get("total", 0) or 0
    fill_stats = {
        "total_fills": fill_total,
        "avg_slippage_ticks": round(fr.get("avg_ticks") or 0, 2) if fill_total else None,
        "avg_slippage_dollars": round(fr.get("avg_dollars") or 0, 2) if fill_total else None,
        "total_slippage_cost": round(fr.get("total_cost") or 0, 2) if fill_total else None,
        "worst_adverse_ticks": round(fr.get("worst_adverse") or 0, 2) if fill_total else None,
        "best_favorable_ticks": round(fr.get("best_favorable") or 0, 2) if fill_total else None,
        "adverse_pct": round((fr.get("adverse_count") or 0) / fill_total * 100, 1) if fill_total else None,
        "note": "Import TradersPost CSV via fill_tracker.py to populate fill data." if not fill_total else None,
    }

    return _json({
        "webhook_stats": webhook_stats,
        "fill_stats": fill_stats,
        "by_strategy": by_strat,
        "by_account": by_account,
    })


# ---------------------------------------------------------------------------
# Tools — Position State
# ---------------------------------------------------------------------------

@mcp.tool(
    name="tp_get_positions",
    annotations={
        "title": "Get Current Positions",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": False,
    },
)
async def tp_get_positions() -> str:
    """Get current position state from relay state JSON files or relay API.

    In relay mode (RELAY_DIR set): reads data/state/*.json files written by the
    relay's state machine. These reflect what the relay believes each strategy holds.

    Falls back to RELAY_URL/health/strategies if state files are not found.

    Returns:
        JSON with per-strategy position state including:
        - state: FLAT / IN_POSITION / PENDING_ENTRY / PENDING_EXIT / HALTED
        - entered_at: When position was entered
        - direction: long or short
        - entry_price: Price at entry
    """
    state_files = _read_state_files()

    if not state_files:
        # Fall back to relay health endpoint if configured
        relay = _relay_url()
        if relay:
            try:
                async with httpx.AsyncClient(timeout=5.0) as client:
                    resp = await client.get(f"{relay}/health/strategies", headers=_relay_auth_headers())
                    if resp.status_code == 200:
                        return _json({"source": "relay_api", "data": resp.json()})
            except Exception:
                pass

        return _json({
            "positions": {},
            "note": (
                "No state files found. Set RELAY_DIR to your relay installation, "
                "or set RELAY_URL to reach the running relay API."
            ),
        })

    return _json({
        "source": "state_files",
        "positions": state_files,
        "count": len(state_files),
    })


@mcp.tool(
    name="tp_get_daily_pnl",
    annotations={
        "title": "Get Daily P&L by Account",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": False,
    },
)
async def tp_get_daily_pnl() -> str:
    """Get today's P&L estimates from the daily loss tracker state file.

    Reads daily_pnl_state.json written by the relay's DailyLossTracker.
    Shows per-account estimated P&L and remaining loss budget.

    Falls back to RELAY_URL/health if the state file is not found.

    Returns:
        JSON with per-account P&L estimates and global totals.

    Note: These are ESTIMATED P&L values from signal tracking, not confirmed broker fills.
    """
    pnl_path = _daily_pnl_path()
    if pnl_path and pnl_path.exists():
        try:
            data = json.loads(pnl_path.read_text())
            return _json({"source": "daily_pnl_state.json", "data": data})
        except Exception as e:
            logger.warning("daily_pnl_read_failed: %s", e)

    # Fall back to relay API
    relay = _relay_url()
    if relay:
        try:
            async with httpx.AsyncClient(timeout=5.0) as client:
                resp = await client.get(f"{relay}/health", headers=_relay_auth_headers())
                if resp.status_code == 200:
                    health = resp.json()
                    pnl_section = health.get("daily_pnl", health.get("risk", {}))
                    return _json({"source": "relay_api", "data": pnl_section})
        except Exception:
            pass

    return _json({
        "pnl": {},
        "note": (
            "daily_pnl_state.json not found and relay API unreachable. "
            "Set RELAY_DIR to your relay installation or RELAY_URL to the running relay."
        ),
    })


# ---------------------------------------------------------------------------
# Tools — Health & Status
# ---------------------------------------------------------------------------

@mcp.tool(
    name="tp_get_relay_health",
    annotations={
        "title": "Get Relay Health",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": True,
    },
)
async def tp_get_relay_health() -> str:
    """Check relay health via the /health endpoint.

    Requires RELAY_URL env var (e.g. https://relay.yourdomain.app).

    Returns:
        JSON with relay status including version, uptime, and component health.
        Returns {"error": "not_configured"} if RELAY_URL is not set.
        Returns {"error": "unreachable"} if the relay is down.
    """
    relay = _relay_url()
    if not relay:
        return _json({
            "error": "not_configured",
            "detail": "Set RELAY_URL env var to your relay's base URL (e.g. https://relay.themostboringdomain.app).",
        })

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.get(f"{relay}/health", headers=_relay_auth_headers())
            return _json({
                "ok": resp.status_code == 200,
                "http_status": resp.status_code,
                "relay_url": relay,
                "data": resp.json() if resp.status_code == 200 else {"raw": resp.text[:500]},
            })
    except httpx.TimeoutException:
        return _json({"error": "timeout", "relay_url": relay, "detail": "Relay did not respond within 10s"})
    except Exception as e:
        return _json({"error": "unreachable", "relay_url": relay, "detail": str(e)})


@mcp.tool(
    name="tp_get_strategy_health",
    annotations={
        "title": "Get Per-Strategy Health",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": True,
    },
)
async def tp_get_strategy_health() -> str:
    """Get per-strategy health status from the relay's /health/strategies endpoint.

    Returns signal counts, enabled status, last signal time, and any halts
    per strategy as reported by the running relay process.

    Requires RELAY_URL env var.

    Returns:
        JSON with per-strategy status from the relay API.
        Returns {"error": "not_configured"} if RELAY_URL is not set.
    """
    relay = _relay_url()
    if not relay:
        return _json({
            "error": "not_configured",
            "detail": "Set RELAY_URL env var to your relay's base URL (e.g. https://relay.themostboringdomain.app).",
        })

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.get(f"{relay}/health/strategies", headers=_relay_auth_headers())
            return _json({
                "ok": resp.status_code == 200,
                "http_status": resp.status_code,
                "data": resp.json() if resp.status_code == 200 else {"raw": resp.text[:500]},
            })
    except Exception as e:
        return _json({"error": "unreachable", "detail": str(e)})


# ---------------------------------------------------------------------------
# Tools — Control (flatten / pause / resume)
# ---------------------------------------------------------------------------

async def _post_control(path: str, *, action_label: str) -> str:
    """POST to a control endpoint, trying Forge console first then relay.

    Forge console (FORGE_CONSOLE_URL) is tried first — it owns flatten/pause for
    trident-forge strategies. Falls back to relay-native control endpoints.
    Returns structured JSON with ok/error and any response body.
    """
    forge = _forge_console_url()
    relay = _relay_url()

    if not forge and not relay:
        return _json({
            "error": "not_configured",
            "detail": (
                f"Cannot execute {action_label}. "
                "Set FORGE_CONSOLE_URL (e.g. http://localhost:8090) or RELAY_URL."
            ),
        })

    targets: list[tuple[str, dict[str, str]]] = []
    if forge:
        targets.append((forge + path, _forge_auth_headers()))
    if relay:
        targets.append((relay + path, _relay_auth_headers()))

    last_err = ""
    for url, headers in targets:
        try:
            async with httpx.AsyncClient(timeout=10.0) as client:
                resp = await client.post(url, headers=headers)
                try:
                    body = resp.json()
                except Exception:
                    body = {"raw": resp.text[:500]}
                return _json({
                    "ok": resp.status_code < 400,
                    "action": action_label,
                    "http_status": resp.status_code,
                    "response": body,
                })
        except Exception as e:
            last_err = str(e)
            continue

    return _json({"error": "all_targets_failed", "action": action_label, "detail": last_err})


@mcp.tool(
    name="tp_system_status",
    annotations={
        "title": "System Status — Operational Checklist",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": True,
    },
)
async def tp_system_status() -> str:
    """Consolidated operational checklist — run this at the start of every trading session.

    Checks relay health, engine paused state, per-strategy health, current positions,
    and today's P&L vs limits in a single call. Returns a structured pass/fail for
    each check so you can confirm the system is ready before any session opens.

    Returns:
        JSON with:
        - relay: health check result (ok / unreachable / not_configured)
        - engine_paused: whether the relay engine is halted
        - strategies: enabled/disabled/halted state per strategy
        - positions: current open positions
        - daily_pnl: estimated P&L vs daily loss limits
        - checklist: pass/fail summary for each operational check
        - overall_ready: True only if all checks pass
    """
    relay = _relay_url()
    forge = _forge_console_url()
    results: dict[str, object] = {}
    checklist: dict[str, str] = {}

    # 1 — Relay health
    relay_ok = False
    if relay:
        try:
            async with httpx.AsyncClient(timeout=8.0) as client:
                r = await client.get(f"{relay}/health", headers=_relay_auth_headers())
                relay_ok = r.status_code == 200
                try:
                    results["relay"] = r.json()
                except Exception:
                    results["relay"] = {"raw": r.text[:300]}
                # Extract paused state if present
                health_data = results["relay"] if isinstance(results["relay"], dict) else {}
                engine_paused = health_data.get("engine_paused", False)
                results["engine_paused"] = engine_paused
                checklist["relay_up"] = "PASS" if relay_ok else "FAIL — relay returned non-200"
                checklist["engine_running"] = (
                    "FAIL — engine is PAUSED (new entries blocked)" if engine_paused else "PASS"
                )
        except Exception as e:
            results["relay"] = {"error": str(e)}
            checklist["relay_up"] = f"FAIL — {e}"
            checklist["engine_running"] = "UNKNOWN — relay unreachable"
    else:
        results["relay"] = "not_configured"
        checklist["relay_up"] = "SKIP — RELAY_URL not set"
        checklist["engine_running"] = "SKIP — RELAY_URL not set"

    # 2 — Strategy health
    strategy_health: dict[str, object] = {}
    if relay:
        try:
            async with httpx.AsyncClient(timeout=8.0) as client:
                r = await client.get(f"{relay}/health/strategies", headers=_relay_auth_headers())
                if r.status_code == 200:
                    strategy_health = r.json()
        except Exception:
            pass
    results["strategies"] = strategy_health

    halted = [k for k, v in strategy_health.items() if isinstance(v, dict) and v.get("halted")]
    disabled = [k for k, v in strategy_health.items() if isinstance(v, dict) and not v.get("enabled", True)]
    checklist["strategy_halts"] = (
        f"FAIL — halted strategies: {', '.join(halted)}" if halted else "PASS"
    )
    checklist["strategy_enabled"] = (
        f"WARN — disabled strategies: {', '.join(disabled)}" if disabled else "PASS"
    )

    # 3 — Positions
    state_files = _read_state_files()
    results["positions"] = state_files
    open_pos = [k for k, v in state_files.items() if isinstance(v, dict) and v.get("state") not in ("FLAT", None, "")]
    checklist["open_positions"] = f"{len(open_pos)} open: {', '.join(open_pos)}" if open_pos else "PASS — all flat"

    # 4 — Daily P&L
    pnl_data: dict[str, object] = {}
    pnl_path = _daily_pnl_path()
    if pnl_path and pnl_path.exists():
        try:
            pnl_data = json.loads(pnl_path.read_text())
        except Exception:
            pass
    elif relay:
        try:
            async with httpx.AsyncClient(timeout=5.0) as client:
                r = await client.get(f"{relay}/health", headers=_relay_auth_headers())
                if r.status_code == 200:
                    h = r.json()
                    pnl_data = h.get("daily_pnl", h.get("risk", {}))
        except Exception:
            pass
    results["daily_pnl"] = pnl_data

    # Detect any account approaching daily loss limit
    pnl_warnings: list[str] = []
    for acct, info in (pnl_data.items() if isinstance(pnl_data, dict) else []):
        if isinstance(info, dict):
            remaining = info.get("remaining_loss_budget", info.get("budget_remaining"))
            if remaining is not None and float(remaining) < 300:
                pnl_warnings.append(f"{acct}: ${remaining:.0f} budget remaining")
    checklist["daily_loss_budget"] = (
        f"WARN — low budget: {'; '.join(pnl_warnings)}" if pnl_warnings else "PASS"
    )

    overall_ready = all(
        v.startswith("PASS") or v.startswith("SKIP") or v.startswith("WARN")
        for v in checklist.values()
        if not v.startswith("UNKNOWN")
    ) and relay_ok

    return _json({
        "overall_ready": overall_ready,
        "checklist": checklist,
        "relay": results.get("relay"),
        "engine_paused": results.get("engine_paused"),
        "strategies": results.get("strategies"),
        "positions": results.get("positions"),
        "daily_pnl": results.get("daily_pnl"),
        "sources": {
            "relay_url": relay or "not set",
            "forge_console_url": forge or "not set",
            "state_dir": str(_state_dir() or "not found"),
        },
    })


@mcp.tool(
    name="tp_eval_status",
    annotations={
        "title": "Eval Account Progress",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": False,
    },
)
async def tp_eval_status() -> str:
    """Check eval account progress — P&L vs profit target, distance to drawdown limits.

    Reads from relay daily P&L state and account config. Shows how far each
    eval-type account is from hitting the profit target or triggering a loss limit.

    Useful for: daily session planning, deciding whether to run aggressive or
    conservative sizing, and determining readiness to pass the eval.

    Returns:
        JSON with per-account eval progress:
        - account_type: eval / standard / funded
        - pnl_today: estimated P&L today
        - profit_target: eval pass threshold (None if not an eval account)
        - target_remaining: dollars left to hit the target
        - daily_loss_limit: max loss before account is breached
        - daily_loss_remaining: budget left today
        - trailing_dd_remaining: distance to trailing drawdown limit
        - status: on_track / at_risk / near_target / target_hit
    """
    cfg = _load_config()
    accounts = cfg.get("accounts", {})

    # Get P&L state
    pnl_data: dict[str, object] = {}
    pnl_path = _daily_pnl_path()
    if pnl_path and pnl_path.exists():
        try:
            pnl_data = json.loads(pnl_path.read_text())
        except Exception:
            pass

    relay = _relay_url()
    if not pnl_data and relay:
        try:
            async with httpx.AsyncClient(timeout=5.0) as client:
                r = await client.get(f"{relay}/health", headers=_relay_auth_headers())
                if r.status_code == 200:
                    h = r.json()
                    pnl_data = h.get("daily_pnl", h.get("risk", {}))
        except Exception:
            pass

    eval_accounts: list[dict[str, object]] = []
    for acct_id, acct in accounts.items():
        acct_type = acct.get("type", "unknown")
        profit_target = acct.get("profit_target")
        max_daily_loss = acct.get("max_daily_loss", 0)
        trailing_dd = acct.get("trailing_dd", 0)
        trailing_dd_buffer = acct.get("trailing_dd_buffer", 0)

        pnl_info = pnl_data.get(acct_id, {}) if isinstance(pnl_data, dict) else {}
        pnl_today = float(pnl_info.get("pnl_today", 0)) if isinstance(pnl_info, dict) else 0.0
        remaining_budget = float(pnl_info.get("remaining_loss_budget", max_daily_loss)) if isinstance(pnl_info, dict) else float(max_daily_loss)

        target_remaining = (float(profit_target) - pnl_today) if profit_target else None

        if profit_target and pnl_today >= float(profit_target):
            status = "TARGET_HIT"
        elif remaining_budget < float(max_daily_loss) * 0.2:
            status = "AT_RISK"
        elif profit_target and target_remaining is not None and target_remaining < float(profit_target) * 0.2:
            status = "NEAR_TARGET"
        else:
            status = "ON_TRACK"

        eval_accounts.append({
            "account_id": acct_id,
            "name": acct.get("name", acct_id),
            "account_type": acct_type,
            "pnl_today": round(pnl_today, 2),
            "profit_target": profit_target,
            "target_remaining": round(target_remaining, 2) if target_remaining is not None else None,
            "daily_loss_limit": max_daily_loss,
            "daily_loss_remaining": round(remaining_budget, 2),
            "trailing_dd_limit": trailing_dd,
            "trailing_dd_buffer": trailing_dd_buffer,
            "status": status,
        })

    return _json({
        "accounts": eval_accounts,
        "note": (
            "P&L values are relay estimates from signal tracking — not confirmed broker fills. "
            "Always verify against your TradersPost / broker dashboard before passing judgment on target."
        ),
    })


@mcp.tool(
    name="tp_flatten_all",
    annotations={
        "title": "Emergency Flatten — All Positions",
        "readOnlyHint": False,
        "destructiveHint": True,
        "idempotentHint": False,
        "openWorldHint": True,
    },
)
async def tp_flatten_all() -> str:
    """Send EXIT signals to all open positions immediately.

    DESTRUCTIVE — sends live exit signals that will close real positions.
    Use only in emergencies: approaching drawdown limit, system malfunction,
    or intentional session end.

    Targets Forge console (/api/control/flatten-all) first, then relay.
    Auth: CONSOLE_TOKEN (forge) or CONTROL_SECRET (relay).

    Returns:
        JSON with exits sent per strategy and any errors.
    """
    return await _post_control("/api/control/flatten-all", action_label="flatten_all")


@mcp.tool(
    name="tp_flatten_strategy",
    annotations={
        "title": "Flatten Single Strategy Position",
        "readOnlyHint": False,
        "destructiveHint": True,
        "idempotentHint": False,
        "openWorldHint": True,
    },
)
async def tp_flatten_strategy(strategy_id: str) -> str:
    """Send an EXIT signal for a single strategy's open position.

    DESTRUCTIVE — sends a live exit signal to close the position for this strategy only.

    Args:
        strategy_id: Strategy identifier (e.g. 'coord_mnq_gmr', 'sil_crusher').
                     Use tp_list_strategies to see valid IDs.

    Returns:
        JSON with exit send result and any errors.
    """
    # Basic sanitization — strategy IDs are alphanumeric + underscores only
    import re
    if not re.match(r"^[a-z0-9_]{1,80}$", strategy_id):
        return _json({"error": "invalid_strategy_id", "detail": "Strategy ID must match [a-z0-9_]{1,80}"})
    return await _post_control(f"/api/control/flatten/{strategy_id}", action_label=f"flatten_{strategy_id}")


@mcp.tool(
    name="tp_pause_engine",
    annotations={
        "title": "Pause Trading Engine (Block New Entries)",
        "readOnlyHint": False,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": True,
    },
)
async def tp_pause_engine() -> str:
    """Pause the trading engine — blocks all new entry signals. Exits still fire.

    Use when: you want to stop taking new positions without closing existing ones,
    ahead of a high-impact news event, or when you need time to review P&L.

    EXITS ARE SACRED — pausing does not block exit signals.

    Use tp_resume_engine to re-enable entries.

    Returns:
        JSON confirming the pause was applied.
    """
    return await _post_control("/api/control/pause", action_label="pause_engine")


@mcp.tool(
    name="tp_resume_engine",
    annotations={
        "title": "Resume Trading Engine (Re-enable Entries)",
        "readOnlyHint": False,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": True,
    },
)
async def tp_resume_engine() -> str:
    """Resume the trading engine after a pause — re-enables new entry signals.

    Use after tp_pause_engine once you are ready to allow new positions.
    Check tp_system_status first to confirm the system is healthy before resuming.

    Returns:
        JSON confirming the engine was resumed.
    """
    return await _post_control("/api/control/resume", action_label="resume_engine")


# ---------------------------------------------------------------------------
# Resources — static context
# ---------------------------------------------------------------------------

@mcp.resource("traderspost://signal-format")
async def signal_format_resource() -> str:
    """TradersPost webhook signal format reference."""
    return """TradersPost Webhook Signal Format
===================================

POST to webhook URL with JSON body:

Required fields:
  ticker   (string)  — Instrument: "MNQ", "SIL", "MGC", "ES", "NQ", etc.
  action   (string)  — "buy", "sell", "exit", "cancel"

Optional fields:
  quantity    (int)    — Number of contracts (default: strategy default)
  sentiment   (string) — "bullish", "bearish", "flat"
  orderType   (string) — "market", "limit", "stop"
  takeProfit  (object) — {"type": "price", "value": 20100.0}
  stopLoss    (object) — {"type": "price", "value": 19900.0}
  test        (bool)   — true = dry-run, returns trade plan only

Response:
  {
    "id": "signal-uuid",
    "success": true,
    "tradePlan": {
      "action": "buy",
      "orderType": "market",
      "quantity": 5,
      "takeProfit": null,
      "stopLoss": null
    }
  }

Webhook URL env vars:
  In relay mode: each strategy's webhook_ref field names the env var.
  In standalone mode: TP_WEBHOOK_<STRATEGY_KEY_UPPER>

Use tp_list_strategies to see configured strategies and their webhook_ref names.
Always test with test=true before sending live signals.
"""


@mcp.resource("traderspost://active-accounts")
async def active_accounts_resource() -> str:
    """Current active account configuration summary."""
    cfg = _load_config()
    if not cfg:
        return (
            "Active Accounts\n===============\n\n"
            "No account_config.yaml found.\n"
            "Set RELAY_DIR to your prop_futures_relay installation to see account details."
        )
    accounts = cfg.get("accounts", {})
    strategies = cfg.get("strategies", {})
    lines = ["Active Accounts\n===============\n"]
    for aid, a in accounts.items():
        lines.append(f"Account {aid}: {a.get('name', '')} — {a.get('status', '')}")
        lines.append(f"  Equity: ${a.get('equity', 0):,.0f}")
        lines.append(f"  Max daily loss: ${a.get('max_daily_loss', 0):,.0f}")
        dd = a.get("trailing_dd", {})
        if dd:
            lines.append(
                f"  Trailing DD: ${dd.get('max_trailing_dd', 0):,.0f} "
                f"(buffer: ${dd.get('guard_buffer', 0):,.0f})"
            )
        strats_for = [k for k, s in strategies.items() if s.get("accountId") == aid]
        lines.append(f"  Strategies: {', '.join(strats_for)}")
        lines.append("")
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Entrypoint
# ---------------------------------------------------------------------------

def main() -> None:
    mcp.run(transport="stdio")


if __name__ == "__main__":
    main()
