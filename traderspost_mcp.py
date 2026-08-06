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
    RELAY_URL             Base URL of the running relay for health checks (optional).
                           Example: https://<RELAY_HOST>  (set <RELAY_HOST> to your own host).
    CONTROL_SECRET        Sent as the X-Control-Secret header on all relay API calls.
    FORGE_CONSOLE_URL     Trident Forge console base URL for control endpoints (optional).
    CONSOLE_TOKEN         Sent as the X-Console-Token header on Forge console calls.
    TP_ATTEMPT_LOG        Path to the signal-attempt JSONL audit log.
                           Default: ~/.traderspost-mcp/signal_attempts.jsonl
    TP_DEDUP_WINDOW_SEC   Seconds within which an identical LIVE ENTRY is refused as a
                           duplicate. Default: 30. Exits are never deduplicated.

Response envelope (every tool):
    Success: {"ok": true,  "data": <result>, ...}
    Failure: {"ok": false, "code": "<machine_code>", "detail": "<human readable>", ...}
    `ok` reflects SEMANTIC success, NOT the HTTP status. A TradersPost HTTP 200 with
    body.success=false is a REJECTION and returns ok=false.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Annotated, Any, Optional

import httpx
from mcp.server.fastmcp import FastMCP
from pydantic import Field

try:
    import yaml
except ImportError:  # pragma: no cover - yaml is a hard dep in practice
    yaml = None  # type: ignore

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
# Response envelope
# ---------------------------------------------------------------------------
#
# ONE shape everywhere. `ok` is semantic (did the thing the caller wanted happen),
# never a raw HTTP status. Errors always carry a machine `code` and a human `detail`.


def _json(data: object) -> str:
    return json.dumps(data, indent=2, default=str)


def _ok(data: Any = None, **extra: Any) -> str:
    out: dict[str, Any] = {"ok": True}
    if data is not None:
        out["data"] = data
    out.update(extra)
    return _json(out)


def _err(code: str, detail: str, **extra: Any) -> str:
    out: dict[str, Any] = {"ok": False, "code": code, "detail": detail}
    out.update(extra)
    return _json(out)


def _validate_enum(field: str, value: str, allowed: set[str]) -> Optional[str]:
    """Return an error-envelope string if value is not allowed, else None."""
    if value not in allowed:
        return _err(
            "invalid_argument",
            f"{field} must be one of {sorted(allowed)}, got '{value}'",
        )
    return None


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
    for candidate in [
        root / "account_config.yaml",
        root / "config" / "account_config.yaml",
    ]:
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


# ---------------------------------------------------------------------------
# HTTP Transport Layer
# ---------------------------------------------------------------------------
#
# ONE place that touches httpx. ONE timeout policy. ONE normalized result shape.
# Per-backend clients (RelayClient / ForgeClient / WebhookClient) resolve their
# base URL and auth headers from the environment AT CALL TIME (no module-load
# surprises) and route every request through HTTPTransport.
#
# Tests substitute network behaviour by patching `HTTPTransport.request`
# (or the module-level `_transport`). This is the single seam.

# Transport result shape:
#   {"transport_ok": bool,      # True iff an HTTP response was received (any status)
#    "status_code": int | None, # HTTP status, or None on transport failure
#    "body": Any,               # parsed JSON, or {"raw": "..."} if not JSON, or None
#    "error": str | None,       # human detail when transport_ok is False
#    "error_code": str | None}  # machine code: "timeout" | "request_failed" | ...


class HTTPTransport:
    """Single HTTP execution seam: one timeout policy, one normalized result."""

    DEFAULT_TIMEOUT = 10.0

    async def request(
        self,
        method: str,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        json_body: Any = None,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        t = self.DEFAULT_TIMEOUT if timeout is None else timeout
        try:
            async with httpx.AsyncClient(timeout=t) as client:
                resp = await client.request(
                    method, url, headers=headers or {}, json=json_body
                )
        except httpx.TimeoutException:
            return {
                "transport_ok": False,
                "status_code": None,
                "body": None,
                "error": f"No response within {t}s",
                "error_code": "timeout",
            }
        except httpx.RequestError as e:
            return {
                "transport_ok": False,
                "status_code": None,
                "body": None,
                "error": str(e),
                "error_code": "request_failed",
            }
        try:
            body = resp.json()
        except Exception:
            body = {"raw": resp.text[:500]}
        return {
            "transport_ok": True,
            "status_code": resp.status_code,
            "body": body,
            "error": None,
            "error_code": None,
        }


_transport = HTTPTransport()


class _BaseBackendClient:
    """A backend with a base URL + auth headers resolved from env at call time."""

    name = "backend"

    def __init__(self, transport: HTTPTransport) -> None:
        self._t = transport

    def base_url(self) -> str:
        raise NotImplementedError

    def auth_headers(self) -> dict[str, str]:
        return {}

    def configured(self) -> bool:
        return bool(self.base_url())

    async def request(
        self,
        method: str,
        path: str,
        *,
        json_body: Any = None,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        base = self.base_url()
        if not base:
            return {
                "transport_ok": False,
                "status_code": None,
                "body": None,
                "error": f"{self.name} base URL not configured",
                "error_code": "not_configured",
            }
        return await self._t.request(
            method,
            base + path,
            headers=self.auth_headers(),
            json_body=json_body,
            timeout=timeout,
        )

    async def get(self, path: str, *, timeout: float | None = None) -> dict[str, Any]:
        return await self.request("GET", path, timeout=timeout)

    async def post(
        self, path: str, *, json_body: Any = None, timeout: float | None = None
    ) -> dict[str, Any]:
        return await self.request("POST", path, json_body=json_body, timeout=timeout)


class RelayClient(_BaseBackendClient):
    """prop_futures_relay HTTP API (RELAY_URL + X-Control-Secret header)."""

    name = "relay"

    def base_url(self) -> str:
        return os.environ.get("RELAY_URL", "")

    def auth_headers(self) -> dict[str, str]:
        secret = os.environ.get("CONTROL_SECRET", "")
        return {"X-Control-Secret": secret} if secret else {}


class ForgeClient(_BaseBackendClient):
    """Trident Forge console API (FORGE_CONSOLE_URL + X-Console-Token header)."""

    name = "forge"

    def base_url(self) -> str:
        return os.environ.get("FORGE_CONSOLE_URL", "")

    def auth_headers(self) -> dict[str, str]:
        token = os.environ.get("CONSOLE_TOKEN", "")
        return {"X-Console-Token": token} if token else {}


class WebhookClient:
    """Fires TradersPost webhook signals.

    The webhook URL itself is the capability token, so no extra auth header is
    added. The URL is never logged or returned to the caller.
    """

    name = "webhook"

    def __init__(self, transport: HTTPTransport) -> None:
        self._t = transport

    async def send(
        self, url: str, payload: dict[str, Any], *, timeout: float = 15.0
    ) -> dict[str, Any]:
        return await self._t.request("POST", url, json_body=payload, timeout=timeout)


relay_client = RelayClient(_transport)
forge_client = ForgeClient(_transport)
webhook_client = WebhookClient(_transport)


def _relay_url() -> str:
    return relay_client.base_url()


def _forge_console_url() -> str:
    return forge_client.base_url()


# ---------------------------------------------------------------------------
# Config I/O
# ---------------------------------------------------------------------------


def _load_config() -> dict[str, Any]:
    """Load account_config.yaml. Returns empty dict if not available."""
    path = _account_config_path()
    if path is None or yaml is None:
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
    if path is None or yaml is None:
        raise RuntimeError(
            "No account_config.yaml found. Set RELAY_DIR to a valid prop_futures_relay installation."
        )
    with open(path, "w") as f:
        yaml.dump(cfg, f, default_flow_style=False, allow_unicode=True, sort_keys=False)


# ---------------------------------------------------------------------------
# Replay-safety primitives (used by tp_send_signal)
# ---------------------------------------------------------------------------
#
# EXITS ARE SACRED. The duplicate guard below applies to LIVE ENTRY signals only
# (buy / sell). Exit and cancel actions are NEVER deduplicated and NEVER blocked
# by these helpers.

ENTRY_ACTIONS = {"buy", "sell"}
EXIT_ACTIONS = {"exit", "cancel"}
ALL_ACTIONS = ENTRY_ACTIONS | EXIT_ACTIONS


def _is_entry_action(action: str) -> bool:
    return action.lower() in ENTRY_ACTIONS


def _attempt_log_path() -> Path:
    override = os.environ.get("TP_ATTEMPT_LOG")
    if override:
        return Path(override)
    return Path.home() / ".traderspost-mcp" / "signal_attempts.jsonl"


def _dedup_window_sec() -> float:
    try:
        return float(os.environ.get("TP_DEDUP_WINDOW_SEC", "30"))
    except (ValueError, TypeError):
        return 30.0


def _signal_hash(action: str, strategy: str, ticker: str, quantity: int) -> str:
    raw = f"{action.lower()}|{strategy}|{ticker.upper()}|{quantity}"
    return hashlib.sha256(raw.encode()).hexdigest()[:16]


def _write_attempt_log(record: dict[str, Any]) -> Optional[str]:
    """Append a one-line JSON attempt record BEFORE the POST (the 'we tried' record).

    Returns an error string if the write failed, else None. NEVER raises — but the
    caller surfaces any failure as a warning rather than swallowing it. A logging
    hiccup must never block a send (exits are sacred).
    """
    try:
        path = _attempt_log_path()
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(path, "a") as f:
            f.write(json.dumps(record, default=str) + "\n")
        return None
    except Exception as e:  # noqa: BLE001 - surfaced to caller, not swallowed
        logger.warning("attempt_log_write_failed: %s", e)
        return str(e)


def _recent_live_entry_attempts(window_sec: float) -> list[dict[str, Any]]:
    """Read attempt-log records that are LIVE ENTRY signals within window_sec.

    Best-effort: on a missing/unreadable/corrupt log this returns [] (fail-open
    for SENDING). The duplicate guard must never block a legitimate trade because
    of a log read glitch; exits bypass this path entirely regardless.
    """
    path = _attempt_log_path()
    if not path.exists():
        return []
    cutoff = datetime.now(timezone.utc) - timedelta(seconds=window_sec)
    out: list[dict[str, Any]] = []
    try:
        lines = path.read_text().splitlines()
    except Exception as e:  # noqa: BLE001
        logger.warning("attempt_log_read_failed: %s", e)
        return []
    for line in lines[-1000:]:
        line = line.strip()
        if not line:
            continue
        try:
            rec = json.loads(line)
        except Exception:
            continue
        if rec.get("intent") != "live":
            continue
        if str(rec.get("action", "")).lower() not in ENTRY_ACTIONS:
            continue
        ts = rec.get("timestamp")
        if not ts:
            continue
        try:
            rec_dt = datetime.fromisoformat(ts)
        except (ValueError, TypeError):
            continue
        if rec_dt.tzinfo is None:
            rec_dt = rec_dt.replace(tzinfo=timezone.utc)
        if rec_dt >= cutoff:
            out.append(rec)
    return out


def _find_duplicate(signal_hash: str, window_sec: float) -> Optional[dict[str, Any]]:
    for rec in _recent_live_entry_attempts(window_sec):
        if rec.get("signal_hash") == signal_hash:
            return rec
    return None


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

    env_key = f"TP_WEBHOOK_{strategy_key.upper()}"
    url = os.environ.get(env_key, "")
    return url if url else None


def _format_strategy_summary(
    key: str, s: dict[str, Any], cfg: dict[str, Any]
) -> dict[str, Any]:
    """Format a strategy config entry for API output, masking webhook URLs."""
    webhook_ref = s.get("webhook_ref", "")
    has_webhook = bool(os.environ.get(webhook_ref, "")) if webhook_ref else False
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


class DbQueryError(RuntimeError):
    """A read against trading_system.db failed.

    Raised instead of returning an empty row list so that a missing table, a
    locked/corrupt database, or a schema drift can never be reported to the
    caller as "no trades". Callers turn this into a LOUD error envelope.
    """

    def __init__(self, detail: str) -> None:
        super().__init__(detail)
        self.detail = detail


def _db_query(sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    """Execute a read-only query against trading_system.db.

    Args:
        sql: Parameterized SELECT statement.
        params: Bound parameters for the statement.

    Returns:
        The matched rows as dicts. An empty list means the query legitimately
        matched nothing — it NEVER means the query failed.

    Raises:
        DbQueryError: The database is missing, unreadable, or the query failed.
    """
    db = _db_path()
    if db is None:
        raise DbQueryError(
            "trading_system.db not found (RELAY_DIR unset or DB missing) — "
            "no query was executed."
        )
    conn = None
    try:
        conn = sqlite3.connect(str(db), check_same_thread=False)
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()
        cur.execute(sql, params)
        return [dict(r) for r in cur.fetchall()]
    except Exception as e:
        logger.error("db_query_failed: %s: %s", type(e).__name__, e)
        raise DbQueryError(f"{type(e).__name__}: {e}") from e
    finally:
        if conn is not None:
            conn.close()


def _db_error(e: DbQueryError, *, what: str) -> str:
    """Build the LOUD error envelope for a failed DB read.

    Args:
        e: The raised query error.
        what: Human name of the data that could not be read.

    Returns:
        A serialized ``ok: false`` envelope with code ``db_query_failed``.
    """
    return _err(
        "db_query_failed",
        f"Query for {what} FAILED against trading_system.db. This is a DATABASE "
        f"ERROR, not an empty result — do NOT read it as 'no trades'. {e.detail}",
        source="sqlite",
        db_path=str(_db_path() or "not found"),
    )


# --- Position state: FLAT must be proven, never assumed ---------------------
#
# A GO/NO-GO check may only report "flat" when a state file was read, parsed,
# and carried a recognised FLAT marker. Everything else — unreadable file,
# unknown schema, missing/blank state, no files at all — is UNKNOWN, and
# UNKNOWN is treated exactly like an open position: NO-GO.

STATE_FLAT = "FLAT"
STATE_OPEN = "OPEN"
STATE_UNKNOWN = "UNKNOWN"


def _read_state_files() -> dict[str, Any]:
    """Read all JSON files from the data/state/ directory.

    A file that cannot be read or parsed is recorded as an explicit error
    marker rather than dropped, so callers can distinguish "unreadable" from
    "flat". Never use the raw values for a GO/NO-GO decision — classify them
    with :func:`_classify_position_state` first.

    Returns:
        Mapping of file stem to parsed JSON, or to an error marker dict.
    """
    result: dict[str, Any] = {}
    state_dir = _state_dir()
    if state_dir is None:
        return result
    for f in sorted(state_dir.glob("*.json")):
        try:
            result[f.stem] = json.loads(f.read_text())
        except Exception as e:
            # A single malformed state file shouldn't blank the whole read; note
            # it LOUDLY so it can never be mistaken for a flat position.
            result[f.stem] = {
                "error": "unreadable_state_file",
                "detail": f"{type(e).__name__}: {e}",
                "file": f.name,
            }
    return result


def _classify_position_state(value: Any) -> str:
    """Classify one state-file payload as FLAT, OPEN, or UNKNOWN.

    Fails toward UNKNOWN: only a dict carrying an explicit, non-blank ``state``
    string of exactly "FLAT" (case-insensitive) may be called flat.

    Args:
        value: The parsed payload for one state file.

    Returns:
        One of ``STATE_FLAT``, ``STATE_OPEN``, ``STATE_UNKNOWN``.
    """
    if not isinstance(value, dict):
        return STATE_UNKNOWN
    if value.get("error"):
        return STATE_UNKNOWN  # unreadable / error marker
    if "state" not in value:
        return STATE_UNKNOWN  # unknown schema — flatness cannot be proven
    state = value.get("state")
    if not isinstance(state, str) or not state.strip():
        return STATE_UNKNOWN  # null/blank/non-string state
    return STATE_FLAT if state.strip().upper() == STATE_FLAT else STATE_OPEN


def _partition_position_states(
    state_files: dict[str, Any],
) -> tuple[list[str], list[str], list[str]]:
    """Split state-file keys into (open, unknown, flat) buckets.

    Args:
        state_files: Output of :func:`_read_state_files`.

    Returns:
        Tuple of key lists: open positions, unknown/unprovable, proven flat.
    """
    buckets: dict[str, list[str]] = {STATE_OPEN: [], STATE_UNKNOWN: [], STATE_FLAT: []}
    for key, value in state_files.items():
        buckets[_classify_position_state(value)].append(key)
    return buckets[STATE_OPEN], buckets[STATE_UNKNOWN], buckets[STATE_FLAT]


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
    root = _relay_root()
    if root:
        return f"relay_mode (RELAY_DIR={root})"
    return "standalone_mode (set RELAY_DIR for full config access)"


def _relay_read_error(res: dict[str, Any], *, what: str) -> Optional[str]:
    """If a relay GET result is a genuine failure, return a LOUD error envelope.

    Distinguishes (a) transport failure, (b) 401/403 auth failure — the exact bug
    that once masqueraded as "all flat" — and (c) other non-200s, from a clean read.
    Returns None when the response is a usable 200.
    """
    if not res["transport_ok"]:
        if res["error_code"] == "not_configured":
            return None  # caller handles "not configured" as a non-error state
        return _err(
            res["error_code"] or "relay_unreachable",
            f"Relay API unreachable while reading {what}: {res['error']}",
            source="relay_api",
        )
    status = res["status_code"]
    if status in (401, 403):
        return _err(
            "relay_auth_failed",
            f"Relay returned HTTP {status} reading {what}. CONTROL_SECRET is missing or "
            f"incorrect — this is an AUTH FAILURE, not an empty/flat result.",
            http_status=status,
            source="relay_api",
        )
    if status != 200:
        return _err(
            "relay_error",
            f"Relay returned HTTP {status} reading {what}.",
            http_status=status,
            source="relay_api",
            response=res["body"],
        )
    return None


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
    """List all configured strategies with status, ticker, account, and webhook config.

    In relay mode (RELAY_DIR set): reads account_config.yaml for full details.
    In standalone mode: returns an empty list with a note to set RELAY_DIR.
    Webhook URL values are never exposed — only webhook_configured: bool.

    Returns (envelope):
        {"ok": true, "data": {"mode", "strategies": [...], "total", "accounts", "aliases"}}
    """
    cfg = _load_config()
    strategies = cfg.get("strategies", {})
    result = [_format_strategy_summary(k, v, cfg) for k, v in strategies.items()]
    accounts = cfg.get("accounts", {})
    aliases = cfg.get("aliases", {})
    return _ok(
        {
            "mode": _mode_note(),
            "strategies": result,
            "total": len(result),
            "accounts": {
                aid: {
                    "name": a.get("name", ""),
                    "equity": a.get("equity", 0),
                    "status": a.get("status", ""),
                }
                for aid, a in accounts.items()
            },
            "aliases": aliases,
        },
        note=(
            None
            if _relay_root()
            else "Set RELAY_DIR env var to point to your prop_futures_relay installation for full strategy config."
        ),
    )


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
async def tp_get_strategy(
    strategy: Annotated[
        str,
        Field(
            description="Strategy key (e.g. 'sil_crusher_tradovate_44942793'). Use tp_list_strategies to find keys.",
            min_length=1,
            max_length=100,
        ),
    ],
) -> str:
    """Get full configuration for a specific strategy.

    Returns (envelope):
        {"ok": true, "data": {strategy config, account_config, session_window?}}
        {"ok": false, "code": "no_config" | "strategy_not_found", "detail": ...}
    """
    cfg = _load_config()
    if not cfg:
        return _err(
            "no_config",
            "Set RELAY_DIR to your prop_futures_relay installation to use strategy management tools.",
        )

    strategies = cfg.get("strategies", {})
    strategy_key = cfg.get("aliases", {}).get(strategy, strategy)
    s = strategies.get(strategy_key)
    if s is None:
        return _err(
            "strategy_not_found",
            f"Strategy '{strategy}' not found. Use tp_list_strategies to see valid keys.",
        )

    account_id = s.get("accountId", "")
    account_cfg = cfg.get("accounts", {}).get(account_id, {})
    session = cfg.get("session_windows", {}).get(strategy_key)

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
    return _ok(result)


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
async def tp_toggle_strategy(
    strategy: Annotated[
        str,
        Field(
            description="Full strategy key (e.g. 'sil_crusher_tradovate_44942793').",
            min_length=1,
            max_length=100,
        ),
    ],
    enabled: Annotated[bool, Field(description="True to enable, False to disable.")],
) -> str:
    """Enable or disable a strategy in account_config.yaml.

    Modifies local config only — restart/redeploy the relay for the change to take
    effect on the VPS.

    Returns (envelope):
        {"ok": true, "data": {"strategy", "previous_enabled", "new_enabled"}}
        {"ok": false, "code": "no_config" | "strategy_not_found" | "save_failed", "detail": ...}
    """
    cfg = _load_config()
    if not cfg:
        return _err(
            "no_config",
            "Set RELAY_DIR to your prop_futures_relay installation to use strategy management tools.",
        )

    strategies = cfg.get("strategies", {})
    strategy_key = cfg.get("aliases", {}).get(strategy, strategy)
    if strategy_key not in strategies:
        return _err(
            "strategy_not_found",
            f"Strategy '{strategy}' not found. Use tp_list_strategies to see valid keys.",
        )

    prev = strategies[strategy_key].get("enabled", True)
    strategies[strategy_key]["enabled"] = enabled
    cfg["strategies"] = strategies

    try:
        _save_config(cfg)
    except Exception as e:
        return _err("save_failed", f"Failed to save config: {e}")

    return _ok(
        {"strategy": strategy_key, "previous_enabled": prev, "new_enabled": enabled},
        note="account_config.yaml updated locally. Restart relay or deploy to VPS for changes to take effect.",
    )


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
async def tp_send_signal(
    strategy: Annotated[
        str,
        Field(
            description=(
                "Strategy key from account_config.yaml (e.g. 'sil_crusher_tradovate_44942793'). "
                "In standalone mode this becomes the env var suffix: TP_WEBHOOK_<STRATEGY>."
            ),
            min_length=1,
            max_length=100,
        ),
    ],
    ticker: Annotated[
        str,
        Field(
            description="Instrument ticker — e.g. 'MNQ', 'SIL', 'MGC', 'ES'.",
            min_length=1,
            max_length=20,
        ),
    ],
    action: Annotated[
        str,
        Field(
            description="Signal action: 'buy', 'sell' (entries), 'exit', 'cancel' (exits)."
        ),
    ],
    quantity: Annotated[
        int, Field(description="Number of contracts (default 1).", ge=1, le=50)
    ] = 1,
    sentiment: Annotated[
        Optional[str], Field(description="'bullish', 'bearish', or 'flat' (optional).")
    ] = None,
    order_type: Annotated[
        Optional[str], Field(description="'market', 'limit', or 'stop' (optional).")
    ] = None,
    take_profit: Annotated[
        Optional[float], Field(description="Take profit price (optional).", gt=0)
    ] = None,
    stop_loss: Annotated[
        Optional[float], Field(description="Stop loss price (optional).", gt=0)
    ] = None,
    live: Annotated[
        bool,
        Field(
            description=(
                "Gate for REAL execution. MUST be explicitly True to place a live order. "
                "Default False = dry-run preview only (TradersPost returns the trade plan, "
                "no order is placed)."
            ),
        ),
    ] = False,
    test: Annotated[
        Optional[bool],
        Field(
            description=(
                "Explicit dry-run override. Default (unset) = dry-run unless live=True. "
                "If set True, FORCES a dry-run even when live=True (safety wins)."
            ),
        ),
    ] = None,
) -> str:
    """Send a trade signal to a TradersPost webhook. SAFE BY DEFAULT (dry-run).

    Execution gating:
        - Default (no `live`): DRY-RUN. Sends test=true to TradersPost; no order placed.
        - `live=True`: REAL order.
        - `live=True, test=True`: still DRY-RUN (explicit test always wins).

    Replay safety (ENTRIES ONLY):
        Every attempt is logged to a local JSONL file BEFORE the POST. An identical
        LIVE ENTRY (same action+strategy+ticker+quantity) within TP_DEDUP_WINDOW_SEC
        (default 30s) is REFUSED to prevent a timeout-retry duplicate live order.

    EXITS ARE SACRED:
        'exit'/'cancel' are NEVER deduplicated and NEVER blocked by the disabled-strategy
        check. A rejected exit always fails LOUD (ok=false) — it is never swallowed.

    Semantic success:
        `ok` reflects whether TradersPost ACCEPTED the signal. An HTTP 200 with
        body.success=false is a REJECTION → ok=false, code="rejected_by_traderspost".

    The webhook URL is loaded from the strategy's webhook_ref env var (relay mode) or
    TP_WEBHOOK_<STRATEGY> (standalone). It is never logged or returned.

    Returns (envelope):
        {"ok": true,  "data": {"accepted": true, "traderspost_response": {...}},
         "intent", "dry_run", "strategy", "signal_hash", "payload_sent", "warnings"?}
        {"ok": false, "code": "...", "detail": "...", ...}

    Examples:
        - Dry-run (default): tp_send_signal(strategy="sil_crusher_tradovate_44942793",
            ticker="SIL", action="buy", quantity=1)
        - Live entry: tp_send_signal(strategy="coord_mnq_gmr_tradovate_44942793",
            ticker="MNQ", action="buy", quantity=1, live=True)
        - Live exit (sacred): tp_send_signal(strategy="coord_mnq_gmr_tradovate_44942793",
            ticker="MNQ", action="exit", quantity=5, live=True)
    """
    action_l = action.lower()

    # --- input validation (flat-arg enum checks) ---
    err = _validate_enum("action", action_l, ALL_ACTIONS)
    if err:
        return err
    if sentiment is not None:
        err = _validate_enum(
            "sentiment", sentiment.lower(), {"bullish", "bearish", "flat"}
        )
        if err:
            return err
        sentiment = sentiment.lower()
    if order_type is not None:
        err = _validate_enum(
            "order_type", order_type.lower(), {"market", "limit", "stop"}
        )
        if err:
            return err
        order_type = order_type.lower()

    is_entry = action_l in ENTRY_ACTIONS  # buy/sell — subject to the duplicate guard
    is_exit = action_l in EXIT_ACTIONS  # exit/cancel — SACRED, never blocked

    cfg = _load_config()
    strategies = cfg.get("strategies", {})
    strategy_key = cfg.get("aliases", {}).get(strategy, strategy)
    s = strategies.get(strategy_key)

    if cfg and s is None:
        return _err(
            "strategy_not_found",
            f"'{strategy}' not in account_config.yaml. Use tp_list_strategies to see valid keys.",
        )

    # Disabled-strategy block applies to ENTRIES ONLY. A disabled strategy may still
    # hold a live position that must remain exitable — exits are sacred.
    disabled_note: Optional[str] = None
    if s is not None and not s.get("enabled", True):
        if is_entry:
            return _err(
                "strategy_disabled",
                f"Strategy '{strategy_key}' is disabled. Use tp_toggle_strategy to enable it.",
            )
        disabled_note = (
            f"Strategy '{strategy_key}' is disabled, but the {action_l} signal is allowed "
            f"to fire — exits are sacred."
        )

    url = _resolve_webhook_url(strategy_key, cfg)
    if not url:
        if _relay_root() and s:
            webhook_ref = s.get("webhook_ref", f"TP_WEBHOOK_{strategy_key.upper()}")
            detail = f"Env var '{webhook_ref}' is not set. Add it to your .env file."
        else:
            env_key = f"TP_WEBHOOK_{strategy_key.upper()}"
            detail = (
                f"Env var '{env_key}' is not set. In standalone mode, set "
                f"TP_WEBHOOK_<STRATEGY_UPPER> to your TradersPost webhook URL."
            )
        return _err("webhook_not_configured", detail)

    # --- execution gating ---
    # Dry-run unless live=True. An explicit test=True forces dry-run even if live=True.
    is_dry_run = True if test is True else (not live)
    intent = "test" if is_dry_run else "live"

    sig_hash = _signal_hash(action_l, strategy_key, ticker, quantity)
    warnings: list[str] = []
    if disabled_note:
        warnings.append(disabled_note)

    # --- duplicate guard: LIVE ENTRIES ONLY. Exits/cancels skip this entirely. ---
    if is_entry and not is_dry_run:
        window = _dedup_window_sec()
        dup = _find_duplicate(sig_hash, window)
        if dup is not None:
            return _err(
                "duplicate_signal",
                (
                    f"An identical LIVE {action_l} for '{strategy_key}' {ticker.upper()} x{quantity} "
                    f"was attempted within the last {window:.0f}s (signal_hash={sig_hash}). Refusing to "
                    f"avoid a duplicate live order from a timeout-retry. If this is intentional, wait for "
                    f"the {window:.0f}s window to pass or change the order."
                ),
                signal_hash=sig_hash,
                first_attempt_at=dup.get("timestamp"),
                dedup_window_sec=window,
            )

    # --- attempt log BEFORE the POST (the 'we tried' record) ---
    attempt_record = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "signal_hash": sig_hash,
        "action": action_l,
        "strategy": strategy_key,
        "ticker": ticker.upper(),
        "quantity": quantity,
        "intent": intent,
    }
    log_err = _write_attempt_log(attempt_record)
    if log_err:
        # Surface loudly, but do NOT block the send — esp. an exit — on a log hiccup.
        warnings.append(
            f"attempt_log_unwritten: {log_err} — replay-audit/dedup is degraded for this send."
        )

    # --- relay-bypass warning (live only) ---
    if not is_dry_run and (_relay_root() or relay_client.configured()):
        warnings.append(
            "direct_webhook_bypass: this LIVE signal was sent straight to the TradersPost webhook, "
            "bypassing the relay's duplicate-signal rejection, risk engine, daily-loss tracker, and "
            "position state machine. The relay will have NO record of this order. Prefer routing live "
            "sends through the relay when it is available."
        )

    # --- build payload ---
    payload: dict[str, Any] = {
        "ticker": ticker.upper(),
        "action": action_l,
        "quantity": quantity,
    }
    if sentiment:
        payload["sentiment"] = sentiment
    if order_type:
        payload["orderType"] = order_type
    if take_profit is not None:
        payload["takeProfit"] = {"type": "price", "value": take_profit}
    if stop_loss is not None:
        payload["stopLoss"] = {"type": "price", "value": stop_loss}
    if is_dry_run:
        payload["test"] = True

    # --- POST (single transport seam) ---
    res = await webhook_client.send(url, payload)

    base: dict[str, Any] = {
        "intent": intent,
        "dry_run": is_dry_run,
        "strategy": strategy_key,
        "signal_hash": sig_hash,
        "payload_sent": {k: v for k, v in payload.items() if k != "test"},
    }
    if warnings:
        base["warnings"] = warnings

    # Transport failure (timeout / connection) — LOUD. Applies equally to exits.
    if not res["transport_ok"]:
        return _err(
            res["error_code"] or "request_failed",
            f"TradersPost webhook POST failed: {res['error']}",
            **base,
        )

    status = res["status_code"]
    body = res["body"]

    # HTTP-level failure — LOUD.
    if status is None or status >= 400:
        return _err(
            "http_error",
            f"TradersPost returned HTTP {status}. The signal was NOT accepted.",
            http_status=status,
            accepted=False,
            traderspost_response=body,
            **base,
        )

    # HTTP 200 — parse body.success. 200 + success:false == REJECTED, not "sent ok".
    accepted = True
    if isinstance(body, dict) and "success" in body:
        accepted = bool(body.get("success"))
    if not accepted:
        return _err(
            "rejected_by_traderspost",
            "TradersPost accepted the HTTP request but REJECTED the signal (success=false). "
            "No order was placed for the rejected signal.",
            http_status=status,
            accepted=False,
            traderspost_response=body,
            **base,
        )

    return _ok(
        {"accepted": True, "traderspost_response": body},
        http_status=status,
        accepted=True,
        **base,
    )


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
async def tp_get_recent_trades(
    limit: Annotated[
        int, Field(description="Max records to return (1-100).", ge=1, le=100)
    ] = 20,
    strategy: Annotated[
        Optional[str], Field(description="Filter by strategy name (optional).")
    ] = None,
    account_id: Annotated[
        Optional[str], Field(description="Filter by account ID (optional).")
    ] = None,
    days: Annotated[
        Optional[int],
        Field(description="Lookback window in days (optional).", ge=1, le=365),
    ] = None,
) -> str:
    """Query recent trade signals and TradersPost responses from local SQLite.

    Reads webhook_responses in trading_system.db. Requires RELAY_DIR.

    A failed query is reported LOUD as ``db_query_failed`` — it is never flattened
    into an empty trade list.

    Returns (envelope):
        {"ok": true, "data": {"total_returned", "filters", "trades": [...]}}
        {"ok": false, "code": "db_not_found" | "db_query_failed", "detail": ...}
    """
    db = _db_path()
    if db is None:
        return _err(
            "db_not_found",
            "trading_system.db not found. Set RELAY_DIR to your prop_futures_relay installation, "
            "or no signals have been sent yet.",
        )

    where, p = _build_where_clause(strategy, account_id, days)
    p.append(limit)

    try:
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
    except DbQueryError as e:
        return _db_error(e, what="recent trade signals")
    for r in rows:
        r["success"] = bool(r.get("success"))

    return _ok(
        {
            "total_returned": len(rows),
            "filters": {"strategy": strategy, "account_id": account_id, "days": days},
            "trades": rows,
        }
    )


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
async def tp_get_fills(
    limit: Annotated[
        int, Field(description="Max records to return (1-100).", ge=1, le=100)
    ] = 20,
    strategy: Annotated[
        Optional[str], Field(description="Filter by strategy (optional).")
    ] = None,
    account_id: Annotated[
        Optional[str], Field(description="Filter by account ID (optional).")
    ] = None,
    days: Annotated[
        Optional[int],
        Field(description="Lookback window in days (optional).", ge=1, le=365),
    ] = None,
) -> str:
    """Query actual fill data (execution prices, slippage) from local SQLite.

    Reads the fills table. Requires RELAY_DIR. A failed query is reported LOUD as
    ``db_query_failed`` — it is never flattened into an empty fill list.

    Returns (envelope):
        {"ok": true, "data": {"total_returned", "filters", "fills": [...]}}
        {"ok": false, "code": "db_query_failed", "detail": ...}
    """
    db = _db_path()
    if db is None:
        return _ok(
            {
                "total_returned": 0,
                "filters": {
                    "strategy": strategy,
                    "account_id": account_id,
                    "days": days,
                },
                "fills": [],
            },
            note="Set RELAY_DIR to your prop_futures_relay installation to access fill data.",
        )

    where_parts: list[str] = []
    p: list[Any] = []
    if strategy:
        where_parts.append("strategy = ?")
        p.append(strategy)
    if account_id:
        where_parts.append("account_id = ?")
        p.append(account_id)
    if days:
        cutoff = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()
        where_parts.append("fill_time >= ?")
        p.append(cutoff)
    p.append(limit)

    where = ("WHERE " + " AND ".join(where_parts)) if where_parts else ""
    try:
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
    except DbQueryError as e:
        return _db_error(e, what="fill executions")

    return _ok(
        {
            "total_returned": len(rows),
            "filters": {"strategy": strategy, "account_id": account_id, "days": days},
            "fills": rows,
        },
        note="Import TradersPost CSV with fill_tracker.py to populate this table."
        if not rows
        else None,
    )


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
async def tp_get_trade_stats(
    strategy: Annotated[
        Optional[str], Field(description="Filter by strategy (optional).")
    ] = None,
    account_id: Annotated[
        Optional[str], Field(description="Filter by account ID (optional).")
    ] = None,
    days: Annotated[
        int, Field(description="Lookback period in days.", ge=1, le=365)
    ] = 30,
) -> str:
    """Aggregate trade statistics — signal success rate, fill slippage, per-strategy breakdown.

    Requires RELAY_DIR pointing to a relay installation with trading_system.db.
    A failed query is reported LOUD as ``db_query_failed`` — it is never flattened
    into zeroed-out statistics.

    Returns (envelope):
        {"ok": true, "data": {"webhook_stats", "fill_stats", "by_strategy", "by_account"}}
        {"ok": false, "code": "db_not_found" | "db_query_failed", "detail": ...}
    """
    db = _db_path()
    if db is None:
        return _err(
            "db_not_found",
            "Set RELAY_DIR to your prop_futures_relay installation to access trade statistics.",
        )

    cutoff = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()
    extra_conds: list[str] = ["sent_at >= ?"]
    extra_params: list[Any] = [cutoff]
    if strategy:
        extra_conds.append("strategy = ?")
        extra_params.append(strategy)
    if account_id:
        extra_conds.append("account_id = ?")
        extra_params.append(account_id)
    where = "WHERE " + " AND ".join(extra_conds)

    # Use fill_time (NOT imported_at) to match the fills table schema.
    fill_conds = ["fill_time >= ?"]
    fill_params: list[Any] = [cutoff]
    if strategy:
        fill_conds.append("strategy = ?")
        fill_params.append(strategy)
    if account_id:
        fill_conds.append("account_id = ?")
        fill_params.append(account_id)
    fill_where = "WHERE " + " AND ".join(fill_conds)

    # All four reads share one failure path: if any query fails, the whole stat
    # block is unreliable and must surface as an error, not as zeroed stats.
    try:
        webhook_rows = _db_query(
            f"""
            SELECT COUNT(*) as total,
                   SUM(CASE WHEN success=1 THEN 1 ELSE 0 END) as successes,
                   SUM(CASE WHEN success=0 THEN 1 ELSE 0 END) as failures
            FROM webhook_responses {where}
            """,
            tuple(extra_params),
        )
        by_strat = _db_query(
            f"""
            SELECT strategy, COUNT(*) as total,
                   SUM(CASE WHEN success=1 THEN 1 ELSE 0 END) as successes,
                   MAX(sent_at) as last_signal
            FROM webhook_responses {where}
            GROUP BY strategy ORDER BY total DESC
            """,
            tuple(extra_params),
        )
        by_account = _db_query(
            f"""
            SELECT account_id, COUNT(*) as total,
                   SUM(CASE WHEN success=1 THEN 1 ELSE 0 END) as successes
            FROM webhook_responses {where}
            GROUP BY account_id ORDER BY total DESC
            """,
            tuple(extra_params),
        )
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
    except DbQueryError as e:
        return _db_error(e, what="trade statistics")

    wh = webhook_rows[0] if webhook_rows else {}
    total = wh.get("total", 0) or 0
    webhook_stats = {
        "total_signals": total,
        "successes": wh.get("successes", 0) or 0,
        "failures": wh.get("failures", 0) or 0,
        "success_rate_pct": round((wh.get("successes", 0) or 0) / total * 100, 1)
        if total
        else None,
        "period_days": days,
    }

    fr = fill_rows[0] if fill_rows else {}
    fill_total = fr.get("total", 0) or 0
    fill_stats = {
        "total_fills": fill_total,
        "avg_slippage_ticks": round(fr.get("avg_ticks") or 0, 2)
        if fill_total
        else None,
        "avg_slippage_dollars": round(fr.get("avg_dollars") or 0, 2)
        if fill_total
        else None,
        "total_slippage_cost": round(fr.get("total_cost") or 0, 2)
        if fill_total
        else None,
        "worst_adverse_ticks": round(fr.get("worst_adverse") or 0, 2)
        if fill_total
        else None,
        "best_favorable_ticks": round(fr.get("best_favorable") or 0, 2)
        if fill_total
        else None,
        "adverse_pct": round((fr.get("adverse_count") or 0) / fill_total * 100, 1)
        if fill_total
        else None,
        "note": "Import TradersPost CSV via fill_tracker.py to populate fill data."
        if not fill_total
        else None,
    }

    return _ok(
        {
            "webhook_stats": webhook_stats,
            "fill_stats": fill_stats,
            "by_strategy": by_strat,
            "by_account": by_account,
        }
    )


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
    """Get current position state from relay state JSON files or the relay API.

    In relay mode: reads data/state/*.json. Falls back to RELAY_URL/health/strategies.

    A relay 401/403 is reported LOUD as an auth failure — NOT silently masqueraded
    as "all flat" (the historical bug this fix closes). Likewise, a state file that
    cannot be parsed or carries an unrecognised schema is reported LOUD as UNKNOWN,
    never counted as flat.

    Returns (envelope):
        {"ok": true, "data": {"source", "positions", "classification", "count"?}}
        {"ok": false, "code": "state_files_unreadable" | "relay_auth_failed"
                             | "relay_unreachable" | "relay_error", "detail": ...}
    """
    state_files = _read_state_files()
    if state_files:
        open_pos, unknown_pos, flat_pos = _partition_position_states(state_files)
        classification = {"open": open_pos, "unknown": unknown_pos, "flat": flat_pos}
        if unknown_pos:
            return _err(
                "state_files_unreadable",
                f"Position state could not be determined for {len(unknown_pos)} "
                f"state file(s): {', '.join(unknown_pos)}. These are UNREADABLE or "
                "of an unrecognised schema — they are NOT flat. Treat the account "
                "as possibly holding a position until this is resolved.",
                data={
                    "source": "state_files",
                    "positions": state_files,
                    "classification": classification,
                    "count": len(state_files),
                },
                source="state_files",
            )
        return _ok(
            {
                "source": "state_files",
                "positions": state_files,
                "classification": classification,
                "count": len(state_files),
            }
        )

    if not relay_client.configured():
        return _ok(
            {"source": None, "positions": {}},
            note=(
                "No state files found. Set RELAY_DIR to your relay installation, or set "
                "RELAY_URL to reach the running relay API."
            ),
        )

    res = await relay_client.get("/health/strategies", timeout=5.0)
    loud = _relay_read_error(res, what="positions")
    if loud is not None:
        return loud
    return _ok({"source": "relay_api", "positions": res["body"]})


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

    Reads daily_pnl_state.json. Falls back to RELAY_URL/health. A relay 401/403 is
    reported LOUD as an auth failure, never masqueraded as empty P&L.

    Returns (envelope):
        {"ok": true, "data": {"source", "pnl"}}
        {"ok": false, "code": "pnl_state_unreadable" | "relay_auth_failed" | ..., "detail": ...}

    Note: values are ESTIMATED from signal tracking, not confirmed broker fills.
    """
    pnl_path = _daily_pnl_path()
    if pnl_path and pnl_path.exists():
        try:
            data = json.loads(pnl_path.read_text())
        except Exception as e:
            return _err(
                "pnl_state_unreadable",
                f"daily_pnl_state.json exists but could not be parsed: {e}",
            )
        return _ok({"source": "daily_pnl_state.json", "pnl": data})

    if not relay_client.configured():
        return _ok(
            {"source": None, "pnl": {}},
            note=(
                "daily_pnl_state.json not found. Set RELAY_DIR to your relay installation or "
                "RELAY_URL to the running relay."
            ),
        )

    res = await relay_client.get("/health", timeout=5.0)
    loud = _relay_read_error(res, what="daily P&L")
    if loud is not None:
        return loud
    health = res["body"]
    pnl_section = (
        health.get("daily_pnl", health.get("risk", {}))
        if isinstance(health, dict)
        else {}
    )
    return _ok({"source": "relay_api", "pnl": pnl_section})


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
    """Check relay health via the /health endpoint. Requires RELAY_URL.

    Returns (envelope):
        {"ok": true, "data": {relay health json}, "http_status", "relay_url"}
        {"ok": false, "code": "not_configured" | "timeout" | "relay_auth_failed" | ..., "detail": ...}
    """
    if not relay_client.configured():
        return _err(
            "not_configured",
            "Set RELAY_URL env var to your relay's base URL (e.g. https://<RELAY_HOST>).",
        )

    res = await relay_client.get("/health", timeout=10.0)
    loud = _relay_read_error(res, what="relay health")
    if loud is not None:
        return loud
    return _ok(
        res["body"], http_status=res["status_code"], relay_url=relay_client.base_url()
    )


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
    """Get per-strategy health from the relay's /health/strategies endpoint. Requires RELAY_URL.

    Returns (envelope):
        {"ok": true, "data": {per-strategy status}, "http_status"}
        {"ok": false, "code": "not_configured" | "relay_auth_failed" | ..., "detail": ...}
    """
    if not relay_client.configured():
        return _err(
            "not_configured",
            "Set RELAY_URL env var to your relay's base URL (e.g. https://<RELAY_HOST>).",
        )

    res = await relay_client.get("/health/strategies", timeout=10.0)
    loud = _relay_read_error(res, what="strategy health")
    if loud is not None:
        return loud
    return _ok(res["body"], http_status=res["status_code"])


# ---------------------------------------------------------------------------
# Tools — Control (flatten / pause / resume)
# ---------------------------------------------------------------------------


def _control_failure_reason(body: object) -> Optional[str]:
    """Inspect a control endpoint's HTTP-200 body for a NON-success signal.

    Control calls back tp_flatten_all / tp_flatten_strategy — these are EXITS, so a
    200 is NOT enough: an HTTP 200 with success=false (or an error/failed body, or a
    non-JSON body) is a REJECTED flatten and must fail LOUD, exactly like
    tp_send_signal parses body.success. For an emergency exit, ambiguity (a non-JSON /
    unparseable 200) is treated as failure — a loud false-negative the operator can
    verify beats a silent false-positive that leaves a live position open.

    Returns a human reason string when the action did NOT clearly succeed, else None.
    """
    if not isinstance(body, dict):
        return "non-dict response body"
    # Transport wraps a non-JSON 200 as {"raw": "..."} — unconfirmed for an exit.
    if set(body.keys()) == {"raw"}:
        return f"non-JSON response body: {str(body.get('raw'))[:120]}"
    if body.get("success") is False:
        return "response success=false"
    if body.get("ok") is False:
        return "response ok=false"
    if body.get("error"):
        return f"response error: {body.get('error')}"
    failed = body.get("failed")
    if isinstance(failed, (list, dict)) and len(failed) > 0:
        return f"response reports failed items: {failed}"
    return None


async def _post_control(path: str, *, action_label: str) -> str:
    """POST to a control endpoint, trying Forge console first then relay.

    Forge (FORGE_CONSOLE_URL) is tried first — it owns flatten/pause for trident-forge
    strategies. Falls back to relay-native control endpoints.

    Used by tp_flatten_all / tp_flatten_strategy (EXITS — must fail LOUD). A target is
    only treated as success when it returns <400 AND its body does not signal failure
    (see _control_failure_reason). Any other outcome records a loud error and falls
    through to the next target; nothing is swallowed.
    """
    targets: list[_BaseBackendClient] = []
    if forge_client.configured():
        targets.append(forge_client)
    if relay_client.configured():
        targets.append(relay_client)

    if not targets:
        return _err(
            "not_configured",
            f"Cannot execute {action_label}. Set FORGE_CONSOLE_URL (e.g. http://localhost:8090) or RELAY_URL.",
        )

    last: Optional[str] = None
    for client in targets:
        res = await client.post(path, timeout=10.0)
        if res["transport_ok"]:
            status = res["status_code"]
            if status is not None and status < 400:
                # <400 is necessary but NOT sufficient for an exit. Parse the body:
                # a 200 that signals failure is a REJECTED flatten, not a success.
                reason = _control_failure_reason(res["body"])
                if reason is None:
                    return _ok(
                        {"response": res["body"]},
                        action=action_label,
                        http_status=status,
                        via=client.name,
                    )
                last = _err(
                    "control_rejected",
                    f"{client.name} returned HTTP {status} for {action_label}, but the response "
                    f"indicates it did NOT succeed ({reason}). Treating as a FAILED exit.",
                    action=action_label,
                    http_status=status,
                    via=client.name,
                    response=res["body"],
                )
                continue
            # Got a response but an error status — record it LOUD and try the next target.
            last = _err(
                "control_http_error",
                f"{client.name} returned HTTP {status} for {action_label}.",
                action=action_label,
                http_status=status,
                via=client.name,
                response=res["body"],
            )
            continue
        last = _err(
            res["error_code"] or "request_failed",
            f"{client.name} unreachable for {action_label}: {res['error']}",
            action=action_label,
            via=client.name,
        )

    return (
        last
        if last is not None
        else _err(
            "all_targets_failed",
            f"All control targets failed for {action_label}.",
            action=action_label,
        )
    )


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
    """Consolidated operational checklist — run at the start of every trading session.

    Checks relay health, engine paused state, per-strategy health, current positions,
    and today's P&L vs limits in one call. Relay auth failures are reported in the
    checklist as explicit FAILs, never silently treated as healthy/flat.

    Fails toward NO-GO: "all flat" is only reported when at least one state file was
    read, parsed, and carried an explicit FLAT marker. Unreadable files, unknown
    schemas, and the absence of any state file are FAILs, not flat. Any checklist
    entry that is not PASS/SKIP/WARN blocks and is listed under "blocking".

    Returns (envelope):
        {"ok": true, "data": {"overall_ready", "blocking", "checklist", "relay",
                              "engine_paused", "strategies", "positions",
                              "position_classification", "daily_pnl", "sources"}}
    """
    results: dict[str, object] = {}
    checklist: dict[str, str] = {}
    configured = relay_client.configured()

    # 1 — Relay health
    relay_ok = False
    engine_paused: object = None
    if configured:
        r = await relay_client.get("/health", timeout=8.0)
        if not r["transport_ok"]:
            results["relay"] = {"error": r["error"], "error_code": r["error_code"]}
            checklist["relay_up"] = f"FAIL — relay unreachable: {r['error']}"
            checklist["engine_running"] = "UNKNOWN — relay unreachable"
        elif r["status_code"] in (401, 403):
            results["relay"] = {"error": "auth_failed", "http_status": r["status_code"]}
            checklist["relay_up"] = (
                f"FAIL — relay auth failed (HTTP {r['status_code']}); check CONTROL_SECRET"
            )
            checklist["engine_running"] = "UNKNOWN — relay auth failed"
        else:
            relay_ok = r["status_code"] == 200
            results["relay"] = r["body"]
            health_data = r["body"] if isinstance(r["body"], dict) else {}
            engine_paused = health_data.get("engine_paused", False)
            results["engine_paused"] = engine_paused
            checklist["relay_up"] = (
                "PASS" if relay_ok else f"FAIL — relay returned HTTP {r['status_code']}"
            )
            checklist["engine_running"] = (
                "FAIL — engine is PAUSED (new entries blocked)"
                if engine_paused
                else "PASS"
            )
    else:
        results["relay"] = "not_configured"
        checklist["relay_up"] = "SKIP — RELAY_URL not set"
        checklist["engine_running"] = "SKIP — RELAY_URL not set"

    # 2 — Strategy health
    strategy_health: dict[str, object] = {}
    if configured:
        r = await relay_client.get("/health/strategies", timeout=8.0)
        if not r["transport_ok"]:
            checklist["strategy_health_fetch"] = f"FAIL — {r['error']}"
        elif r["status_code"] in (401, 403):
            checklist["strategy_health_fetch"] = (
                f"FAIL — auth (HTTP {r['status_code']})"
            )
        elif r["status_code"] == 200 and isinstance(r["body"], dict):
            strategy_health = r["body"]
        else:
            checklist["strategy_health_fetch"] = f"WARN — HTTP {r['status_code']}"
    results["strategies"] = strategy_health

    halted = [
        k for k, v in strategy_health.items() if isinstance(v, dict) and v.get("halted")
    ]
    disabled = [
        k
        for k, v in strategy_health.items()
        if isinstance(v, dict) and not v.get("enabled", True)
    ]
    checklist["strategy_halts"] = (
        f"FAIL — halted strategies: {', '.join(halted)}" if halted else "PASS"
    )
    checklist["strategy_enabled"] = (
        f"WARN — disabled strategies: {', '.join(disabled)}" if disabled else "PASS"
    )

    # 3 — Positions. "Flat" must be PROVEN: an unreadable file, an unrecognised
    # schema, a blank state, or no state files at all are all NO-GO, never flat.
    state_files = _read_state_files()
    results["positions"] = state_files
    open_pos, unknown_pos, flat_pos = _partition_position_states(state_files)
    results["position_classification"] = {
        "open": open_pos,
        "unknown": unknown_pos,
        "flat": flat_pos,
    }
    if open_pos:
        checklist["open_positions"] = (
            f"FAIL — {len(open_pos)} open: {', '.join(open_pos)}"
        )
    elif unknown_pos:
        checklist["open_positions"] = (
            f"FAIL — position state UNKNOWN for {len(unknown_pos)} file(s): "
            f"{', '.join(unknown_pos)}. Unreadable or unrecognised state is NOT "
            "flat — treat as possibly open and do not enter until resolved."
        )
    elif flat_pos:
        checklist["open_positions"] = f"PASS — all flat ({len(flat_pos)} verified)"
    else:
        checklist["open_positions"] = (
            "FAIL — no position evidence: no readable state files under "
            f"{_state_dir() or 'data/state (RELAY_DIR not set)'}. Flatness cannot "
            "be confirmed; treat as possibly open."
        )

    # 4 — Daily P&L
    pnl_data: dict[str, object] = {}
    pnl_path = _daily_pnl_path()
    if pnl_path and pnl_path.exists():
        try:
            pnl_data = json.loads(pnl_path.read_text())
        except Exception as e:
            checklist["daily_pnl_fetch"] = f"WARN — pnl state unreadable: {e}"
    elif configured:
        r = await relay_client.get("/health", timeout=5.0)
        if (
            r["transport_ok"]
            and r["status_code"] == 200
            and isinstance(r["body"], dict)
        ):
            pnl_data = r["body"].get("daily_pnl", r["body"].get("risk", {}))
        elif r["transport_ok"] and r["status_code"] in (401, 403):
            checklist["daily_pnl_fetch"] = f"FAIL — auth (HTTP {r['status_code']})"
    results["daily_pnl"] = pnl_data

    pnl_warnings: list[str] = []
    for acct, info in pnl_data.items() if isinstance(pnl_data, dict) else []:
        if isinstance(info, dict):
            remaining = info.get("remaining_loss_budget", info.get("budget_remaining"))
            if remaining is not None:
                try:
                    if float(remaining) < 300:
                        pnl_warnings.append(
                            f"{acct}: ${float(remaining):.0f} budget remaining"
                        )
                except (ValueError, TypeError):
                    pass
    checklist["daily_loss_budget"] = (
        f"WARN — low budget: {'; '.join(pnl_warnings)}" if pnl_warnings else "PASS"
    )

    # Anything that is not an explicit PASS/SKIP/WARN blocks. UNKNOWN is NOT
    # excused here — an unknown check is a reason to hold, not a reason to go.
    blocking = [
        f"{name}: {verdict}"
        for name, verdict in checklist.items()
        if not verdict.startswith(("PASS", "SKIP", "WARN"))
    ]
    overall_ready = relay_ok and not blocking

    return _ok(
        {
            "overall_ready": overall_ready,
            "blocking": blocking,
            "checklist": checklist,
            "relay": results.get("relay"),
            "engine_paused": results.get("engine_paused"),
            "strategies": results.get("strategies"),
            "positions": results.get("positions"),
            "position_classification": results.get("position_classification"),
            "daily_pnl": results.get("daily_pnl"),
            "sources": {
                "relay_url": relay_client.base_url() or "not set",
                "forge_console_url": forge_client.base_url() or "not set",
                "state_dir": str(_state_dir() or "not found"),
            },
        }
    )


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

    Returns (envelope):
        {"ok": true, "data": {"accounts": [...]}, "note": ...}
    """
    cfg = _load_config()
    accounts = cfg.get("accounts", {})

    pnl_data: dict[str, object] = {}
    pnl_note: Optional[str] = None
    pnl_path = _daily_pnl_path()
    if pnl_path and pnl_path.exists():
        try:
            pnl_data = json.loads(pnl_path.read_text())
        except Exception as e:
            pnl_note = f"daily_pnl_state.json unreadable: {e}"

    if not pnl_data and relay_client.configured():
        r = await relay_client.get("/health", timeout=5.0)
        if (
            r["transport_ok"]
            and r["status_code"] == 200
            and isinstance(r["body"], dict)
        ):
            pnl_data = r["body"].get("daily_pnl", r["body"].get("risk", {}))
        elif r["transport_ok"] and r["status_code"] in (401, 403):
            pnl_note = f"relay P&L fetch failed: auth (HTTP {r['status_code']}); check CONTROL_SECRET"
        elif not r["transport_ok"]:
            pnl_note = f"relay P&L fetch failed: {r['error']}"

    eval_accounts: list[dict[str, object]] = []
    for acct_id, acct in accounts.items():
        acct_type = acct.get("type", "unknown")
        profit_target = acct.get("profit_target")
        max_daily_loss = acct.get("max_daily_loss", 0)
        trailing_dd = acct.get("trailing_dd", 0)
        trailing_dd_buffer = acct.get("trailing_dd_buffer", 0)

        pnl_info = pnl_data.get(acct_id, {}) if isinstance(pnl_data, dict) else {}
        pnl_today = (
            float(pnl_info.get("pnl_today", 0)) if isinstance(pnl_info, dict) else 0.0
        )
        remaining_budget = (
            float(pnl_info.get("remaining_loss_budget", max_daily_loss))
            if isinstance(pnl_info, dict)
            else float(max_daily_loss)
        )

        target_remaining = (float(profit_target) - pnl_today) if profit_target else None

        if profit_target and pnl_today >= float(profit_target):
            status = "TARGET_HIT"
        elif remaining_budget < float(max_daily_loss) * 0.2:
            status = "AT_RISK"
        elif (
            profit_target
            and target_remaining is not None
            and target_remaining < float(profit_target) * 0.2
        ):
            status = "NEAR_TARGET"
        else:
            status = "ON_TRACK"

        eval_accounts.append(
            {
                "account_id": acct_id,
                "name": acct.get("name", acct_id),
                "account_type": acct_type,
                "pnl_today": round(pnl_today, 2),
                "profit_target": profit_target,
                "target_remaining": round(target_remaining, 2)
                if target_remaining is not None
                else None,
                "daily_loss_limit": max_daily_loss,
                "daily_loss_remaining": round(remaining_budget, 2),
                "trailing_dd_limit": trailing_dd,
                "trailing_dd_buffer": trailing_dd_buffer,
                "status": status,
            }
        )

    note = (
        "P&L values are relay estimates from signal tracking — not confirmed broker fills. "
        "Always verify against your TradersPost / broker dashboard before passing judgment on target."
    )
    if pnl_note:
        note = f"{pnl_note}. {note}"
    return _ok({"accounts": eval_accounts}, note=note)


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

    DESTRUCTIVE — closes real positions. Use only in emergencies. Targets Forge
    console (/api/control/flatten-all) first, then relay. Any failure fails LOUD.

    Returns (envelope):
        {"ok": true, "data": {"response": ...}, "action", "via"}
        {"ok": false, "code": "...", "detail": ...}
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
async def tp_flatten_strategy(
    strategy_id: Annotated[
        str,
        Field(
            description="Strategy identifier (e.g. 'coord_mnq_gmr', 'sil_crusher'). Use tp_list_strategies.",
            min_length=1,
            max_length=80,
        ),
    ],
) -> str:
    """Send an EXIT signal for a single strategy's open position.

    DESTRUCTIVE — closes the position for this strategy only. Fails LOUD on any error.

    Returns (envelope):
        {"ok": true, "data": {"response": ...}, "action", "via"}
        {"ok": false, "code": "invalid_strategy_id" | ..., "detail": ...}
    """
    import re

    if not re.match(r"^[a-z0-9_]{1,80}$", strategy_id):
        return _err("invalid_strategy_id", "Strategy ID must match [a-z0-9_]{1,80}")
    return await _post_control(
        f"/api/control/flatten/{strategy_id}", action_label=f"flatten_{strategy_id}"
    )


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

    EXITS ARE SACRED — pausing does not block exit signals.
    Use tp_resume_engine to re-enable entries.

    Returns (envelope): {"ok": bool, ...}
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

    Check tp_system_status first to confirm the system is healthy before resuming.

    Returns (envelope): {"ok": bool, ...}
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
    "tradePlan": { "action": "buy", "orderType": "market", "quantity": 5 }
  }

  NOTE: HTTP 200 with "success": false is a REJECTED signal, not a sent order.

Webhook URL env vars:
  In relay mode: each strategy's webhook_ref field names the env var.
  In standalone mode: TP_WEBHOOK_<STRATEGY_KEY_UPPER>

Use tp_list_strategies to see configured strategies and their webhook_ref names.
tp_send_signal is dry-run by default — pass live=True to place a real order.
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
