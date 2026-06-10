# Changelog

All notable changes to the TradersPost MCP server.

## [Unreleased] — feat/full-update-2026-06-09

Live-money safety + consistency overhaul driven by the Fable architecture review
(2026-06-09). **Breaking changes to tool signatures and response shapes** — see
the old→new mappings below.

### ⚠️ Breaking — response envelope (ALL tools)

Every tool now returns ONE envelope. `ok` reflects **semantic** success, not the
HTTP status.

| | Old | New |
|---|---|---|
| Success | tool-specific dict (e.g. bare `{"strategies": [...]}`) | `{"ok": true, "data": <result>, ...}` |
| Error | mixed: `{"error": "code", "detail": ...}` **or** `{"error": "human prose"}` | `{"ok": false, "code": "<machine_code>", "detail": "<human>", ...}` |

Callers branching on `error` must switch to `ok` + `code`.

### ⚠️ Breaking — `tp_send_signal`

| Old | New |
|---|---|
| `test: bool = False` (LIVE by default) | `live: bool = False` (**DRY-RUN by default**); `test: bool \| None = None` |
| Live unless `test=True` | **Real order only when `live=True`.** `test=True` forces dry-run even if `live=True`. |
| `"ok": status_code < 400` (HTTP-only) | `ok` = TradersPost **accepted** the signal. HTTP 200 + `body.success=false` ⇒ `ok=false`, `code="rejected_by_traderspost"`. |
| No replay safety | Pre-POST JSONL attempt log + duplicate guard (live ENTRIES only). |

New behaviour:
- **Attempt log** written to `TP_ATTEMPT_LOG` (default `~/.traderspost-mcp/signal_attempts.jsonl`)
  **before** every POST — the "we tried" record for duplicate-order post-mortems.
- **Duplicate guard:** an identical LIVE ENTRY (action+strategy+ticker+quantity)
  within `TP_DEDUP_WINDOW_SEC` (default 30) is refused (`code="duplicate_signal"`).
- **EXITS ARE SACRED:** `exit`/`cancel` are never deduplicated, fire even when the
  strategy is disabled, and a rejected exit always fails LOUD.
- **Relay-bypass warning** emitted on live direct-webhook sends when a relay is configured.

### ⚠️ Breaking — flat arguments (no more nested `params`)

These tools took a single nested Pydantic `params` object; they now take flat,
top-level arguments (validation preserved via `Annotated[..., Field(...)]`):

| Tool | Old | New |
|---|---|---|
| `tp_send_signal` | `params: SendSignalInput` | `strategy, ticker, action, quantity, sentiment, order_type, take_profit, stop_loss, live, test` |
| `tp_toggle_strategy` | `params: ToggleStrategyInput` | `strategy, enabled` |
| `tp_get_recent_trades` | `params: GetTradesInput` | `limit, strategy, account_id, days` |
| `tp_get_fills` | `params: GetTradesInput` | `limit, strategy, account_id, days` |
| `tp_get_trade_stats` | `params: GetStatsInput` | `strategy, account_id, days` |

`tp_get_strategy(strategy)` and `tp_flatten_strategy(strategy_id)` were already flat.

### Fixed

- **Fail-quiet 403 masquerade** (`tp_get_positions`, `tp_get_daily_pnl`): a relay
  `401/403` was swallowed by `except Exception: pass` and reported as "all flat" /
  "no P&L". Now surfaced LOUD as `code="relay_auth_failed"`, distinct from
  not-configured and from genuinely-empty.
- `tp_system_status` / `tp_eval_status`: relay auth/transport failures now appear as
  explicit checklist FAILs / notes instead of silent passes.
- **Swallowed flatten (EXITS-SACRED hole, found in adversarial review):**
  `_post_control` (the `tp_flatten_all` / `tp_flatten_strategy` emergency-exit path)
  treated any HTTP `<400` as success without parsing the body. A `200 {"success": false}`
  / error / `failed[]` / non-JSON body would report a closed position that was still
  open. Now a 200 must also pass `_control_failure_reason`; otherwise it fails LOUD
  (`code="control_rejected"`) and falls through to the next target.

### Added

- **Shared HTTP transport layer:** `HTTPTransport` (one timeout policy, one normalized
  result, the single network seam) + per-backend `RelayClient`, `ForgeClient`,
  `WebhookClient` with call-time env resolution and auth-header injection. ~10
  hand-rolled `httpx` GET sites migrated onto it.
- Test suite (`tests/`): replay safety, EXITS-SACRED invariants, transport/envelope.
- `run_mcp.sh` portable launcher (self-locating; `TP_MCP_PYTHON` override).

### Security

- Scrubbed the live relay host (`relay.themostboringdomain.app`) from public
  docstrings and `.env.example`; replaced with the `<RELAY_HOST>` placeholder.

---

## Prior history (git)

- `7ae4d9c` — add 6 control tools, fix bugs, resolve env vars at call-time
- `2887c2b` — send `X-Control-Secret` header on all relay API calls
- `e61d879` — initial release
