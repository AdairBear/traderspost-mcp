"""Fail-safe status/read paths — corrupt state must be NO-GO, DB errors must be LOUD.

Two defect classes are locked down here:

1. ``tp_system_status`` must never report "all flat" from evidence it could not
   read. An unreadable state file, an unrecognised schema, a blank state, or the
   total absence of state files are all NO-GO — flatness has to be *proven*.
2. ``_db_query`` must distinguish a failed query from a legitimately empty one,
   so a broken database can never be reported as "no trades".
"""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

import traderspost_mcp as m
from conftest import parse

# --- fixtures ---------------------------------------------------------------


def _relay_root(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Point RELAY_DIR at a temp relay installation with a data/state dir."""
    (tmp_path / "data" / "state").mkdir(parents=True)
    monkeypatch.setenv("RELAY_DIR", str(tmp_path))
    return tmp_path


def _write_state(root: Path, name: str, payload: str) -> None:
    (root / "data" / "state" / f"{name}.json").write_text(payload)


def _make_db(root: Path, *, with_tables: bool) -> Path:
    """Create trading_system.db, optionally with the expected schema."""
    db = root / "trading_system.db"
    conn = sqlite3.connect(str(db))
    if with_tables:
        conn.execute(
            "CREATE TABLE webhook_responses (id INTEGER PRIMARY KEY, trace_id TEXT, "
            "account_id TEXT, strategy TEXT, symbol TEXT, action TEXT, quantity REAL, "
            "signal_price REAL, webhook_url_hash TEXT, response_status INTEGER, "
            "tp_signal_id TEXT, success INTEGER, error_message TEXT, sent_at TEXT)"
        )
        conn.execute(
            "CREATE TABLE fills (id INTEGER PRIMARY KEY, trace_id TEXT, "
            "tp_signal_id TEXT, account_id TEXT, strategy TEXT, symbol TEXT, "
            "action TEXT, quantity REAL, signal_price REAL, fill_price REAL, "
            "slippage_ticks REAL, slippage_dollars REAL, fill_time TEXT, source TEXT)"
        )
    else:
        # A real file, but not the schema the tools expect (schema drift / wrong DB).
        conn.execute("CREATE TABLE unrelated (id INTEGER)")
    conn.commit()
    conn.close()
    return db


# --- DEFECT 1: state classification ----------------------------------------


@pytest.mark.parametrize(
    "payload",
    [
        "{ this is not json",  # corrupt file
        '{"foo": "bar"}',  # unknown schema, no state key
        '{"state": null}',  # explicit null state
        '{"state": ""}',  # blank state
        '{"state": "   "}',  # whitespace-only state
        '["FLAT"]',  # right word, wrong shape
        "null",  # parses, but not a dict
    ],
)
def test_unprovable_state_is_unknown_not_flat(payload):
    """Anything that does not carry an explicit FLAT marker is UNKNOWN."""
    value = None
    try:
        value = json.loads(payload)
    except Exception:
        value = {"error": "unreadable_state_file"}
    assert m._classify_position_state(value) == m.STATE_UNKNOWN


@pytest.mark.parametrize("flat", ["FLAT", "flat", " Flat "])
def test_explicit_flat_is_flat(flat):
    assert m._classify_position_state({"state": flat}) == m.STATE_FLAT


@pytest.mark.parametrize("state", ["LONG", "SHORT", "PENDING_ENTRY", "IN_POSITION"])
def test_non_flat_state_is_open(state):
    assert m._classify_position_state({"state": state}) == m.STATE_OPEN


def test_read_state_files_marks_corrupt_file(tmp_path, monkeypatch):
    root = _relay_root(tmp_path, monkeypatch)
    _write_state(root, "sil_crusher", "{ not json at all")
    files = m._read_state_files()
    assert files["sil_crusher"]["error"] == "unreadable_state_file"
    assert "sil_crusher.json" in files["sil_crusher"]["file"]


# --- DEFECT 1: tp_system_status must fail toward NO-GO ----------------------


async def test_corrupt_state_file_is_no_go(tmp_path, monkeypatch):
    """The headline bug: a corrupt state file used to report 'PASS — all flat'."""
    root = _relay_root(tmp_path, monkeypatch)
    _write_state(root, "sil_crusher", "{ truncated write during crash")

    out = parse(await m.tp_system_status())
    verdict = out["data"]["checklist"]["open_positions"]

    assert verdict.startswith("FAIL"), verdict
    assert "PASS" not in verdict
    assert "sil_crusher" in verdict
    assert out["data"]["overall_ready"] is False
    assert out["data"]["position_classification"]["unknown"] == ["sil_crusher"]
    assert any("open_positions" in b for b in out["data"]["blocking"])


async def test_unknown_schema_state_file_is_no_go(tmp_path, monkeypatch):
    """Valid JSON the tool doesn't understand cannot be called flat."""
    root = _relay_root(tmp_path, monkeypatch)
    _write_state(root, "mgc_scalper", '{"position": {"qty": 2, "side": "long"}}')

    out = parse(await m.tp_system_status())
    verdict = out["data"]["checklist"]["open_positions"]

    assert verdict.startswith("FAIL"), verdict
    assert "mgc_scalper" in verdict
    assert out["data"]["overall_ready"] is False


async def test_no_state_files_is_no_go_not_flat(tmp_path, monkeypatch):
    """No evidence is not evidence of flatness."""
    _relay_root(tmp_path, monkeypatch)

    out = parse(await m.tp_system_status())
    verdict = out["data"]["checklist"]["open_positions"]

    assert verdict.startswith("FAIL"), verdict
    assert "PASS" not in verdict
    assert out["data"]["overall_ready"] is False


async def test_one_corrupt_file_poisons_an_otherwise_flat_read(tmp_path, monkeypatch):
    """A single unreadable file must block even when its siblings are flat."""
    root = _relay_root(tmp_path, monkeypatch)
    _write_state(root, "strat_a", '{"state": "FLAT"}')
    _write_state(root, "strat_b", "\x00\x00 binary garbage")

    out = parse(await m.tp_system_status())
    cls = out["data"]["position_classification"]

    assert cls["flat"] == ["strat_a"]
    assert cls["unknown"] == ["strat_b"]
    assert out["data"]["checklist"]["open_positions"].startswith("FAIL")
    assert out["data"]["overall_ready"] is False


async def test_genuinely_flat_still_passes(tmp_path, monkeypatch):
    """The fix must not turn a real, provable flat read into a false alarm."""
    root = _relay_root(tmp_path, monkeypatch)
    _write_state(root, "strat_a", '{"state": "FLAT"}')
    _write_state(root, "strat_b", '{"state": "flat", "qty": 0}')

    out = parse(await m.tp_system_status())
    verdict = out["data"]["checklist"]["open_positions"]

    assert verdict.startswith("PASS"), verdict
    assert out["data"]["position_classification"]["unknown"] == []
    assert not any("open_positions" in b for b in out["data"]["blocking"])


async def test_open_position_is_flagged_as_fail(tmp_path, monkeypatch):
    root = _relay_root(tmp_path, monkeypatch)
    _write_state(root, "strat_a", '{"state": "LONG", "qty": 2}')

    out = parse(await m.tp_system_status())
    verdict = out["data"]["checklist"]["open_positions"]

    assert verdict.startswith("FAIL")
    assert "strat_a" in verdict
    assert out["data"]["overall_ready"] is False


async def test_unknown_checklist_entry_blocks_go(tmp_path, monkeypatch):
    """UNKNOWN checks are no longer excused from the overall_ready rollup."""
    root = _relay_root(tmp_path, monkeypatch)
    _write_state(root, "strat_a", '{"state": "FLAT"}')

    out = parse(await m.tp_system_status())
    # Relay is not configured in standalone mode, so this can never be GO.
    assert out["data"]["overall_ready"] is False


# --- DEFECT 1: tp_get_positions shares the same read path -------------------


async def test_get_positions_surfaces_unreadable_state(tmp_path, monkeypatch):
    root = _relay_root(tmp_path, monkeypatch)
    _write_state(root, "sil_crusher", "{ corrupt")

    out = parse(await m.tp_get_positions())

    assert out["ok"] is False
    assert out["code"] == "state_files_unreadable"
    assert "sil_crusher" in out["detail"]
    assert out["data"]["classification"]["unknown"] == ["sil_crusher"]


async def test_get_positions_clean_read_still_ok(tmp_path, monkeypatch):
    root = _relay_root(tmp_path, monkeypatch)
    _write_state(root, "strat_a", '{"state": "FLAT"}')

    out = parse(await m.tp_get_positions())

    assert out["ok"] is True
    assert out["data"]["classification"]["flat"] == ["strat_a"]


# --- DEFECT 2: DB errors must be distinguishable from empty results ---------


def test_db_query_raises_on_sql_error(tmp_path, monkeypatch):
    root = _relay_root(tmp_path, monkeypatch)
    _make_db(root, with_tables=False)

    with pytest.raises(m.DbQueryError) as exc:
        m._db_query("SELECT * FROM webhook_responses")
    assert "no such table" in str(exc.value).lower()


def test_db_query_raises_when_db_missing(tmp_path, monkeypatch):
    _relay_root(tmp_path, monkeypatch)  # relay dir exists, but no DB file
    with pytest.raises(m.DbQueryError):
        m._db_query("SELECT 1")


def test_db_query_returns_empty_for_genuinely_empty_table(tmp_path, monkeypatch):
    root = _relay_root(tmp_path, monkeypatch)
    _make_db(root, with_tables=True)
    assert m._db_query("SELECT * FROM webhook_responses") == []


async def test_recent_trades_db_error_is_loud(tmp_path, monkeypatch):
    """A broken DB must not read as 'no trades'."""
    root = _relay_root(tmp_path, monkeypatch)
    _make_db(root, with_tables=False)

    out = parse(await m.tp_get_recent_trades())

    assert out["ok"] is False
    assert out["code"] == "db_query_failed"
    assert "not an empty result" in out["detail"].lower()


async def test_recent_trades_empty_db_is_ok_and_empty(tmp_path, monkeypatch):
    """The other half of the contract: empty is still cleanly empty."""
    root = _relay_root(tmp_path, monkeypatch)
    _make_db(root, with_tables=True)

    out = parse(await m.tp_get_recent_trades())

    assert out["ok"] is True
    assert out["data"]["total_returned"] == 0
    assert out["data"]["trades"] == []


async def test_fills_db_error_is_loud(tmp_path, monkeypatch):
    root = _relay_root(tmp_path, monkeypatch)
    _make_db(root, with_tables=False)

    out = parse(await m.tp_get_fills())

    assert out["ok"] is False
    assert out["code"] == "db_query_failed"


async def test_fills_empty_db_is_ok_and_empty(tmp_path, monkeypatch):
    root = _relay_root(tmp_path, monkeypatch)
    _make_db(root, with_tables=True)

    out = parse(await m.tp_get_fills())

    assert out["ok"] is True
    assert out["data"]["fills"] == []


async def test_trade_stats_db_error_is_loud(tmp_path, monkeypatch):
    root = _relay_root(tmp_path, monkeypatch)
    _make_db(root, with_tables=False)

    out = parse(await m.tp_get_trade_stats())

    assert out["ok"] is False
    assert out["code"] == "db_query_failed"
    assert "trade statistics" in out["detail"]


async def test_trade_stats_empty_db_is_ok(tmp_path, monkeypatch):
    root = _relay_root(tmp_path, monkeypatch)
    _make_db(root, with_tables=True)

    out = parse(await m.tp_get_trade_stats())

    assert out["ok"] is True
    assert out["data"]["webhook_stats"]["total_signals"] == 0
    assert out["data"]["fill_stats"]["total_fills"] == 0
