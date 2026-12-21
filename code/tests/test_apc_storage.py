from __future__ import annotations

import pytest

from backend import db
from backend.apc import storage


@pytest.fixture
def apc_db(tmp_path, monkeypatch):
    path = tmp_path / "test.db"
    monkeypatch.setenv("DB_PATH", str(path))
    db.init_db()
    return path


def _open_trade(signal_id: str, *, symbol: str = "BTCUSDT", entry_ts: int = 1441) -> int:
    return storage.open_virtual_trade(
        signal_id=signal_id,
        event_id=f"evt-{signal_id}",
        exchange="weex",
        symbol=symbol,
        side="LONG",
        tick_size="0.01",
        entry_ticks=10063,
        stop_loss_ticks=10026,
        take_profit_ticks=10151,
        signal_ts=entry_ts - 1,
        entry_ts=entry_ts,
        planned_entry=100.63,
        actual_entry=100.63,
        stop_loss=100.26,
        take_profit=101.51,
        quantity=5.0,
        notional_usd=503.15,
        fee_bps_per_side=5.0,
        initial_risk_usd=1.85,
    )


def _close_trade(
    signal_id: str,
    *,
    exit_ts: int,
    net_pnl_usd: float,
    result_r: float,
    gross_pnl_usd: float,
    commission_usd: float,
    mae_pct: float,
    mfe_pct: float,
    exit_reason: str,
) -> None:
    storage.close_virtual_trade(
        signal_id,
        exit_ts=exit_ts,
        exit_ticks=10149,
        actual_exit=101.49,
        gross_pnl_usd=gross_pnl_usd,
        commission_usd=commission_usd,
        net_pnl_usd=net_pnl_usd,
        result_r=result_r,
        mae_pct=mae_pct,
        mfe_pct=mfe_pct,
        exit_reason=exit_reason,
    )


def test_schema_migration_v9(apc_db):
    assert db.SCHEMA_VERSION == 17
    with db.connect() as conn:
        assert conn.execute("PRAGMA user_version").fetchone()[0] == 17
        tables = {
            row["name"]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            ).fetchall()
        }
        assert {"apc_market_events", "apc_evaluations", "apc_virtual_trades"} <= tables

        event_cols = {
            row["name"] for row in conn.execute("PRAGMA table_info(apc_market_events)")
        }
        assert {
            "id", "event_id", "exchange", "symbol", "market", "event_type",
            "direction", "event_ts", "received_ts", "source",
            "raw_payload_json", "created_at",
        } <= event_cols

        eval_cols = {
            row["name"] for row in conn.execute("PRAGMA table_info(apc_evaluations)")
        }
        assert {
            "id", "event_id", "impulse_key", "impulse_close_ts", "signal_id",
            "strategy_version", "config_hash", "exchange", "symbol", "side",
            "eval_ts", "status", "rejection_reason", "atr", "atr_pct", "rvol",
            "impulse_atr", "pullback_ratio", "pullback_candles", "spread_pct",
            "cost_ticks",
            "tick_size", "oi_change_pct", "funding_rate_pct", "score", "grade",
            "data_coverage", "entry_price", "stop_loss_price",
            "take_profit_price", "net_rr",
        } <= eval_cols

        trade_cols = {
            row["name"] for row in conn.execute("PRAGMA table_info(apc_virtual_trades)")
        }
        assert {
            "id", "signal_id", "event_id", "exchange", "symbol", "side",
            "tick_size", "entry_ticks", "stop_loss_ticks", "take_profit_ticks",
            "tp1_ticks", "be_stop_ticks", "tp1_price", "be_stop_price",
            "tp1_fraction", "tp1_hit", "tp1_exit_ticks", "tp1_exit_price",
            "tp1_exit_ts", "exit_ticks", "signal_ts", "entry_ts", "exit_ts", "planned_entry",
            "actual_entry", "actual_exit", "stop_loss", "take_profit",
            "quantity", "notional_usd", "fee_bps_per_side", "gross_pnl_usd",
            "commission_usd", "net_pnl_usd", "initial_risk_usd", "result_r",
            "mae_pct", "mfe_pct", "duration_sec", "status", "exit_reason",
        } <= trade_cols

        indexes = {
            row["name"]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'index'"
            ).fetchall()
        }
        assert {
            "idx_apc_market_events_symbol_ts",
            "idx_apc_market_events_created",
            "idx_apc_evaluations_impulse_key",
            "idx_apc_evaluations_eval_ts",
            "idx_apc_evaluations_status_reason",
            "idx_apc_virtual_trades_status",
            "idx_apc_virtual_trades_symbol_exit",
        } <= indexes

    # init_db is idempotent on an already migrated database.
    db.init_db()
    with db.connect() as conn:
        assert conn.execute("PRAGMA user_version").fetchone()[0] == 17


def test_save_market_event_idempotent_and_impulse_check(apc_db):
    assert storage.save_market_event(
        "evt-1", "weex", "BTCUSDT", "VOLUME_SURGE", "LONG", 1000, 1001
    ) is True
    assert storage.save_market_event(
        "evt-1", "weex", "BTCUSDT", "VOLUME_SURGE", "LONG", 1000, 1001
    ) is False
    assert storage.save_market_event(
        "evt-2",
        "bingx",
        "ETHUSDT",
        "PUMP",
        "LONG",
        2000,
        2001,
        market="linear_perpetual",
        source="radar",
        raw_payload_json='{"x": 1}',
        created_at=2002,
    ) is True

    with db.connect() as conn:
        count = conn.execute("SELECT COUNT(*) FROM apc_market_events").fetchone()[0]
        row = conn.execute(
            "SELECT * FROM apc_market_events WHERE event_id = 'evt-2'"
        ).fetchone()
    assert count == 2
    assert row["raw_payload_json"] == '{"x": 1}'
    assert row["created_at"] == 2002

    assert storage.has_evaluated_impulse("imp-1") is False
    storage.save_evaluation(
        "evt-1",
        "weex",
        "BTCUSDT",
        1010,
        "REJECTED",
        impulse_key="imp-1",
        rejection_reason="NO_BREAKOUT",
    )
    assert storage.has_evaluated_impulse("imp-1") is True
    assert storage.has_evaluated_impulse("imp-unknown") is False


def test_mark_evaluation_expired(apc_db):
    storage.save_evaluation(
        "evt-1",
        "weex",
        "BTCUSDT",
        1200,
        "SIGNAL",
        impulse_key="imp-x",
        signal_id="sig-x",
        side="LONG",
    )
    storage.mark_evaluation_expired("sig-x")
    rows = storage.get_recent_evaluations(limit=1)
    assert rows[0]["signal_id"] == "sig-x"
    assert rows[0]["status"] == "EXPIRED"
    assert rows[0]["rejection_reason"] == "SIGNAL_EXPIRED"


def test_virtual_trade_lifecycle(apc_db):
    trade_id = _open_trade("sig-1")
    assert trade_id > 0

    open_trades = storage.get_open_virtual_trades()
    assert len(open_trades) == 1
    assert open_trades[0]["signal_id"] == "sig-1"
    assert open_trades[0]["status"] == "ACTIVE"
    assert open_trades[0]["duration_sec"] is None

    storage.update_trade_excursions("sig-1", 0.4, 1.2)
    open_trades = storage.get_open_virtual_trades()
    assert open_trades[0]["mae_pct"] == pytest.approx(0.4)
    assert open_trades[0]["mfe_pct"] == pytest.approx(1.2)

    storage.close_virtual_trade(
        "sig-1",
        exit_ts=1500,
        exit_ticks=10149,
        actual_exit=101.49,
        gross_pnl_usd=4.3,
        commission_usd=0.5053,
        net_pnl_usd=3.7947,
        result_r=1.5,
        mae_pct=0.5,
        mfe_pct=1.5,
        exit_reason="TAKE_PROFIT",
    )
    assert storage.get_open_virtual_trades() == []
    closed = storage.get_recent_closed_trades(limit=10)
    assert len(closed) == 1
    trade = closed[0]
    assert trade["status"] == "CLOSED"
    assert trade["exit_reason"] == "TAKE_PROFIT"
    assert trade["exit_ts"] == 1500
    assert trade["exit_ticks"] == 10149
    assert trade["actual_exit"] == pytest.approx(101.49)
    assert trade["net_pnl_usd"] == pytest.approx(3.7947)
    assert trade["mae_pct"] == pytest.approx(0.5)
    assert trade["mfe_pct"] == pytest.approx(1.5)
    assert trade["duration_sec"] == 59  # 1500 - 1441


def test_close_duration_clamps_to_zero(apc_db):
    _open_trade("sig-2", entry_ts=2000)
    storage.close_virtual_trade(
        "sig-2",
        exit_ts=1990,
        exit_ticks=10024,
        actual_exit=100.24,
        gross_pnl_usd=-1.95,
        commission_usd=0.502175,
        net_pnl_usd=-2.452175,
        result_r=-1.0,
        mae_pct=1.2,
        mfe_pct=0.2,
        exit_reason="STOP_LOSS",
    )
    trade = storage.get_recent_closed_trades(limit=1)[0]
    assert trade["duration_sec"] == 0


def test_apc_summary_and_filters(apc_db):
    # Events: one old + three recent.
    storage.save_market_event("evt-old", "weex", "BTCUSDT", "VOLUME_SURGE", "LONG", 500, 501)
    storage.save_market_event("evt-1", "weex", "BTCUSDT", "VOLUME_SURGE", "LONG", 1000, 1001)
    storage.save_market_event("evt-2", "weex", "BTCUSDT", "VOLUME_SURGE", "LONG", 2000, 2001)
    storage.save_market_event("evt-3", "weex", "BTCUSDT", "VOLUME_SURGE", "LONG", 3000, 3001)

    # Evaluations: old rejection, a signal, an expired signal, then three rejections.
    storage.save_evaluation(
        "evt-old", "weex", "BTCUSDT", 100, "REJECTED",
        impulse_key="imp-old", rejection_reason="DIAG_A",
    )
    storage.save_evaluation(
        "evt-1", "weex", "BTCUSDT", 1440, "SIGNAL",
        impulse_key="imp-1", signal_id="sig-1", side="LONG",
    )
    storage.save_evaluation(
        "evt-1", "weex", "BTCUSDT", 1450, "SIGNAL",
        impulse_key="imp-2", signal_id="sig-exp", side="LONG",
    )
    storage.save_evaluation(
        "evt-2", "weex", "BTCUSDT", 2000, "REJECTED",
        impulse_key="imp-3", rejection_reason="NO_BREAKOUT",
    )
    storage.save_evaluation(
        "evt-2", "weex", "BTCUSDT", 2100, "REJECTED",
        impulse_key="imp-4", rejection_reason="NO_BREAKOUT",
    )
    storage.save_evaluation(
        "evt-3", "weex", "BTCUSDT", 2200, "REJECTED",
        impulse_key="imp-5", rejection_reason="LOW_RELATIVE_VOLUME",
    )
    storage.mark_evaluation_expired("sig-exp")

    # Trades: old closed (other symbol), then win/loss/timeout, plus one open.
    _open_trade("sig-old", symbol="ETHUSDT", entry_ts=600)
    _close_trade(
        "sig-old", exit_ts=700, net_pnl_usd=1.0, result_r=0.5,
        gross_pnl_usd=1.0, commission_usd=0.0, mae_pct=0.1, mfe_pct=0.2,
        exit_reason="TAKE_PROFIT",
    )
    _open_trade("sig-1", entry_ts=1441)
    _close_trade(
        "sig-1", exit_ts=1500, net_pnl_usd=3.7947, result_r=1.5,
        gross_pnl_usd=4.3, commission_usd=0.5053, mae_pct=0.4, mfe_pct=1.5,
        exit_reason="TAKE_PROFIT",
    )
    _open_trade("sig-2", entry_ts=1501)
    _close_trade(
        "sig-2", exit_ts=1600, net_pnl_usd=-2.452175, result_r=-1.0,
        gross_pnl_usd=-1.95, commission_usd=0.502175, mae_pct=1.2, mfe_pct=0.2,
        exit_reason="STOP_LOSS",
    )
    _open_trade("sig-3", entry_ts=1601)
    _close_trade(
        "sig-3", exit_ts=1700, net_pnl_usd=0.5, result_r=0.25,
        gross_pnl_usd=0.6, commission_usd=0.1, mae_pct=0.3, mfe_pct=0.8,
        exit_reason="TIMEOUT",
    )
    _open_trade("sig-open", entry_ts=1800)

    summary = storage.get_apc_summary()
    assert summary["total_events"] == 4
    assert summary["signals_count"] == 1
    assert summary["rejected_count"] == 4
    assert summary["expired_count"] == 1
    assert summary["open_trades"] == 1
    assert summary["closed_trades"] == 4
    assert summary["wins"] == 3
    assert summary["losses"] == 1
    assert summary["timeouts"] == 1
    assert summary["win_rate_pct"] == 75.0
    assert summary["expectancy_r"] == pytest.approx(0.3125)
    assert summary["gross_pnl_usd"] == pytest.approx(3.95)
    assert summary["commission_usd"] == pytest.approx(1.107475)
    assert summary["net_pnl_usd"] == pytest.approx(2.842525)
    assert summary["avg_mae_pct"] == pytest.approx(0.5)
    assert summary["avg_mfe_pct"] == pytest.approx(0.675)
    assert summary["top_rejections"] == [
        ("NO_BREAKOUT", 2),
        ("DIAG_A", 1),
        ("LOW_RELATIVE_VOLUME", 1),
    ]

    filtered = storage.get_apc_summary(since_ts=1500)
    assert filtered["total_events"] == 2
    assert filtered["signals_count"] == 0
    assert filtered["rejected_count"] == 3
    assert filtered["expired_count"] == 0
    assert filtered["open_trades"] == 1
    assert filtered["closed_trades"] == 3
    assert filtered["wins"] == 2
    assert filtered["losses"] == 1
    assert filtered["timeouts"] == 1
    assert filtered["win_rate_pct"] == 66.67
    assert filtered["expectancy_r"] == pytest.approx(0.25)
    assert filtered["gross_pnl_usd"] == pytest.approx(2.95)
    assert filtered["commission_usd"] == pytest.approx(1.107475)
    assert filtered["net_pnl_usd"] == pytest.approx(1.842525)
    assert filtered["avg_mae_pct"] == pytest.approx(0.6333)
    assert filtered["avg_mfe_pct"] == pytest.approx(0.8333)
    assert filtered["top_rejections"] == [
        ("NO_BREAKOUT", 2),
        ("LOW_RELATIVE_VOLUME", 1),
    ]

    recent_evals = storage.get_recent_evaluations(limit=2)
    assert [row["eval_ts"] for row in recent_evals] == [2200, 2100]
    assert storage.get_recent_closed_trades(limit=2)[0]["signal_id"] == "sig-3"
    assert storage.get_recent_closed_trades(symbol="ETHUSDT")[0]["signal_id"] == "sig-old"


def test_apc_paused_flag(apc_db):
    assert storage.is_apc_paused() is False

    storage.set_apc_paused(True)
    assert storage.is_apc_paused() is True
    with db.connect() as conn:
        row = conn.execute(
            "SELECT value FROM system_settings WHERE key = 'apc_paused'"
        ).fetchone()
    assert row["value"] == "1"

    storage.set_apc_paused(False)
    assert storage.is_apc_paused() is False
    with db.connect() as conn:
        row = conn.execute(
            "SELECT value FROM system_settings WHERE key = 'apc_paused'"
        ).fetchone()
    assert row["value"] == "0"


OLD_APC_V10_SQL = """
CREATE TABLE apc_evaluations (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL,
    impulse_key TEXT,
    impulse_close_ts INTEGER,
    signal_id TEXT UNIQUE,
    strategy_version TEXT NOT NULL DEFAULT '1.0.0',
    config_hash TEXT,
    exchange TEXT NOT NULL,
    symbol TEXT NOT NULL,
    side TEXT,
    eval_ts INTEGER NOT NULL,
    status TEXT NOT NULL,
    rejection_reason TEXT,
    atr REAL,
    atr_pct REAL,
    rvol REAL,
    impulse_atr REAL,
    pullback_ratio REAL,
    spread_pct REAL,
    cost_ticks INTEGER,
    tick_size TEXT,
    oi_change_pct REAL,
    funding_rate_pct REAL,
    score INTEGER,
    grade TEXT,
    data_coverage REAL,
    entry_price REAL,
    stop_loss_price REAL,
    take_profit_price REAL,
    net_rr REAL
);
CREATE TABLE apc_virtual_trades (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    signal_id TEXT NOT NULL UNIQUE,
    event_id TEXT NOT NULL,
    exchange TEXT NOT NULL,
    symbol TEXT NOT NULL,
    side TEXT NOT NULL,
    tick_size TEXT NOT NULL,
    entry_ticks INTEGER NOT NULL,
    stop_loss_ticks INTEGER NOT NULL,
    take_profit_ticks INTEGER NOT NULL,
    exit_ticks INTEGER,
    signal_ts INTEGER NOT NULL,
    entry_ts INTEGER NOT NULL,
    exit_ts INTEGER,
    planned_entry REAL NOT NULL,
    actual_entry REAL NOT NULL,
    actual_exit REAL,
    stop_loss REAL NOT NULL,
    take_profit REAL NOT NULL,
    quantity REAL NOT NULL,
    notional_usd REAL NOT NULL,
    fee_bps_per_side REAL NOT NULL DEFAULT 5.0,
    gross_pnl_usd REAL,
    commission_usd REAL,
    net_pnl_usd REAL,
    initial_risk_usd REAL NOT NULL,
    result_r REAL,
    mae_pct REAL NOT NULL DEFAULT 0.0,
    mfe_pct REAL NOT NULL DEFAULT 0.0,
    duration_sec INTEGER,
    status TEXT NOT NULL DEFAULT 'ACTIVE',
    exit_reason TEXT
);
CREATE INDEX idx_apc_evaluations_impulse_key ON apc_evaluations(impulse_key);
CREATE INDEX idx_apc_evaluations_eval_ts ON apc_evaluations(eval_ts DESC);
CREATE INDEX idx_apc_evaluations_status_reason ON apc_evaluations(status, rejection_reason);
CREATE INDEX idx_apc_virtual_trades_status ON apc_virtual_trades(status);
CREATE INDEX idx_apc_virtual_trades_symbol_exit ON apc_virtual_trades(symbol, exit_ts DESC);
"""


def test_migration_v10_to_v11_adds_apc_columns_and_keeps_rows(tmp_path):
    import sqlite3

    path = tmp_path / "apc_v10.db"
    conn = sqlite3.connect(path)
    try:
        conn.executescript(OLD_APC_V10_SQL)
        conn.execute(
            "INSERT INTO apc_evaluations (event_id, exchange, symbol, eval_ts, status) "
            "VALUES ('old-evt', 'bingx', 'SOLUSDT', 1440, 'REJECTED')"
        )
        conn.execute(
            "INSERT INTO apc_virtual_trades "
            "(signal_id, event_id, exchange, symbol, side, tick_size, entry_ticks, "
            "stop_loss_ticks, take_profit_ticks, signal_ts, entry_ts, planned_entry, "
            "actual_entry, stop_loss, take_profit, quantity, notional_usd, initial_risk_usd) "
            "VALUES ('old-sig', 'old-evt', 'bingx', 'SOLUSDT', 'LONG', '0.01', 10063, "
            "10026, 10151, 1440, 1441, 100.63, 100.63, 100.26, 101.51, 5.0, 503.15, 2.5)"
        )
        conn.execute("PRAGMA user_version = 10")
        conn.commit()
    finally:
        conn.close()

    db.init_db(path)
    db.init_db(path)

    with db.connect(path) as conn:
        assert conn.execute("PRAGMA user_version").fetchone()[0] == 17
        eval_cols = {
            row["name"] for row in conn.execute("PRAGMA table_info(apc_evaluations)")
        }
        trade_cols = {
            row["name"] for row in conn.execute("PRAGMA table_info(apc_virtual_trades)")
        }
        assert "pullback_candles" in eval_cols
        assert {
            "tp1_ticks", "be_stop_ticks", "tp1_price", "be_stop_price",
            "tp1_fraction", "tp1_hit", "tp1_exit_ticks", "tp1_exit_price",
            "tp1_exit_ts",
        } <= trade_cols
        old_eval = conn.execute(
            "SELECT event_id, status FROM apc_evaluations WHERE event_id = 'old-evt'"
        ).fetchone()
        assert (old_eval["event_id"], old_eval["status"]) == ("old-evt", "REJECTED")
        old_trade = conn.execute(
            "SELECT signal_id, tp1_hit, tp1_fraction FROM apc_virtual_trades "
            "WHERE signal_id = 'old-sig'"
        ).fetchone()
        assert old_trade["signal_id"] == "old-sig"
        assert old_trade["tp1_hit"] == 0
        assert old_trade["tp1_fraction"] == pytest.approx(0.6)


def test_mark_trade_tp1_hit_and_tp_fields(apc_db):
    storage.open_virtual_trade(
        signal_id="sig-tp1",
        event_id="evt-tp1",
        exchange="bingx",
        symbol="SOLUSDT",
        side="LONG",
        tick_size="0.01",
        entry_ticks=10063,
        stop_loss_ticks=10026,
        take_profit_ticks=10151,
        tp1_ticks=10126,
        be_stop_ticks=10076,
        tp1_price=101.26,
        be_stop_price=100.76,
        tp1_fraction=0.6,
        signal_ts=1440,
        entry_ts=1441,
        planned_entry=100.63,
        actual_entry=100.63,
        stop_loss=100.26,
        take_profit=101.51,
        quantity=5.0,
        notional_usd=503.15,
        initial_risk_usd=2.5,
    )
    trade = storage.get_open_virtual_trades()[0]
    assert trade["tp1_ticks"] == 10126
    assert trade["be_stop_ticks"] == 10076
    assert trade["tp1_price"] == pytest.approx(101.26)
    assert trade["be_stop_price"] == pytest.approx(100.76)
    assert trade["tp1_fraction"] == pytest.approx(0.6)
    assert trade["tp1_hit"] == 0

    storage.mark_trade_tp1_hit(
        "sig-tp1",
        tp1_exit_ts=1500,
        tp1_exit_ticks=10124,
        tp1_exit_price=101.24,
    )
    trade = storage.get_open_virtual_trades()[0]
    assert trade["status"] == "ACTIVE"
    assert trade["tp1_hit"] == 1
    assert trade["tp1_exit_ts"] == 1500
    assert trade["tp1_exit_ticks"] == 10124
    assert trade["tp1_exit_price"] == pytest.approx(101.24)


def test_apc_summary_counts_positive_breakeven_exit_as_win(apc_db):
    _open_trade("sig-be")
    _close_trade(
        "sig-be", exit_ts=1500, net_pnl_usd=1.545825, result_r=0.6183,
        gross_pnl_usd=2.05, commission_usd=0.504175, mae_pct=0.0, mfe_pct=0.6,
        exit_reason="BREAKEVEN_STOP",
    )
    _open_trade("sig-loss")
    _close_trade(
        "sig-loss", exit_ts=1600, net_pnl_usd=-2.45, result_r=-0.98,
        gross_pnl_usd=-1.95, commission_usd=0.50, mae_pct=1.0, mfe_pct=0.1,
        exit_reason="STOP_LOSS",
    )
    summary = storage.get_apc_summary()
    assert summary["closed_trades"] == 2
    assert summary["wins"] == 1
    assert summary["losses"] == 1
    assert summary["breakeven_exits"] == 1
    assert summary["net_pnl_usd"] == pytest.approx(1.545825 - 2.45)


def test_migration_v11_to_v12_adds_apc_v12_columns_and_keeps_rows(tmp_path):
    import sqlite3

    path = tmp_path / "apc_v11.db"
    conn = sqlite3.connect(path)
    try:
        conn.executescript(OLD_APC_V10_SQL)
        # Bring the fixture to the exact v11 schema first.
        conn.execute("ALTER TABLE apc_evaluations ADD COLUMN pullback_candles INTEGER")
        for ddl in (
            "tp1_ticks INTEGER",
            "be_stop_ticks INTEGER",
            "tp1_price REAL",
            "be_stop_price REAL",
            "tp1_fraction REAL NOT NULL DEFAULT 0.6",
            "tp1_hit INTEGER NOT NULL DEFAULT 0",
            "tp1_exit_ticks INTEGER",
            "tp1_exit_price REAL",
            "tp1_exit_ts INTEGER",
        ):
            conn.execute(f"ALTER TABLE apc_virtual_trades ADD COLUMN {ddl}")
        conn.execute(
            "INSERT INTO apc_evaluations "
            "(event_id, exchange, symbol, eval_ts, status) "
            "VALUES ('old-evt', 'bingx', 'SOLUSDT', 1440, 'REJECTED')"
        )
        conn.execute(
            "INSERT INTO apc_virtual_trades "
            "(signal_id, event_id, exchange, symbol, side, tick_size, entry_ticks, "
            "stop_loss_ticks, take_profit_ticks, signal_ts, entry_ts, planned_entry, "
            "actual_entry, stop_loss, take_profit, quantity, notional_usd, initial_risk_usd) "
            "VALUES ('old-sig', 'old-evt', 'bingx', 'SOLUSDT', 'LONG', '0.01', 10165, "
            "10075, 10370, 1440, 1441, 101.65, 101.65, 100.75, 103.70, 1.8348, 186.50742, 2.0)"
        )
        conn.execute("PRAGMA user_version = 11")
        conn.commit()
    finally:
        conn.close()

    db.init_db(path)
    db.init_db(path)

    with db.connect(path) as conn:
        assert conn.execute("PRAGMA user_version").fetchone()[0] == 17
        eval_cols = {
            row["name"] for row in conn.execute("PRAGMA table_info(apc_evaluations)")
        }
        trade_cols = {
            row["name"] for row in conn.execute("PRAGMA table_info(apc_virtual_trades)")
        }
        assert {
            "stop_pct",
            "total_friction_ticks",
            "cost_stop_ticks",
            "cost_tp_ticks",
            "tp1_price",
            "tp2_price",
            "sl_stage1_price",
            "be_trigger_price",
            "lot_split_degraded",
            "lot_step_distortion",
        } <= eval_cols
        assert {
            "strategy_version",
            "score",
            "grade",
            "stop_pct",
            "risk_pct",
            "pullback_candles",
            "exit_stage",
            "current_sl",
            "sl_armed_ts",
            "sl_stage1",
            "be_trigger",
            "tp2",
            "qty_step",
            "tp1_steps",
            "tp2_steps",
            "runner_steps",
            "remaining_steps",
            "tp2_exit_price",
            "tp2_exit_ts",
            "realized_gross_pnl_usd",
            "realized_commission_usd",
            "lot_split_degraded",
            "lot_step_distortion",
            "last_trail_candle_ts",
        } <= trade_cols
        old_eval = conn.execute(
            "SELECT event_id, status FROM apc_evaluations WHERE event_id = 'old-evt'"
        ).fetchone()
        assert (old_eval["event_id"], old_eval["status"]) == ("old-evt", "REJECTED")
        old_trade = conn.execute(
            "SELECT signal_id, strategy_version, exit_stage, tp1_hit, "
            "realized_gross_pnl_usd, realized_commission_usd "
            "FROM apc_virtual_trades WHERE signal_id = 'old-sig'"
        ).fetchone()
        assert old_trade["signal_id"] == "old-sig"
        assert old_trade["strategy_version"] == "1.2.1"
        assert old_trade["exit_stage"] == "STAGE_0_INIT"
        assert old_trade["tp1_hit"] == 0
        assert old_trade["realized_gross_pnl_usd"] == pytest.approx(0.0)
        assert old_trade["realized_commission_usd"] == pytest.approx(0.0)


def test_grade_c_rejection_persists_score_and_stop_metrics(apc_db):
    storage.save_evaluation(
        "evt-grade-c",
        "bingx",
        "SOLUSDT",
        1500,
        "REJECTED",
        impulse_key="imp-grade-c",
        rejection_reason="SCORE_BELOW_MIN_EXECUTION",
        atr=50.0,
        atr_pct=0.5,
        rvol=2.5,
        impulse_atr=3.0,
        pullback_ratio=25 / 150,
        pullback_candles=1,
        spread_pct=0.02,
        score=65,
        grade="C",
        data_coverage=0.4286,
        stop_pct=0.56,
        total_friction_ticks=24,
        cost_stop_ticks=19,
        cost_tp_ticks=8,
        lot_split_degraded=True,
        lot_step_distortion=True,
    )
    row = storage.get_recent_evaluations(limit=1)[0]
    assert row["status"] == "REJECTED"
    assert row["rejection_reason"] == "SCORE_BELOW_MIN_EXECUTION"
    assert row["score"] == 65
    assert row["grade"] == "C"
    assert row["data_coverage"] == pytest.approx(0.4286)
    assert row["stop_pct"] == pytest.approx(0.56)
    assert row["total_friction_ticks"] == 24
    assert row["cost_stop_ticks"] == 19
    assert row["cost_tp_ticks"] == 8
    assert row["lot_split_degraded"] == 1
    assert row["lot_step_distortion"] == 1


def test_virtual_trade_stage_fields_and_atomic_updates(apc_db):
    storage.open_virtual_trade(
        signal_id="sig-stage",
        event_id="evt-stage",
        exchange="bingx",
        symbol="SOLUSDT",
        side="LONG",
        tick_size="0.01",
        entry_ticks=10165,
        stop_loss_ticks=10075,
        take_profit_ticks=10370,
        tp1_ticks=10282,
        be_stop_ticks=10184,
        tp1_price=102.82,
        be_stop_price=101.84,
        tp1_fraction=0.5,
        signal_ts=1440,
        entry_ts=1441,
        planned_entry=101.65,
        actual_entry=101.65,
        stop_loss=100.75,
        take_profit=103.70,
        quantity=3.0,
        notional_usd=304.95,
        initial_risk_usd=3.27,
        strategy_version="1.2.1",
        score=85,
        grade="A",
        stop_pct=0.885,
        risk_pct=0.35,
        pullback_candles=1,
        exit_stage="STAGE_0_INIT",
        current_sl=10075,
        sl_armed_ts=1441,
        sl_stage1=10134,
        be_trigger=10315,
        tp2=10370,
        qty_step=0.25,
        tp1_steps=6,
        tp2_steps=3,
        runner_steps=3,
        remaining_steps=12,
        atr_ticks=50,
    )
    trade = storage.get_open_virtual_trades()[0]
    assert trade["score"] == 85
    assert trade["grade"] == "A"
    assert trade["risk_pct"] == pytest.approx(0.35)
    assert trade["qty_step"] == pytest.approx(0.25)
    assert trade["tp1_steps"] == 6
    assert trade["tp2_steps"] == 3
    assert trade["runner_steps"] == 3
    assert trade["remaining_steps"] == 12
    assert trade["exit_stage"] == "STAGE_0_INIT"

    storage.mark_trade_tp1_hit(
        "sig-stage",
        tp1_exit_ts=1500,
        tp1_exit_ticks=10282,
        tp1_exit_price=102.82,
        exit_stage="STAGE_1_TP1",
        current_sl=10134,
        sl_armed_ts=1500,
        remaining_steps=6,
        realized_gross_pnl_usd=1.0,
        realized_commission_usd=0.1,
    )
    trade = storage.get_open_virtual_trades()[0]
    assert trade["tp1_hit"] == 1
    assert trade["tp1_exit_ticks"] == 10282
    assert trade["exit_stage"] == "STAGE_1_TP1"
    assert trade["current_sl"] == 10134
    assert trade["sl_armed_ts"] == 1500
    assert trade["remaining_steps"] == 6
    assert trade["realized_gross_pnl_usd"] == pytest.approx(1.0)
    assert trade["realized_commission_usd"] == pytest.approx(0.1)

    storage.update_trade_stop(
        "sig-stage",
        current_sl=10184,
        sl_armed_ts=1600,
        exit_stage="STAGE_2_BE",
    )
    trade = storage.get_open_virtual_trades()[0]
    assert trade["current_sl"] == 10184
    assert trade["exit_stage"] == "STAGE_2_BE"

    storage.mark_trade_tp2_hit(
        "sig-stage",
        tp2_exit_ts=1700,
        tp2_exit_ticks=10370,
        tp2_exit_price=103.70,
        exit_stage="STAGE_3_RUNNER",
        current_sl=10184,
        sl_armed_ts=1600,
        remaining_steps=3,
        realized_gross_pnl_usd=2.0,
        realized_commission_usd=0.2,
    )
    trade = storage.get_open_virtual_trades()[0]
    assert trade["tp2_exit_ticks"] == 10370
    assert trade["tp2_exit_price"] == pytest.approx(103.70)
    assert trade["exit_stage"] == "STAGE_3_RUNNER"
    assert trade["remaining_steps"] == 3

    storage.close_virtual_trade(
        "sig-stage",
        exit_ts=1800,
        exit_ticks=10256,
        actual_exit=102.56,
        gross_pnl_usd=3.0,
        commission_usd=0.3,
        net_pnl_usd=2.7,
        result_r=0.8257,
        mae_pct=0.1,
        mfe_pct=1.2,
        exit_reason="RUNNER_TRAIL_STOP",
        remaining_steps=0,
        exit_stage="STAGE_3_RUNNER",
        current_sl=10256,
        sl_armed_ts=1800,
        realized_gross_pnl_usd=3.0,
        realized_commission_usd=0.3,
        tp1_hit=True,
        tp1_exit_ticks=10282,
        tp1_exit_price=102.82,
        tp1_exit_ts=1500,
        tp2_exit_price=103.70,
        tp2_exit_ts=1700,
        last_trail_candle_ts=1760,
    )
    closed = storage.get_recent_closed_trades(limit=1)[0]
    assert closed["status"] == "CLOSED"
    assert closed["exit_reason"] == "RUNNER_TRAIL_STOP"
    assert closed["remaining_steps"] == 0
    assert closed["tp1_exit_ticks"] == 10282
    assert closed["tp2_exit_price"] == pytest.approx(103.70)
    assert closed["realized_gross_pnl_usd"] == pytest.approx(3.0)
    assert closed["realized_commission_usd"] == pytest.approx(0.3)
    assert closed["last_trail_candle_ts"] == 1760


def _diag_trade(
    signal_id: str,
    *,
    grade: str,
    stop_pct,
    k: int,
    exit_reason: str,
    net_pnl: float,
    result_r: float,
    mfe: float,
    mae: float,
    exit_ts: int,
    tp1_hit: bool = False,
    tp2_hit: bool = False,
    strategy_version: str = "1.2.1",
    lot_step_distortion: bool = False,
    lot_split_degraded: bool = False,
) -> None:
    storage.open_virtual_trade(
        signal_id=signal_id,
        event_id=f"evt-{signal_id}",
        exchange="weex",
        symbol="BTCUSDT",
        side="LONG",
        tick_size="0.01",
        entry_ticks=10063,
        stop_loss_ticks=10026,
        take_profit_ticks=10151,
        signal_ts=exit_ts - 61,
        entry_ts=exit_ts - 60,
        planned_entry=100.63,
        actual_entry=100.63,
        stop_loss=100.26,
        take_profit=10151 / 100,
        quantity=5.0,
        notional_usd=503.15,
        initial_risk_usd=1.85,
        strategy_version=strategy_version,
        grade=grade,
        stop_pct=stop_pct,
        pullback_candles=k,
        tp1_fraction=0.7,
        tp1_steps=7,
        tp2_steps=3,
        runner_steps=0,
        lot_step_distortion=lot_step_distortion,
        lot_split_degraded=lot_split_degraded,
    )
    storage.close_virtual_trade(
        signal_id,
        exit_ts=exit_ts,
        exit_ticks=10149,
        actual_exit=101.49,
        gross_pnl_usd=net_pnl,
        commission_usd=0.0,
        net_pnl_usd=net_pnl,
        result_r=result_r,
        mae_pct=mae,
        mfe_pct=mfe,
        exit_reason=exit_reason,
        tp1_hit=tp1_hit,
        tp1_exit_ts=(exit_ts - 10) if tp1_hit else None,
        tp1_exit_ticks=10100 if tp1_hit else None,
        tp2_exit_ts=(exit_ts - 5) if tp2_hit else None,
        tp2_exit_ticks=10140 if tp2_hit else None,
    )


def test_get_apc_diagnostics_and_version_isolation(apc_db):
    # Evaluations: one rejected Grade C, signals for other grades, old 1.1.0 noise.
    storage.save_evaluation(
        "ev-c-121", "weex", "BTCUSDT", 100, "REJECTED",
        strategy_version="1.2.1", rejection_reason="SCORE_BELOW_MIN_EXECUTION",
        grade="C", score=65,
    )
    for event_id, grade, score in (
        ("ev-b-121", "B", 75),
        ("ev-a-121", "A", 85),
        ("ev-ap-121", "A+", 95),
    ):
        storage.save_evaluation(
            event_id, "weex", "BTCUSDT", 100, "SIGNAL",
            strategy_version="1.2.1", grade=grade, score=score,
        )
    storage.save_evaluation(
        "ev-c-old", "weex", "BTCUSDT", 90, "REJECTED",
        strategy_version="1.1.0", rejection_reason="SCORE_BELOW_MIN_EXECUTION",
        grade="C", score=60,
    )

    _diag_trade(
        "t1", grade="B", stop_pct=0.30, k=1, exit_reason="INITIAL_SL",
        net_pnl=-2.0, result_r=-1.0, mfe=0.5, mae=1.0, exit_ts=100,
        lot_step_distortion=True,
    )
    _diag_trade(
        "t6", grade="A+", stop_pct=1.20, k=3, exit_reason="TIMEOUT",
        net_pnl=-0.5, result_r=-0.25, mfe=0.7, mae=0.8, exit_ts=150,
    )
    _diag_trade(
        "t2", grade="B", stop_pct=0.60, k=2, exit_reason="STAGE1_STOP",
        net_pnl=1.0, result_r=0.5, mfe=1.2, mae=0.4, exit_ts=200,
        tp1_hit=True, lot_split_degraded=True,
    )
    _diag_trade(
        "t3", grade="A", stop_pct=1.20, k=3, exit_reason="BREAKEVEN_STOP",
        net_pnl=0.2, result_r=0.1, mfe=0.9, mae=0.5, exit_ts=300,
        tp1_hit=True,
    )
    _diag_trade(
        "t4", grade="A", stop_pct=2.10, k=1, exit_reason="TAKE_PROFIT",
        net_pnl=4.0, result_r=2.0, mfe=2.5, mae=0.3, exit_ts=400,
        tp1_hit=True, tp2_hit=True,
    )
    _diag_trade(
        "t5", grade="A+", stop_pct=0.60, k=2, exit_reason="RUNNER_TRAIL_STOP",
        net_pnl=3.0, result_r=1.5, mfe=3.0, mae=0.2, exit_ts=500,
        tp1_hit=True, tp2_hit=True,
    )
    _diag_trade(
        "t7", grade="B", stop_pct=None, k=1, exit_reason="STOP_LOSS",
        net_pnl=10.0, result_r=5.0, mfe=4.0, mae=0.6, exit_ts=600,
    )
    _diag_trade(
        "t8", grade="A", stop_pct=0.30, k=2, exit_reason="TAKE_PROFIT",
        net_pnl=8.0, result_r=4.0, mfe=4.5, mae=0.1, exit_ts=700,
        tp1_hit=True, tp2_hit=True,
    )
    _diag_trade(
        "t-old", grade="B", stop_pct=0.60, k=1, exit_reason="TAKE_PROFIT",
        net_pnl=100.0, result_r=10.0, mfe=5.0, mae=0.1, exit_ts=800,
        strategy_version="1.1.0",
    )

    diag = storage.get_apc_diagnostics(strategy_version="1.2.1")
    assert diag["strategy_version"] == "1.2.1"
    assert diag["by_grade"]["C"]["evaluated_signals_or_c"] == 1
    assert diag["by_grade"]["C"]["rejected_grade_c"] == 1
    assert diag["by_grade"]["B"]["evaluated_signals_or_c"] == 1
    assert diag["by_grade"]["B"]["trades_cnt"] == 3
    assert diag["by_grade"]["A"]["trades_cnt"] == 3
    assert diag["by_grade"]["A+"]["trades_cnt"] == 2
    assert diag["by_grade"]["B"]["expectancy_r"] == pytest.approx(
        (-1.0 + 0.5 + 5.0) / 3.0, abs=1e-4
    )

    buckets = diag["by_stop_bucket"]
    assert buckets["<0.45%"]["trades_cnt"] == 2
    assert buckets["<0.45%"]["win_rate_pct"] == pytest.approx(50.0)
    assert buckets["<0.45%"]["expectancy_r"] == pytest.approx(1.5)
    assert buckets["<0.45%"]["total_net_pnl_usd"] == pytest.approx(6.0)
    assert buckets["<0.45%"]["avg_mfe_pct"] == pytest.approx(2.5)
    assert buckets["<0.45%"]["avg_mae_pct"] == pytest.approx(0.55)
    assert buckets["0.45-0.90%"]["trades_cnt"] == 2
    assert buckets["0.90-1.80%"]["trades_cnt"] == 2
    assert buckets["0.90-1.80%"]["timeouts_cnt"] == 1
    assert buckets[">=1.80%"]["trades_cnt"] == 1
    assert buckets["unknown"]["trades_cnt"] == 1

    matrix = diag["grade_stop_matrix"]
    assert matrix["B"]["<0.45%"] == 1
    assert matrix["B"]["0.45-0.90%"] == 1
    assert matrix["B"]["unknown"] == 1
    assert matrix["A"]["0.90-1.80%"] == 1
    assert matrix["A"][">=1.80%"] == 1
    assert matrix["A"]["<0.45%"] == 1
    assert matrix["A+"]["0.45-0.90%"] == 1
    assert matrix["A+"]["0.90-1.80%"] == 1

    by_k = diag["by_pullback_k"]
    assert by_k["1"]["trades_cnt"] == 3
    assert by_k["1"]["expectancy_r"] == pytest.approx(2.0)
    assert by_k["1"]["exits"]["INITIAL_SL"] == 2  # INITIAL_SL + STOP_LOSS
    assert by_k["1"]["exits"]["STOP_LOSS"] == 1
    assert by_k["1"]["exits"]["TAKE_PROFIT"] == 1
    assert by_k["2"]["trades_cnt"] == 3
    assert by_k["2"]["exits"]["STAGE1_STOP"] == 1
    assert by_k["2"]["exits"]["RUNNER_TRAIL_STOP"] == 1
    assert by_k["3"]["trades_cnt"] == 2
    assert by_k["3"]["exits"]["BREAKEVEN_STOP"] == 1
    assert by_k["3"]["exits"]["TIMEOUT"] == 1
    assert diag["exit_breakdown"]["timeout_share_pct"] == pytest.approx(12.5)

    outcomes = diag["excursion_by_outcome"]
    assert outcomes["SL_LOSS"]["trades_cnt"] == 2
    assert outcomes["SL_LOSS"]["avg_mfe_pct"] == pytest.approx(2.25)
    assert outcomes["SL_LOSS"]["median_mfe_pct"] == pytest.approx(2.25)
    assert outcomes["SL_LOSS"]["avg_mae_pct"] == pytest.approx(0.8)
    assert outcomes["SL_LOSS"]["median_mae_pct"] == pytest.approx(0.8)
    assert outcomes["SL_LOSS"]["median_mfe_r"] == pytest.approx(
        0.5 / 0.30, abs=1e-4
    )
    assert outcomes["TP1_PROTECTED"]["trades_cnt"] == 2
    assert outcomes["TP1_PROTECTED"]["median_mfe_r"] == pytest.approx(
        (1.2 / 0.6 + 0.9 / 1.2) / 2.0, abs=1e-4
    )
    assert outcomes["TREND_WIN"]["trades_cnt"] == 3
    assert outcomes["TREND_WIN"]["median_mfe_pct"] == pytest.approx(3.0)
    assert outcomes["TREND_WIN"]["median_mfe_r"] == pytest.approx(5.0)
    assert outcomes["TIMEOUT"]["trades_cnt"] == 1
    assert outcomes["TIMEOUT"]["median_mfe_r"] == pytest.approx(
        0.7 / 1.2, abs=1e-4
    )

    live = diag["live_readiness"]
    assert live["trades_cnt"] == 8
    assert live["min_trades_target"] == 150
    assert live["expectancy_r"] == pytest.approx(11.85 / 8.0, abs=1e-4)
    assert live["profit_factor"] == pytest.approx(26.2 / 2.5, abs=1e-4)
    assert live["timeout_share_pct"] == pytest.approx(12.5)
    assert live["max_losing_streak"] == 2
    assert live["net_r_ex_top2"] == pytest.approx(2.85)
    assert live["net_pnl_ex_top2_usd"] == pytest.approx(5.7)
    assert live["ready_for_live"] is False

    all_diag = storage.get_apc_diagnostics(strategy_version=None)
    assert all_diag["by_grade"]["B"]["trades_cnt"] == 4
    assert all_diag["by_grade"]["C"]["evaluated_signals_or_c"] == 2
    assert all_diag["by_grade"]["C"]["rejected_grade_c"] == 2
    assert all_diag["live_readiness"]["trades_cnt"] == 9
    assert all_diag["live_readiness"]["net_r_ex_top2"] == pytest.approx(6.85)
    assert all_diag["exit_breakdown"]["timeout_share_pct"] == pytest.approx(
        1 / 9 * 100, abs=1e-2
    )

    summary_all = storage.get_apc_summary(strategy_version="1.2.1")
    assert summary_all["closed_trades"] == 8
    assert summary_all["profit_factor"] == pytest.approx(10.48)
    assert summary_all["stage1_exits"] == 1
    assert summary_all["breakeven_exits"] == 1
    assert summary_all["runner_trail_exits"] == 1
    assert summary_all["tp2_hits"] == 3
    assert summary_all["timeout_exits"] == 1
    assert summary_all["sl_exits"] == 2
    assert summary_all["lot_distortion_trades"] == 1
    assert summary_all["lot_degraded_trades"] == 1
    summary_unfiltered = storage.get_apc_summary()
    assert summary_unfiltered["closed_trades"] == 9


def test_get_apc_diagnostics_live_readiness_true(apc_db):
    # 150 trades: 147 regular wins, 2 outsized winners, 1 small loss.
    exit_ts = 1000
    for idx in range(147):
        _diag_trade(
            f"reg-{idx}", grade="A", stop_pct=1.0, k=1,
            exit_reason="TAKE_PROFIT", net_pnl=1.0, result_r=0.20,
            mfe=1.0, mae=0.1, exit_ts=exit_ts, tp1_hit=True, tp2_hit=True,
        )
        exit_ts += 1
    for idx, (result_r, net) in enumerate(((5.0, 25.0), (4.0, 20.0))):
        _diag_trade(
            f"top-{idx}", grade="A", stop_pct=1.0, k=1,
            exit_reason="RUNNER_TRAIL_STOP", net_pnl=net, result_r=result_r,
            mfe=6.0, mae=0.1, exit_ts=exit_ts, tp1_hit=True, tp2_hit=True,
        )
        exit_ts += 1
    _diag_trade(
        "loss-0", grade="A", stop_pct=1.0, k=1,
        exit_reason="STOP_LOSS", net_pnl=-0.2, result_r=-0.1,
        mfe=0.2, mae=1.0, exit_ts=exit_ts,
    )
    live = storage.get_apc_diagnostics(strategy_version="1.2.1")["live_readiness"]
    assert live["trades_cnt"] == 150
    assert live["expectancy_r"] == pytest.approx(38.3 / 150.0, abs=1e-4)
    assert live["profit_factor"] == pytest.approx(192.0 / 0.2, abs=1e-4)
    assert live["timeout_share_pct"] == pytest.approx(0.0)
    assert live["max_losing_streak"] == 1
    assert live["net_r_ex_top2"] == pytest.approx(29.3, abs=1e-4)
    assert live["net_pnl_ex_top2_usd"] == pytest.approx(146.8)
    assert live["ready_for_live"] is True


def test_backup_database_consistent_and_rejects_existing_path(tmp_path, apc_db):
    import sqlite3

    storage.save_market_event(
        "evt-backup", "bingx", "SOLUSDT", "VOLUME_SURGE", "LONG", 1000, 1001
    )
    storage.save_evaluation(
        "evt-backup", "bingx", "SOLUSDT", 1002, "REJECTED",
        impulse_key="imp-backup", rejection_reason="NO_CONFIRMATION",
    )
    _open_trade("sig-backup")
    backup_path = tmp_path / "manual_backup.db"
    result = db.backup_database(backup_path=backup_path)
    assert result["backup_path"] == str(backup_path)
    assert result["integrity"] == "ok"
    assert result["schema_version"] == db.SCHEMA_VERSION == 17
    assert result["row_counts"] == {
        "apc_market_events": 1,
        "apc_evaluations": 1,
        "apc_virtual_trades": 1,
        "apc_candidates": 0,
        "apc_market_snapshots": 0,
        "apc_execution_attempts": 0,
    }
    conn = sqlite3.connect(backup_path)
    try:
        assert conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert conn.execute("SELECT COUNT(*) FROM apc_evaluations").fetchone()[0] == 1
    finally:
        conn.close()
    with pytest.raises(FileExistsError):
        db.backup_database(backup_path=backup_path)

    default_result = db.backup_database(source_path=apc_db)
    default_backup = db.Path(default_result["backup_path"])
    assert default_backup.exists()
    assert default_backup.parent == apc_db.parent / "backups"
    assert default_backup.name.startswith("hudozhnik_backup_")
    assert default_backup.suffix == ".db"


def test_migration_v12_to_v13_preserves_old_rows_and_saves_all_sync_fields(
    tmp_path, monkeypatch
):
    import sqlite3
    from decimal import Decimal

    path = tmp_path / "apc_v12.db"
    monkeypatch.setenv("DB_PATH", str(path))
    conn = sqlite3.connect(path)
    try:
        conn.executescript(OLD_APC_V10_SQL)
        conn.execute(
            "INSERT INTO apc_evaluations "
            "(event_id, impulse_key, strategy_version, exchange, symbol, eval_ts, "
            "status, rejection_reason, atr, spread_pct) "
            "VALUES ('old-evt-121', 'old-imp', '1.2.1', 'bingx', 'SOLUSDT', "
            "1440, 'REJECTED', 'NO_BREAKOUT', 0.5, 0.0199)"
        )
        conn.execute("PRAGMA user_version = 12")
        conn.commit()
    finally:
        conn.close()

    db.init_db(path)
    db.init_db(path)
    with db.connect(path) as conn:
        assert conn.execute("PRAGMA user_version").fetchone()[0] == 17
        eval_cols = {
            row["name"] for row in conn.execute("PRAGMA table_info(apc_evaluations)")
        }
        new_cols = {
            "signal_model_version", "primary_engine_reason", "reference_exchange",
            "reference_symbol", "price_scale", "ref_bid", "ref_ask", "ref_mid",
            "ref_quote_ts_ms", "ref_received_ts_ms", "ref_quote_age_ms",
            "ref_rtt_ms", "ref_ts_source", "ref_ts_reliability", "exec_bid",
            "exec_ask", "exec_mid", "exec_quote_ts_ms", "exec_received_ts_ms",
            "exec_quote_age_ms", "exec_rtt_ms", "exec_ts_source",
            "exec_ts_reliability", "quote_time_skew_ms", "signed_basis_pct",
            "abs_basis_pct", "basis_threshold_pct", "spread_pct_raw",
            "spread_ticks",
        }
        assert new_cols <= eval_cols
        old_row = conn.execute(
            "SELECT * FROM apc_evaluations WHERE event_id = 'old-evt-121'"
        ).fetchone()
        assert old_row["strategy_version"] == "1.2.1"
        assert old_row["impulse_key"] == "old-imp"
        assert old_row["status"] == "REJECTED"
        assert old_row["rejection_reason"] == "NO_BREAKOUT"
        assert old_row["atr"] == pytest.approx(0.5)
        for name in new_cols:
            assert old_row[name] is None

    sync_fields = {
        "signal_model_version": "1.2.1",
        "primary_engine_reason": "SIGNAL",
        "reference_exchange": "binance",
        "reference_symbol": "SOLUSDT",
        "price_scale": Decimal("1"),
        "ref_bid": Decimal("101.59"),
        "ref_ask": Decimal("101.61"),
        "ref_mid": Decimal("101.60"),
        "ref_quote_ts_ms": 1_440_000_100_000,
        "ref_received_ts_ms": 1_440_000_100_070,
        "ref_quote_age_ms": 100,
        "ref_rtt_ms": 70,
        "ref_ts_source": "EXCHANGE_EVENT_TIME",
        "ref_ts_reliability": "TIMESTAMP_RELIABLE",
        "exec_bid": Decimal("101.60"),
        "exec_ask": Decimal("101.62"),
        "exec_mid": Decimal("101.61"),
        "exec_quote_ts_ms": 1_440_000_100_020,
        "exec_received_ts_ms": 1_440_000_100_090,
        "exec_quote_age_ms": 80,
        "exec_rtt_ms": 70,
        "exec_ts_source": "EXCHANGE_EVENT_TIME",
        "exec_ts_reliability": "TIMESTAMP_RELIABLE",
        "quote_time_skew_ms": 68,
        "signed_basis_pct": Decimal("0.1863"),
        "abs_basis_pct": Decimal("0.1863"),
        "basis_threshold_pct": Decimal("0.08"),
        "spread_pct_raw": Decimal("0.0437"),
        "spread_ticks": 2,
    }
    storage.save_evaluation(
        "evt-new-122", "bingx", "SOLUSDT", 1441, "SIGNAL",
        strategy_version="1.2.2", impulse_key="imp-122", **sync_fields,
    )
    row = storage.get_recent_evaluations(limit=1)[0]
    assert row["strategy_version"] == "1.2.2"
    for key, expected in sync_fields.items():
        actual = row[key]
        if isinstance(expected, Decimal):
            assert actual == pytest.approx(float(expected))
        else:
            assert actual == expected

    summary_all = storage.get_apc_summary(strategy_version="all")
    diag_all = storage.get_apc_diagnostics(strategy_version="all")
    assert summary_all["total_events"] >= 0
    assert diag_all["strategy_version"] is None
    summary_122 = storage.get_apc_summary(strategy_version="1.2.2")
    assert summary_122["signals_count"] == 1


# ---------------------------------------------------------------------------
# APC v1.2.3-a (v14) lifecycle storage, migration and atomic opener tests
# ---------------------------------------------------------------------------

from backend.apc import APCCandidateRecord, CandidateState


def _make_v13_schema(path) -> None:
    """Create a real v13 database by init_db + removing v14 objects."""
    import sqlite3

    db.init_db(path)
    conn = sqlite3.connect(path)
    try:
        conn.execute("DROP INDEX IF EXISTS ux_apc_trade_profile_impulse")
        for idx in (
            "idx_apc_cand_state_next",
            "idx_apc_cand_symbol_state",
            "idx_apc_snapshots_symbol_ts",
            "idx_apc_exec_attempts_cand",
            "idx_apc_eval_symbol_ts",
            "idx_apc_eval_cand_id",
        ):
            conn.execute(f"DROP INDEX IF EXISTS {idx}")
        for table in (
            "apc_candidates",
            "apc_market_snapshots",
            "apc_execution_attempts",
        ):
            conn.execute(f"DROP TABLE IF EXISTS {table}")
        eval_new = (
            "candidate_id", "profile_id", "snapshot_id",
            "candidate_policy_version", "execution_policy_version",
            "fill_model_version", "risk_model_version", "build_commit",
            "structural_signal", "executable_signal", "execution_attempt_no",
        )
        for name in eval_new:
            conn.execute(f"ALTER TABLE apc_evaluations DROP COLUMN {name}")
        trade_new = (
            "candidate_id", "profile_id", "impulse_close_ts",
            "confirmation_close_ts", "candidate_policy_version",
            "execution_policy_version", "fill_model_version",
            "risk_model_version", "config_hash", "build_commit",
        )
        for name in trade_new:
            conn.execute(f"ALTER TABLE apc_virtual_trades DROP COLUMN {name}")
        conn.execute("PRAGMA user_version = 13")
        conn.commit()
    finally:
        conn.close()


def _candidate_record(**overrides) -> APCCandidateRecord:
    values = {
        "candidate_id": "cand-1",
        "strategy_version": "1.2.2",
        "symbol": "BTCUSDT",
        "direction": "LONG",
        "primary_event_id": "evt-1",
        "event_market_ts": 43200,
        "event_received_ts": 43201,
        "created_ts": 43201,
        "expires_ts": 43621,
        "next_evaluation_ts": 43260,
        "state": CandidateState.WAIT_IMPULSE_CLOSE.value,
        "updated_ts": 43201,
    }
    values.update(overrides)
    return APCCandidateRecord(**values)


def _atomic_open_trade(signal_id: str, symbol: str, **overrides) -> dict:
    values = dict(
        signal_id=signal_id,
        event_id=f"evt-{signal_id}",
        exchange="weex",
        symbol=symbol,
        side="LONG",
        tick_size="0.01",
        entry_ticks=10063,
        stop_loss_ticks=10026,
        take_profit_ticks=10151,
        signal_ts=999,
        entry_ts=1000,
        planned_entry=100.63,
        actual_entry=100.63,
        stop_loss=100.26,
        take_profit=101.51,
        quantity=5.0,
        notional_usd=503.15,
        initial_risk_usd=1.85,
        profile_id="BASELINE",
        impulse_close_ts=500000,
    )
    values.update(overrides)
    return storage.open_virtual_trade_atomic(**values)


def test_migration_v13_to_v14_preserves_history_and_backup_new_tables(tmp_path, monkeypatch):
    import json
    import sqlite3

    path = tmp_path / "apc_v13.db"
    monkeypatch.setenv("DB_PATH", str(path))
    _make_v13_schema(path)
    conn = sqlite3.connect(path)
    try:
        conn.execute(
            "INSERT INTO apc_evaluations "
            "(event_id, impulse_key, strategy_version, exchange, symbol, eval_ts, status, rejection_reason) "
            "VALUES ('old-121', 'imp-121', '1.2.1', 'bingx', 'SOLUSDT', 1440, 'REJECTED', 'NO_BREAKOUT')"
        )
        conn.execute(
            "INSERT INTO apc_evaluations "
            "(event_id, impulse_key, strategy_version, exchange, symbol, eval_ts, status, rejection_reason) "
            "VALUES ('old-122', 'imp-122', '1.2.2', 'bingx', 'SOLUSDT', 1441, 'SIGNAL', 'APC_CONFIRMED')"
        )
        for sid, version, ts in (("old-trade-121", "1.2.1", 1440), ("old-trade-122", "1.2.2", 1441)):
            conn.execute(
                "INSERT INTO apc_virtual_trades "
                "(signal_id, event_id, exchange, symbol, side, tick_size, entry_ticks, "
                "stop_loss_ticks, take_profit_ticks, signal_ts, entry_ts, planned_entry, "
                "actual_entry, stop_loss, take_profit, quantity, notional_usd, "
                "initial_risk_usd, strategy_version) "
                "VALUES (?, 'evt', 'bingx', 'SOLUSDT', 'LONG', '0.01', 10063, "
                "10026, 10151, ?, ?, 100.63, 100.63, 100.26, 101.51, 5.0, 503.15, 2.0, ?)",
                (sid, ts - 1, ts, version),
            )
        conn.execute("PRAGMA user_version = 13")
        conn.commit()
    finally:
        conn.close()

    # Backup from a pre-migration source only reports existing tables.
    pre_backup = db.backup_database(
        source_path=path, backup_path=tmp_path / "v13_backup.db"
    )
    assert set(pre_backup["row_counts"]) == {
        "apc_market_events", "apc_evaluations", "apc_virtual_trades"
    }
    assert pre_backup["row_counts"]["apc_evaluations"] == 2

    db.init_db(path)
    db.init_db(path)
    with db.connect(path) as conn:
        assert conn.execute("PRAGMA user_version").fetchone()[0] == 17
        tables = {
            row["name"]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            ).fetchall()
        }
        assert {
            "apc_candidates", "apc_market_snapshots", "apc_execution_attempts"
        } <= tables
        eval_cols = {
            row["name"] for row in conn.execute("PRAGMA table_info(apc_evaluations)")
        }
        trade_cols = {
            row["name"] for row in conn.execute("PRAGMA table_info(apc_virtual_trades)")
        }
        assert {
            "candidate_id", "profile_id", "snapshot_id",
            "candidate_policy_version", "execution_policy_version",
            "fill_model_version", "risk_model_version", "build_commit",
            "structural_signal", "executable_signal", "execution_attempt_no",
        } <= eval_cols
        assert {
            "candidate_id", "profile_id", "impulse_close_ts",
            "confirmation_close_ts", "candidate_policy_version",
            "execution_policy_version", "fill_model_version",
            "risk_model_version", "config_hash", "build_commit",
        } <= trade_cols
        indexes = {
            row["name"]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'index'"
            ).fetchall()
        }
        assert {
            "idx_apc_cand_state_next", "idx_apc_cand_symbol_state",
            "idx_apc_snapshots_symbol_ts", "idx_apc_exec_attempts_cand",
            "ux_apc_trade_profile_impulse",
        } <= indexes
        rows_121 = conn.execute(
            "SELECT event_id, strategy_version, status FROM apc_evaluations "
            "WHERE event_id = 'old-121'"
        ).fetchone()
        assert tuple(rows_121) == ("old-121", "1.2.1", "REJECTED")
        rows_122 = conn.execute(
            "SELECT event_id, strategy_version, status FROM apc_evaluations "
            "WHERE event_id = 'old-122'"
        ).fetchone()
        assert tuple(rows_122) == ("old-122", "1.2.2", "SIGNAL")
        old_trades = conn.execute(
            "SELECT signal_id, strategy_version, status FROM apc_virtual_trades "
            "ORDER BY signal_id"
        ).fetchall()
        assert [(r[0], r[1]) for r in old_trades] == [
            ("old-trade-121", "1.2.1"),
            ("old-trade-122", "1.2.2"),
        ]

    storage.upsert_candidate(_candidate_record(candidate_id="cand-backup"))
    storage.save_market_snapshot(
        "snap-backup", "BTCUSDT", created_ts=1000, decision_ts_ms=1000000,
        candles_count=1, candles_json=[{"ts": 60}],
    )
    storage.save_execution_attempts(
        [{"candidate_id": "cand-backup", "venue": "bingx", "attempt_no": 1}]
    )
    result = db.backup_database(backup_path=tmp_path / "v14_backup.db")
    assert result["schema_version"] == db.SCHEMA_VERSION == 17
    assert result["row_counts"]["apc_evaluations"] == 2
    assert result["row_counts"]["apc_virtual_trades"] == 2
    assert result["row_counts"]["apc_candidates"] == 1
    assert result["row_counts"]["apc_market_snapshots"] == 1
    assert result["row_counts"]["apc_execution_attempts"] == 1
    # Unique partial index blocks duplicate impulse entries per profile.
    with db.connect(path) as conn:
        conn.execute(
            "INSERT INTO apc_virtual_trades "
            "(signal_id, event_id, exchange, symbol, side, tick_size, entry_ticks, "
            "stop_loss_ticks, take_profit_ticks, signal_ts, entry_ts, planned_entry, "
            "actual_entry, stop_loss, take_profit, quantity, notional_usd, "
            "initial_risk_usd, strategy_version, profile_id, impulse_close_ts) "
            "VALUES ('dup-1', 'evt', 'bingx', 'SOLUSDT', 'LONG', '0.01', 10063, "
            "10026, 10151, 1439, 1440, 100.63, 100.63, 100.26, 101.51, 5.0, 503.15, 2.0, "
            "'1.2.2', 'BASELINE', 900000)"
        )
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "INSERT INTO apc_virtual_trades "
                "(signal_id, event_id, exchange, symbol, side, tick_size, entry_ticks, "
                "stop_loss_ticks, take_profit_ticks, signal_ts, entry_ts, planned_entry, "
                "actual_entry, stop_loss, take_profit, quantity, notional_usd, "
                "initial_risk_usd, strategy_version, profile_id, impulse_close_ts) "
                "VALUES ('dup-2', 'evt', 'bingx', 'SOLUSDT', 'LONG', '0.01', 10063, "
                "10026, 10151, 1439, 1440, 100.63, 100.63, 100.26, 10151, 5.0, 503.15, 2.0, "
                "'1.2.2', 'BASELINE', 900000)"
            )


def test_candidate_crud_snapshots_attempts_and_save_evaluation_v14(apc_db):
    import json
    from decimal import Decimal

    record = _candidate_record(candidate_id="cand-crud")
    storage.upsert_candidate(record)
    assert storage.get_candidate("cand-crud") == record
    record = _candidate_record(
        candidate_id="cand-crud", state=CandidateState.WAIT_CONFIRMATION.value,
        next_evaluation_ts=43380,
    )
    storage.upsert_candidate(record)
    assert storage.get_candidate("cand-crud").state == "WAIT_CONFIRMATION"
    storage.upsert_candidate(
        _candidate_record(
            candidate_id="cand-active-2", strategy_version="1.2.2",
            next_evaluation_ts=43260, created_ts=500,
        )
    )
    storage.upsert_candidate(
        _candidate_record(
            candidate_id="cand-term", strategy_version="1.2.2",
            state=CandidateState.REJECTED.value, next_evaluation_ts=1,
        )
    )
    active = storage.get_active_candidates(strategy_version="1.2.2")
    assert [c.candidate_id for c in active] == ["cand-active-2", "cand-crud"]
    assert [c.candidate_id for c in storage.get_active_candidates(symbol="BTCUSDT")]
    assert storage.get_active_candidates(symbol="NOPE") == []

    assert storage.save_market_snapshot(
        "snap-1", "BTCUSDT", created_ts=1000, decision_ts_ms=1000000,
        reference_exchange="binance", reference_symbol="BTCUSDT",
        price_scale=Decimal("0.001"), last_candle_close_ts=60,
        candles_count=2, candles_json=[{"ts": 60}],
        venue_quotes_json={"bingx": {"ok": True}},
        context_json={"state": "WAIT"},
    ) == "snap-1"
    assert storage.save_market_snapshot(
        "snap-1", "OTHER", created_ts=2000, decision_ts_ms=2000000,
        candles_count=0, candles_json=[],
    ) == "snap-1"
    snap = storage.get_market_snapshot("snap-1")
    assert snap["symbol"] == "BTCUSDT"
    assert snap["candles_count"] == 2
    assert snap["price_scale"] == pytest.approx(0.001)
    assert json.loads(snap["candles_json"]) == [{"ts": 60}]
    assert json.loads(snap["venue_quotes_json"]) == {"bingx": {"ok": True}}
    assert storage.get_market_snapshot("missing") is None

    count = storage.save_execution_attempts(
        [
            {
                "candidate_id": "cand-crud", "profile_id": "BASELINE",
                "snapshot_id": "snap-1", "attempt_no": 2,
                "attempt_ts_ms": 43380000, "venue": "weex",
                "eligible": False, "selected": False,
                "reject_reason": "SPREAD_TOO_HIGH", "reliability_tier": 0,
                "spread_bps": Decimal("3.5"), "abs_basis_pct": Decimal("0.04"),
                "quote_age_ms": 20, "quote_skew_ms": 10, "network_rtt_ms": 15,
                "total_cost_bps": Decimal("18.0"),
                "friction_to_stop_ratio": Decimal("0.25"),
                "entry_price": Decimal("101.6"), "stop_price": Decimal("100.75"),
                "tp1_price": Decimal("103.0"), "tp2_price": Decimal("105.0"),
                "qty": Decimal("1.87"), "initial_risk_usd": Decimal("2.0"),
            },
            {
                "candidate_id": "cand-crud", "profile_id": "BASELINE",
                "snapshot_id": "snap-1", "attempt_no": 1,
                "attempt_ts_ms": 43370000, "venue": "bitunix",
                "eligible": True, "selected": True,
                "reliability_tier": 0, "spread_bps": Decimal("2.0"),
                "abs_basis_pct": Decimal("0.03"),
            },
        ]
    )
    assert count == 2
    attempts = storage.get_execution_attempts("cand-crud")
    assert [a["attempt_no"] for a in attempts] == [1, 2]
    assert attempts[1]["reject_reason"] == "SPREAD_TOO_HIGH"
    assert attempts[1]["spread_bps"] == pytest.approx(3.5)
    assert attempts[0]["eligible"] == 1 and attempts[0]["selected"] == 1

    storage.save_evaluation(
        "evt-v14", "bingx", "SOLUSDT", 1441, "SIGNAL",
        strategy_version="1.2.4", candidate_id="cand-crud",
        profile_id="GEOMETRY_RESEARCH", snapshot_id="snap-1",
        candidate_policy_version="1.2.3", execution_policy_version="1.2.3",
        fill_model_version="1.2.1", risk_model_version="1.2.1",
        build_commit="abc123", structural_signal=True,
        executable_signal=False, execution_attempt_no=2,
    )
    with db.connect() as conn:
        row = conn.execute(
            "SELECT * FROM apc_evaluations WHERE event_id = 'evt-v14'"
        ).fetchone()
    assert row["candidate_id"] == "cand-crud"
    assert row["profile_id"] == "GEOMETRY_RESEARCH"
    assert row["snapshot_id"] == "snap-1"
    assert row["candidate_policy_version"] == "1.2.3"
    assert row["execution_policy_version"] == "1.2.3"
    assert row["fill_model_version"] == "1.2.1"
    assert row["risk_model_version"] == "1.2.1"
    assert row["build_commit"] == "abc123"
    assert row["structural_signal"] == 1
    assert row["executable_signal"] == 0
    assert row["execution_attempt_no"] == 2


def test_test_14_restart_recovery_and_merge_event_without_ttl_extension(apc_db):
    live = _candidate_record(
        candidate_id="cand-live", state=CandidateState.WAIT_CONFIRMATION.value,
        expires_ts=2000, next_evaluation_ts=1500,
    )
    pending = _candidate_record(
        candidate_id="cand-pending",
        state=CandidateState.EXECUTION_PENDING.value,
        expires_ts=5000, setup_confirmation_close_ts=1000,
    )
    expired = _candidate_record(
        candidate_id="cand-expired", state=CandidateState.WAIT_CONFIRMATION.value,
        expires_ts=1500, next_evaluation_ts=1500,
    )
    for record in (live, pending, expired):
        storage.upsert_candidate(record)

    result = storage.recover_candidates_after_restart(
        1600, strategy_version="1.2.2", confirmation_entry_ttl_sec=30
    )
    assert [c.candidate_id for c in result["restored"]] == ["cand-live"]
    assert [c.candidate_id for c in result["expired"]] == ["cand-expired"]
    assert [c.candidate_id for c in result["signal_expired"]] == ["cand-pending"]
    assert storage.get_candidate("cand-live").state == "WAIT_CONFIRMATION"
    assert storage.get_candidate("cand-expired").state == "EXPIRED"
    assert storage.get_candidate("cand-expired").final_reject_reason == "EXPIRED_DURING_DOWNTIME"
    pending_after = storage.get_candidate("cand-pending")
    assert pending_after.state == "SIGNAL_EXPIRED"
    assert pending_after.final_reject_reason == "CONFIRMATION_TTL_EXPIRED_ON_RESTART"
    # No backdated virtual trade was opened by recovery (RULE 08).
    assert storage.get_open_virtual_trades() == []

    # Recovered live candidate between I and C remains active for next evaluation.
    result2 = storage.recover_candidates_after_restart(
        1700, strategy_version="1.2.2"
    )
    assert [c.candidate_id for c in result2["restored"]] == ["cand-live"]

    merge_target = _candidate_record(
        candidate_id="cand-merge", strategy_version="1.2.2", symbol="ETHUSDT",
        direction="LONG", expires_ts=3000, source_events_json='["evt-primary"]',
        state=CandidateState.WAIT_CONFIRMATION.value,
    )
    storage.upsert_candidate(merge_target)
    merged = storage.merge_event_into_active_candidate(
        "ETHUSDT", "LONG", "evt-duplicate", 2500, strategy_version="1.2.2"
    )
    assert merged is not None
    assert merged.expires_ts == 3000
    assert merged.updated_ts == 2500
    assert __import__("json").loads(merged.source_events_json) == [
        "evt-primary", "evt-duplicate"
    ]
    merged_again = storage.merge_event_into_active_candidate(
        "ETHUSDT", "LONG", "evt-duplicate", 2600, strategy_version="1.2.2"
    )
    assert __import__("json").loads(merged_again.source_events_json) == [
        "evt-primary", "evt-duplicate"
    ]
    assert merged_again.expires_ts == 3000
    assert storage.merge_event_into_active_candidate(
        "ETHUSDT", "LONG", "evt-late", 3001, strategy_version="1.2.2"
    ) is None
    assert storage.merge_event_into_active_candidate(
        "BTCUSDT", "LONG", "evt-none", 2500, strategy_version="1.2.2"
    ) is None


def _run_thread_race(target) -> list[dict]:
    import threading

    n = int(target.__race_size__)
    barrier = threading.Barrier(n)
    results: list[dict] = []
    errors: list[BaseException] = []
    lock = threading.Lock()

    def worker(index: int) -> None:
        try:
            barrier.wait(timeout=5)
            res = target(index)
        except BaseException as exc:  # pragma: no cover - surfaced below
            with lock:
                errors.append(exc)
            return
        with lock:
            results.append(res)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(n)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=20)
    assert not any(thread.is_alive() for thread in threads)
    assert errors == []
    return results


def test_test_16_38_39_40_atomic_open_multithreaded_races(apc_db):
    def same_impulse(index: int) -> dict:
        return _atomic_open_trade(
            f"sig-same-{index}", "BTCUSDT",
            impulse_close_ts=500000, max_positions_per_asset=1,
            max_open_positions=5,
        )

    same_impulse.__race_size__ = 4
    results = _run_thread_race(same_impulse)
    opened = [r for r in results if r["opened"]]
    assert len(opened) == 1
    rejected = [r for r in results if not r["opened"]]
    assert len(rejected) == 3
    assert {r["reject_reason"] for r in rejected} <= {
        "MAX_ASSET_POSITIONS", "DUPLICATE_IMPULSE_TRADE"
    }
    with db.connect() as conn:
        assert conn.execute("SELECT COUNT(*) FROM apc_virtual_trades").fetchone()[0] == 1

    # Clean up before next scenario.
    with db.connect() as conn:
        conn.execute("DELETE FROM apc_virtual_trades")

    def last_slot(index: int) -> dict:
        return _atomic_open_trade(
            f"sig-slot-{index}",
            "ETHUSDT" if index == 0 else "SOLUSDT",
            impulse_close_ts=600000 + index, max_open_positions=1,
            max_positions_per_asset=5,
        )

    last_slot.__race_size__ = 2
    results_slot = _run_thread_race(last_slot)
    opened_slot = [r for r in results_slot if r["opened"]]
    assert len(opened_slot) == 1
    assert [r["reject_reason"] for r in results_slot if not r["opened"]] == [
        "MAX_OPEN_POSITIONS"
    ]

    with db.connect() as conn:
        conn.execute("DELETE FROM apc_virtual_trades")

    def daily_budget(index: int) -> dict:
        return _atomic_open_trade(
            f"sig-daily-{index}",
            "ETHUSDT" if index == 0 else "SOLUSDT",
            impulse_close_ts=700000 + index,
            entry_ts=2000,
            initial_risk_usd=1.0,
            max_open_positions=5,
            day_start_ts=1000,
            max_daily_loss_usd=1.5,
        )

    daily_budget.__race_size__ = 2
    results_daily = _run_thread_race(daily_budget)
    opened_daily = [r for r in results_daily if r["opened"]]
    assert len(opened_daily) == 1
    assert [r["reject_reason"] for r in results_daily if not r["opened"]] == [
        "DAILY_RISK_BUDGET_EXCEEDED"
    ]


# ---------------------------------------------------------------------------
# APC v1.2.4-a (Step 3.1) diagnostics, funnel and observability tests
# ---------------------------------------------------------------------------


def test_funnel_monotone_unique_candidates_without_double_count(apc_db):
    import json

    from backend.apc.lifecycle import APCCandidateRecord

    now = 50_000
    version = storage.APC_STRATEGY_VERSION

    def _candidate(candidate_id: str, state: str, flags: dict, **overrides):
        values = dict(
            candidate_id=candidate_id,
            strategy_version=version,
            symbol="SOLUSDT",
            direction="LONG",
            primary_event_id=f"evt-{candidate_id}",
            event_market_ts=now - 60,
            event_received_ts=now - 59,
            created_ts=now,
            expires_ts=now + 420,
            next_evaluation_ts=now,
            state=state,
            stage_flags_json=json.dumps(flags, sort_keys=True),
        )
        values.update(overrides)
        return APCCandidateRecord(**values)

    pullback_flags = {
        "impulse_close_seen": True,
        "atr_pass": True,
        "rvol_pass": True,
        "impulse_atr_pass": True,
        "body_ratio_pass": True,
        "breakout_pass": True,
        "pullback_pass": True,
        "confirmation_pass": False,
    }
    full_flags = {
        **pullback_flags,
        "confirmation_pass": True,
        "structural_setup": True,
        "spread_pass": True,
        "basis_pass": True,
        "friction_pass": True,
        "target_pass": True,
        "score_pass": True,
        "context_pass": True,
        "risk_pass": True,
        "executable_signal": True,
        "trade_opened": True,
    }
    storage.upsert_candidate(
        _candidate(
            "cand-1",
            "REJECTED",
            pullback_flags,
            hypotheses_evaluated_count=2,
        )
    )
    storage.upsert_candidate(
        _candidate(
            "cand-2",
            "SIGNAL",
            full_flags,
            hypotheses_evaluated_count=3,
            missed_confirmation_count=0,
        )
    )
    storage.upsert_candidate(
        _candidate(
            "cand-3",
            "EXPIRED",
            {"impulse_close_seen": True},
            missed_confirmation_count=2,
            api_error_count=4,
            mapping_error_count=1,
        )
    )
    storage.save_market_event(
        "evt-1", "bingx", "SOLUSDT", "PUMP", "LONG", now - 100, now - 99
    )
    storage.save_market_event(
        "evt-2", "bingx", "ETHUSDT", "DUMP", "SHORT", now - 90, now - 89
    )
    storage.open_virtual_trade(
        "sig-funnel-1",
        "evt-2",
        "bingx",
        "ETHUSDT",
        "SHORT",
        "0.01",
        10000,
        10100,
        9800,
        now - 1,
        now,
        100.0,
        100.0,
        101.0,
        98.0,
        1.0,
        100.0,
    )

    funnel = storage.get_apc_funnel(since_ts=now - 1000)
    assert funnel["market_events"] == 2
    assert funnel["unique_symbols"] == 2
    assert funnel["registered_candidates"] == 3
    assert funnel["pullback_pass"] == 2
    assert funnel["structural_setups"] == 1
    assert funnel["executable_signals"] == 1
    assert funnel["opened_trades"] == 1
    assert funnel["expired_candidates"] == 1
    assert funnel["hypotheses_evaluated"] == 5
    assert funnel["missed_confirmation_windows"] == 2
    assert funnel["api_errors"] == 4
    assert funnel["mapping_errors"] == 1
    assert funnel["opened_virtual_trades"] == 1
    ladder = [
        funnel["impulse_close_seen"],
        funnel["atr_pass"],
        funnel["rvol_pass"],
        funnel["impulse_atr_pass"],
        funnel["body_ratio_pass"],
        funnel["breakout_pass"],
        funnel["pullback_pass"],
        funnel["confirmation_pass"],
        funnel["structural_setups"],
        funnel["spread_pass"],
        funnel["basis_pass"],
        funnel["friction_pass"],
        funnel["target_pass"],
        funnel["score_pass"],
        funnel["context_pass"],
        funnel["risk_pass"],
        funnel["executable_signals"],
        funnel["opened_trades"],
    ]
    assert all(ladder[i] >= ladder[i + 1] for i in range(len(ladder) - 1))


def test_desync_stats_thresholds_percentiles_and_no_double_count(apc_db):
    import json

    from backend.apc.lifecycle import APCCandidateRecord

    now = 60_000
    version = storage.APC_STRATEGY_VERSION
    storage.upsert_candidate(
        APCCandidateRecord(
            candidate_id="cand-desync",
            strategy_version=version,
            symbol="SOLUSDT",
            direction="LONG",
            primary_event_id="evt-desync",
            event_market_ts=now - 60,
            event_received_ts=now - 59,
            created_ts=now,
            expires_ts=now + 420,
            next_evaluation_ts=now,
            state="SETUP_READY",
        )
    )
    storage.save_execution_attempts(
        [
            {
                "candidate_id": "cand-desync",
                "attempt_no": 1,
                "attempt_ts_ms": now * 1000,
                "venue": "bingx",
                "reference_exchange": "binance",
                "signed_basis_pct": 0.03,
                "abs_basis_pct": 0.03,
                "spread_pct_raw": 0.02,
                "reject_reason": "INVALID_SYMBOL_MAPPING",
            },
            {
                "candidate_id": "cand-desync",
                "attempt_no": 2,
                "attempt_ts_ms": (now + 1) * 1000,
                "venue": "bingx",
                "reference_exchange": "binance",
                "signed_basis_pct": 0.09,
                "abs_basis_pct": 0.09,
                "spread_pct_raw": 0.02,
                "reject_reason": "STALE_REFERENCE_QUOTE",
            },
            {
                "candidate_id": "cand-desync",
                "attempt_no": 3,
                "attempt_ts_ms": (now + 2) * 1000,
                "venue": "bingx",
                "reference_exchange": "binance",
                "signed_basis_pct": 0.15,
                "abs_basis_pct": 0.15,
                "spread_pct_raw": 0.02,
                "reject_reason": "QUOTE_TIME_SKEW",
            },
        ]
    )
    # Duplicate for attempt 1 must not be counted twice.
    storage.save_evaluation(
        "evt-desync",
        "bingx",
        "SOLUSDT",
        now,
        "REJECTED",
        strategy_version=version,
        candidate_id="cand-desync",
        execution_attempt_no=1,
        reference_exchange="binance",
        signed_basis_pct=0.50,
        abs_basis_pct=0.50,
        rejection_reason="STALE_EXECUTION_QUOTE",
    )
    # Evaluation-only attempt 4 supplements the missing attempt row.
    storage.save_evaluation(
        "evt-desync",
        "bingx",
        "SOLUSDT",
        now + 3,
        "REJECTED",
        strategy_version=version,
        candidate_id="cand-desync",
        execution_attempt_no=4,
        reference_exchange="binance",
        signed_basis_pct=0.25,
        abs_basis_pct=0.25,
        rejection_reason="STALE_EXECUTION_QUOTE",
    )
    stats = storage.get_apc_desync_stats(
        since_ts=now - 100, strategy_version=version
    )
    assert stats["total_samples"] == 4
    pair = stats["by_pair"]["binance->bingx"]
    assert pair["samples"] == 4
    assert pair["median_signed_basis_pct"] == pytest.approx(0.12)
    assert pair["median_abs_basis_pct"] == pytest.approx(0.12)
    assert pair["p90_abs_basis_pct"] == pytest.approx(0.22)
    assert pair["p95_abs_basis_pct"] == pytest.approx(0.235)
    assert pair["max_abs_basis_pct"] == pytest.approx(0.25)
    assert pair["pct_gt_008"] == pytest.approx(75.0)
    assert pair["pct_gt_012"] == pytest.approx(50.0)
    assert pair["pct_gt_020"] == pytest.approx(25.0)
    assert pair["stale_ref_quotes"] == 1
    assert pair["stale_exec_quotes"] == 1
    assert pair["time_skew_count"] == 1
    assert pair["invalid_mapping_or_scale"] == 1
    assert [item["reference_exchange"] for item in stats["pairs"]] == ["binance"]


def test_nearmiss_and_symbol_explain_normalization(apc_db):
    version = storage.APC_STRATEGY_VERSION
    now = 70_000
    checks = {
        "groups": {"ECONOMICS": "FAIL"},
        "items": {
            "score": {
                "group": "ECONOMICS",
                "status": "FAIL",
                "value": 65,
                "threshold": ">= 70",
                "reason": "SCORE_BELOW_MIN_EXECUTION",
            }
        },
    }
    storage.save_evaluation(
        "evt-nm",
        "bingx",
        "BTWUSDT",
        now,
        "REJECTED",
        strategy_version=version,
        candidate_id="cand-nm",
        execution_attempt_no=1,
        reference_exchange="binance",
        abs_basis_pct=0.02,
        signed_basis_pct=0.02,
        ref_quote_age_ms=11,
        exec_quote_age_ms=7,
        quote_time_skew_ms=35,
        score=65,
        rejection_reason="SCORE_BELOW_MIN_EXECUTION",
        checks_json=checks,
        all_reject_reasons_json=["SCORE_BELOW_MIN_EXECUTION"],
        data_coverage_json={"candles": True, "funding": False},
        failed_checks_count=1,
        structural_signal=True,
        executable_signal=False,
    )
    three_fail_checks = {
        "items": {
            "rvol": {"group": "IMPULSE", "status": "FAIL", "reason": "LOW_RELATIVE_VOLUME"},
            "atr": {"group": "IMPULSE", "status": "FAIL", "reason": "ATR_OUT_OF_RANGE"},
            "breakout": {"group": "IMPULSE", "status": "FAIL", "reason": "NO_BREAKOUT"},
        }
    }
    storage.save_evaluation(
        "evt-three",
        "bingx",
        "ETHUSDT",
        now,
        "REJECTED",
        strategy_version=version,
        checks_json=three_fail_checks,
        failed_checks_count=3,
    )
    storage.save_execution_attempts(
        [
            {
                "candidate_id": "cand-nm",
                "attempt_no": 1,
                "attempt_ts_ms": now * 1000,
                "venue": "bingx",
                "reference_exchange": "binance",
                "signed_basis_pct": 0.02,
                "abs_basis_pct": 0.02,
                "spread_pct_raw": 0.03,
                "reject_reason": "SPREAD_TOO_HIGH",
            }
        ]
    )
    nearmiss = storage.get_apc_nearmiss(
        since_ts=now - 100, limit=10, strategy_version=version
    )
    assert len(nearmiss) == 1
    row = nearmiss[0]
    assert row["symbol"] == "BTWUSDT"
    assert row["check_key"] == "score"
    assert row["stage"] == "ECONOMICS"
    assert row["value"] == 65
    assert row["threshold"] == ">= 70"
    assert row["reason"] == "SCORE_BELOW_MIN_EXECUTION"
    assert row["structural_signal"] is True

    for query in ("BTW", "BTWUSDT"):
        explain = storage.get_apc_symbol_explain(query)
        assert explain is not None
        assert explain["symbol"] == "BTWUSDT"
        assert explain["failed_checks_count"] == 1
        assert explain["checks"]["items"]["score"]["reason"] == "SCORE_BELOW_MIN_EXECUTION"
        assert explain["basis_pct"] == pytest.approx(0.02)
        assert explain["ref_quote_age_ms"] == 11
        assert explain["exec_quote_age_ms"] == 7
        assert explain["quote_age_ms"] == 7
        assert explain["quote_time_skew_ms"] == 35
        assert explain["evaluation"]["symbol"] == "BTWUSDT"
        assert len(explain["execution_attempts"]) == 1


def test_system_health_metrics_and_profiles_summary(apc_db):
    from backend.apc.lifecycle import APCCandidateRecord

    version = storage.APC_STRATEGY_VERSION
    now = 80_000
    storage.save_market_event(
        "evt-health", "bingx", "SOLUSDT", "PUMP", "LONG", now - 300, now - 299
    )
    storage.save_evaluation(
        "evt-health",
        "bingx",
        "SOLUSDT",
        now - 10,
        "REJECTED",
        strategy_version=version,
        profile_id="GEOMETRY_RESEARCH",
        rejection_reason="NO_SETUP",
        ref_quote_age_ms=100,
        exec_quote_age_ms=50,
        quote_time_skew_ms=10,
        evaluation_latency_ms=20,
        structural_signal=True,
        executable_signal=False,
        config_hash="cfg-geo",
    )
    storage.upsert_candidate(
        APCCandidateRecord(
            candidate_id="cand-active",
            strategy_version=version,
            symbol="SOLUSDT",
            direction="LONG",
            primary_event_id="evt-health",
            event_market_ts=now - 80,
            event_received_ts=now - 79,
            created_ts=now - 80,
            expires_ts=now + 400,
            next_evaluation_ts=now + 10,
            state="WAIT_CONFIRMATION",
            updated_ts=now - 80,
        )
    )
    storage.upsert_candidate(
        APCCandidateRecord(
            candidate_id="cand-expired",
            strategy_version=version,
            symbol="ETHUSDT",
            direction="SHORT",
            primary_event_id="evt-health",
            event_market_ts=now - 200,
            event_received_ts=now - 199,
            created_ts=now - 200,
            expires_ts=now - 100,
            next_evaluation_ts=now - 100,
            state="EXPIRED",
            missed_confirmation_count=3,
            updated_ts=now - 100,
        )
    )
    health = storage.get_apc_system_health(
        now_ts=now, strategy_version=version
    )
    assert health["sqlite_ok"] is True
    assert health["ref_quote_age_p95_ms"] == pytest.approx(100.0)
    assert health["exec_quote_age_p95_ms"] == pytest.approx(50.0)
    assert health["quote_skew_p95_ms"] == pytest.approx(10.0)
    assert health["eval_latency_p95_ms"] == pytest.approx(20.0)
    assert health["active_candidates"] == 1
    assert health["expired_candidates"] == 1
    assert health["missed_confirmations"] == 3
    assert health["seconds_since_last_event"] == 300
    assert health["seconds_since_last_evaluation"] == 10
    assert health["seconds_since_last_structural_setup"] == 10

    # Profiles summary: one winning and one losing closed trade.
    for sig, symbol, impulse, net, result_r in (
        ("sig-geo-win", "SOLUSDT", 1_000_000, 10.0, 2.0),
        ("sig-geo-loss", "ETHUSDT", 2_000_000, -5.0, -1.0),
    ):
        opened = storage.open_virtual_trade_atomic(
            signal_id=sig,
            event_id="evt-health",
            exchange="bingx",
            symbol=symbol,
            side="LONG",
            tick_size="0.01",
            entry_ticks=10000,
            stop_loss_ticks=9900,
            take_profit_ticks=10200,
            signal_ts=now - 20,
            entry_ts=now - 20,
            planned_entry=100.0,
            actual_entry=100.0,
            stop_loss=99.0,
            take_profit=102.0,
            quantity=1.0,
            notional_usd=100.0,
            initial_risk_usd=1.0,
            strategy_version=version,
            profile_id="GEOMETRY_RESEARCH",
            impulse_close_ts=impulse,
            config_hash="cfg-geo",
        )
        assert opened["opened"] is True
        storage.close_virtual_trade(
            sig,
            exit_ts=now - 5,
            exit_ticks=10100 if net > 0 else 9900,
            actual_exit=101.0 if net > 0 else 99.0,
            gross_pnl_usd=net,
            commission_usd=0.0,
            net_pnl_usd=net,
            result_r=result_r,
            mae_pct=0.0,
            mfe_pct=0.0,
            exit_reason="TAKE_PROFIT" if net > 0 else "STOP_LOSS",
        )
    profiles = storage.get_apc_profiles_summary(strategy_version=version)
    by_profile = {row["profile_id"]: row for row in profiles}
    assert "GEOMETRY_RESEARCH" in by_profile
    geo = by_profile["GEOMETRY_RESEARCH"]
    assert geo["evaluations"] == 1
    assert geo["structural_signals"] == 1
    assert geo["executable_signals"] == 0
    assert geo["trades"] == 2
    assert geo["win_rate_pct"] == pytest.approx(50.0)
    assert geo["expectancy_r"] == pytest.approx(0.5)
    assert geo["profit_factor"] == pytest.approx(2.0)
    assert geo["net_pnl_usd"] == pytest.approx(5.0)
    assert geo["max_drawdown_r"] == pytest.approx(1.0)
    assert geo["config_hash"] == "cfg-geo"


def test_migration_v14_to_v15_and_backup_preserve_history(tmp_path, monkeypatch):
    import sqlite3

    path = tmp_path / "apc_v14.db"
    monkeypatch.setenv("DB_PATH", str(path))
    db.init_db(path)
    conn = sqlite3.connect(path)
    try:
        conn.execute("DROP INDEX IF EXISTS idx_apc_eval_cand_id")
        conn.execute("DROP INDEX IF EXISTS idx_apc_eval_symbol_ts")
        eval_v15 = (
            "all_reject_reasons_json", "checks_json", "data_coverage_json",
            "failed_checks_count", "evaluation_latency_ms", "event_age_sec",
            "confirmation_age_sec", "body_ratio", "structural_stop_pct",
            "effective_min_stop_pct", "friction_pct", "stop_to_friction_ratio",
            "net_risk_pct", "tp1_distance_pct", "tp2_distance_pct",
            "tp1_atr_multiple", "tp2_atr_multiple", "pullback_k_evaluated",
        )
        for name in eval_v15:
            conn.execute(f"ALTER TABLE apc_evaluations DROP COLUMN {name}")
        for name in (
            "stage_flags_json", "hypotheses_evaluated_count",
            "missed_confirmation_count", "api_error_count", "mapping_error_count",
        ):
            conn.execute(f"ALTER TABLE apc_candidates DROP COLUMN {name}")
        for name in ("reference_exchange", "signed_basis_pct", "spread_pct_raw"):
            conn.execute(f"ALTER TABLE apc_execution_attempts DROP COLUMN {name}")
        conn.execute(
            "INSERT INTO apc_evaluations "
            "(event_id, impulse_key, strategy_version, exchange, symbol, eval_ts, status, rejection_reason, score) "
            "VALUES ('old-v14', 'imp-v14', '1.2.3', 'bingx', 'SOLUSDT', 1440, 'REJECTED', 'NO_BREAKOUT', 61)"
        )
        conn.execute(
            "INSERT INTO apc_candidates "
            "(candidate_id, strategy_version, symbol, direction, primary_event_id, "
            "event_market_ts, event_received_ts, created_ts, expires_ts, next_evaluation_ts, state, updated_ts) "
            "VALUES ('cand-v14', '1.2.3', 'SOLUSDT', 'LONG', 'evt-v14', 1400, 1401, 1401, 1900, 1440, 'REJECTED', 1441)"
        )
        conn.execute(
            "INSERT INTO apc_execution_attempts "
            "(candidate_id, profile_id, attempt_no, attempt_ts_ms, venue, eligible, selected, reject_reason) "
            "VALUES ('cand-v14', 'BASELINE', 1, 1441000, 'bingx', 0, 0, 'SPREAD_TOO_HIGH')"
        )
        conn.execute("PRAGMA user_version = 14")
        conn.commit()
    finally:
        conn.close()

    db.init_db(path)
    with db.connect(path) as check:
        assert check.execute("PRAGMA user_version").fetchone()[0] == 17
        eval_cols = {
            row["name"] for row in check.execute("PRAGMA table_info(apc_evaluations)")
        }
        assert set(eval_v15) <= eval_cols
        cand_cols = {
            row["name"] for row in check.execute("PRAGMA table_info(apc_candidates)")
        }
        assert {
            "stage_flags_json", "hypotheses_evaluated_count",
            "missed_confirmation_count", "api_error_count", "mapping_error_count",
        } <= cand_cols
        attempt_cols = {
            row["name"]
            for row in check.execute("PRAGMA table_info(apc_execution_attempts)")
        }
        assert {"reference_exchange", "signed_basis_pct", "spread_pct_raw"} <= attempt_cols
        eval_row = check.execute(
            "SELECT * FROM apc_evaluations WHERE event_id = 'old-v14'"
        ).fetchone()
        assert eval_row["score"] == 61
        assert eval_row["strategy_version"] == "1.2.3"
        assert eval_row["checks_json"] is None
        assert eval_row["failed_checks_count"] is None
        cand_row = check.execute(
            "SELECT * FROM apc_candidates WHERE candidate_id = 'cand-v14'"
        ).fetchone()
        assert cand_row["stage_flags_json"] == "{}"
        assert cand_row["hypotheses_evaluated_count"] == 0
        attempt_row = check.execute(
            "SELECT * FROM apc_execution_attempts WHERE candidate_id = 'cand-v14'"
        ).fetchone()
        assert attempt_row["reject_reason"] == "SPREAD_TOO_HIGH"
        assert attempt_row["signed_basis_pct"] is None

    backup = db.backup_database(
        source_path=path, backup_path=tmp_path / "v15_backup.db"
    )
    assert backup["integrity"] == "ok"
    assert backup["schema_version"] == 17
    assert backup["row_counts"]["apc_evaluations"] == 1
    assert backup["row_counts"]["apc_candidates"] == 1
    assert backup["row_counts"]["apc_execution_attempts"] == 1
