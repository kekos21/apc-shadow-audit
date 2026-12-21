from __future__ import annotations

import json
import os
import re
import secrets
import sqlite3
from contextlib import closing, contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterator, Optional

from backend.crypto import decrypt_secret, encrypt_secret, mask_api_key

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_DB_PATH = ROOT / "data" / "hudozhnik.db"
SUPPORTED_EXCHANGES = ("weex", "bingx", "bitunix")
RADAR_SOURCES = (
    "cryptoarsenal",
    "skrenner",
    "market",
    "oiscreener",
    "binanceliquidations",
    "bybitliquidations",
    "scriner31",
)
RADAR_EVENT_TYPES = (
    "BUY_SPIKE",
    "SELL_SPIKE",
    "PUMP",
    "DUMP",
    "LIQUIDATION",
    "VOLUME_SURGE",
    "OI_SPIKE",
)
DEFAULT_IMAGE_MODEL = "gpt-image-2.5-flare"
SCHEMA_VERSION = 17


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def get_db_path() -> Path:
    custom = os.getenv("DB_PATH", "").strip()
    if custom:
        return Path(custom)
    return DEFAULT_DB_PATH


def _table_row_count(conn: sqlite3.Connection, table: str) -> int:
    exists = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
        (table,),
    ).fetchone()
    if exists is None:
        return 0
    row = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()
    return int(row[0]) if row is not None else 0


def backup_database(
    source_path: Optional[Path | str] = None,
    backup_path: Optional[Path | str] = None,
) -> dict:
    """Create a transactionally consistent SQLite backup and validate it (RULE 04)."""
    source = Path(source_path) if source_path is not None else get_db_path()
    if backup_path is not None:
        destination = Path(backup_path)
    else:
        stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        destination = source.parent / "backups" / f"hudozhnik_backup_{stamp}.db"
    if destination.exists():
        raise FileExistsError(str(destination))
    if not source.exists():
        raise FileNotFoundError(str(source))
    destination.parent.mkdir(parents=True, exist_ok=True)
    tables = (
        "apc_market_events",
        "apc_evaluations",
        "apc_virtual_trades",
        "apc_candidates",
        "apc_market_snapshots",
        "apc_execution_attempts",
    )
    try:
        source_uri = source.resolve().as_uri() + "?mode=ro"
        with closing(
            sqlite3.connect(source_uri, uri=True, timeout=15.0)
        ) as source_conn:
            with closing(
                sqlite3.connect(str(destination), timeout=15.0)
            ) as backup_conn:
                source_conn.backup(backup_conn)
                integrity = backup_conn.execute("PRAGMA integrity_check").fetchone()[0]
                if str(integrity).strip().lower() != "ok":
                    raise RuntimeError(
                        f"SQLite backup integrity_check failed: {integrity}"
                    )
                existing_tables = [
                    table
                    for table in tables
                    if table in ("apc_market_events", "apc_evaluations", "apc_virtual_trades")
                    or source_conn.execute(
                        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
                        (table,),
                    ).fetchone()
                    is not None
                ]
                source_counts = {
                    table: _table_row_count(source_conn, table) for table in existing_tables
                }
                backup_counts = {
                    table: _table_row_count(backup_conn, table) for table in existing_tables
                }
                for table in existing_tables:
                    if backup_counts[table] < source_counts[table]:
                        raise RuntimeError(
                            f"SQLite backup row count mismatch for {table}: "
                            f"source={source_counts[table]} backup={backup_counts[table]}"
                        )
                schema_version = int(
                    backup_conn.execute("PRAGMA user_version").fetchone()[0]
                )
    except Exception:
        try:
            destination.unlink()
        except OSError:
            pass
        raise
    return {
        "backup_path": str(destination),
        "integrity": "ok",
        "schema_version": schema_version,
        "row_counts": backup_counts,
    }


@contextmanager
def connect(db_path: Path | None = None) -> Iterator[sqlite3.Connection]:
    path = Path(db_path) if db_path is not None else get_db_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path), timeout=15.0)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("PRAGMA busy_timeout=15000;")
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA foreign_keys=ON;")
        with conn:
            yield conn
    finally:
        conn.close()


def _parse_id_list(raw: str) -> list[int]:
    result: list[int] = []
    for part in str(raw or "").split(","):
        token = part.strip()
        if not token:
            continue
        try:
            uid = int(token)
        except ValueError:
            continue
        if uid > 0 and uid not in result:
            result.append(uid)
    return result


def get_env_admin_ids() -> set[int]:
    """Return strictly ADMIN_TELEGRAM_IDS (never ALLOWED_TELEGRAM_IDS)."""
    return set(_parse_id_list(os.getenv("ADMIN_TELEGRAM_IDS", "")))


def get_admin_ids() -> set[int]:
    """Return admin Telegram IDs from ADMIN_TELEGRAM_IDS, falling back to first ALLOWED_TELEGRAM_IDS."""
    admins = _parse_id_list(os.getenv("ADMIN_TELEGRAM_IDS", ""))
    if admins:
        return set(admins)
    allowed = _parse_id_list(os.getenv("ALLOWED_TELEGRAM_IDS", ""))
    return {allowed[0]} if allowed else set()


def _seed_ids_from_env() -> list[int]:
    ids: list[int] = []
    for uid in _parse_id_list(os.getenv("ADMIN_TELEGRAM_IDS", "")) + _parse_id_list(
        os.getenv("ALLOWED_TELEGRAM_IDS", "")
    ):
        if uid not in ids:
            ids.append(uid)
    return ids


def init_db(db_path: Path | None = None) -> Path:
    """Create SQLite schema if missing and seed whitelist IDs from environment."""
    path = Path(db_path) if db_path is not None else get_db_path()
    now = utc_now_iso()
    with connect(path) as conn:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS users_whitelist (
                telegram_id INTEGER PRIMARY KEY,
                username TEXT,
                added_by INTEGER,
                is_active INTEGER NOT NULL DEFAULT 1,
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS user_exchange_keys (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                telegram_id INTEGER NOT NULL,
                exchange TEXT NOT NULL CHECK (exchange IN ('weex', 'bingx', 'bitunix')),
                api_key_enc TEXT NOT NULL,
                api_secret_enc TEXT NOT NULL,
                passphrase_enc TEXT,
                key_mask TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                UNIQUE (telegram_id, exchange),
                FOREIGN KEY (telegram_id) REFERENCES users_whitelist(telegram_id) ON DELETE CASCADE
            );

            CREATE TABLE IF NOT EXISTS manual_trades (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                telegram_id INTEGER NOT NULL,
                symbol TEXT NOT NULL,
                side TEXT NOT NULL CHECK (side IN ('LONG', 'SHORT')),
                pnl_usd REAL NOT NULL,
                margin_usd REAL NOT NULL,
                entry_price REAL NOT NULL,
                exit_price REAL NOT NULL,
                fee_usd REAL NOT NULL DEFAULT 0,
                closed_at TEXT,
                created_at TEXT NOT NULL,
                FOREIGN KEY (telegram_id) REFERENCES users_whitelist(telegram_id) ON DELETE CASCADE
            );

            CREATE TABLE IF NOT EXISTS radar_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                source TEXT NOT NULL CHECK (source IN (
                    'cryptoarsenal', 'skrenner', 'market', 'oiscreener',
                    'binanceliquidations', 'bybitliquidations', 'scriner31'
                )),
                external_id TEXT UNIQUE,
                symbol TEXT NOT NULL,
                event_type TEXT NOT NULL CHECK (
                    event_type IN (
                        'BUY_SPIKE', 'SELL_SPIKE', 'PUMP', 'DUMP',
                        'LIQUIDATION', 'VOLUME_SURGE', 'OI_SPIKE'
                    )
                ),
                direction TEXT NOT NULL CHECK (direction IN ('UP', 'DOWN')),
                price REAL,
                change_pct REAL,
                spike_vol_usd REAL,
                vol_24h_usd REAL,
                window_label TEXT,
                meta_json TEXT,
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS radar_signals (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                symbol TEXT NOT NULL,
                side TEXT NOT NULL CHECK (side IN ('LONG', 'SHORT')),
                entry_zone TEXT NOT NULL,
                comment TEXT NOT NULL DEFAULT '',
                author_type TEXT NOT NULL CHECK (author_type IN ('admin', 'agent')),
                is_active INTEGER NOT NULL DEFAULT 1,
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS user_ai_usage (
                telegram_id INTEGER NOT NULL,
                usage_date TEXT NOT NULL,
                requests_count INTEGER NOT NULL DEFAULT 0,
                last_request_ts REAL NOT NULL DEFAULT 0,
                PRIMARY KEY (telegram_id, usage_date)
            );

            CREATE TABLE IF NOT EXISTS bot_chat_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                telegram_id INTEGER NOT NULL,
                role TEXT NOT NULL CHECK (role IN ('user', 'assistant')),
                content TEXT NOT NULL,
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS user_chat_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                telegram_id INTEGER NOT NULL,
                mode TEXT NOT NULL CHECK (mode IN ('learning', 'chart', 'news')),
                role TEXT NOT NULL CHECK (role IN ('user', 'assistant')),
                text TEXT NOT NULL,
                meta_json TEXT NOT NULL DEFAULT '{}',
                image_preview BLOB,
                created_at TEXT NOT NULL,
                expires_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS pending_bot_orders (
                id TEXT PRIMARY KEY,
                telegram_id INTEGER NOT NULL,
                exchange TEXT DEFAULT 'weex',
                action TEXT NOT NULL CHECK (action IN ('OPEN', 'CLOSE')),
                symbol TEXT NOT NULL,
                side TEXT NOT NULL CHECK (side IN ('LONG', 'SHORT')),
                margin_usd REAL,
                leverage INTEGER,
                stop_loss REAL,
                take_profit REAL,
                payload_json TEXT NOT NULL DEFAULT '{}',
                status TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'CONFIRMED', 'CANCELLED', 'EXPIRED', 'UNKNOWN')),
                expires_at REAL NOT NULL,
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS system_settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );

            CREATE INDEX IF NOT EXISTS idx_user_exchange_keys_tg
                ON user_exchange_keys(telegram_id);
            CREATE TABLE IF NOT EXISTS invite_links (
                token TEXT PRIMARY KEY,
                created_by INTEGER,
                max_uses INTEGER NOT NULL DEFAULT 1,
                used_count INTEGER NOT NULL DEFAULT 0,
                used_by INTEGER,
                created_at TEXT NOT NULL,
                used_at TEXT,
                expires_at TEXT
            );

            CREATE INDEX IF NOT EXISTS idx_manual_trades_tg_closed
                ON manual_trades(telegram_id, closed_at);
            CREATE INDEX IF NOT EXISTS idx_radar_events_symbol_created
                ON radar_events(symbol, created_at);
            CREATE INDEX IF NOT EXISTS idx_radar_events_created
                ON radar_events(created_at);
            CREATE INDEX IF NOT EXISTS idx_radar_signals_active_created
                ON radar_signals(is_active, created_at);
            CREATE INDEX IF NOT EXISTS idx_bot_chat_history_tg_id
                ON bot_chat_history(telegram_id, id);
            CREATE INDEX IF NOT EXISTS idx_user_chat_history_tg_expiry
                ON user_chat_history(telegram_id, expires_at);
            CREATE INDEX IF NOT EXISTS idx_user_chat_history_tg_mode_id
                ON user_chat_history(telegram_id, mode, id);
            CREATE INDEX IF NOT EXISTS idx_pending_bot_orders_tg_status
                ON pending_bot_orders(telegram_id, status);

            CREATE TABLE IF NOT EXISTS apc_market_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_id TEXT NOT NULL UNIQUE,
                exchange TEXT NOT NULL,
                symbol TEXT NOT NULL,
                market TEXT NOT NULL DEFAULT 'linear_perpetual',
                event_type TEXT NOT NULL,
                direction TEXT NOT NULL,
                event_ts INTEGER NOT NULL,
                received_ts INTEGER NOT NULL,
                source TEXT NOT NULL DEFAULT 'radar',
                raw_payload_json TEXT,
                created_at INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS apc_evaluations (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_id TEXT NOT NULL,
                impulse_key TEXT,
                impulse_close_ts INTEGER,
                signal_id TEXT UNIQUE,
                strategy_version TEXT NOT NULL DEFAULT '1.2.2',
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
                pullback_candles INTEGER,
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
                net_rr REAL,
                signal_model_version TEXT,
                primary_engine_reason TEXT,
                reference_exchange TEXT,
                reference_symbol TEXT,
                price_scale REAL,
                ref_bid REAL,
                ref_ask REAL,
                ref_mid REAL,
                ref_quote_ts_ms INTEGER,
                ref_received_ts_ms INTEGER,
                ref_quote_age_ms INTEGER,
                ref_rtt_ms INTEGER,
                ref_ts_source TEXT,
                ref_ts_reliability TEXT,
                exec_bid REAL,
                exec_ask REAL,
                exec_mid REAL,
                exec_quote_ts_ms INTEGER,
                exec_received_ts_ms INTEGER,
                exec_quote_age_ms INTEGER,
                exec_rtt_ms INTEGER,
                exec_ts_source TEXT,
                exec_ts_reliability TEXT,
                quote_time_skew_ms INTEGER,
                signed_basis_pct REAL,
                abs_basis_pct REAL,
                basis_threshold_pct REAL,
                spread_pct_raw REAL,
                spread_ticks INTEGER,
                candidate_id TEXT,
                profile_id TEXT,
                snapshot_id TEXT,
                candidate_policy_version TEXT,
                execution_policy_version TEXT,
                fill_model_version TEXT,
                risk_model_version TEXT,
                build_commit TEXT,
                structural_signal INTEGER,
                executable_signal INTEGER,
                execution_attempt_no INTEGER,
                all_reject_reasons_json TEXT,
                checks_json TEXT,
                data_coverage_json TEXT,
                failed_checks_count INTEGER,
                evaluation_latency_ms INTEGER,
                event_age_sec INTEGER,
                confirmation_age_sec INTEGER,
                body_ratio REAL,
                structural_stop_pct REAL,
                effective_min_stop_pct REAL,
                friction_pct REAL,
                stop_to_friction_ratio REAL,
                net_risk_pct REAL,
                tp1_distance_pct REAL,
                tp2_distance_pct REAL,
                tp1_atr_multiple REAL,
                tp2_atr_multiple REAL,
                pullback_k_evaluated TEXT,
                effective_min_stop_ticks INTEGER,
                min_stop_by_config_ticks INTEGER,
                min_stop_by_friction_ticks INTEGER,
                stop_cost_share_pct REAL,
                effective_max_stop_pct REAL,
                max_stop_by_target_pct REAL,
                feasible_stop_width_ticks INTEGER,
                economic_feasibility INTEGER
            );
            CREATE TABLE IF NOT EXISTS apc_virtual_trades (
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
                tp1_ticks INTEGER,
                be_stop_ticks INTEGER,
                tp1_price REAL,
                be_stop_price REAL,
                tp1_fraction REAL NOT NULL DEFAULT 0.6,
                tp1_hit INTEGER NOT NULL DEFAULT 0,
                tp1_exit_ticks INTEGER,
                tp1_exit_price REAL,
                tp1_exit_ts INTEGER,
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
                exit_reason TEXT,
                candidate_id TEXT,
                profile_id TEXT,
                impulse_close_ts INTEGER,
                confirmation_close_ts INTEGER,
                candidate_policy_version TEXT,
                execution_policy_version TEXT,
                fill_model_version TEXT,
                risk_model_version TEXT,
                config_hash TEXT,
                build_commit TEXT,
                entry_notified INTEGER NOT NULL DEFAULT 1,
                data_gap_count INTEGER NOT NULL DEFAULT 0,
                max_data_gap_sec INTEGER NOT NULL DEFAULT 0,
                trajectory_incomplete INTEGER NOT NULL DEFAULT 0
            );
            CREATE INDEX IF NOT EXISTS idx_apc_market_events_symbol_ts
                ON apc_market_events(symbol, event_ts DESC);
            CREATE INDEX IF NOT EXISTS idx_apc_market_events_created
                ON apc_market_events(created_at DESC);
            CREATE INDEX IF NOT EXISTS idx_apc_evaluations_impulse_key
                ON apc_evaluations(impulse_key);
            CREATE INDEX IF NOT EXISTS idx_apc_evaluations_eval_ts
                ON apc_evaluations(eval_ts DESC);
            CREATE INDEX IF NOT EXISTS idx_apc_evaluations_status_reason
                ON apc_evaluations(status, rejection_reason);
            CREATE INDEX IF NOT EXISTS idx_apc_eval_strategy_eval_ts
                ON apc_evaluations(strategy_version, eval_ts DESC);
            CREATE INDEX IF NOT EXISTS idx_apc_virtual_trades_status
                ON apc_virtual_trades(status);
            CREATE INDEX IF NOT EXISTS idx_apc_virtual_trades_symbol_exit
                ON apc_virtual_trades(symbol, exit_ts DESC);

            CREATE TABLE IF NOT EXISTS apc_candidates (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                candidate_id TEXT NOT NULL UNIQUE,
                strategy_version TEXT NOT NULL,
                candidate_policy_version TEXT NOT NULL DEFAULT '1.2.3',
                execution_policy_version TEXT NOT NULL DEFAULT '1.2.3',
                symbol TEXT NOT NULL,
                direction TEXT NOT NULL,
                primary_event_id TEXT NOT NULL,
                source_events_json TEXT NOT NULL DEFAULT '[]',
                event_market_ts INTEGER NOT NULL,
                event_received_ts INTEGER NOT NULL,
                event_price_before REAL,
                event_price_after REAL,
                event_move_pct REAL,
                event_window_sec INTEGER,
                created_ts INTEGER NOT NULL,
                expires_ts INTEGER NOT NULL,
                locked_reference_exchange TEXT,
                reference_symbol TEXT,
                price_scale REAL,
                impulse_open_ts INTEGER,
                impulse_close_ts INTEGER,
                event_to_impulse_offset_sec INTEGER,
                impulse_hypotheses_json TEXT NOT NULL DEFAULT '[]',
                last_evaluated_close_ts INTEGER,
                next_evaluation_ts INTEGER NOT NULL,
                evaluated_k_json TEXT NOT NULL DEFAULT '[]',
                state TEXT NOT NULL,
                setup_confirmation_close_ts INTEGER,
                active_pullback_k INTEGER,
                execution_attempts INTEGER NOT NULL DEFAULT 0,
                next_execution_retry_ts_ms INTEGER,
                locked_execution_exchange TEXT,
                structural_setup_json TEXT,
                best_score INTEGER,
                last_reject_reason TEXT,
                final_reject_reason TEXT,
                updated_ts INTEGER NOT NULL,
                stage_flags_json TEXT NOT NULL DEFAULT '{}',
                hypotheses_evaluated_count INTEGER NOT NULL DEFAULT 0,
                missed_confirmation_count INTEGER NOT NULL DEFAULT 0,
                api_error_count INTEGER NOT NULL DEFAULT 0,
                mapping_error_count INTEGER NOT NULL DEFAULT 0
            );
            CREATE INDEX IF NOT EXISTS idx_apc_cand_state_next
                ON apc_candidates(state, next_evaluation_ts);
            CREATE INDEX IF NOT EXISTS idx_apc_cand_symbol_state
                ON apc_candidates(symbol, state, expires_ts DESC);

            CREATE TABLE IF NOT EXISTS apc_market_snapshots (
                snapshot_id TEXT PRIMARY KEY,
                created_ts INTEGER NOT NULL,
                decision_ts_ms INTEGER NOT NULL,
                symbol TEXT NOT NULL,
                reference_exchange TEXT,
                reference_symbol TEXT,
                price_scale REAL,
                last_candle_close_ts INTEGER,
                candles_count INTEGER NOT NULL,
                candles_json TEXT NOT NULL,
                venue_quotes_json TEXT NOT NULL DEFAULT '{}',
                context_json TEXT NOT NULL DEFAULT '{}'
            );
            CREATE INDEX IF NOT EXISTS idx_apc_snapshots_symbol_ts
                ON apc_market_snapshots(symbol, created_ts DESC);

            CREATE TABLE IF NOT EXISTS apc_execution_attempts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                candidate_id TEXT NOT NULL,
                profile_id TEXT NOT NULL DEFAULT 'BASELINE',
                snapshot_id TEXT,
                attempt_no INTEGER NOT NULL,
                attempt_ts_ms INTEGER NOT NULL,
                impulse_close_ts INTEGER,
                confirmation_close_ts INTEGER,
                pullback_k INTEGER,
                venue TEXT NOT NULL,
                eligible INTEGER NOT NULL DEFAULT 0,
                selected INTEGER NOT NULL DEFAULT 0,
                reject_reason TEXT,
                reliability_tier INTEGER,
                spread_bps REAL,
                abs_basis_pct REAL,
                quote_age_ms INTEGER,
                quote_skew_ms INTEGER,
                network_rtt_ms INTEGER,
                total_cost_bps REAL,
                friction_to_stop_ratio REAL,
                entry_price REAL,
                stop_price REAL,
                tp1_price REAL,
                tp2_price REAL,
                qty REAL,
                initial_risk_usd REAL,
                reference_exchange TEXT,
                signed_basis_pct REAL,
                spread_pct_raw REAL
            );
            CREATE INDEX IF NOT EXISTS idx_apc_exec_attempts_cand
                ON apc_execution_attempts(candidate_id, attempt_no);

            """
        )
        _migrate_pending_bot_orders_statuses(conn)
        _migrate_invite_links_expiry(conn)
        _migrate_radar_events_sources_and_types(conn)
        _migrate_apc_v11_columns(conn)
        _migrate_apc_v12_columns(conn)
        _migrate_apc_v13_price_sync_columns(conn)
        _migrate_apc_v14_candidate_lifecycle(conn)
        _migrate_apc_v15_diagnostics_and_funnel(conn)
        _migrate_apc_v16_opportunity_tracker(conn)
        _migrate_apc_v17_multi_strategy_research(conn)
        version = conn.execute("PRAGMA user_version").fetchone()[0]
        if version < SCHEMA_VERSION:
            conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")

        for uid in _seed_ids_from_env():
            conn.execute(
                """
                INSERT OR IGNORE INTO users_whitelist (telegram_id, username, added_by, is_active, created_at)
                VALUES (?, NULL, 0, 1, ?)
                """,
                (uid, now),
            )
    return path


def _migrate_apc_v11_columns(conn: sqlite3.Connection) -> None:
    """Add APC v1.1.0 TP1/BE and pullback diagnostic columns (idempotent)."""
    apc_columns = {
        "apc_evaluations": {
            "pullback_candles": "INTEGER",
        },
        "apc_virtual_trades": {
            "tp1_ticks": "INTEGER",
            "be_stop_ticks": "INTEGER",
            "tp1_price": "REAL",
            "be_stop_price": "REAL",
            "tp1_fraction": "REAL NOT NULL DEFAULT 0.6",
            "tp1_hit": "INTEGER NOT NULL DEFAULT 0",
            "tp1_exit_ticks": "INTEGER",
            "tp1_exit_price": "REAL",
            "tp1_exit_ts": "INTEGER",
        },
    }
    for table, columns in apc_columns.items():
        existing = {
            str(col["name"])
            for col in conn.execute(f"PRAGMA table_info({table})").fetchall()
        }
        if not existing:
            continue
        for name, ddl in columns.items():
            if name not in existing:
                conn.execute(f"ALTER TABLE {table} ADD COLUMN {name} {ddl}")


def _migrate_apc_v12_columns(conn: sqlite3.Connection) -> None:
    """Add APC v1.2.1 evaluation diagnostics and 3-stage trade columns (idempotent)."""
    apc_columns = {
        "apc_evaluations": {
            "stop_pct": "REAL",
            "pullback_candles": "INTEGER",
            "total_friction_ticks": "INTEGER",
            "cost_stop_ticks": "INTEGER",
            "cost_tp_ticks": "INTEGER",
            "tp1_price": "REAL",
            "tp2_price": "REAL",
            "sl_stage1_price": "REAL",
            "be_trigger_price": "REAL",
            "lot_split_degraded": "INTEGER NOT NULL DEFAULT 0",
            "lot_step_distortion": "INTEGER NOT NULL DEFAULT 0",
        },
        "apc_virtual_trades": {
            "strategy_version": "TEXT NOT NULL DEFAULT '1.2.1'",
            "score": "INTEGER",
            "grade": "TEXT",
            "stop_pct": "REAL",
            "risk_pct": "REAL",
            "pullback_candles": "INTEGER",
            "exit_stage": "TEXT NOT NULL DEFAULT 'STAGE_0_INIT'",
            "current_sl": "INTEGER",
            "sl_armed_ts": "INTEGER",
            "sl_stage1": "INTEGER",
            "be_trigger": "INTEGER",
            "tp2": "INTEGER",
            "qty_step": "REAL",
            "tp1_steps": "INTEGER NOT NULL DEFAULT 0",
            "tp2_steps": "INTEGER NOT NULL DEFAULT 0",
            "runner_steps": "INTEGER NOT NULL DEFAULT 0",
            "remaining_steps": "INTEGER",
            "tp1_exit_price": "REAL",
            "tp1_exit_ts": "INTEGER",
            "tp2_exit_price": "REAL",
            "tp2_exit_ticks": "INTEGER",
            "tp2_exit_ts": "INTEGER",
            "realized_gross_pnl_usd": "REAL NOT NULL DEFAULT 0.0",
            "realized_commission_usd": "REAL NOT NULL DEFAULT 0.0",
            "lot_split_degraded": "INTEGER NOT NULL DEFAULT 0",
            "lot_step_distortion": "INTEGER NOT NULL DEFAULT 0",
            "last_trail_candle_ts": "INTEGER",
            "atr_ticks": "INTEGER",
        },
    }
    for table, columns in apc_columns.items():
        existing = {
            str(col["name"])
            for col in conn.execute(f"PRAGMA table_info({table})").fetchall()
        }
        if not existing:
            continue
        for name, ddl in columns.items():
            if name not in existing:
                conn.execute(f"ALTER TABLE {table} ADD COLUMN {name} {ddl}")


def _migrate_apc_v13_price_sync_columns(conn: sqlite3.Connection) -> None:
    """Add APC v1.2.2 price-synchronization columns to evaluations (idempotent)."""
    columns = {
        "signal_model_version": "TEXT",
        "primary_engine_reason": "TEXT",
        "reference_exchange": "TEXT",
        "reference_symbol": "TEXT",
        "price_scale": "REAL",
        "ref_bid": "REAL",
        "ref_ask": "REAL",
        "ref_mid": "REAL",
        "ref_quote_ts_ms": "INTEGER",
        "ref_received_ts_ms": "INTEGER",
        "ref_quote_age_ms": "INTEGER",
        "ref_rtt_ms": "INTEGER",
        "ref_ts_source": "TEXT",
        "ref_ts_reliability": "TEXT",
        "exec_bid": "REAL",
        "exec_ask": "REAL",
        "exec_mid": "REAL",
        "exec_quote_ts_ms": "INTEGER",
        "exec_received_ts_ms": "INTEGER",
        "exec_quote_age_ms": "INTEGER",
        "exec_rtt_ms": "INTEGER",
        "exec_ts_source": "TEXT",
        "exec_ts_reliability": "TEXT",
        "quote_time_skew_ms": "INTEGER",
        "signed_basis_pct": "REAL",
        "abs_basis_pct": "REAL",
        "basis_threshold_pct": "REAL",
        "spread_pct_raw": "REAL",
        "spread_ticks": "INTEGER",
    }
    table = "apc_evaluations"
    existing = {
        str(col["name"])
        for col in conn.execute(f"PRAGMA table_info({table})").fetchall()
    }
    if existing:
        for name, ddl in columns.items():
            if name not in existing:
                conn.execute(f"ALTER TABLE {table} ADD COLUMN {name} {ddl}")
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_apc_eval_strategy_eval_ts "
        "ON apc_evaluations(strategy_version, eval_ts DESC)"
    )


def _migrate_apc_v14_candidate_lifecycle(conn: sqlite3.Connection) -> None:
    """Add APC v1.2.3 candidate lifecycle tables/columns/indexes (idempotent)."""
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS apc_candidates (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            candidate_id TEXT NOT NULL UNIQUE,
            strategy_version TEXT NOT NULL,
            candidate_policy_version TEXT NOT NULL DEFAULT '1.2.3',
            execution_policy_version TEXT NOT NULL DEFAULT '1.2.3',
            symbol TEXT NOT NULL,
            direction TEXT NOT NULL,
            primary_event_id TEXT NOT NULL,
            source_events_json TEXT NOT NULL DEFAULT '[]',
            event_market_ts INTEGER NOT NULL,
            event_received_ts INTEGER NOT NULL,
            event_price_before REAL,
            event_price_after REAL,
            event_move_pct REAL,
            event_window_sec INTEGER,
            created_ts INTEGER NOT NULL,
            expires_ts INTEGER NOT NULL,
            locked_reference_exchange TEXT,
            reference_symbol TEXT,
            price_scale REAL,
            impulse_open_ts INTEGER,
            impulse_close_ts INTEGER,
            event_to_impulse_offset_sec INTEGER,
            impulse_hypotheses_json TEXT NOT NULL DEFAULT '[]',
            last_evaluated_close_ts INTEGER,
            next_evaluation_ts INTEGER NOT NULL,
            evaluated_k_json TEXT NOT NULL DEFAULT '[]',
            state TEXT NOT NULL,
            setup_confirmation_close_ts INTEGER,
            active_pullback_k INTEGER,
            execution_attempts INTEGER NOT NULL DEFAULT 0,
            next_execution_retry_ts_ms INTEGER,
            locked_execution_exchange TEXT,
            structural_setup_json TEXT,
            best_score INTEGER,
            last_reject_reason TEXT,
            final_reject_reason TEXT,
            updated_ts INTEGER NOT NULL
        )
        """
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_apc_cand_state_next "
        "ON apc_candidates(state, next_evaluation_ts)"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_apc_cand_symbol_state "
        "ON apc_candidates(symbol, state, expires_ts DESC)"
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS apc_market_snapshots (
            snapshot_id TEXT PRIMARY KEY,
            created_ts INTEGER NOT NULL,
            decision_ts_ms INTEGER NOT NULL,
            symbol TEXT NOT NULL,
            reference_exchange TEXT,
            reference_symbol TEXT,
            price_scale REAL,
            last_candle_close_ts INTEGER,
            candles_count INTEGER NOT NULL,
            candles_json TEXT NOT NULL,
            venue_quotes_json TEXT NOT NULL DEFAULT '{}',
            context_json TEXT NOT NULL DEFAULT '{}'
        )
        """
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_apc_snapshots_symbol_ts "
        "ON apc_market_snapshots(symbol, created_ts DESC)"
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS apc_execution_attempts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            candidate_id TEXT NOT NULL,
            profile_id TEXT NOT NULL DEFAULT 'BASELINE',
            snapshot_id TEXT,
            attempt_no INTEGER NOT NULL,
            attempt_ts_ms INTEGER NOT NULL,
            impulse_close_ts INTEGER,
            confirmation_close_ts INTEGER,
            pullback_k INTEGER,
            venue TEXT NOT NULL,
            eligible INTEGER NOT NULL DEFAULT 0,
            selected INTEGER NOT NULL DEFAULT 0,
            reject_reason TEXT,
            reliability_tier INTEGER,
            spread_bps REAL,
            abs_basis_pct REAL,
            quote_age_ms INTEGER,
            quote_skew_ms INTEGER,
            network_rtt_ms INTEGER,
            total_cost_bps REAL,
            friction_to_stop_ratio REAL,
            entry_price REAL,
            stop_price REAL,
            tp1_price REAL,
            tp2_price REAL,
            qty REAL,
            initial_risk_usd REAL
        )
        """
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_apc_exec_attempts_cand "
        "ON apc_execution_attempts(candidate_id, attempt_no)"
    )
    apc_columns = {
        "apc_evaluations": {
            "candidate_id": "TEXT",
            "profile_id": "TEXT",
            "snapshot_id": "TEXT",
            "candidate_policy_version": "TEXT",
            "execution_policy_version": "TEXT",
            "fill_model_version": "TEXT",
            "risk_model_version": "TEXT",
            "build_commit": "TEXT",
            "structural_signal": "INTEGER",
            "executable_signal": "INTEGER",
            "execution_attempt_no": "INTEGER",
        },
        "apc_virtual_trades": {
            "candidate_id": "TEXT",
            "profile_id": "TEXT",
            "impulse_close_ts": "INTEGER",
            "confirmation_close_ts": "INTEGER",
            "candidate_policy_version": "TEXT",
            "execution_policy_version": "TEXT",
            "fill_model_version": "TEXT",
            "risk_model_version": "TEXT",
            "config_hash": "TEXT",
            "build_commit": "TEXT",
            "entry_notified": "INTEGER NOT NULL DEFAULT 1",
            "data_gap_count": "INTEGER NOT NULL DEFAULT 0",
            "max_data_gap_sec": "INTEGER NOT NULL DEFAULT 0",
            "trajectory_incomplete": "INTEGER NOT NULL DEFAULT 0",
        },
    }
    for table, columns in apc_columns.items():
        existing = {
            str(col["name"])
            for col in conn.execute(f"PRAGMA table_info({table})").fetchall()
        }
        if not existing:
            continue
        for name, ddl in columns.items():
            if name not in existing:
                conn.execute(f"ALTER TABLE {table} ADD COLUMN {name} {ddl}")
    conn.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS ux_apc_trade_profile_impulse "
        "ON apc_virtual_trades ("
        "strategy_version, COALESCE(profile_id, 'BASELINE'), symbol, impulse_close_ts"
        ") WHERE impulse_close_ts IS NOT NULL"
    )


def _migrate_apc_v15_diagnostics_and_funnel(conn: sqlite3.Connection) -> None:
    """Add APC v1.2.4 full diagnostics and funnel data columns/indexes (idempotent)."""
    apc_columns = {
        "apc_evaluations": {
            "all_reject_reasons_json": "TEXT",
            "checks_json": "TEXT",
            "data_coverage_json": "TEXT",
            "failed_checks_count": "INTEGER",
            "evaluation_latency_ms": "INTEGER",
            "event_age_sec": "INTEGER",
            "confirmation_age_sec": "INTEGER",
            "body_ratio": "REAL",
            "structural_stop_pct": "REAL",
            "effective_min_stop_pct": "REAL",
            "friction_pct": "REAL",
            "stop_to_friction_ratio": "REAL",
            "net_risk_pct": "REAL",
            "tp1_distance_pct": "REAL",
            "tp2_distance_pct": "REAL",
            "tp1_atr_multiple": "REAL",
            "tp2_atr_multiple": "REAL",
            "pullback_k_evaluated": "TEXT",
            "effective_min_stop_ticks": "INTEGER",
            "min_stop_by_config_ticks": "INTEGER",
            "min_stop_by_friction_ticks": "INTEGER",
            "stop_cost_share_pct": "REAL",
            "effective_max_stop_pct": "REAL",
            "max_stop_by_target_pct": "REAL",
            "feasible_stop_width_ticks": "INTEGER",
            "economic_feasibility": "INTEGER",
        },
        "apc_candidates": {
            "stage_flags_json": "TEXT NOT NULL DEFAULT '{}'",
            "hypotheses_evaluated_count": "INTEGER NOT NULL DEFAULT 0",
            "missed_confirmation_count": "INTEGER NOT NULL DEFAULT 0",
            "api_error_count": "INTEGER NOT NULL DEFAULT 0",
            "mapping_error_count": "INTEGER NOT NULL DEFAULT 0",
        },
        "apc_execution_attempts": {
            "reference_exchange": "TEXT",
            "signed_basis_pct": "REAL",
            "spread_pct_raw": "REAL",
        },
    }
    for table, columns in apc_columns.items():
        existing = {
            str(col["name"])
            for col in conn.execute(f"PRAGMA table_info({table})").fetchall()
        }
        if not existing:
            continue
        for name, ddl in columns.items():
            if name not in existing:
                conn.execute(f"ALTER TABLE {table} ADD COLUMN {name} {ddl}")
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_apc_eval_symbol_ts "
        "ON apc_evaluations(symbol, eval_ts DESC, id DESC)"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_apc_eval_cand_id "
        "ON apc_evaluations(candidate_id)"
    )


def _migrate_apc_v16_opportunity_tracker(conn: sqlite3.Connection) -> None:
    """Additive SQLite v16 migration for APC v1.2.5 Opportunity/Counterfactual Tracker.

    Strictly additive (RULE 04): preserves all v15 tables and historical rows untouched.
    Creates 8 research tables and adds nullable ``contract_spec_json`` on ``apc_virtual_trades``.
    """
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS apc_causal_events (
            sequence_id INTEGER PRIMARY KEY,
            event_id TEXT NOT NULL UNIQUE,
            entity_type TEXT NOT NULL,
            symbol TEXT NOT NULL,
            venue TEXT,
            market_ts_ms INTEGER NOT NULL,
            received_ts_ms INTEGER NOT NULL,
            available_ts_ms INTEGER NOT NULL,
            clock_epoch INTEGER NOT NULL DEFAULT 0,
            timestamp_source TEXT NOT NULL DEFAULT 'LOCAL_RECEIVE_TIME',
            timestamp_reliability TEXT NOT NULL DEFAULT 'TIMESTAMP_UNKNOWN',
            run_id TEXT NOT NULL,
            config_hash TEXT,
            build_commit TEXT,
            payload_json TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_apc_causal_sym_type_avail
            ON apc_causal_events(symbol, entity_type, available_ts_ms, sequence_id);
        CREATE INDEX IF NOT EXISTS idx_apc_causal_avail_seq
            ON apc_causal_events(available_ts_ms, sequence_id);

        CREATE TABLE IF NOT EXISTS apc_root_opportunities (
            root_opportunity_id TEXT PRIMARY KEY,
            candidate_id TEXT,
            primary_event_id TEXT NOT NULL,
            symbol TEXT NOT NULL,
            direction TEXT NOT NULL CHECK (direction IN ('LONG', 'SHORT')),
            reference_exchange TEXT,
            registered_market_ts_ms INTEGER NOT NULL,
            registered_available_ts_ms INTEGER NOT NULL,
            registered_sequence_id INTEGER NOT NULL,
            primary_trigger_source TEXT NOT NULL,
            all_trigger_sources_json TEXT NOT NULL DEFAULT '[]',
            context_sources_json TEXT NOT NULL DEFAULT '[]',
            baseline_outcome TEXT,
            baseline_reject_reason TEXT,
            baseline_stage_reached TEXT,
            config_hash TEXT NOT NULL,
            build_commit TEXT NOT NULL,
            run_id TEXT NOT NULL,
            strategy_version TEXT NOT NULL,
            metadata_json TEXT NOT NULL DEFAULT '{}'
        );
        CREATE INDEX IF NOT EXISTS idx_apc_root_opp_avail
            ON apc_root_opportunities(registered_available_ts_ms DESC);
        CREATE INDEX IF NOT EXISTS idx_apc_root_opp_sym_avail
            ON apc_root_opportunities(symbol, registered_available_ts_ms DESC);

        CREATE TABLE IF NOT EXISTS apc_opportunity_anchors (
            anchor_id TEXT PRIMARY KEY,
            root_opportunity_id TEXT NOT NULL,
            impulse_hypothesis_id TEXT NOT NULL,
            anchor_type TEXT NOT NULL CHECK (anchor_type IN ('E0', 'E1', 'E2', 'E3', 'E4')),
            direction TEXT NOT NULL CHECK (direction IN ('LONG', 'SHORT')),
            market_ts_ms INTEGER NOT NULL,
            available_ts_ms INTEGER NOT NULL,
            decision_ts_ms INTEGER NOT NULL,
            decision_sequence_id INTEGER NOT NULL,
            entry_eligible_ts_ms INTEGER NOT NULL,
            entry_quote_market_ts_ms INTEGER,
            entry_quote_available_ts_ms INTEGER,
            simulated_fill_ts_ms INTEGER,
            reference_exchange TEXT,
            execution_exchange TEXT,
            tick_size TEXT,
            reference_price_ticks INTEGER,
            executable_entry_ticks INTEGER,
            initial_stop_ticks INTEGER,
            initial_risk_ticks INTEGER,
            initial_risk_usd REAL,
            config_hash TEXT NOT NULL,
            entry_model_version TEXT NOT NULL,
            stop_model_version TEXT NOT NULL,
            market_data_version TEXT NOT NULL,
            build_commit TEXT NOT NULL,
            run_id TEXT NOT NULL,
            metadata_json TEXT NOT NULL DEFAULT '{}',
            CHECK (available_ts_ms <= decision_ts_ms),
            CHECK (entry_eligible_ts_ms >= decision_ts_ms),
            CHECK (initial_risk_ticks IS NULL OR initial_risk_ticks > 0),
            FOREIGN KEY (root_opportunity_id)
                REFERENCES apc_root_opportunities(root_opportunity_id)
        );
        CREATE INDEX IF NOT EXISTS idx_apc_anchors_root_time
            ON apc_opportunity_anchors(root_opportunity_id, decision_ts_ms);
        CREATE INDEX IF NOT EXISTS idx_apc_anchors_type_time
            ON apc_opportunity_anchors(anchor_type, decision_ts_ms DESC);

        CREATE TABLE IF NOT EXISTS apc_sampling_decisions (
            decision_id TEXT PRIMARY KEY,
            root_opportunity_id TEXT NOT NULL,
            sampling_unit_id TEXT NOT NULL,
            cohort TEXT NOT NULL CHECK (cohort IN (
                'ROOT_RANDOM',
                'E0_IMPULSE',
                'E1_PULLBACK',
                'E2_STRUCTURAL',
                'BASELINE_OPENED'
            )),
            sampling_version TEXT NOT NULL,
            decision_ts_ms INTEGER NOT NULL,
            probability_decimal TEXT NOT NULL,
            random_uint64_hex TEXT NOT NULL,
            selected INTEGER NOT NULL CHECK (selected IN (0, 1)),
            capacity_admitted INTEGER CHECK (
                capacity_admitted IS NULL OR capacity_admitted IN (0, 1)
            ),
            capacity_rejection_reason TEXT,
            active_trajectory_count INTEGER,
            active_stream_count INTEGER,
            tracking_started_ts_ms INTEGER,
            tracking_completed_ts_ms INTEGER,
            outcome_observed INTEGER NOT NULL DEFAULT 0 CHECK (outcome_observed IN (0, 1)),
            UNIQUE (sampling_unit_id, cohort, sampling_version),
            FOREIGN KEY (root_opportunity_id)
                REFERENCES apc_root_opportunities(root_opportunity_id)
        );
        CREATE INDEX IF NOT EXISTS idx_apc_sampling_cohort_time
            ON apc_sampling_decisions(cohort, decision_ts_ms DESC);

        CREATE TABLE IF NOT EXISTS apc_trajectories (
            trajectory_id TEXT PRIMARY KEY,
            root_opportunity_id TEXT NOT NULL,
            anchor_id TEXT NOT NULL,
            candidate_id TEXT,
            entry_anchor TEXT NOT NULL CHECK (
                entry_anchor IN ('E0', 'E1', 'E2', 'E3', 'E4', 'BASELINE')
            ),
            trajectory_kind TEXT NOT NULL CHECK (trajectory_kind IN (
                'REFERENCE_TRAJECTORY',
                'EXECUTABLE_TRAJECTORY',
                'SIMULATED_TRADE_OUTCOME'
            )),
            symbol TEXT NOT NULL,
            direction TEXT NOT NULL CHECK (direction IN ('LONG', 'SHORT')),
            reference_exchange TEXT,
            execution_venue TEXT,
            stream_key TEXT,
            started_ts_ms INTEGER NOT NULL,
            horizon_end_ts_ms INTEGER NOT NULL,
            completed_ts_ms INTEGER,
            status TEXT NOT NULL CHECK (status IN ('ACTIVE', 'COMPLETED', 'TRUNCATED')),
            tick_size TEXT,
            reference_entry_price REAL,
            executable_entry_price REAL,
            structural_stop_price REAL,
            stop_model_version TEXT,
            initial_risk_usd REAL,
            fee_bps_roundtrip REAL,
            executable_net_r REAL,
            executable_net_pnl_usd REAL,
            result_r REAL,
            trajectory_complete INTEGER NOT NULL DEFAULT 0 CHECK (
                trajectory_complete IN (0, 1)
            ),
            trajectory_resolution_ms INTEGER,
            data_gap_count INTEGER NOT NULL DEFAULT 0,
            max_data_gap_ms INTEGER NOT NULL DEFAULT 0,
            timestamp_reliability TEXT NOT NULL DEFAULT 'TIMESTAMP_UNKNOWN',
            replay_quality TEXT NOT NULL DEFAULT 'REPLAY_INSUFFICIENT_DATA',
            baseline_trade_closed_ts_ms INTEGER,
            barriers_json TEXT NOT NULL DEFAULT '{}',
            summary_json TEXT NOT NULL DEFAULT '{}',
            config_hash TEXT NOT NULL,
            build_commit TEXT NOT NULL,
            FOREIGN KEY (root_opportunity_id)
                REFERENCES apc_root_opportunities(root_opportunity_id),
            FOREIGN KEY (anchor_id)
                REFERENCES apc_opportunity_anchors(anchor_id)
        );
        CREATE INDEX IF NOT EXISTS idx_apc_traj_status_end
            ON apc_trajectories(status, horizon_end_ts_ms);
        CREATE INDEX IF NOT EXISTS idx_apc_traj_anchor_kind
            ON apc_trajectories(anchor_id, trajectory_kind);

        CREATE TABLE IF NOT EXISTS apc_trajectory_points (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            trajectory_id TEXT NOT NULL,
            sequence_number INTEGER NOT NULL,
            exchange_ts_ms INTEGER,
            received_ts_ms INTEGER NOT NULL,
            available_ts_ms INTEGER NOT NULL,
            bid_ticks INTEGER,
            ask_ticks INTEGER,
            reference_mid REAL,
            source TEXT NOT NULL,
            data_quality TEXT NOT NULL,
            UNIQUE (trajectory_id, sequence_number),
            FOREIGN KEY (trajectory_id) REFERENCES apc_trajectories(trajectory_id)
        );

        CREATE TABLE IF NOT EXISTS apc_trajectory_candles (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            trajectory_id TEXT NOT NULL,
            open_ts INTEGER NOT NULL,
            close_ts INTEGER NOT NULL,
            open_price REAL NOT NULL,
            high_price REAL NOT NULL,
            low_price REAL NOT NULL,
            close_price REAL NOT NULL,
            volume REAL NOT NULL,
            source TEXT NOT NULL,
            available_ts_ms INTEGER NOT NULL,
            UNIQUE (trajectory_id, open_ts),
            FOREIGN KEY (trajectory_id) REFERENCES apc_trajectories(trajectory_id)
        );

        CREATE TABLE IF NOT EXISTS apc_barrier_touches (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            trajectory_id TEXT NOT NULL,
            metric_family TEXT NOT NULL CHECK (metric_family IN (
                'GROSS_PRICE_R',
                'MARKET_EXIT_NET_R',
                'TP_FILL_NET_R',
                'STOP_TRIGGER_DISTANCE_R'
            )),
            barrier_r REAL NOT NULL,
            first_touch_ts_ms INTEGER,
            first_touch_seq INTEGER,
            touch_price REAL,
            elapsed_ms INTEGER,
            evidence TEXT NOT NULL CHECK (evidence IN (
                'OBSERVED_QUOTE',
                'CONFIRMED_TRADE',
                'INFERRED_FROM_OHLC',
                'AMBIGUOUS_ORDER',
                'DATA_GAP',
                'NOT_OBSERVED',
                'CONFIRMED_NOT_HIT'
            )),
            barrier_order TEXT NOT NULL CHECK (barrier_order IN (
                'TARGET_FIRST',
                'STOP_FIRST',
                'BOTH_SAME_OBSERVATION',
                'AMBIGUOUS',
                'NEITHER_OBSERVED',
                'INSUFFICIENT_DATA'
            )),
            data_quality TEXT NOT NULL,
            UNIQUE (trajectory_id, metric_family, barrier_r),
            FOREIGN KEY (trajectory_id) REFERENCES apc_trajectories(trajectory_id)
        );
        """
    )
    trade_cols = {
        str(col["name"])
        for col in conn.execute("PRAGMA table_info(apc_virtual_trades)").fetchall()
    }
    if trade_cols and "contract_spec_json" not in trade_cols:
        conn.execute(
            "ALTER TABLE apc_virtual_trades ADD COLUMN contract_spec_json TEXT"
        )


def _migrate_apc_v17_multi_strategy_research(conn: sqlite3.Connection) -> None:
    """Additive SQLite v17 migration for isolated Multi-Strategy Shadow Research (P0-2).

    Strictly additive (RULE 04, RULE 24): never modifies ``apc_virtual_trades`` or
    any APC BASELINE v15/v16 table. Creates 5 isolated research tables with
    per-book active position uniqueness ``UNIQUE(book_id, symbol) WHERE status='OPEN'``.
    """
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS apc_research_books (
            book_id TEXT PRIMARY KEY,
            strategy_id TEXT NOT NULL CHECK (strategy_id IN ('APC', 'VEB', 'LSR')),
            strategy_version TEXT NOT NULL,
            profile_id TEXT NOT NULL,
            experiment_id TEXT NOT NULL,
            config_hash TEXT NOT NULL,
            initial_equity_usd REAL NOT NULL,
            equity_usd REAL NOT NULL,
            realized_pnl_usd REAL NOT NULL DEFAULT 0.0,
            peak_equity_usd REAL NOT NULL,
            max_drawdown_pct REAL NOT NULL DEFAULT 0.0,
            daily_day INTEGER,
            daily_loss_usd REAL NOT NULL DEFAULT 0.0,
            cooldowns_json TEXT NOT NULL DEFAULT '{}',
            created_ts_ms INTEGER NOT NULL,
            updated_ts_ms INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS apc_research_positions (
            position_id TEXT PRIMARY KEY,
            book_id TEXT NOT NULL,
            strategy_id TEXT NOT NULL CHECK (strategy_id IN ('APC', 'VEB', 'LSR')),
            strategy_version TEXT NOT NULL,
            profile_id TEXT NOT NULL,
            experiment_id TEXT NOT NULL,
            signal_id TEXT NOT NULL UNIQUE,
            root_opportunity_id TEXT,
            symbol TEXT NOT NULL,
            direction TEXT NOT NULL CHECK (direction IN ('LONG', 'SHORT')),
            reference_exchange TEXT,
            execution_exchange TEXT NOT NULL,
            status TEXT NOT NULL CHECK (status IN ('OPEN', 'CLOSED')),
            entry_ts_ms INTEGER NOT NULL,
            exit_ts_ms INTEGER,
            max_holding_sec INTEGER NOT NULL,
            tick_size TEXT NOT NULL,
            entry_ticks INTEGER NOT NULL,
            stop_ticks INTEGER NOT NULL,
            current_sl_ticks INTEGER NOT NULL,
            tp1_ticks INTEGER NOT NULL,
            tp2_ticks INTEGER NOT NULL,
            tp1_fraction REAL NOT NULL,
            tp1_hit INTEGER NOT NULL DEFAULT 0 CHECK (tp1_hit IN (0, 1)),
            be_stop_ticks INTEGER,
            qty_contracts REAL NOT NULL,
            base_qty REAL NOT NULL,
            remaining_base_qty REAL NOT NULL,
            contract_multiplier REAL NOT NULL DEFAULT 1.0,
            contract_spec_json TEXT NOT NULL,
            risk_budget_usd REAL NOT NULL,
            actual_risk_usd REAL NOT NULL,
            risk_ticks INTEGER NOT NULL,
            fee_bps_taker REAL NOT NULL DEFAULT 5.0,
            fee_bps_maker REAL NOT NULL DEFAULT 2.0,
            stop_slip_bps REAL NOT NULL DEFAULT 8.0,
            gross_pnl_usd REAL NOT NULL DEFAULT 0.0,
            fees_usd REAL NOT NULL DEFAULT 0.0,
            funding_usd REAL NOT NULL DEFAULT 0.0,
            net_pnl_usd REAL NOT NULL DEFAULT 0.0,
            result_r REAL,
            mfe_r REAL NOT NULL DEFAULT 0.0,
            mae_r REAL NOT NULL DEFAULT 0.0,
            duration_sec INTEGER,
            exit_reason TEXT,
            data_quality TEXT NOT NULL DEFAULT 'OK',
            execution_quality TEXT NOT NULL DEFAULT 'SAMPLED',
            market_regime TEXT,
            config_hash TEXT NOT NULL,
            build_commit TEXT NOT NULL,
            run_id TEXT NOT NULL,
            features_json TEXT NOT NULL DEFAULT '{}',
            FOREIGN KEY (book_id) REFERENCES apc_research_books(book_id)
        );
        CREATE UNIQUE INDEX IF NOT EXISTS ux_apc_research_pos_book_symbol_open
            ON apc_research_positions(book_id, symbol)
            WHERE status = 'OPEN';
        CREATE INDEX IF NOT EXISTS idx_apc_research_pos_book_status
            ON apc_research_positions(book_id, status, entry_ts_ms DESC);

        CREATE TABLE IF NOT EXISTS apc_research_fills (
            fill_id TEXT PRIMARY KEY,
            position_id TEXT NOT NULL,
            book_id TEXT NOT NULL,
            leg TEXT NOT NULL CHECK (leg IN ('ENTRY', 'TP1', 'TP2', 'SL', 'BE', 'TIMEOUT')),
            fill_ts_ms INTEGER NOT NULL,
            fill_ticks INTEGER NOT NULL,
            fill_price REAL NOT NULL,
            base_qty REAL NOT NULL,
            fee_usd REAL NOT NULL,
            gross_pnl_usd REAL NOT NULL DEFAULT 0.0,
            net_pnl_usd REAL NOT NULL DEFAULT 0.0,
            contract_multiplier REAL NOT NULL DEFAULT 1.0,
            FOREIGN KEY (position_id) REFERENCES apc_research_positions(position_id)
        );
        CREATE INDEX IF NOT EXISTS idx_apc_research_fills_pos
            ON apc_research_fills(position_id, fill_ts_ms ASC);

        CREATE TABLE IF NOT EXISTS apc_research_signals (
            signal_id TEXT PRIMARY KEY,
            strategy_id TEXT NOT NULL CHECK (strategy_id IN ('APC', 'VEB', 'LSR')),
            strategy_version TEXT NOT NULL,
            book_id TEXT NOT NULL,
            experiment_id TEXT NOT NULL,
            root_opportunity_id TEXT,
            symbol TEXT NOT NULL,
            direction TEXT NOT NULL CHECK (direction IN ('LONG', 'SHORT')),
            reference_exchange TEXT,
            execution_exchange TEXT,
            signal_candle_ts_ms INTEGER NOT NULL,
            signal_available_ts_ms INTEGER NOT NULL,
            decision_ts_ms INTEGER NOT NULL,
            expires_ts_ms INTEGER NOT NULL,
            structural_signal INTEGER NOT NULL DEFAULT 1 CHECK (structural_signal IN (0, 1)),
            execution_data_available INTEGER NOT NULL DEFAULT 0 CHECK (execution_data_available IN (0, 1)),
            execution_eligible INTEGER NOT NULL DEFAULT 0 CHECK (execution_eligible IN (0, 1)),
            economically_feasible INTEGER NOT NULL DEFAULT 0 CHECK (economically_feasible IN (0, 1)),
            risk_eligible INTEGER NOT NULL DEFAULT 0 CHECK (risk_eligible IN (0, 1)),
            position_opened INTEGER NOT NULL DEFAULT 0 CHECK (position_opened IN (0, 1)),
            counterfactual_tracked INTEGER NOT NULL DEFAULT 0 CHECK (counterfactual_tracked IN (0, 1)),
            reject_reason TEXT,
            reference_stop_ticks INTEGER,
            reference_level_ticks INTEGER,
            entry_ticks INTEGER,
            market_regime TEXT,
            config_hash TEXT NOT NULL,
            build_commit TEXT NOT NULL,
            run_id TEXT NOT NULL,
            features_json TEXT NOT NULL DEFAULT '{}'
        );
        CREATE INDEX IF NOT EXISTS idx_apc_research_sig_strat_time
            ON apc_research_signals(strategy_id, decision_ts_ms DESC);

        CREATE TABLE IF NOT EXISTS apc_research_evaluations (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            strategy_id TEXT NOT NULL CHECK (strategy_id IN ('APC', 'VEB', 'LSR')),
            window_bucket_ts INTEGER NOT NULL,
            symbol TEXT NOT NULL,
            status TEXT NOT NULL,
            reject_reason TEXT NOT NULL DEFAULT '',
            market_regime TEXT NOT NULL DEFAULT 'UNKNOWN',
            eval_count INTEGER NOT NULL DEFAULT 1,
            UNIQUE (strategy_id, window_bucket_ts, symbol, status, reject_reason, market_regime)
        );
        CREATE INDEX IF NOT EXISTS idx_apc_research_eval_strat_bucket
            ON apc_research_evaluations(strategy_id, window_bucket_ts DESC);
        """
    )


def _migrate_invite_links_expiry(conn: sqlite3.Connection) -> None:
    cols = {str(col["name"]) for col in conn.execute("PRAGMA table_info(invite_links)").fetchall()}
    if "expires_at" not in cols:
        conn.execute("ALTER TABLE invite_links ADD COLUMN expires_at TEXT")


def _migrate_radar_events_sources_and_types(conn: sqlite3.Connection) -> None:
    """Expand radar_events CHECK constraints (new channel sources + OI_SPIKE).

    Recreates the table only when the existing definition still has the narrow
    checks; rows and indexes are carried over, so the migration is idempotent.
    """
    row = conn.execute(
        "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'radar_events'"
    ).fetchone()
    table_sql = str(row["sql"] or "") if row else ""
    if not table_sql:
        return
    if "'OI_SPIKE'" in table_sql and "'oiscreener'" in table_sql:
        return

    conn.execute("DROP INDEX IF EXISTS idx_radar_events_symbol_created")
    conn.execute("DROP INDEX IF EXISTS idx_radar_events_created")
    conn.execute("ALTER TABLE radar_events RENAME TO radar_events_legacy")
    conn.execute(
        """
        CREATE TABLE radar_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            source TEXT NOT NULL CHECK (source IN (
                'cryptoarsenal', 'skrenner', 'market', 'oiscreener',
                'binanceliquidations', 'bybitliquidations', 'scriner31'
            )),
            external_id TEXT UNIQUE,
            symbol TEXT NOT NULL,
            event_type TEXT NOT NULL CHECK (
                event_type IN (
                    'BUY_SPIKE', 'SELL_SPIKE', 'PUMP', 'DUMP',
                    'LIQUIDATION', 'VOLUME_SURGE', 'OI_SPIKE'
                )
            ),
            direction TEXT NOT NULL CHECK (direction IN ('UP', 'DOWN')),
            price REAL,
            change_pct REAL,
            spike_vol_usd REAL,
            vol_24h_usd REAL,
            window_label TEXT,
            meta_json TEXT,
            created_at TEXT NOT NULL
        )
        """
    )
    conn.execute(
        """
        INSERT INTO radar_events (
            id, source, external_id, symbol, event_type, direction,
            price, change_pct, spike_vol_usd, vol_24h_usd,
            window_label, meta_json, created_at
        )
        SELECT
            id, source, external_id, symbol, event_type, direction,
            price, change_pct, spike_vol_usd, vol_24h_usd,
            window_label, meta_json, created_at
        FROM radar_events_legacy
        """
    )
    conn.execute("DROP TABLE radar_events_legacy")
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_radar_events_symbol_created "
        "ON radar_events(symbol, created_at)"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_radar_events_created "
        "ON radar_events(created_at)"
    )


def _migrate_pending_bot_orders_statuses(conn: sqlite3.Connection) -> None:
    row = conn.execute(
        "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'pending_bot_orders'"
    ).fetchone()
    table_sql = str(row["sql"] or "") if row else ""
    if not table_sql:
        return
    legacy_cols = {
        str(col["name"])
        for col in conn.execute("PRAGMA table_info(pending_bot_orders)").fetchall()
    }

    if "'UNKNOWN'" not in table_sql:
        conn.execute("DROP INDEX IF EXISTS idx_pending_bot_orders_tg_status")
        conn.execute("ALTER TABLE pending_bot_orders RENAME TO pending_bot_orders_legacy")
        conn.execute(
            """
            CREATE TABLE pending_bot_orders (
                id TEXT PRIMARY KEY,
                telegram_id INTEGER NOT NULL,
                exchange TEXT DEFAULT 'weex',
                action TEXT NOT NULL CHECK (action IN ('OPEN', 'CLOSE')),
                symbol TEXT NOT NULL,
                side TEXT NOT NULL CHECK (side IN ('LONG', 'SHORT')),
                margin_usd REAL,
                leverage INTEGER,
                stop_loss REAL,
                take_profit REAL,
                payload_json TEXT NOT NULL DEFAULT '{}',
                status TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'CONFIRMED', 'CANCELLED', 'EXPIRED', 'UNKNOWN')),
                expires_at REAL NOT NULL,
                created_at TEXT NOT NULL
            )
            """
        )
        exchange_expr = "COALESCE(exchange, 'weex')" if "exchange" in legacy_cols else "'weex'"
        conn.execute(
            f"""
            INSERT INTO pending_bot_orders (
                id, telegram_id, exchange, action, symbol, side, margin_usd, leverage,
                stop_loss, take_profit, payload_json, status, expires_at, created_at
            )
            SELECT
                id, telegram_id, {exchange_expr}, action, symbol, side, margin_usd, leverage,
                stop_loss, take_profit, payload_json, status, expires_at, created_at
            FROM pending_bot_orders_legacy
            """
        )
        conn.execute("DROP TABLE pending_bot_orders_legacy")
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_pending_bot_orders_tg_status "
            "ON pending_bot_orders(telegram_id, status)"
        )
        legacy_cols = {
            str(col["name"])
            for col in conn.execute("PRAGMA table_info(pending_bot_orders)").fetchall()
        }

    if "exchange" not in legacy_cols:
        conn.execute("ALTER TABLE pending_bot_orders ADD COLUMN exchange TEXT DEFAULT 'weex'")

def is_user_allowed(telegram_id: int, db_path: Path | None = None) -> bool:
    with connect(db_path) as conn:
        row = conn.execute(
            "SELECT is_active FROM users_whitelist WHERE telegram_id = ?",
            (int(telegram_id),),
        ).fetchone()
    return bool(row and row["is_active"] == 1)


def allow_user(
    telegram_id: int,
    username: str | None = None,
    added_by: int | None = None,
    db_path: Path | None = None,
) -> dict[str, Any]:
    uid = int(telegram_id)
    now = utc_now_iso()
    clean_username = username.strip().lstrip("@") if isinstance(username, str) and username.strip() else None
    with connect(db_path) as conn:
        existing = conn.execute(
            "SELECT telegram_id, username FROM users_whitelist WHERE telegram_id = ?",
            (uid,),
        ).fetchone()
        if existing:
            conn.execute(
                """
                UPDATE users_whitelist
                SET is_active = 1,
                    username = COALESCE(?, username),
                    added_by = COALESCE(?, added_by)
                WHERE telegram_id = ?
                """,
                (clean_username, added_by, uid),
            )
            created = False
        else:
            conn.execute(
                """
                INSERT INTO users_whitelist (telegram_id, username, added_by, is_active, created_at)
                VALUES (?, ?, ?, 1, ?)
                """,
                (uid, clean_username, added_by, now),
            )
            created = True
        row = conn.execute(
            "SELECT telegram_id, username, added_by, is_active, created_at FROM users_whitelist WHERE telegram_id = ?",
            (uid,),
        ).fetchone()
    result = dict(row)
    result["created"] = created
    return result


def deny_user(telegram_id: int, db_path: Path | None = None) -> bool:
    uid = int(telegram_id)
    with connect(db_path) as conn:
        cur = conn.execute(
            "UPDATE users_whitelist SET is_active = 0 WHERE telegram_id = ?",
            (uid,),
        )
        return cur.rowcount > 0


def sync_user_username(telegram_id: int, username: str | None, db_path: Path | None = None) -> None:
    clean = username.strip().lstrip("@") if isinstance(username, str) and username.strip() else None
    if not clean:
        return
    with connect(db_path) as conn:
        conn.execute(
            "UPDATE users_whitelist SET username = ? WHERE telegram_id = ? AND COALESCE(username, '') != ?",
            (clean, int(telegram_id), clean),
        )


def list_active_users(db_path: Path | None = None) -> list[dict[str, Any]]:
    with connect(db_path) as conn:
        rows = conn.execute(
            """
            SELECT telegram_id, username, added_by, is_active, created_at
            FROM users_whitelist
            WHERE is_active = 1
            ORDER BY created_at ASC, telegram_id ASC
            """
        ).fetchall()
    return [dict(r) for r in rows]


def create_invite_link(
    created_by: int,
    max_uses: int = 1,
    db_path: Path | None = None,
    ttl_hours: int | None = None,
) -> dict[str, Any]:
    try:
        limit = int(max_uses)
    except (TypeError, ValueError) as exc:
        raise ValueError("Количество активаций должно быть целым числом от 1 до 1000.") from exc
    if limit < 1 or limit > 1000:
        raise ValueError("Количество активаций должно быть от 1 до 1000.")
    expires_at = None
    if ttl_hours is not None:
        try:
            hours = int(ttl_hours)
        except (TypeError, ValueError) as exc:
            raise ValueError("Срок действия должен быть целым числом часов от 1 до 8760.") from exc
        if hours < 1 or hours > 8760:
            raise ValueError("Срок действия должен быть от 1 до 8760 часов.")
        expires_at = (
            datetime.now(timezone.utc).replace(microsecond=0) + timedelta(hours=hours)
        ).isoformat()
    token = secrets.token_hex(8)
    now = utc_now_iso()
    with connect(db_path) as conn:
        conn.execute(
            """
            INSERT INTO invite_links (token, created_by, max_uses, used_count, used_by, created_at, used_at, expires_at)
            VALUES (?, ?, ?, 0, NULL, ?, NULL, ?)
            """,
            (token, int(created_by), limit, now, expires_at),
        )
        row = conn.execute(
            """
            SELECT token, created_by, max_uses, used_count, used_by, created_at, used_at, expires_at
            FROM invite_links WHERE token = ?
            """,
            (token,),
        ).fetchone()
    return dict(row)


def get_invite_link(token: str, db_path: Path | None = None) -> dict[str, Any] | None:
    clean = str(token or "").strip()
    if not clean:
        return None
    with connect(db_path) as conn:
        row = conn.execute(
            """
            SELECT token, created_by, max_uses, used_count, used_by, created_at, used_at, expires_at
            FROM invite_links WHERE token = ?
            """,
            (clean,),
        ).fetchone()
    return dict(row) if row else None


def _invite_expired(expires_at: str | None, now: datetime | None = None) -> bool:
    raw = str(expires_at or "").strip()
    if not raw:
        return False
    try:
        expires = datetime.fromisoformat(raw)
        if expires.tzinfo is None:
            expires = expires.replace(tzinfo=timezone.utc)
    except ValueError:
        return False
    current = now or datetime.now(timezone.utc)
    return current >= expires


def redeem_invite_link(
    token: str,
    telegram_id: int,
    username: str | None = None,
    db_path: Path | None = None,
) -> dict[str, Any]:
    clean = str(token or "").strip()
    if not clean:
        return {"ok": False, "reason": "not_found"}
    uid = int(telegram_id)
    now = utc_now_iso()
    clean_username = username.strip().lstrip("@") if isinstance(username, str) and username.strip() else None
    with connect(db_path) as conn:
        row = conn.execute(
            """
            SELECT token, created_by, max_uses, used_count, used_by, created_at, used_at, expires_at
            FROM invite_links WHERE token = ?
            """,
            (clean,),
        ).fetchone()
        if not row:
            return {"ok": False, "reason": "not_found"}
        if _invite_expired(row["expires_at"]):
            return {"ok": False, "reason": "expired", "expires_at": row["expires_at"]}
        if int(row["used_count"]) >= int(row["max_uses"]):
            return {"ok": False, "reason": "exhausted", "max_uses": int(row["max_uses"]), "used_count": int(row["used_count"])}

        cur = conn.execute(
            """
            UPDATE invite_links
            SET used_count = used_count + 1,
                used_by = ?,
                used_at = ?
            WHERE token = ? AND used_count < max_uses
            """,
            (uid, now, clean),
        )
        if cur.rowcount == 0:
            return {"ok": False, "reason": "exhausted"}

        existing = conn.execute(
            "SELECT telegram_id FROM users_whitelist WHERE telegram_id = ?",
            (uid,),
        ).fetchone()
        if existing:
            conn.execute(
                """
                UPDATE users_whitelist
                SET is_active = 1,
                    username = COALESCE(?, username),
                    added_by = COALESCE(?, added_by)
                WHERE telegram_id = ?
                """,
                (clean_username, row["created_by"], uid),
            )
        else:
            conn.execute(
                """
                INSERT INTO users_whitelist (telegram_id, username, added_by, is_active, created_at)
                VALUES (?, ?, ?, 1, ?)
                """,
                (uid, clean_username, row["created_by"], now),
            )

        updated = conn.execute(
            """
            SELECT token, created_by, max_uses, used_count, used_by, created_at, used_at, expires_at
            FROM invite_links WHERE token = ?
            """,
            (clean,),
        ).fetchone()
    return {
        "ok": True,
        "token": clean,
        "telegram_id": uid,
        "username": clean_username,
        "invite": dict(updated),
    }


def normalize_exchange(exchange: str) -> str:
    value = str(exchange or "").strip().lower()
    if value not in SUPPORTED_EXCHANGES:
        allowed = ", ".join(SUPPORTED_EXCHANGES)
        raise ValueError(f"Неподдерживаемая биржа. Доступны только: {allowed}.")
    return value


def _field_aad(telegram_id: int, exchange: str, field: str) -> bytes:
    return f"{int(telegram_id)}:{exchange}:{field}".encode("ascii")


def save_user_exchange_key(
    telegram_id: int,
    exchange: str,
    api_key: str,
    api_secret: str,
    passphrase: str | None = None,
    db_path: Path | None = None,
) -> dict[str, Any]:
    uid = int(telegram_id)
    ex = normalize_exchange(exchange)
    clean_key = str(api_key or "").strip()
    clean_secret = str(api_secret or "").strip()
    clean_pass = (
        None
        if ex in ("bingx", "bitunix")
        else (str(passphrase).strip() if passphrase is not None and str(passphrase).strip() else None)
    )

    if not clean_key or len(clean_key) < 4 or len(clean_key) > 512:
        raise ValueError("Укажите корректный API Key (от 4 до 512 символов).")
    if not clean_secret or len(clean_secret) < 4 or len(clean_secret) > 512:
        raise ValueError("Укажите корректный API Secret (от 4 до 512 символов).")
    if ex == "weex" and not clean_pass:
        raise ValueError("Для WEEX обязательно укажите Passphrase.")
    if clean_pass and len(clean_pass) > 512:
        raise ValueError("Passphrase не должен превышать 512 символов.")

    api_key_enc = encrypt_secret(clean_key, _field_aad(uid, ex, "api_key"))
    api_secret_enc = encrypt_secret(clean_secret, _field_aad(uid, ex, "api_secret"))
    passphrase_enc = (
        encrypt_secret(clean_pass, _field_aad(uid, ex, "passphrase"))
        if clean_pass is not None
        else None
    )
    mask = mask_api_key(clean_key)
    now = utc_now_iso()

    with connect(db_path) as conn:
        # Strictly one active exchange per user: remove any other exchange key atomically
        conn.execute(
            "DELETE FROM user_exchange_keys WHERE telegram_id = ? AND exchange != ?",
            (uid, ex),
        )
        conn.execute(
            """
            INSERT INTO user_exchange_keys (
                telegram_id, exchange, api_key_enc, api_secret_enc, passphrase_enc, key_mask, updated_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(telegram_id, exchange) DO UPDATE SET
                api_key_enc = excluded.api_key_enc,
                api_secret_enc = excluded.api_secret_enc,
                passphrase_enc = excluded.passphrase_enc,
                key_mask = excluded.key_mask,
                updated_at = excluded.updated_at
            """,
            (uid, ex, api_key_enc, api_secret_enc, passphrase_enc, mask, now),
        )

    return {
        "exchange": ex,
        "connected": True,
        "key_mask": mask,
        "has_passphrase": passphrase_enc is not None,
        "updated_at": now,
    }


def list_user_exchange_keys(telegram_id: int | str, db_path: Path | None = None) -> list[dict[str, Any]]:
    """Return status and mask for every supported exchange without exposing secrets."""
    uid = int(str(telegram_id).strip())
    with connect(db_path) as conn:
        rows = conn.execute(
            """
            SELECT *
            FROM user_exchange_keys
            WHERE telegram_id = ?
            """,
            (uid,),
        ).fetchall()
    by_exchange: dict[str, sqlite3.Row] = {}
    for row in rows:
        keys = row.keys()
        if "is_active" in keys and not row["is_active"]:
            continue
        if not str(row["api_key_enc"] or "").strip() or not str(row["api_secret_enc"] or "").strip():
            continue
        by_exchange[str(row["exchange"])] = row
    result: list[dict[str, Any]] = []
    for ex in SUPPORTED_EXCHANGES:
        row = by_exchange.get(ex)
        if row:
            result.append(
                {
                    "exchange": ex,
                    "connected": True,
                    "key_mask": row["key_mask"],
                    "has_passphrase": bool(row["passphrase_enc"] is not None),
                    "updated_at": row["updated_at"],
                }
            )
        else:
            result.append(
                {
                    "exchange": ex,
                    "connected": False,
                    "key_mask": None,
                    "has_passphrase": False,
                    "updated_at": None,
                }
            )
    return result


def get_user_active_exchange(telegram_id: int | str, db_path: Path | None = None) -> dict[str, Any] | None:
    """Return the single active exchange stored in SQLite for this user, or None."""
    uid = int(str(telegram_id).strip())
    with connect(db_path) as conn:
        rows = conn.execute(
            """
            SELECT *
            FROM user_exchange_keys
            WHERE telegram_id = ?
            ORDER BY updated_at DESC
            """,
            (uid,),
        ).fetchall()
    for row in rows:
        keys = row.keys()
        if "is_active" in keys and not row["is_active"]:
            continue
        if not str(row["api_key_enc"] or "").strip() or not str(row["api_secret_enc"] or "").strip():
            continue
        ex = str(row["exchange"] or "").strip().lower()
        if ex not in SUPPORTED_EXCHANGES:
            continue
        return {
            "exchange": ex,
            "connected": True,
            "key_mask": row["key_mask"],
            "has_passphrase": bool(row["passphrase_enc"] is not None),
            "updated_at": row["updated_at"],
            "source": "db",
        }
    return None


def get_user_exchange_credentials(
    telegram_id: int | str,
    exchange: str,
    db_path: Path | None = None,
) -> dict[str, str | None] | None:
    """Decrypt and return raw credentials for server-side exchange requests only."""
    uid = int(str(telegram_id).strip())
    ex = normalize_exchange(exchange)
    with connect(db_path) as conn:
        row = conn.execute(
            """
            SELECT *
            FROM user_exchange_keys
            WHERE telegram_id = ? AND exchange = ?
            """,
            (uid, ex),
        ).fetchone()
    if not row:
        return None
    if "is_active" in row.keys() and not row["is_active"]:
        return None
    if not str(row["api_key_enc"] or "").strip() or not str(row["api_secret_enc"] or "").strip():
        return None
    return {
        "api_key": decrypt_secret(row["api_key_enc"], _field_aad(uid, ex, "api_key")),
        "api_secret": decrypt_secret(row["api_secret_enc"], _field_aad(uid, ex, "api_secret")),
        "passphrase": (
            decrypt_secret(row["passphrase_enc"], _field_aad(uid, ex, "passphrase"))
            if row["passphrase_enc"] is not None
            else None
        ),
    }


def delete_user_exchange_key(
    telegram_id: int,
    exchange: str,
    db_path: Path | None = None,
) -> bool:
    uid = int(telegram_id)
    ex = normalize_exchange(exchange)
    with connect(db_path) as conn:
        cur = conn.execute(
            "DELETE FROM user_exchange_keys WHERE telegram_id = ? AND exchange = ?",
            (uid, ex),
        )
        return cur.rowcount > 0


def _validate_finite_float(value: Any, label: str, *, allow_zero: bool = True, allow_negative: bool = False) -> float:
    import math

    try:
        num = float(str(value).strip().replace(",", "."))
    except (ValueError, TypeError, AttributeError) as exc:
        raise ValueError(f"{label}: введите корректное число.") from exc
    if not math.isfinite(num):
        raise ValueError(f"{label}: введите конечное число.")
    if not allow_negative and num < 0:
        raise ValueError(f"{label}: значение не может быть отрицательным.")
    if not allow_zero and num == 0:
        raise ValueError(f"{label}: значение должно быть больше нуля.")
    return num


def create_manual_trade(
    telegram_id: int,
    *,
    symbol: str,
    side: str,
    pnl_usd: Any,
    margin_usd: Any,
    entry_price: Any,
    exit_price: Any,
    fee_usd: Any = 0.0,
    closed_at: str | None = None,
    db_path: Path | None = None,
) -> dict[str, Any]:
    import re

    uid = int(telegram_id)
    clean_symbol = re.sub(r"[^A-Z0-9]", "", str(symbol or "").strip().upper())
    if not clean_symbol or len(clean_symbol) > 28:
        raise ValueError("Укажите корректный тикер монеты (например, BTC или BTCUSDT).")
    clean_side = str(side or "").strip().upper()
    if clean_side not in ("LONG", "SHORT"):
        raise ValueError("Направление сделки должно быть LONG или SHORT.")

    pnl = _validate_finite_float(pnl_usd, "Результат (PnL)", allow_zero=True, allow_negative=True)
    margin = _validate_finite_float(margin_usd, "Размер позиции (маржа)", allow_zero=False, allow_negative=False)
    entry = _validate_finite_float(entry_price, "Цена входа", allow_zero=False, allow_negative=False)
    exit_p = _validate_finite_float(exit_price, "Цена выхода", allow_zero=False, allow_negative=False)
    fee = _validate_finite_float(fee_usd if fee_usd not in (None, "") else 0.0, "Комиссия", allow_zero=True, allow_negative=False)

    now = utc_now_iso()
    clean_closed_at = str(closed_at).strip() if closed_at not in (None, "") else now

    with connect(db_path) as conn:
        cur = conn.execute(
            """
            INSERT INTO manual_trades (
                telegram_id, symbol, side, pnl_usd, margin_usd, entry_price, exit_price, fee_usd, closed_at, created_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (uid, clean_symbol, clean_side, pnl, margin, entry, exit_p, fee, clean_closed_at, now),
        )
        trade_id = cur.lastrowid
        row = conn.execute(
            """
            SELECT id, telegram_id, symbol, side, pnl_usd, margin_usd, entry_price, exit_price, fee_usd, closed_at, created_at
            FROM manual_trades
            WHERE id = ?
            """,
            (trade_id,),
        ).fetchone()
    return dict(row)


def list_manual_trades(
    telegram_id: int,
    *,
    db_path: Path | None = None,
) -> list[dict[str, Any]]:
    uid = int(telegram_id)
    with connect(db_path) as conn:
        rows = conn.execute(
            """
            SELECT id, telegram_id, symbol, side, pnl_usd, margin_usd, entry_price, exit_price, fee_usd, closed_at, created_at
            FROM manual_trades
            WHERE telegram_id = ?
            ORDER BY COALESCE(closed_at, created_at) DESC, id DESC
            """,
            (uid,),
        ).fetchall()
    return [dict(r) for r in rows]


def delete_manual_trade(
    telegram_id: int,
    trade_id: int,
    db_path: Path | None = None,
) -> bool:
    uid = int(telegram_id)
    tid = int(trade_id)
    with connect(db_path) as conn:
        cur = conn.execute(
            "DELETE FROM manual_trades WHERE id = ? AND telegram_id = ?",
            (tid, uid),
        )
        return cur.rowcount > 0


def _clean_radar_symbol(raw: str) -> str:
    s = str(raw or "").strip().upper().lstrip("#$")
    s = re.sub(r"[/\-_](USDT|USDC|USD|PERP)$", "", s)
    if len(s) > 4 and s.endswith(("USDT", "USDC")):
        s = s[:-4]
    s = re.sub(r"[^A-Z0-9]", "", s)
    return s[:20]


def insert_radar_events(
    events: list[dict[str, Any]],
    db_path: Path | None = None,
) -> int:
    """Insert radar events with automatic deduplication on UNIQUE external_id."""
    if not events:
        return 0
    now = utc_now_iso()
    inserted = 0
    with connect(db_path) as conn:
        for ev in events:
            source = str(ev.get("source") or "").strip().lower()
            event_type = str(ev.get("event_type") or "").strip().upper()
            direction = str(ev.get("direction") or "").strip().upper()
            symbol = _clean_radar_symbol(ev.get("symbol", ""))
            if source not in RADAR_SOURCES or event_type not in RADAR_EVENT_TYPES or direction not in ("UP", "DOWN") or not symbol:
                continue
            external_id = str(ev.get("external_id") or "").strip() or None
            meta = ev.get("meta") if isinstance(ev.get("meta"), dict) else None
            meta_json = ev.get("meta_json")
            if meta_json is None and meta is not None:
                meta_json = json.dumps(meta, ensure_ascii=False)
            elif isinstance(meta_json, dict):
                meta_json = json.dumps(meta_json, ensure_ascii=False)
            created_at = str(ev.get("created_at") or "").strip() or now
            cur = conn.execute(
                """
                INSERT OR IGNORE INTO radar_events (
                    source, external_id, symbol, event_type, direction,
                    price, change_pct, spike_vol_usd, vol_24h_usd,
                    window_label, meta_json, created_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    source,
                    external_id,
                    symbol,
                    event_type,
                    direction,
                    ev.get("price"),
                    ev.get("change_pct"),
                    ev.get("spike_vol_usd"),
                    ev.get("vol_24h_usd"),
                    str(ev.get("window_label") or "").strip() or None,
                    meta_json,
                    created_at,
                ),
            )
            if cur.rowcount > 0:
                inserted += 1
    return inserted


def list_recent_radar_events(
    *,
    hours: float = 6.0,
    limit: int = 500,
    db_path: Path | None = None,
) -> list[dict[str, Any]]:
    cutoff = (datetime.now(timezone.utc) - timedelta(hours=max(0.5, float(hours)))).replace(microsecond=0).isoformat()
    with connect(db_path) as conn:
        rows = conn.execute(
            """
            SELECT id, source, external_id, symbol, event_type, direction,
                   price, change_pct, spike_vol_usd, vol_24h_usd,
                   window_label, meta_json, created_at
            FROM radar_events
            WHERE created_at >= ?
            ORDER BY created_at DESC, id DESC
            LIMIT ?
            """,
            (cutoff, int(limit)),
        ).fetchall()
    result: list[dict[str, Any]] = []
    for r in rows:
        item = dict(r)
        raw_meta = item.get("meta_json")
        try:
            item["meta"] = json.loads(raw_meta) if raw_meta else {}
        except (TypeError, ValueError):
            item["meta"] = {}
        result.append(item)
    return result


def prune_old_radar_events(
    *,
    keep_hours: float = 48.0,
    db_path: Path | None = None,
) -> int:
    cutoff = (datetime.now(timezone.utc) - timedelta(hours=max(6.0, float(keep_hours)))).replace(microsecond=0).isoformat()
    with connect(db_path) as conn:
        cur = conn.execute("DELETE FROM radar_events WHERE created_at < ?", (cutoff,))
        return cur.rowcount


def list_active_radar_signals(db_path: Path | None = None) -> list[dict[str, Any]]:
    with connect(db_path) as conn:
        rows = conn.execute(
            """
            SELECT id, symbol, side, entry_zone, comment, author_type, is_active, created_at
            FROM radar_signals
            WHERE is_active = 1
            ORDER BY created_at DESC, id DESC
            """
        ).fetchall()
    return [dict(r) for r in rows]


def create_radar_signal(
    *,
    symbol: str,
    side: str,
    entry_zone: str,
    comment: str = "",
    author_type: str = "admin",
    db_path: Path | None = None,
) -> dict[str, Any]:
    clean_symbol = _clean_radar_symbol(symbol)
    if not clean_symbol:
        raise ValueError("Укажите корректный тикер монеты (например, BTC или MYX).")
    clean_side = str(side or "").strip().upper()
    if clean_side not in ("LONG", "SHORT"):
        raise ValueError("Направление сигнала должно быть LONG или SHORT.")
    clean_zone = str(entry_zone or "").strip()[:120]
    if not clean_zone:
        raise ValueError("Укажите зону входа (например, $0.041–$0.043).")
    clean_comment = str(comment or "").strip()[:500]
    clean_author = str(author_type or "admin").strip().lower()
    if clean_author not in ("admin", "agent"):
        raise ValueError("author_type должен быть 'admin' или 'agent'.")
    now = utc_now_iso()
    with connect(db_path) as conn:
        cur = conn.execute(
            """
            INSERT INTO radar_signals (symbol, side, entry_zone, comment, author_type, is_active, created_at)
            VALUES (?, ?, ?, ?, ?, 1, ?)
            """,
            (clean_symbol, clean_side, clean_zone, clean_comment, clean_author, now),
        )
        sig_id = cur.lastrowid
        row = conn.execute(
            """
            SELECT id, symbol, side, entry_zone, comment, author_type, is_active, created_at
            FROM radar_signals
            WHERE id = ?
            """,
            (sig_id,),
        ).fetchone()
    return dict(row)


def deactivate_radar_signal(
    signal_id: int,
    db_path: Path | None = None,
) -> bool:
    sid = int(signal_id)
    with connect(db_path) as conn:
        cur = conn.execute(
            "UPDATE radar_signals SET is_active = 0 WHERE id = ? AND is_active = 1",
            (sid,),
        )
        return cur.rowcount > 0


# ==========================================================================
# Phase 7: Telegram Bot AI Copilot — Usage Limits, Chat History, Pending Orders
# ==========================================================================


def get_bot_timezone_offset() -> int:
    try:
        return int(os.getenv("BOT_TIMEZONE_OFFSET", "3").strip())
    except ValueError:
        return 3


def get_daily_chat_limit() -> int:
    try:
        val = int(os.getenv("DAILY_CHAT_LIMIT", "50").strip())
        return max(1, val)
    except ValueError:
        return 50


def get_bot_usage_date(
    now_ts: float | None = None,
    tz_offset_hours: int | None = None,
) -> str:
    """Return YYYY-MM-DD in the configured bot timezone (default UTC+3 / MSK) for 00:00 daily reset."""
    offset = get_bot_timezone_offset() if tz_offset_hours is None else int(tz_offset_hours)
    tz = timezone(timedelta(hours=offset))
    dt = datetime.now(tz) if now_ts is None else datetime.fromtimestamp(float(now_ts), tz=tz)
    return dt.strftime("%Y-%m-%d")


def get_user_ai_usage(
    telegram_id: int,
    *,
    now_ts: float | None = None,
    tz_offset_hours: int | None = None,
    daily_limit: int | None = None,
    db_path: Path | None = None,
) -> dict[str, Any]:
    uid = int(telegram_id)
    usage_date = get_bot_usage_date(now_ts=now_ts, tz_offset_hours=tz_offset_hours)
    limit = get_daily_chat_limit() if daily_limit is None else max(1, int(daily_limit))
    is_admin = uid in get_admin_ids()
    with connect(db_path) as conn:
        row = conn.execute(
            "SELECT requests_count, last_request_ts FROM user_ai_usage WHERE telegram_id = ? AND usage_date = ?",
            (uid, usage_date),
        ).fetchone()
    used = int(row["requests_count"]) if row else 0
    last_ts = float(row["last_request_ts"]) if row else 0.0
    return {
        "telegram_id": uid,
        "usage_date": usage_date,
        "used": used,
        "limit": limit,
        "remaining": None if is_admin else max(0, limit - used),
        "last_request_ts": last_ts,
        "is_admin": is_admin,
    }


def check_and_consume_bot_quota(
    telegram_id: int,
    *,
    now_ts: float | None = None,
    min_interval_sec: float = 5.0,
    tz_offset_hours: int | None = None,
    daily_limit: int | None = None,
    db_path: Path | None = None,
) -> dict[str, Any]:
    """
    Enforce anti-spam cooldown (5s) and daily request limit (50/day, reset at 00:00 local TZ).
    Admins (ADMIN_TELEGRAM_IDS) have unlimited daily quota.
    """
    uid = int(telegram_id)
    ts = datetime.now(timezone.utc).timestamp() if now_ts is None else float(now_ts)
    usage_date = get_bot_usage_date(now_ts=ts, tz_offset_hours=tz_offset_hours)
    limit = get_daily_chat_limit() if daily_limit is None else max(1, int(daily_limit))
    is_admin = uid in get_admin_ids()

    with connect(db_path) as conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            "SELECT requests_count, last_request_ts FROM user_ai_usage WHERE telegram_id = ? AND usage_date = ?",
            (uid, usage_date),
        ).fetchone()
        used = int(row["requests_count"]) if row else 0
        last_ts = float(row["last_request_ts"]) if row else 0.0

        if not is_admin:
            # Check last request across today (and any previous day if right after midnight)
            if last_ts <= 0:
                prev = conn.execute(
                    "SELECT MAX(last_request_ts) AS mx FROM user_ai_usage WHERE telegram_id = ?",
                    (uid,),
                ).fetchone()
                last_ts = float(prev["mx"] or 0.0) if prev else 0.0
            elapsed = ts - last_ts
            if last_ts > 0 and elapsed < float(min_interval_sec):
                wait_sec = max(1, int(round(float(min_interval_sec) - elapsed + 0.49)))
                return {
                    "allowed": False,
                    "reason": "cooldown",
                    "wait_seconds": wait_sec,
                    "used": used,
                    "limit": limit,
                    "remaining": max(0, limit - used),
                    "usage_date": usage_date,
                    "is_admin": False,
                }
            if used >= limit:
                return {
                    "allowed": False,
                    "reason": "daily_limit",
                    "wait_seconds": 0,
                    "used": used,
                    "limit": limit,
                    "remaining": 0,
                    "usage_date": usage_date,
                    "is_admin": False,
                }

        new_used = used + 1
        conn.execute(
            """
            INSERT INTO user_ai_usage (telegram_id, usage_date, requests_count, last_request_ts)
            VALUES (?, ?, 1, ?)
            ON CONFLICT(telegram_id, usage_date) DO UPDATE SET
                requests_count = user_ai_usage.requests_count + 1,
                last_request_ts = excluded.last_request_ts
            """,
            (uid, usage_date, ts),
        )
        return {
            "allowed": True,
            "reason": None,
            "wait_seconds": 0,
            "used": new_used,
            "limit": limit,
            "remaining": None if is_admin else max(0, limit - new_used),
            "usage_date": usage_date,
            "is_admin": is_admin,
        }


def append_bot_chat_message(
    telegram_id: int,
    role: str,
    content: str,
    *,
    db_path: Path | None = None,
) -> int:
    uid = int(telegram_id)
    clean_role = str(role or "").strip().lower()
    if clean_role not in ("user", "assistant"):
        raise ValueError("role must be 'user' or 'assistant'")
    clean_content = str(content or "").strip()[:4000]
    if not clean_content:
        return 0
    now = utc_now_iso()
    with connect(db_path) as conn:
        cur = conn.execute(
            "INSERT INTO bot_chat_history (telegram_id, role, content, created_at) VALUES (?, ?, ?, ?)",
            (uid, clean_role, clean_content, now),
        )
        return int(cur.lastrowid or 0)


def list_bot_chat_history(
    telegram_id: int,
    *,
    limit: int = 6,
    db_path: Path | None = None,
) -> list[dict[str, str]]:
    uid = int(telegram_id)
    with connect(db_path) as conn:
        rows = conn.execute(
            """
            SELECT role, content
            FROM bot_chat_history
            WHERE telegram_id = ?
            ORDER BY id DESC
            LIMIT ?
            """,
            (uid, max(1, int(limit))),
        ).fetchall()
    return [{"role": r["role"], "content": r["content"]} for r in reversed(rows)]


def clear_bot_chat_history(
    telegram_id: int,
    *,
    db_path: Path | None = None,
) -> int:
    uid = int(telegram_id)
    with connect(db_path) as conn:
        cur = conn.execute("DELETE FROM bot_chat_history WHERE telegram_id = ?", (uid,))
        return cur.rowcount


_CHAT_HISTORY_MODES = ("learning", "chart", "news")
_CHAT_HISTORY_TTL_HOURS = 30
_CHAT_HISTORY_LIMIT = 40
_CHAT_HISTORY_PREVIEW_MAX_BYTES = 120 * 1024


def _validate_chat_history_mode(mode: str | None, *, allow_none: bool = False) -> str | None:
    if mode is None and allow_none:
        return None
    clean = str(mode or "").strip().lower()
    if clean not in _CHAT_HISTORY_MODES:
        raise ValueError("mode must be learning, chart, or news")
    return clean


def append_chat_history_message(
    telegram_id: int,
    mode: str,
    role: str,
    text: str,
    *,
    meta: dict[str, Any] | None = None,
    image_preview: bytes | None = None,
    ttl_hours: float = 30,
    db_path: Path | None = None,
) -> int:
    uid = int(telegram_id)
    if uid <= 0:
        raise ValueError("telegram_id must be positive")
    clean_mode = _validate_chat_history_mode(mode)
    clean_role = str(role or "").strip().lower()
    if clean_role not in ("user", "assistant"):
        raise ValueError("role must be user or assistant")
    clean_text = str(text or "").strip()[:12000]
    if not clean_text:
        return 0
    preview = bytes(image_preview) if image_preview is not None else None
    if preview is not None and (len(preview) > _CHAT_HISTORY_PREVIEW_MAX_BYTES or not preview.startswith(b"\xff\xd8\xff")):
        preview = None
    safe_meta = meta if isinstance(meta, dict) else {}
    meta_json = json.dumps(safe_meta, ensure_ascii=False, separators=(",", ":"))
    if len(meta_json) > 12000:
        meta_json = "{}"
    now_dt = datetime.now(timezone.utc).replace(microsecond=0)
    now = now_dt.isoformat()
    expires = (now_dt + timedelta(hours=max(0.01, float(ttl_hours)))).isoformat()
    with connect(db_path) as conn:
        conn.execute("DELETE FROM user_chat_history WHERE expires_at <= ?", (now,))
        cur = conn.execute(
            """INSERT INTO user_chat_history
               (telegram_id, mode, role, text, meta_json, image_preview, created_at, expires_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
            (uid, clean_mode, clean_role, clean_text, meta_json, preview, now, expires),
        )
        conn.execute(
            """DELETE FROM user_chat_history WHERE telegram_id=? AND mode=? AND id NOT IN
               (SELECT id FROM user_chat_history WHERE telegram_id=? AND mode=? ORDER BY id DESC LIMIT ?)""",
            (uid, clean_mode, uid, clean_mode, _CHAT_HISTORY_LIMIT),
        )
        return int(cur.lastrowid or 0)


def get_chat_history(telegram_id: int, mode: str | None = None, *, db_path: Path | None = None) -> list[dict[str, Any]]:
    uid = int(telegram_id)
    clean_mode = _validate_chat_history_mode(mode, allow_none=True)
    now = utc_now_iso()
    with connect(db_path) as conn:
        conn.execute("DELETE FROM user_chat_history WHERE expires_at <= ?", (now,))
        sql = "SELECT id, telegram_id, mode, role, text, meta_json, created_at, expires_at FROM user_chat_history WHERE telegram_id=?"
        params: list[Any] = [uid]
        if clean_mode:
            sql += " AND mode=?"
            params.append(clean_mode)
        sql += " ORDER BY created_at, id"
        rows = conn.execute(sql, params).fetchall()
    results = []
    for row in rows:
        try:
            metadata = json.loads(row["meta_json"] or "{}")
        except (TypeError, ValueError):
            metadata = {}
        results.append({"id": row["id"], "telegram_id": row["telegram_id"], "mode": row["mode"],
                        "role": row["role"], "text": row["text"], "meta": metadata,
                        "created_at": row["created_at"], "expires_at": row["expires_at"]})
    return results


def clear_chat_history(telegram_id: int, mode: str | None = None, *, db_path: Path | None = None) -> int:
    uid = int(telegram_id)
    clean_mode = _validate_chat_history_mode(mode, allow_none=True)
    with connect(db_path) as conn:
        if clean_mode:
            cur = conn.execute("DELETE FROM user_chat_history WHERE telegram_id=? AND mode=?", (uid, clean_mode))
        else:
            cur = conn.execute("DELETE FROM user_chat_history WHERE telegram_id=?", (uid,))
        return cur.rowcount


def cleanup_expired_chat_history(*, db_path: Path | None = None) -> int:
    now = utc_now_iso()
    with connect(db_path) as conn:
        cur = conn.execute("DELETE FROM user_chat_history WHERE expires_at <= ?", (now,))
        return cur.rowcount


def create_pending_bot_order(
    *,
    order_id: str,
    telegram_id: int,
    action: str,
    symbol: str,
    exchange: str | None = None,
    side: str,
    margin_usd: float | None = None,
    leverage: int | None = None,
    stop_loss: float | None = None,
    take_profit: float | None = None,
    payload: dict[str, Any] | None = None,
    ttl_seconds: float = 300.0,
    now_ts: float | None = None,
    db_path: Path | None = None,
) -> dict[str, Any]:
    uid = int(telegram_id)
    clean_action = str(action or "").strip().upper()
    if clean_action not in ("OPEN", "CLOSE"):
        raise ValueError("action must be 'OPEN' or 'CLOSE'")
    clean_side = str(side or "").strip().upper()
    if clean_side not in ("LONG", "SHORT"):
        raise ValueError("side must be 'LONG' or 'SHORT'")
    clean_symbol = str(symbol or "").strip().upper()
    if not clean_symbol:
        raise ValueError("symbol is required")
    clean_exchange = str(exchange or "").strip().lower() or None
    if clean_exchange is not None and clean_exchange not in SUPPORTED_EXCHANGES:
        raise ValueError("Неподдерживаемая биржа для черновика ордера.")
    ts = datetime.now(timezone.utc).timestamp() if now_ts is None else float(now_ts)
    expires_at = ts + max(10.0, float(ttl_seconds))
    now_iso = utc_now_iso()
    payload_json = json.dumps(payload or {}, ensure_ascii=False)

    with connect(db_path) as conn:
        conn.execute(
            """
            INSERT INTO pending_bot_orders (
                id, telegram_id, exchange, action, symbol, side, margin_usd, leverage,
                stop_loss, take_profit, payload_json, status, expires_at, created_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'PENDING', ?, ?)
            """,
            (
                str(order_id),
                uid,
                clean_exchange,
                clean_action,
                clean_symbol,
                clean_side,
                margin_usd,
                leverage,
                stop_loss,
                take_profit,
                payload_json,
                expires_at,
                now_iso,
            ),
        )
        row = conn.execute("SELECT * FROM pending_bot_orders WHERE id = ?", (str(order_id),)).fetchone()
    return _decode_pending_order(dict(row))


def _decode_pending_order(row: dict[str, Any]) -> dict[str, Any]:
    try:
        row["payload"] = json.loads(row.get("payload_json") or "{}")
    except (TypeError, ValueError):
        row["payload"] = {}
    return row


def get_pending_bot_order(
    order_id: str,
    *,
    db_path: Path | None = None,
) -> dict[str, Any] | None:
    with connect(db_path) as conn:
        row = conn.execute("SELECT * FROM pending_bot_orders WHERE id = ?", (str(order_id),)).fetchone()
    return _decode_pending_order(dict(row)) if row else None


def update_pending_bot_order_status(
    order_id: str,
    new_status: str,
    *,
    expected_status: str | None = "PENDING",
    db_path: Path | None = None,
) -> bool:
    clean_status = str(new_status or "").strip().upper()
    if clean_status not in ("PENDING", "CONFIRMED", "CANCELLED", "EXPIRED", "UNKNOWN"):
        raise ValueError("Invalid order status")
    with connect(db_path) as conn:
        if expected_status:
            cur = conn.execute(
                "UPDATE pending_bot_orders SET status = ? WHERE id = ? AND status = ?",
                (clean_status, str(order_id), str(expected_status).upper()),
            )
        else:
            cur = conn.execute(
                "UPDATE pending_bot_orders SET status = ? WHERE id = ?",
                (clean_status, str(order_id)),
            )
        return cur.rowcount > 0


# ---------------------------------------------------------------------------
# System settings (active image model & admin config)
# ---------------------------------------------------------------------------

def is_admin(telegram_id: int | str) -> bool:
    try:
        return int(str(telegram_id).strip()) in get_admin_ids()
    except (TypeError, ValueError):
        return False


DEFAULT_CHART_RENDER_MODE = "ai_sketch"
CHART_RENDER_MODES = ("ai_sketch", "deterministic")


def normalize_chart_render_mode(raw: str | None) -> str:
    val = str(raw or "").strip().lower()
    if val in ("deterministic", "exact", "blueprint", "pillow"):
        return "deterministic"
    return DEFAULT_CHART_RENDER_MODE


def get_user_chart_render_mode(telegram_id: int | str, *, db_path: Path | None = None) -> str:
    try:
        uid = int(str(telegram_id).strip())
    except (TypeError, ValueError):
        return DEFAULT_CHART_RENDER_MODE
    saved = get_system_setting(f"user:{uid}:chart_render_mode", default=None, db_path=db_path)
    return normalize_chart_render_mode(saved)


def set_user_chart_render_mode(
    telegram_id: int | str,
    mode: str,
    *,
    db_path: Path | None = None,
) -> dict[str, str]:
    uid = int(str(telegram_id).strip())
    clean = str(mode or "").strip().lower()
    if clean not in CHART_RENDER_MODES:
        raise ValueError("Некорректный режим отрисовки графика (допустимо: ai_sketch или deterministic).")
    return set_system_setting(f"user:{uid}:chart_render_mode", clean, db_path=db_path)


def get_system_setting(key: str, default: str | None = None, *, db_path: Path | None = None) -> str | None:
    clean_key = str(key or "").strip()
    if not clean_key:
        return default
    try:
        with connect(db_path) as conn:
            row = conn.execute("SELECT value FROM system_settings WHERE key = ?", (clean_key,)).fetchone()
        if row and row["value"] is not None:
            return str(row["value"])
    except sqlite3.OperationalError:
        # Table may not exist yet in lightweight unit tests before init_db()
        return default
    return default


def set_system_setting(key: str, value: str, *, db_path: Path | None = None) -> dict[str, str]:
    clean_key = str(key or "").strip()
    clean_val = str(value or "").strip()
    if not clean_key or not clean_val:
        raise ValueError("Ключ и значение настройки не могут быть пустыми.")
    now = utc_now_iso()
    with connect(db_path) as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS system_settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            INSERT INTO system_settings (key, value, updated_at)
            VALUES (?, ?, ?)
            ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at
            """,
            (clean_key, clean_val, now),
        )
    return {"key": clean_key, "value": clean_val, "updated_at": now}


def get_active_image_model(*, db_path: Path | None = None) -> str:
    """Return active image model: SQLite system_settings -> .env IMAGE_MODEL -> 'gpt-image-2.5-flare'."""
    saved = get_system_setting("image_model", default=None, db_path=db_path)
    if saved and saved.strip():
        return saved.strip()
    env_val = os.getenv("IMAGE_MODEL", "").strip()
    if env_val:
        return env_val
    return DEFAULT_IMAGE_MODEL


def set_active_image_model(model_name: str, *, db_path: Path | None = None) -> dict[str, str]:
    clean = str(model_name or "").strip()
    if not clean or len(clean) > 120 or not re.fullmatch(r"[A-Za-z0-9._:/-]+", clean):
        raise ValueError("Некорректное имя модели изображения.")
    return set_system_setting("image_model", clean, db_path=db_path)
