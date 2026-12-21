"""APC shadow-mode orchestrator: radar ingestion, signal evaluation, virtual trade management."""
from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from decimal import Decimal
import hashlib
import inspect
import json
import logging
import math
import os
import re
import sqlite3
import threading
import time
from types import SimpleNamespace
from typing import Any, Callable, Iterable, Mapping, Optional
import uuid

from backend import db

from . import market_data as market_data_mod
from .barrier_tracker import MarketStreamKey, TrajectoryKind
from .sampling import (
    SamplingCohort,
    StopModelVersion,
    build_causal_entry_anchor,
    build_impulse_hypothesis_id,
    build_root_opportunity_id,
    compute_e0_stop_ticks,
    compute_e1_stop_ticks,
)
from .engine import (
    APC_VERSION,
    SIGNAL_MODEL_VERSION,
    Config,
    Event,
    ExitStage,
    ExitState,
    Quote,
    Signal,
    advance_exit_stage,
    analyze,
    calculate_blended_pnl,
    ceil_bps_ticks,
    check_exit,
    normalize_direction,
    price_to_ticks,
    ticks_to_price,
)
from .market_data import (
    ContractMeta,
    MarketDataError,
    REJECT_INVALID_EXECUTION_QUOTE,
    REJECT_STALE_EXECUTION_QUOTE,
    RawCandle,
    SYNC_OK,
    SynchronizedQuoteResult,
    TS_RELIABLE,
    TS_SOURCE_EXCHANGE_EVENT,
    TS_SOURCE_LOCAL_RECEIVE,
    TS_UNKNOWN,
    VenueQuoteSnapshot,
    reevaluate_synchronized_quote_at,
)
from .effective_config import resolve_build_commit
from .lifecycle import (
    APCCandidateRecord,
    CANDIDATE_POLICY_VERSION,
    CandidateState,
    EXECUTION_POLICY_VERSION,
    FILL_MODEL_VERSION,
    LifecycleConfig,
    RISK_MODEL_VERSION,
    TEMPORARY_EXECUTION_REASONS,
    TERMINAL_CANDIDATE_STATES,
    VenueExecutionCandidate,
    advance_candidate_on_candles,
    build_impulse_hypotheses,
    check_irreversible_pullback_break,
    classify_execution_retry,
    compute_config_hash,
    evaluate_venue_execution,
    get_confirmation_close_ts,
    select_best_execution_venue,
)
from . import storage
from .accounting_invariants import (
    ACCOUNTING_INTEGRITY_ERROR,
    AccountingIntegrityError,
    validate_trade_accounting,
    verify_trade_record_accounting,
)
from .diagnostics import (
    CHECK_FAIL,
    CHECK_PASS,
    FUNNEL_STAGE_KEYS,
    aggregate_monitoring_journal,
    build_diagnostic_report,
    merge_stage_flags,
    update_candidate_stage_flags,
)

logger = logging.getLogger("backend.apc.runner")

IGNORED_EVENT_TYPES = frozenset({
    "WHALE_TRANSFER",
    "EXCHANGE_DEPOSIT",
    "EXCHANGE_WITHDRAWAL",
})
SUPPORTED_EVENT_TYPES = frozenset({
    # Radar market events
    "PUMP",
    "DUMP",
    "VOLUME_SURGE",
    # Radar channel spikes (fast trigger only when window <= 180s)
    "BUY_SPIKE",
    "SELL_SPIKE",
    # Standard APC event types
    "PRICE_IMPULSE_UP",
    "PRICE_IMPULSE_DOWN",
    "VOLUME_SPIKE",
    "AGGRESSIVE_BUY",
    "AGGRESSIVE_SELL",
    "LARGE_BUY",
    "LARGE_SELL",
})
_QUOTES = ("USDT", "USDC", "USD")
# Radar trigger/context policy.
_FAST_PRICE_WINDOW_MAX_SEC = 300
_FAST_SPIKE_WINDOW_MAX_SEC = 180
_CONTEXT_WINDOW_SEC = 900
_TAKER_WINDOW_SEC = 600
_OI_SPIKE_WINDOW_SEC = 900
_APC_API_ERROR_REASONS = frozenset(
    {
        "EXCHANGE_HTTP_ERROR",
        "MISSING_BID_ASK",
        "REFERENCE_CONTINUITY_BROKEN",
    }
)
_APC_MAPPING_ERROR_REASONS = frozenset(
    {
        "INVALID_SYMBOL_MAPPING",
        "INVALID_PRICE_SCALE",
        "SYMBOL_NOT_FOUND",
        "MISSING_CONTRACT_SPEC",
    }
)


def _count_evaluated_hypotheses(raw: Any) -> int:
    try:
        items = json.loads(raw or "[]") if isinstance(raw, str) else raw
    except (TypeError, ValueError):
        return 0
    if not isinstance(items, list):
        return 0
    count = 0
    for item in items:
        if not isinstance(item, Mapping):
            continue
        status = str(item.get("status") or "PENDING_CLOSE")
        if status not in ("", "PENDING_CLOSE"):
            count += 1
    return count


_CONTEXT_EVENT_TYPES = frozenset({"BUY_SPIKE", "SELL_SPIKE", "LIQUIDATION", "OI_SPIKE"})
_RETRYABLE_REJECT_REASONS = frozenset({
    "EVENT_CANDLE_MISMATCH",
    "NO_CONFIRMATION",
    "LOW_CONFIRMATION_VOLUME",
    "INVALID_PULLBACK",
    "PULLBACK_OUT_OF_RANGE",
    "LOW_RELATIVE_VOLUME",
    "WEAK_IMPULSE_BODY",
    "NO_BREAKOUT",
    "IMPULSE_OUT_OF_RANGE",
})
_DECISION_PROGRESS = {
    "EVENT_CANDLE_MISMATCH": 0,
    "ATR_OUT_OF_RANGE": 1,
    "INVALID_ATR": 1,
    "INVALID_BASE_VOLUME": 1,
    "LOW_RELATIVE_VOLUME": 1,
    "WEAK_IMPULSE_BODY": 1,
    "IMPULSE_OUT_OF_RANGE": 1,
    "INVALID_IMPULSE": 1,
    "DIRECTION_CONFLICT": 1,
    "NO_BREAKOUT": 1,
    "INVALID_PULLBACK": 2,
    "PULLBACK_OUT_OF_RANGE": 2,
    "EXCESS_PULLBACK_VOLUME": 2,
    "LOW_CONFIRMATION_VOLUME": 3,
    "NO_CONFIRMATION": 3,
    "INVALID_PRICE": 4,
    "ENTRY_TOO_FAR": 4,
    "INVALID_STOP": 4,
    "STOP_OUT_OF_RANGE": 4,
    "STOP_DOMINATED_BY_FRICTION": 4,
    "TARGET_TOO_FAR": 4,
    "INSUFFICIENT_NET_RR": 4,
    "INVALID_TARGET": 4,
    "SCORE_BELOW_MIN_EXECUTION": 6,
}


def _env_float(name: str, default: float) -> float:
    raw = str(os.getenv(name) or "").strip()
    if not raw:
        return float(default)
    try:
        value = float(raw)
    except (TypeError, ValueError):
        return float(default)
    return value if math.isfinite(value) else float(default)


def _env_bool(name: str, default: bool) -> bool:
    raw = str(os.getenv(name) or "").strip().lower()
    if raw in ("1", "true", "yes", "on"):
        return True
    if raw in ("0", "false", "no", "off"):
        return False
    return bool(default)


def _call_with_supported_kwargs(method: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
    """Call a provider method while tolerating minimal test fakes/older signatures."""
    try:
        signature = inspect.signature(method)
    except (TypeError, ValueError):
        return method(*args, **kwargs)
    parameters = signature.parameters
    if any(p.kind == inspect.Parameter.VAR_KEYWORD for p in parameters.values()):
        return method(*args, **kwargs)
    filtered = {key: value for key, value in kwargs.items() if key in parameters}
    return method(*args, **filtered)


def _env_int(name: str, default: int) -> int:
    raw = str(os.getenv(name) or "").strip()
    if not raw:
        return int(default)
    try:
        return int(raw)
    except (TypeError, ValueError):
        try:
            value = float(raw)
        except (TypeError, ValueError):
            return int(default)
        return int(value) if math.isfinite(value) else int(default)


def _runner_default_engine_config() -> Config:
    return replace(
        Config(),
        max_spread_pct=0.04,
        max_atr_pct=2.20,
        max_stop_pct=3.20,
        max_entry_deviation_pct=0.25,
        event_grace_sec=185,
        entry_ttl_sec=30,
        max_quote_age_sec=5,
        max_position_sec=1200,
    )


@dataclass
class RunnerConfig:
    engine_config: Config = field(default_factory=_runner_default_engine_config)
    paper_equity_usd: float = 1000.0
    risk_per_trade_pct: float = 0.25
    max_leverage: float = 3.0
    max_daily_loss_pct: float = 1.50
    # Legacy explicit override. None means "use the SHADOW default below".
    max_open_positions: Optional[int] = None
    max_positions_per_asset: int = 1
    shadow_max_open_positions: int = 8
    live_max_open_positions: int = 2
    # Legacy explicit override (None = shadow_max_trades_per_day).
    max_trades_per_day: Optional[int] = None
    shadow_max_trades_per_day: int = 50
    max_consecutive_losses: int = 3
    cooldown_sec: int = 900
    cooldown_after_loss_sec: int = 1800
    cooldown_after_loss_streak_sec: int = 7200
    min_vol_24h_usd: float = 15_000_000.0
    max_abs_funding_pct: float = 0.05
    btc_max_adverse_5m_pct: float = 0.35
    preferred_exchanges: tuple[str, ...] = ("bingx", "bitunix", "weex")
    reference_exchanges: tuple[str, ...] = ("binance", "bybit")
    max_venue_desync_pct: float = 0.08
    max_reference_quote_age_ms: int = 2000
    max_execution_quote_age_ms: int = 1500
    max_quote_skew_ms: int = 1000
    require_reliable_quote_timestamps: bool = False
    htf_wall_tp1_ratio: float = 0.85
    btc_shock_5m_pct: float = 0.90
    btc_shock_1m_range_pct: float = 0.50
    btc_shock_cooldown_sec: int = 300
    fast_scan_interval_sec: int = 10
    fast_scan_min_move_pct: float = 1.20
    poll_interval_sec: float = 2.0
    trade_timeout_sec: int = 1200
    # APC v1.2.3 candidate lifecycle / execution policy.
    max_event_age_for_registration_sec: int = 180
    candidate_ttl_sec: int = 420
    candidate_reevaluate_on_close: bool = True
    candidate_persist_enabled: bool = True
    candidate_merge_events: bool = True
    min_closed_candles: int = 30
    execution_retry_enabled: bool = True
    execution_retry_interval_ms: int = 2000
    execution_max_attempts: int = 10
    reference_switch_policy: str = "STRICT_INVALIDATE"
    max_candidates_per_step: int = 16
    position_poll_sla_sec: float = 1.5
    venue_allocated_equity_usd: Optional[dict[str, float]] = None

    def __post_init__(self) -> None:
        # Keep the engine timeout and the runner timeout in sync.
        if int(self.engine_config.max_position_sec) != int(self.trade_timeout_sec):
            self.engine_config = replace(
                self.engine_config, max_position_sec=int(self.trade_timeout_sec)
            )

    def effective_max_open_positions(self, *, live: bool = False) -> int:
        if self.max_open_positions is not None:
            return max(1, int(self.max_open_positions))
        return max(
            1,
            int(self.live_max_open_positions if live else self.shadow_max_open_positions),
        )

    def effective_max_trades_per_day(self) -> int:
        if self.max_trades_per_day is not None:
            return max(1, int(self.max_trades_per_day))
        return max(1, int(self.shadow_max_trades_per_day))

    @classmethod
    def from_env(cls) -> "RunnerConfig":
        base = Config()
        legacy_fee_bps = _env_float("APC_FEE_BPS_PER_SIDE", base.fee_bps_per_side)
        trade_timeout_sec = _env_int("APC_TRADE_TIMEOUT_SEC", 1200)
        engine_config = replace(
            base,
            min_atr_pct=_env_float("APC_MIN_ATR_PCT", base.min_atr_pct),
            max_atr_pct=_env_float("APC_MAX_ATR_PCT", 2.20),
            min_stop_pct=_env_float("APC_MIN_STOP_PCT", base.min_stop_pct),
            max_stop_pct=_env_float("APC_MAX_STOP_PCT", base.max_stop_pct),
            max_entry_deviation_pct=_env_float("APC_MAX_ENTRY_DEVIATION_PCT", 0.25),
            event_grace_sec=_env_int("APC_EVENT_GRACE_SEC", 185),
            fee_bps_per_side=legacy_fee_bps,
            slippage_ticks=_env_int("APC_SLIPPAGE_TICKS", base.slippage_ticks),
            max_quote_age_sec=_env_int("APC_MAX_QUOTE_AGE_SEC", 5),
            entry_ttl_sec=_env_int("APC_ENTRY_TTL_SEC", 30),
            max_spread_pct=_env_float("APC_MAX_SPREAD_PCT", base.max_spread_pct),
            min_stop_to_friction_ratio=_env_float(
                "APC_MIN_STOP_TO_FRICTION_RATIO", base.min_stop_to_friction_ratio
            ),
            taker_fee_bps=_env_float("APC_TAKER_FEE_BPS", legacy_fee_bps),
            maker_fee_bps=_env_float("APC_MAKER_FEE_BPS", base.maker_fee_bps),
            entry_slip_bps=_env_float("APC_ENTRY_SLIP_BPS", base.entry_slip_bps),
            stop_slip_bps=_env_float("APC_STOP_SLIP_BPS", base.stop_slip_bps),
            confirm_min_clv=_env_float("APC_CONFIRM_MIN_CLV", base.confirm_min_clv),
            tp1_r=_env_float("APC_TP1_R", base.tp1_r),
            be_trigger_r=_env_float("APC_BE_TRIGGER_R", base.be_trigger_r),
            tp2_r=_env_float("APC_TP2_R", base.tp2_r),
            stage1_sl_retain_d_ratio=_env_float(
                "APC_STAGE1_SL_RETAIN_D_RATIO", base.stage1_sl_retain_d_ratio
            ),
            min_execution_score=_env_int(
                "APC_MIN_EXECUTION_SCORE", base.min_execution_score
            ),
            risk_pct_grade_b=_env_float("APC_RISK_PCT_GRADE_B", base.risk_pct_grade_b),
            risk_pct_grade_a=_env_float("APC_RISK_PCT_GRADE_A", base.risk_pct_grade_a),
            risk_pct_grade_a_plus=_env_float(
                "APC_RISK_PCT_GRADE_A_PLUS", base.risk_pct_grade_a_plus
            ),
            max_position_sec=trade_timeout_sec,
        )
        legacy_open_raw = str(os.getenv("APC_MAX_OPEN_POSITIONS") or "").strip()
        shadow_open_raw = str(
            os.getenv("APC_SHADOW_MAX_OPEN_POSITIONS") or ""
        ).strip()
        legacy_open_override: Optional[int] = None
        if legacy_open_raw and not shadow_open_raw:
            legacy_open_override = _env_int("APC_MAX_OPEN_POSITIONS", 1)
        shadow_max_open = _env_int("APC_SHADOW_MAX_OPEN_POSITIONS", 8)
        live_max_open = _env_int("APC_LIVE_MAX_OPEN_POSITIONS", 2)

        legacy_trades_raw = str(os.getenv("APC_MAX_TRADES_PER_DAY") or "").strip()
        shadow_trades_raw = str(
            os.getenv("APC_SHADOW_MAX_TRADES_PER_DAY") or ""
        ).strip()
        legacy_trades_override: Optional[int] = None
        if legacy_trades_raw and not shadow_trades_raw:
            legacy_trades_override = _env_int("APC_MAX_TRADES_PER_DAY", 10)
        shadow_max_trades = _env_int("APC_SHADOW_MAX_TRADES_PER_DAY", 50)

        reference_raw = os.getenv("APC_REFERENCE_EXCHANGES")
        if reference_raw is None:
            reference_exchanges: tuple[str, ...] = ("binance", "bybit")
        else:
            ref_clean = str(reference_raw).strip().lower()
            if ref_clean in ("", "none", "off"):
                reference_exchanges = ()
            else:
                reference_exchanges = tuple(
                    part.strip().lower()
                    for part in ref_clean.split(",")
                    if part.strip() and part.strip().lower() not in ("none", "off")
                )

        switch_policy = (
            str(os.getenv("APC_REFERENCE_SWITCH_POLICY") or "STRICT_INVALIDATE")
            .strip()
            .upper()
        )
        if switch_policy not in ("STRICT_INVALIDATE", "REBUILD_FULL_WINDOW"):
            switch_policy = "STRICT_INVALIDATE"

        return cls(
            engine_config=engine_config,
            paper_equity_usd=_env_float("APC_PAPER_EQUITY_USD", 1000.0),
            max_open_positions=legacy_open_override,
            shadow_max_open_positions=shadow_max_open,
            live_max_open_positions=live_max_open,
            max_trades_per_day=legacy_trades_override,
            shadow_max_trades_per_day=shadow_max_trades,
            poll_interval_sec=_env_float("APC_POLL_INTERVAL_SEC", 2.0),
            trade_timeout_sec=trade_timeout_sec,
            min_vol_24h_usd=_env_float("APC_MIN_VOL_24H_USD", 15_000_000.0),
            max_abs_funding_pct=_env_float("APC_MAX_ABS_FUNDING_PCT", 0.05),
            btc_max_adverse_5m_pct=_env_float("APC_BTC_MAX_ADVERSE_5M_PCT", 0.35),
            reference_exchanges=reference_exchanges,
            max_venue_desync_pct=_env_float("APC_MAX_VENUE_DESYNC_PCT", 0.08),
            max_reference_quote_age_ms=_env_int(
                "APC_MAX_REFERENCE_QUOTE_AGE_MS", 2000
            ),
            max_execution_quote_age_ms=_env_int(
                "APC_MAX_EXECUTION_QUOTE_AGE_MS", 1500
            ),
            max_quote_skew_ms=_env_int("APC_MAX_QUOTE_SKEW_MS", 1000),
            require_reliable_quote_timestamps=_env_bool(
                "APC_REQUIRE_RELIABLE_QUOTE_TIMESTAMPS", False
            ),
            htf_wall_tp1_ratio=_env_float("APC_HTF_WALL_TP1_RATIO", 0.85),
            btc_shock_5m_pct=_env_float("APC_BTC_SHOCK_5M_PCT", 0.90),
            btc_shock_1m_range_pct=_env_float("APC_BTC_SHOCK_1M_RANGE_PCT", 0.50),
            btc_shock_cooldown_sec=_env_int("APC_BTC_SHOCK_COOLDOWN_SEC", 300),
            fast_scan_interval_sec=_env_int("APC_FAST_SCAN_INTERVAL_SEC", 10),
            fast_scan_min_move_pct=_env_float("APC_FAST_SCAN_MIN_MOVE_PCT", 1.20),
            max_event_age_for_registration_sec=_env_int(
                "APC_MAX_EVENT_AGE_FOR_REGISTRATION_SEC", 180
            ),
            candidate_ttl_sec=_env_int("APC_CANDIDATE_TTL_SEC", 420),
            candidate_reevaluate_on_close=_env_bool(
                "APC_CANDIDATE_REEVALUATE_ON_CLOSE", True
            ),
            candidate_persist_enabled=_env_bool(
                "APC_CANDIDATE_PERSIST_ENABLED", True
            ),
            candidate_merge_events=_env_bool("APC_CANDIDATE_MERGE_EVENTS", True),
            min_closed_candles=_env_int("APC_MIN_CLOSED_CANDLES", 30),
            execution_retry_enabled=_env_bool("APC_EXECUTION_RETRY_ENABLED", True),
            execution_retry_interval_ms=_env_int(
                "APC_EXECUTION_RETRY_INTERVAL_MS", 2000
            ),
            execution_max_attempts=_env_int("APC_EXECUTION_MAX_ATTEMPTS", 10),
            reference_switch_policy=switch_policy,
            max_candidates_per_step=_env_int("APC_MAX_CANDIDATES_PER_STEP", 16),
            position_poll_sla_sec=_env_float("APC_POSITION_POLL_SLA_SEC", 1.5),
        )


def _normalize_symbol(raw: Any) -> str:
    text = str(raw or "").strip().upper()
    text = re.sub(r"^CMT_", "", text)
    cleaned = re.sub(r"[^A-Z0-9]", "", text)
    if not cleaned:
        return ""
    if cleaned.endswith(_QUOTES):
        return cleaned
    return f"{cleaned}USDT"


def _base_asset(symbol: str) -> str:
    clean = _normalize_symbol(symbol)
    for quote in _QUOTES:
        if clean.endswith(quote) and len(clean) > len(quote):
            return clean[: -len(quote)]
    return clean


def _optional_float(value: Any) -> Optional[float]:
    if value is None or isinstance(value, bool):
        return None
    try:
        result = float(value)
    except (TypeError, ValueError):
        return None
    return result if math.isfinite(result) else None


def _optional_decimal(value: Any) -> Optional[Decimal]:
    if value is None or isinstance(value, bool):
        return None
    try:
        result = Decimal(str(value))
    except (TypeError, ValueError, ArithmeticError):
        return None
    return result if result.is_finite() else None


def _first_optional_float(*values: Any) -> Optional[float]:
    for value in values:
        parsed = _optional_float(value)
        if parsed is not None:
            return parsed
    return None


def _metric_dict_for_symbol(
    mapping: Any,
    base: str,
    symbol_norm: str,
) -> dict[str, Any]:
    if not isinstance(mapping, dict):
        return {}
    for key in (base, symbol_norm, base.upper(), symbol_norm.upper()):
        value = mapping.get(key)
        if isinstance(value, dict):
            return dict(value)
    return {}


def _radar_state_metrics(base: str, symbol_norm: str) -> dict[str, Optional[float]]:
    result: dict[str, Optional[float]] = {
        "vol_24h_usd": None,
        "funding_rate_pct": None,
        "oi_change_pct": None,
        "oi_change_coins_pct": None,
        "change_5m": None,
    }
    try:
        from backend.radar.state import _LOCK as radar_lock, _STATE as radar_state

        with radar_lock:
            derivatives = radar_state.get("derivatives_metrics") or {}
            klines = radar_state.get("klines_metrics") or {}
            tickers = radar_state.get("weex_tickers") or {}
            dmetrics = _metric_dict_for_symbol(derivatives, base, symbol_norm)
            kmetrics = _metric_dict_for_symbol(klines, base, symbol_norm)
            tmetrics = _metric_dict_for_symbol(tickers, base, symbol_norm)
    except Exception:
        return result
    result["vol_24h_usd"] = _optional_float(tmetrics.get("vol_24h_usd"))
    result["funding_rate_pct"] = _optional_float(dmetrics.get("funding_rate_pct"))
    result["oi_change_pct"] = _optional_float(dmetrics.get("oi_change_pct"))
    result["oi_change_coins_pct"] = _optional_float(
        dmetrics.get("oi_change_coins_pct")
        if dmetrics.get("oi_change_coins_pct") is not None
        else dmetrics.get("oi_change_coins")
    )
    change_5m = kmetrics.get("change_5m")
    if change_5m is None:
        change_5m = kmetrics.get("pct_5m")
    if change_5m is None:
        change_5m = tmetrics.get("change_5m")
    if change_5m is None:
        change_5m = tmetrics.get("pct_5m")
    result["change_5m"] = _optional_float(change_5m)
    return result


def _btc_change_5m_from_state() -> Optional[float]:
    try:
        from backend.radar.state import _LOCK as radar_lock, _STATE as radar_state

        with radar_lock:
            klines = radar_state.get("klines_metrics") or {}
            btc_metrics = _metric_dict_for_symbol(klines, "BTC", "BTCUSDT")
    except Exception:
        return None
    change = btc_metrics.get("change_5m")
    if change is None:
        change = btc_metrics.get("pct_5m")
    return _optional_float(change)


def _decision_progress(reason: Any) -> int:
    return _DECISION_PROGRESS.get(str(reason or ""), -1)


def _decision_metric_count(decision: Any) -> int:
    metrics = getattr(decision, "metrics", None)
    if metrics is None:
        return 0
    fields = (
        "atr",
        "atr_pct",
        "rvol",
        "impulse_atr",
        "pullback_ratio",
        "pullback_candles",
        "spread_pct",
    )
    return sum(1 for name in fields if getattr(metrics, name, None) is not None)


def _better_decision(current: Any, candidate: Any) -> Any:
    if current is None:
        return candidate
    cur_progress = _decision_progress(getattr(current, "reason", ""))
    new_progress = _decision_progress(getattr(candidate, "reason", ""))
    if new_progress > cur_progress:
        return candidate
    if new_progress == cur_progress and _decision_metric_count(candidate) > _decision_metric_count(current):
        return candidate
    return current


def _parse_ts(value: Any) -> Optional[int]:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return int(value)
    text = str(value).strip()
    if not text:
        return None
    if text.lstrip("-").isdigit():
        return int(text)
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        try:
            return int(float(text))
        except (TypeError, ValueError):
            return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp())


def _impulse_close_ts(event_ts: int, grace_sec: int) -> int:
    event_ts = int(event_ts)
    if grace_sec > 0 and (event_ts % 60) < grace_sec:
        return (event_ts // 60) * 60
    return ((event_ts // 60) + 1) * 60


def _window_seconds_from(meta: dict[str, Any] | None, window_label: Any) -> Optional[int]:
    """Resolve an alert window in seconds from meta.window_seconds or labels like '5m'/'4h'."""
    meta = meta or {}
    raw = meta.get("window_seconds")
    if raw is not None and not isinstance(raw, bool):
        try:
            value = int(float(raw))
        except (TypeError, ValueError):
            value = -1
        if value >= 0:
            return value
    label = str(window_label or "").strip().lower()
    m = re.fullmatch(r"(\d+(?:\.\d+)?)\s*(s|sec|m|min|h|hr|d)", label)
    if not m:
        return None
    num = float(m.group(1))
    unit = m.group(2)
    if unit in ("s", "sec"):
        return int(num)
    if unit in ("h", "hr"):
        return int(num * 3600)
    if unit == "d":
        return int(num * 86400)
    return int(num * 60)


def _venue_key(meta: dict[str, Any] | None, source: Any) -> str:
    """Identity used for cross-exchange confirmation: mentioned exchange else source slug."""
    meta = meta or {}
    raw_exchange = str(meta.get("exchange") or "").strip().lower()
    if raw_exchange:
        return raw_exchange
    return str(source or "").strip().lower()


class APCShadowRunner:
    """Thread-safe APC shadow-mode state machine (no real exchange orders)."""

    def __init__(
        self,
        config: Optional[RunnerConfig] = None,
        market_data: Optional[Any] = None,
        on_signal_opened: Optional[Callable[[dict[str, Any]], None]] = None,
        on_trade_closed: Optional[Callable[[dict[str, Any]], None]] = None,
        on_trade_tp1: Optional[Callable[[dict[str, Any]], None]] = None,
        on_trade_tp2: Optional[Callable[[dict[str, Any]], None]] = None,
        clock_ms_fn: Optional[Callable[[], int]] = None,
        clock_fn: Optional[Callable[[], float]] = None,
        monotonic_fn: Optional[Callable[[], float]] = None,
        build_commit: Optional[str] = None,
        opportunity_tracker: Optional[Any] = None,
    ) -> None:
        self.config = config or RunnerConfig.from_env()
        self.market_data = market_data or market_data_mod.APCMarketDataProvider()
        self.opportunity_tracker = opportunity_tracker
        self._on_signal_opened = on_signal_opened
        self._on_trade_closed = on_trade_closed
        self._on_trade_tp1 = on_trade_tp1
        self._on_trade_tp2 = on_trade_tp2
        self._clock_ms_fn = clock_ms_fn
        self._clock_fn = clock_fn
        self._monotonic = monotonic_fn if monotonic_fn is not None else time.monotonic
        self._build_commit = resolve_build_commit(build_commit)
        self._run_id = uuid.uuid4().hex[:12]
        start_ms, start_sec = self._resolve_now()
        self._run_started_ts_ms = int(start_ms)
        self._run_started_ts_utc = datetime.fromtimestamp(
            int(start_sec), tz=timezone.utc
        ).strftime("%Y-%m-%dT%H:%M:%SZ")

        self._lock = threading.Lock()
        self._poll_lock = threading.Lock()
        self._pending: dict[str, dict[str, Any]] = {}
        self._symbol_exchange: dict[str, str] = {}
        self._symbol_cooldown_until: dict[str, int] = {}
        self._loss_streak_cooldown_until = 0
        self._consecutive_losses = 0
        self._daily_day: Optional[int] = None
        self._daily_trades_count = 0
        self._daily_pnl_usd = 0.0
        self._last_seen_radar_event_id = 0
        # Rolling 15-minute radar context per base asset (spikes/liquidations/OI).
        self._symbol_context: dict[str, list[dict[str, Any]]] = {}
        # BTC volatility shock cooldown and cached snapshot metrics.
        self._btc_shock_until_ts = 0
        self._btc_shock_cache: Optional[tuple[int, Optional[float], Optional[float]]] = None
        self._btc_shock_last_5m_pct: Optional[float] = None
        self._btc_shock_last_1m_range_pct: Optional[float] = None
        # Fast 10s ticker-pulse scanner state.
        self._fast_scan_snapshots: dict[str, list[tuple[int, float, float]]] = {}
        self._fast_scan_last_emit: dict[str, int] = {}
        # v1.2.3 persistent-lifecycle runtime caches.
        self._meta_cache: dict[tuple[str, str], ContractMeta] = {}
        self._candidate_context: dict[str, dict[str, Any]] = {}
        self._preferred_venue_hints: dict[str, str] = {}
        self._preferred_venue_hints_by_symbol: dict[str, str] = {}
        self._candidate_ref_mid: dict[str, Optional[Decimal]] = {}
        self._candidate_ref_meta: dict[str, Optional[ContractMeta]] = {}
        self._last_attempt_context: dict[str, dict[str, Any]] = {}
        self._ingest_notifications: list[dict[str, Any]] = []
        self._trade_gap_state: dict[int, int] = {}
        self._trade_last_poll_ts: dict[int, int] = {}
        self._position_monitor: dict[int, dict[str, Any]] = {}
        self._monitoring_events: deque[dict[str, Any]] = deque(maxlen=5000)
        self._restored_trade_ids: set[int] = set()
        self._episode_seq: int = 0
        self._db_health: dict[str, Any] = {
            "ok": True,
            "last_error": None,
            "last_error_ts": None,
            "error_count": 0,
        }
        # v1.2.4 loop/diagnostics telemetry (RULE 18).
        self._step_latency_samples: deque[float] = deque(maxlen=200)
        self._last_step_ts: Optional[int] = None
        self._last_loop_latency_ms: Optional[float] = None
        self._eval_started_monotonic: Optional[float] = None
        # v1.2.5.5 OpportunityTracker causal hook deduplication (no-op when disabled).
        self._candidate_root_ids: dict[str, str] = {}
        self._tracked_anchor_keys: set[tuple[str, str, int]] = set()
        self._diag_snapshots: dict[str, dict[str, Any]] = {}
        self._accounting_halt: bool = False
        self._accounting_error_count: int = 0
        self._last_accounting_error: Optional[str] = None
        self._last_accounting_error_ts: Optional[int] = None
        self._recovery_pending = True
        self._restore_state()

    # ------------------------------------------------------------------
    # Startup state restoration / helpers
    # ------------------------------------------------------------------

    def _restore_state(self) -> None:
        try:
            open_existing = storage.get_open_virtual_trades()
            for ot in open_existing:
                tid = int(ot.get("id") or 0)
                if tid > 0:
                    self._restored_trade_ids.add(tid)
        except Exception:
            pass
        try:
            trades = storage.get_recent_closed_trades(limit=20)
        except Exception:
            trades = []
        ordered = sorted(
            (t for t in trades if t.get("exit_ts") is not None),
            key=lambda t: (int(t.get("exit_ts") or 0), int(t.get("id") or 0)),
        )
        for trade in ordered:
            exit_ts = int(trade.get("exit_ts") or 0)
            if exit_ts <= 0:
                continue
            symbol = _normalize_symbol(trade.get("symbol"))
            exit_reason = str(trade.get("exit_reason") or "")
            raw_net = trade.get("net_pnl_usd")
            net_pnl = float(raw_net) if raw_net is not None else None
            if net_pnl is not None:
                is_loss = net_pnl <= 0
            else:
                is_loss = exit_reason == "STOP_LOSS"
            duration = (
                self.config.cooldown_after_loss_sec
                if is_loss
                else self.config.cooldown_sec
            )
            if symbol:
                until = exit_ts + duration
                self._symbol_cooldown_until[symbol] = max(
                    self._symbol_cooldown_until.get(symbol, 0), until
                )
            if is_loss:
                self._consecutive_losses += 1
                if (
                    self.config.max_consecutive_losses > 0
                    and self._consecutive_losses >= self.config.max_consecutive_losses
                ):
                    self._loss_streak_cooldown_until = max(
                        self._loss_streak_cooldown_until,
                        exit_ts + self.config.cooldown_after_loss_streak_sec,
                    )
                    self._consecutive_losses = 0
            else:
                self._consecutive_losses = 0
        # Candidate recovery from SQLite is performed lazily on the first known
        # wall-clock step so a caller-supplied/test clock is honoured (RULE 08).
        # When a clock is supplied (or active candidates are clearly from the
        # current real period), recover immediately in _restore_state.
        try:
            if self._clock_ms_fn is not None or self._clock_fn is not None:
                _ms, now_sec = self._resolve_now()
                self._maybe_recover(now_sec)
                return
            active = storage.get_active_candidates(strategy_version=APC_VERSION)
            if active:
                newest = max(int(c.expires_ts) for c in active)
                real_now = int(time.time())
                if abs(real_now - newest) < 30 * 86400:
                    self._maybe_recover(real_now)
                    return
        except Exception:
            pass
        self._recovery_pending = True

    def _resolve_now(
        self,
        now_ts: Optional[int] = None,
        now_ms: Optional[int] = None,
    ) -> tuple[int, int]:
        if now_ms is not None:
            cur_ms = int(now_ms)
            return cur_ms, cur_ms // 1000
        if now_ts is not None:
            cur_sec = int(now_ts)
            return cur_sec * 1000, cur_sec
        if self._clock_ms_fn is not None:
            cur_ms = int(self._clock_ms_fn())
            return cur_ms, cur_ms // 1000
        if self._clock_fn is not None:
            cur_ms = int(round(float(self._clock_fn()) * 1000))
            return cur_ms, cur_ms // 1000
        cur_ms = time.time_ns() // 1_000_000
        return cur_ms, cur_ms // 1000

    def _refresh_clock(
        self,
        cur_ms: int,
        cur_sec: int,
        *,
        fixed_time: bool,
    ) -> tuple[int, int]:
        if fixed_time:
            return int(cur_ms), int(cur_sec)
        return self._resolve_now()

    def _register_trade_monitor(
        self,
        trade_id: int,
        *,
        signal_id: str,
        exchange: str,
        symbol: str,
        entry_ts_ms: int,
        restarted: bool = False,
    ) -> dict[str, Any]:
        with self._lock:
            existing = self._position_monitor.get(int(trade_id))
            if existing is not None:
                return existing
            state = {
                "trade_id": int(trade_id),
                "signal_id": str(signal_id),
                "exchange": str(exchange).lower(),
                "symbol": str(symbol),
                "entry_ts_ms": int(entry_ts_ms),
                "restarted": bool(restarted),
                "first_poll_seen": False,
                "first_interval_ms": None,
                "last_valid_ts_ms": None,
                "last_valid_quote_ts_ms": None,
                "last_valid_age_ms": None,
                "last_poll_started_ts_ms": None,
                "last_state_update_ts_ms": None,
                "valid_intervals_ms": [],
                "poll_started_intervals_ms": [],
                "successful_quote_intervals_ms": [],
                "position_state_update_intervals_ms": [],
                "attempt_count": 0,
                "valid_observation_count": 0,
                "invalid_observation_count": 0,
                "error_count": 0,
                "episode_count": 0,
                "active_episode_id": None,
                "active_episode_start_ms": None,
                "max_gap_ms": 0,
                "gaps_over_10s": 0,
                "invalid_reasons": {},
                "timeout_delayed_sec": 0,
                "restarted_gaps_excluded": 0,
                "closed": False,
            }
            self._position_monitor[int(trade_id)] = state
            return state

    def _append_monitoring_event(self, event: dict[str, Any]) -> None:
        enriched = {
            "run_id": self._run_id,
            "build_commit": self._build_commit,
            "config_hash": self._config_hash(),
            "strategy_version": APC_VERSION,
            "run_started_ts_utc": self._run_started_ts_utc,
            **event,
        }
        with self._lock:
            self._monitoring_events.append(enriched)

    def get_monitoring_events(self) -> list[dict[str, Any]]:
        """Return anonymized structured monitoring and step-latency events."""
        with self._lock:
            return [dict(ev) for ev in self._monitoring_events]

    def get_position_monitoring_metrics(
        self,
        now_ms: Optional[int] = None,
    ) -> dict[int, dict[str, Any]]:
        """Return per-position monitoring interval, gap, episode, and open-tail metrics."""
        ref_ms = int(now_ms) if now_ms is not None else self._resolve_now()[0]
        result: dict[int, dict[str, Any]] = {}
        with self._lock:
            for tid, st in self._position_monitor.items():
                intervals = list(st["valid_intervals_ms"])
                last_valid = st["last_valid_ts_ms"]
                anchor_ms = (
                    int(last_valid)
                    if last_valid is not None
                    else (None if st["restarted"] else int(st["entry_ts_ms"]))
                )
                open_tail = (
                    max(0, ref_ms - anchor_ms)
                    if (not st["closed"] and anchor_ms is not None)
                    else 0
                )
                max_valid_interval = max(intervals) if intervals else 0
                max_gap = max(int(st["max_gap_ms"]), int(max_valid_interval))
                result[int(tid)] = {
                    "trade_id": int(tid),
                    "signal_id": st["signal_id"],
                    "exchange": st["exchange"],
                    "symbol": st["symbol"],
                    "entry_ts_ms": int(st["entry_ts_ms"]),
                    "attempt_count": int(st["attempt_count"]),
                    "valid_observation_count": int(st["valid_observation_count"]),
                    "invalid_observation_count": int(st["invalid_observation_count"]),
                    "error_count": int(st["error_count"]),
                    "episode_count": int(st["episode_count"]),
                    "first_interval_ms": st["first_interval_ms"],
                    "valid_intervals_ms": intervals,
                    "poll_started_intervals_ms": list(st["poll_started_intervals_ms"]),
                    "successful_quote_intervals_ms": list(st["successful_quote_intervals_ms"]),
                    "position_state_update_intervals_ms": list(
                        st["position_state_update_intervals_ms"]
                    ),
                    "max_valid_interval_ms": int(max_valid_interval),
                    "last_valid_ts_ms": last_valid,
                    "last_valid_age_ms": st["last_valid_age_ms"],
                    "max_gap_ms": int(max_gap),
                    "open_tail_ms": int(open_tail),
                    "gaps_over_10s": int(st["gaps_over_10s"]),
                    "invalid_reasons": dict(st["invalid_reasons"]),
                    "timeout_delayed_sec": int(st["timeout_delayed_sec"]),
                    "restarted_gaps_excluded": int(st["restarted_gaps_excluded"]),
                    "closed": bool(st["closed"]),
                }
        return result

    def _lifecycle_cfg(self) -> LifecycleConfig:
        return LifecycleConfig(
            max_event_age_for_registration_sec=int(
                self.config.max_event_age_for_registration_sec
            ),
            candidate_ttl_sec=int(self.config.candidate_ttl_sec),
            event_impulse_grace_sec=int(self.config.engine_config.event_grace_sec),
            confirmation_entry_ttl_sec=int(self.config.engine_config.entry_ttl_sec),
            max_pullback_candles=int(self.config.engine_config.max_pullback_candles),
            min_closed_candles=int(self.config.min_closed_candles),
            reevaluate_on_close=bool(self.config.candidate_reevaluate_on_close),
            merge_events=bool(self.config.candidate_merge_events),
            execution_retry_enabled=bool(self.config.execution_retry_enabled),
            execution_retry_interval_ms=int(
                self.config.execution_retry_interval_ms
            ),
            execution_max_attempts=int(self.config.execution_max_attempts),
        )

    def _config_hash(self) -> str:
        return compute_config_hash(
            self.config.engine_config,
            self.config,
            self._lifecycle_cfg(),
            profile_id="BASELINE",
        )

    # ------------------------------------------------------------------
    # v1.2.4 diagnostics / funnel helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _candidate_stage_flags(record: APCCandidateRecord) -> dict[str, bool]:
        try:
            parsed = json.loads(record.stage_flags_json or "{}")
        except (TypeError, ValueError):
            parsed = {}
        if not isinstance(parsed, dict):
            return {}
        return {str(k): bool(v) for k, v in parsed.items()}

    def _with_stage_flags(
        self,
        record: APCCandidateRecord,
        report_or_flags: Any,
        *,
        extra_flags: Optional[dict[str, bool]] = None,
    ) -> APCCandidateRecord:
        if isinstance(report_or_flags, dict) and "stage_flags" in report_or_flags:
            new_flags = dict(report_or_flags.get("stage_flags") or {})
        elif isinstance(report_or_flags, dict):
            new_flags = dict(report_or_flags)
        else:
            new_flags = {}
        if extra_flags:
            new_flags.update({k: bool(v) for k, v in extra_flags.items()})
        existing = self._candidate_stage_flags(record)
        merged = update_candidate_stage_flags(existing, new_flags)
        return replace(
            record,
            stage_flags_json=json.dumps(
                merged, sort_keys=True, separators=(",", ":"), ensure_ascii=False
            ),
        )

    @staticmethod
    def _increment_candidate_counters(
        record: APCCandidateRecord,
        *,
        hypotheses: int = 0,
        missed: int = 0,
        api: int = 0,
        mapping: int = 0,
    ) -> APCCandidateRecord:
        return replace(
            record,
            hypotheses_evaluated_count=int(record.hypotheses_evaluated_count or 0)
            + int(hypotheses),
            missed_confirmation_count=int(record.missed_confirmation_count or 0)
            + int(missed),
            api_error_count=int(record.api_error_count or 0) + int(api),
            mapping_error_count=int(record.mapping_error_count or 0) + int(mapping),
        )

    def _evaluation_latency_ms(self) -> int:
        started = self._eval_started_monotonic
        if started is None:
            return 0
        return max(0, int(round((self._monotonic() - started) * 1000)))

    def _record_step_latency(self, cur_sec: int, started: float) -> None:
        elapsed_ms = max(0.0, (self._monotonic() - started) * 1000.0)
        with self._lock:
            self._last_step_ts = int(cur_sec)
            self._last_loop_latency_ms = round(elapsed_ms, 3)
            self._step_latency_samples.append(elapsed_ms)
        self._append_monitoring_event(
            {
                "event_type": "step_latency",
                "ts_ms": int(cur_sec) * 1000,
                "step_latency_ms": round(elapsed_ms, 3),
            }
        )

    def _diag_context(
        self,
        entry: Mapping[str, Any],
        candidate: Optional[APCCandidateRecord],
        cur_sec: int,
        extra_features: Optional[Mapping[str, Any]] = None,
    ) -> dict[str, Any]:
        symbol = str(
            entry.get("symbol")
            or (candidate.symbol if candidate is not None else "")
            or ""
        )
        btc_change = _btc_change_5m_from_state()
        if btc_change is None:
            btc_change = self._btc_shock_last_5m_pct
        with self._lock:
            shock_until = int(self._btc_shock_until_ts)
        ctx: dict[str, Any] = {
            "symbol": symbol,
            "vol_24h_usd": entry.get("vol_24h_usd"),
            "funding_rate_pct": entry.get("funding_rate_pct"),
            "oi_change_pct": entry.get("oi_change_pct"),
            "btc_change_5m": btc_change,
            "btc_shock_active": bool(
                symbol.upper() != "BTCUSDT" and int(cur_sec) < shock_until
            ),
        }
        if isinstance(extra_features, Mapping):
            for key, value in extra_features.items():
                if value is not None:
                    ctx[key] = value
        return ctx

    def _make_diag_snapshot(
        self,
        candidate: Optional[APCCandidateRecord],
        *,
        decision_sec: int,
        raw_candles: Optional[Sequence[RawCandle]] = None,
        entry: Optional[Mapping[str, Any]] = None,
        sync_result: Optional[Any] = None,
        meta: Optional[Any] = None,
        execution_venue: Optional[str] = None,
        extra_features: Optional[Mapping[str, Any]] = None,
        context_extra: Optional[Mapping[str, Any]] = None,
        portfolio: Optional[Mapping[str, Any]] = None,
        structural_signal: bool = False,
        executable_signal: bool = False,
        trade_opened: bool = False,
        status: Optional[str] = None,
        primary_reject_reason: Optional[str] = None,
    ) -> dict[str, Any]:
        entry_map = dict(entry or {})
        symbol = str(
            entry_map.get("symbol")
            or (candidate.symbol if candidate is not None else "")
            or ""
        )
        direction = str(
            entry_map.get("direction")
            or (candidate.direction if candidate is not None else "")
            or ""
        )
        context = self._diag_context(entry_map, candidate, decision_sec, extra_features)
        if context_extra:
            context.update(dict(context_extra))
        event = {
            "event_market_ts": (
                int(candidate.event_market_ts)
                if candidate is not None
                else entry_map.get("event_ts")
            ),
            "received_ts": (
                int(candidate.event_received_ts)
                if candidate is not None
                else entry_map.get("received_ts")
            ),
            "event_type": entry_map.get("event_type"),
            "direction": direction,
        }
        return {
            "symbol": symbol,
            "direction": direction,
            "candidate_id": candidate.candidate_id if candidate is not None else None,
            "candidate": candidate,
            "event": event,
            "decision_sec": int(decision_sec),
            "config": self.config.engine_config,
            "runner_config": self.config,
            "candles": list(raw_candles or []),
            "impulse_close_ts": (
                candidate.impulse_close_ts if candidate is not None else None
            ),
            "pullback_k": (
                candidate.active_pullback_k if candidate is not None else None
            ),
            "evaluated_k": (
                candidate.evaluated_k_json if candidate is not None else "[]"
            ),
            "sync_quote": sync_result,
            "execution_venue": execution_venue,
            "exec_meta": meta,
            "reference_exchange": (
                (candidate.locked_reference_exchange if candidate is not None else None)
                or entry_map.get("exchange")
            ),
            "reference_symbol": (
                candidate.reference_symbol if candidate is not None else None
            ),
            "quote_time_skew_ms": (
                getattr(sync_result, "quote_time_skew_ms", None)
                if sync_result is not None
                else None
            ),
            "abs_basis_pct": (
                getattr(sync_result, "abs_basis_pct", None)
                if sync_result is not None
                else None
            ),
            "context": context,
            "extra_features": dict(extra_features or {}) or None,
            "portfolio": dict(portfolio or {}) or None,
            "structural_signal": bool(structural_signal),
            "executable_signal": bool(executable_signal),
            "trade_opened": bool(trade_opened),
            "status": status,
            "primary_reject_reason": primary_reject_reason,
            "vol_24h_usd": entry_map.get("vol_24h_usd"),
            "funding_rate_pct": entry_map.get("funding_rate_pct"),
            "oi_change_pct": entry_map.get("oi_change_pct"),
        }

    def _update_diag_snapshot(
        self,
        candidate_id: Optional[str],
        snapshot: dict[str, Any],
    ) -> dict[str, Any]:
        if candidate_id:
            self._diag_snapshots[str(candidate_id)] = snapshot
        return snapshot

    def _maybe_recover(self, now_sec: int) -> None:
        with self._lock:
            if not self._recovery_pending:
                return
            self._recovery_pending = False
        try:
            result = storage.recover_candidates_after_restart(
                int(now_sec),
                strategy_version=APC_VERSION,
                confirmation_entry_ttl_sec=int(self.config.engine_config.entry_ttl_sec),
            )
        except Exception:
            logger.exception("APC candidate recovery failed")
            return
        for record in list(result.get("expired") or []) + list(
            result.get("signal_expired") or []
        ):
            reason = str(record.final_reject_reason or "EXPIRED_DURING_DOWNTIME")
            entry = self._entry_from_candidate(record)
            try:
                self._record_evaluation(
                    entry,
                    int(now_sec),
                    "REJECTED",
                    reason,
                    primary_engine_reason=(
                        "SIGNAL"
                        if reason == "CONFIRMATION_TTL_EXPIRED_ON_RESTART"
                        else None
                    ),
                    extra_fields=self._candidate_version_fields(
                        record,
                        structural_signal=(
                            reason == "CONFIRMATION_TTL_EXPIRED_ON_RESTART"
                        ),
                        executable_signal=False,
                        execution_attempt_no=record.execution_attempts,
                    ),
                )
            except Exception:
                logger.exception("APC recovery evaluation persist failed")
            self._ingest_notifications.append(
                {
                    "kind": "evaluation_rejected",
                    "event_id": record.primary_event_id,
                    "exchange": entry.get("exchange"),
                    "symbol": record.symbol,
                    "reason": reason,
                }
            )

    def is_paused(self) -> bool:
        try:
            return bool(storage.is_apc_paused())
        except Exception:
            return False

    def pause(self) -> None:
        storage.set_apc_paused(True)

    def resume(self) -> None:
        storage.set_apc_paused(False)

    def _preferred_hint_for(self, candidate: APCCandidateRecord) -> Optional[str]:
        hint = self._preferred_venue_hints.get(candidate.candidate_id) or (
            self._preferred_venue_hints_by_symbol.get(candidate.symbol)
        )
        if hint:
            return hint
        payload = self._load_market_event_payload(candidate.primary_event_id)
        source = str(payload.get("source") or "")
        exchange = str(payload.get("exchange") or "").strip().lower()
        if (
            source != "apc_fast_scan"
            and exchange in market_data_mod.SUPPORTED_EXCHANGES
        ):
            self._preferred_venue_hints[candidate.candidate_id] = exchange
            self._preferred_venue_hints_by_symbol[candidate.symbol] = exchange
            return exchange
        return None

    def _meta_for(
        self, exchange: str, symbol: str, now: int
    ) -> Optional[ContractMeta]:
        venue = str(exchange or "").strip().lower()
        key = (venue, str(symbol))
        cached = self._meta_cache.get(key)
        if cached is not None:
            return cached
        try:
            meta = self.market_data.get_contract_meta(venue, symbol, now_ts=int(now))
        except MarketDataError:
            return None
        except Exception:
            return None
        if isinstance(meta, ContractMeta):
            self._meta_cache[key] = meta
            return meta
        return None

    def _available_execution_venues(self, symbol: str, now: int) -> list[str]:
        venues: list[str] = []
        for exchange in self.config.preferred_exchanges:
            venue = str(exchange).strip().lower()
            if venue not in market_data_mod.SUPPORTED_EXCHANGES or venue in venues:
                continue
            if self._meta_for(venue, symbol, now) is not None:
                venues.append(venue)
        return venues

    def _find_listed_venues(
        self, symbol: str, requested_exchange: Optional[str] = None, now: Optional[int] = None
    ) -> list[str]:
        """Return at least one listed execution venue (without fixing the winner)."""
        now_sec = int(time.time()) if now is None else int(now)
        order: list[str] = []
        requested = str(requested_exchange or "").strip().lower()
        if requested in market_data_mod.SUPPORTED_EXCHANGES:
            order.append(requested)
        for exchange in self.config.preferred_exchanges:
            venue = str(exchange).strip().lower()
            if venue in market_data_mod.SUPPORTED_EXCHANGES and venue not in order:
                order.append(venue)
        for venue in order:
            if self._meta_for(venue, symbol, now_sec) is not None:
                return [venue]
        return []

    def _venue_equity_usd(self, venue: str) -> float:
        allocated = self.config.venue_allocated_equity_usd
        if isinstance(allocated, dict):
            key = str(venue).strip().lower()
            for name, value in allocated.items():
                if str(name).strip().lower() == key:
                    try:
                        return float(value)
                    except (TypeError, ValueError):
                        break
        return float(self.config.paper_equity_usd)

    def _load_market_event_payload(self, event_id: str) -> dict[str, Any]:
        try:
            with db.connect() as conn:
                row = conn.execute(
                    "SELECT * FROM apc_market_events WHERE event_id = ? LIMIT 1",
                    (str(event_id),),
                ).fetchone()
        except Exception:
            return {}
        if row is None:
            return {}
        data = dict(row)
        payload: dict[str, Any] = {}
        raw = data.get("raw_payload_json")
        if raw:
            try:
                parsed = json.loads(raw)
                if isinstance(parsed, dict):
                    payload.update(parsed)
            except (TypeError, ValueError):
                pass
        meta = payload.get("meta")
        if isinstance(meta, dict):
            for key, value in meta.items():
                payload.setdefault(key, value)
        payload.setdefault("symbol", data.get("symbol"))
        payload.setdefault("event_type", data.get("event_type"))
        payload.setdefault("direction", data.get("direction"))
        payload.setdefault("event_ts", data.get("event_ts"))
        payload.setdefault("received_ts", data.get("received_ts"))
        payload.setdefault("source", data.get("source"))
        return payload

    def _entry_from_candidate(
        self,
        candidate: APCCandidateRecord,
        exchange: Optional[str] = None,
    ) -> dict[str, Any]:
        payload = dict(self._candidate_context.get(candidate.candidate_id) or {})
        if not payload:
            payload = self._load_market_event_payload(candidate.primary_event_id)
        hint = self._preferred_hint_for(candidate)
        venue = (
            candidate.locked_execution_exchange
            or exchange
            or candidate.locked_reference_exchange
            or hint
            or next(iter(self.config.preferred_exchanges), "bingx")
        )
        impulse_close = candidate.impulse_close_ts
        impulse_key = (
            f"APC:{APC_VERSION}:{venue}:{candidate.symbol}:{impulse_close}"
            if impulse_close is not None
            else f"APC:{APC_VERSION}:{candidate.primary_event_id}"
        )
        direction = candidate.direction
        event_type = str(
            payload.get("event_type")
            or (
                "PRICE_IMPULSE_UP"
                if direction == "LONG"
                else "PRICE_IMPULSE_DOWN"
                if direction == "SHORT"
                else "VOLUME_SURGE"
            )
        )
        return {
            "event_id": candidate.primary_event_id,
            "exchange": venue,
            "symbol": candidate.symbol,
            "event_type": event_type,
            "direction": direction,
            "event_ts": int(candidate.event_market_ts),
            "received_ts": int(candidate.event_received_ts),
            "impulse_key": impulse_key,
            "impulse_close_ts": impulse_close,
            "confirmation_close_ts": candidate.setup_confirmation_close_ts,
            "next_eval_ts": candidate.next_evaluation_ts,
            "best_decision": None,
            "oi_change_pct": payload.get("oi_change_pct"),
            "oi_change_coins_pct": payload.get("oi_change_coins_pct"),
            "price_change_5m_pct": payload.get("price_change_5m_pct"),
            "funding_rate_pct": payload.get("funding_rate_pct"),
            "vol_24h_usd": payload.get("vol_24h_usd"),
            "high_24h": payload.get("high_24h"),
            "low_24h": payload.get("low_24h"),
            "change_5m": payload.get("change_5m"),
            "source": str(payload.get("source") or "radar"),
            "venue": str(payload.get("venue") or venue),
            "candidate_id": candidate.candidate_id,
            "candidate": candidate,
        }

    def _candidate_version_fields(
        self,
        candidate: APCCandidateRecord,
        *,
        structural_signal: bool,
        executable_signal: bool,
        execution_attempt_no: Optional[int] = None,
        snapshot_id: Optional[str] = None,
    ) -> dict[str, Any]:
        return {
            "candidate_id": candidate.candidate_id,
            "profile_id": "BASELINE",
            "snapshot_id": snapshot_id,
            "candidate_policy_version": CANDIDATE_POLICY_VERSION,
            "execution_policy_version": EXECUTION_POLICY_VERSION,
            "fill_model_version": FILL_MODEL_VERSION,
            "risk_model_version": RISK_MODEL_VERSION,
            "config_hash": self._config_hash(),
            "build_commit": self._build_commit,
            "structural_signal": bool(structural_signal),
            "executable_signal": bool(executable_signal),
            "execution_attempt_no": (
                int(execution_attempt_no)
                if execution_attempt_no is not None
                else int(candidate.execution_attempts)
            ),
        }

    def _sync_daily_locked(self, now: int) -> None:
        day = int(now) // 86400
        if self._daily_day != day:
            self._daily_day = day
            self._daily_trades_count = 0
            self._daily_pnl_usd = 0.0

    def _emit(self, callback: Optional[Callable[[dict[str, Any]], None]], payload: dict[str, Any]) -> None:
        if callback is None:
            return
        try:
            callback(payload)
        except Exception:
            logger.exception("APC runner callback failed")

    def _v121_config_payload(self) -> dict[str, Any]:
        with self._lock:
            shock_until = int(self._btc_shock_until_ts)
        return {
            "btc_shock_until_ts": shock_until,
            "reference_exchanges": list(self.config.reference_exchanges),
            "fast_scan_interval_sec": int(self.config.fast_scan_interval_sec),
            "max_open_positions": int(self.config.effective_max_open_positions()),
        }

    @staticmethod
    def _v121_trade_payload_fields(
        trade: dict[str, Any],
        *,
        tp1_ticks: int,
        tp2_ticks: int,
        sl_stage1: int,
        be_trigger: int,
        tp1_steps: int,
        tp2_steps: int,
        runner_steps: int,
        exit_stage: str,
        current_sl: int,
        remaining_steps: int,
    ) -> dict[str, Any]:
        return {
            "grade": trade.get("grade"),
            "score": trade.get("score"),
            "risk_pct": (
                float(trade.get("risk_pct"))
                if trade.get("risk_pct") is not None
                else None
            ),
            "tp1": int(tp1_ticks),
            "tp2": int(tp2_ticks),
            "tp1_ticks": int(tp1_ticks),
            "tp2_ticks": int(tp2_ticks),
            "take_profit_ticks": int(tp2_ticks),
            "sl_stage1": int(sl_stage1),
            "sl_stage1_ticks": int(sl_stage1),
            "be_trigger": int(be_trigger),
            "be_trigger_ticks": int(be_trigger),
            "tp1_steps": int(tp1_steps),
            "tp2_steps": int(tp2_steps),
            "runner_steps": int(runner_steps),
            "lot_split_degraded": bool(trade.get("lot_split_degraded")),
            "lot_step_distortion": bool(trade.get("lot_step_distortion")),
            "exit_stage": str(exit_stage),
            "current_sl": int(current_sl),
            "remaining_steps": int(remaining_steps),
        }

    # ------------------------------------------------------------------
    # Event ingestion
    # ------------------------------------------------------------------

    def _resolve_exchange(self, candidate: dict[str, Any], symbol: str, now: int) -> Optional[str]:
        requested = str(candidate.get("exchange") or "").strip().lower()
        with self._lock:
            cached = self._symbol_exchange.get(symbol)
        order: list[str] = []
        if requested in market_data_mod.SUPPORTED_EXCHANGES:
            order.append(requested)
        if cached in market_data_mod.SUPPORTED_EXCHANGES and cached not in order:
            order.append(cached)
        for exchange in self.config.preferred_exchanges:
            if exchange in market_data_mod.SUPPORTED_EXCHANGES and exchange not in order:
                order.append(exchange)
        for exchange in order:
            try:
                self.market_data.get_contract_meta(exchange, symbol, now_ts=now)
            except MarketDataError:
                continue
            with self._lock:
                self._symbol_exchange[symbol] = exchange
            return exchange
        with self._lock:
            if cached:
                self._symbol_exchange.pop(symbol, None)
        return None

    @staticmethod
    def _candidate_event_id(
        candidate: dict[str, Any],
        exchange: str,
        symbol: str,
        event_ts: int,
        event_type: str,
        direction: str,
    ) -> str:
        for key in ("event_id", "external_id"):
            value = candidate.get(key)
            if value is not None and str(value).strip():
                return str(value).strip()
        value = candidate.get("id")
        if value is not None and str(value).strip():
            return f"radar:{value}"
        return f"APC:EVT:{exchange}:{symbol}:{event_ts}:{event_type}:{direction}"

    def _eval_schedule(self, event_ts: int, now_ts: int) -> tuple[int, int]:
        event_ts = int(event_ts)
        now = int(now_ts)
        grace = int(self.config.engine_config.event_grace_sec)
        ttl = int(self.config.engine_config.entry_ttl_sec)
        minute_floor = (event_ts // 60) * 60
        if (event_ts % 60) < 5:
            base_min_ts = minute_floor
        else:
            base_min_ts = minute_floor + 60
        if grace >= 60:
            if now - minute_floor <= ttl:
                next_eval_ts = minute_floor
            else:
                next_eval_ts = minute_floor + 60
        else:
            next_eval_ts = base_min_ts + 120
        max_eval_ts = base_min_ts + 60 * (
            1 + int(self.config.engine_config.max_pullback_candles)
        )
        return next_eval_ts, max_eval_ts

    def ingest_candidates(
        self,
        candidates: Iterable[dict[str, Any]],
        now_ts: Optional[int] = None,
    ) -> list[str]:
        cur_ms, now = self._resolve_now(now_ts)
        self._maybe_recover(now)
        if self.is_paused():
            return []
        accepted: list[str] = []
        lifecycle_cfg = self._lifecycle_cfg()
        for candidate in candidates:
            if not isinstance(candidate, dict):
                continue
            self._eval_started_monotonic = time.monotonic()
            event_type = str(candidate.get("event_type") or "VOLUME_SURGE").strip().upper()
            if event_type in IGNORED_EVENT_TYPES:
                continue
            if event_type not in SUPPORTED_EVENT_TYPES:
                continue
            direction_norm = normalize_direction(candidate.get("direction"), event_type)
            symbol = _normalize_symbol(candidate.get("symbol"))
            if not symbol:
                continue
            event_ts = None
            for key in ("event_ts", "ts", "created_at"):
                if candidate.get(key) is not None:
                    event_ts = _parse_ts(candidate.get(key))
                    if event_ts is not None:
                        break
            if event_ts is None:
                event_ts = now
            raw_received = candidate.get("received_ts")
            received_ts = _parse_ts(raw_received) if raw_received is not None else now
            if received_ts is None:
                received_ts = now

            meta = candidate.get("meta")
            if not isinstance(meta, dict):
                meta = {}
            base = _base_asset(symbol)
            state_ctx = _radar_state_metrics(base, symbol)
            vol_24h_usd = _first_optional_float(
                candidate.get("vol_24h_usd"),
                meta.get("vol_24h_usd"),
                state_ctx.get("vol_24h_usd"),
            )
            funding_rate_pct = _first_optional_float(
                candidate.get("funding_rate_pct"),
                meta.get("funding_rate_pct"),
                state_ctx.get("funding_rate_pct"),
            )
            oi_change_pct = _first_optional_float(
                candidate.get("oi_change_pct"),
                meta.get("oi_change_pct"),
                state_ctx.get("oi_change_pct"),
            )
            oi_change_coins_pct = _first_optional_float(
                candidate.get("oi_change_coins_pct"),
                meta.get("oi_change_coins_pct"),
                meta.get("oi_change_coins"),
                state_ctx.get("oi_change_coins_pct"),
            )
            change_5m = _first_optional_float(
                candidate.get("change_5m"),
                meta.get("change_5m"),
                meta.get("pct_5m"),
                state_ctx.get("change_5m"),
            )
            price_change_5m_pct = _first_optional_float(
                candidate.get("price_change_5m_pct"),
                meta.get("price_change_5m_pct"),
                change_5m,
            )
            low_liquidity = (
                self.config.min_vol_24h_usd > 0
                and vol_24h_usd is not None
                and 0 < vol_24h_usd < self.config.min_vol_24h_usd
            )
            requested = str(candidate.get("exchange") or "").strip().lower()
            source = str(candidate.get("source") or "radar")
            preferred_hint: Optional[str] = None
            if (
                requested in market_data_mod.SUPPORTED_EXCHANGES
                and source != "apc_fast_scan"
            ):
                preferred_hint = requested
            if low_liquidity:
                if requested in market_data_mod.SUPPORTED_EXCHANGES:
                    exchange = requested
                elif self.config.preferred_exchanges:
                    exchange = self.config.preferred_exchanges[0]
                else:
                    exchange = "unknown"
            else:
                listed = self._find_listed_venues(symbol, requested, now)
                if not listed:
                    logger.warning(
                        "APC: no contract spec for %s on preferred exchanges", symbol
                    )
                    continue
                exchange = listed[0]

            event_id = self._candidate_event_id(
                candidate, exchange, symbol, event_ts, event_type, direction_norm
            )
            raw_payload = candidate.get("raw_payload_json")
            if raw_payload is None:
                try:
                    raw_payload = json.dumps(candidate, ensure_ascii=False, default=str)
                except Exception:
                    raw_payload = None
            is_new_event = storage.save_market_event(
                event_id,
                exchange,
                symbol,
                event_type,
                direction_norm,
                event_ts,
                received_ts,
                market=str(candidate.get("market") or "linear_perpetual"),
                source=source,
                raw_payload_json=raw_payload,
                created_at=now,
            )
            if not is_new_event:
                continue

            impulse_key = f"APC:{APC_VERSION}:{exchange}:{symbol}:{event_ts}"
            entry: dict[str, Any] = {
                "event_id": event_id,
                "exchange": exchange,
                "symbol": symbol,
                "event_type": event_type,
                "direction": direction_norm,
                "event_ts": int(event_ts),
                "received_ts": int(received_ts),
                "impulse_key": impulse_key,
                "impulse_close_ts": None,
                "confirmation_close_ts": None,
                "next_eval_ts": None,
                "max_eval_ts": None,
                "best_decision": None,
                "oi_change_pct": oi_change_pct,
                "oi_change_coins_pct": oi_change_coins_pct,
                "price_change_5m_pct": price_change_5m_pct,
                "funding_rate_pct": funding_rate_pct,
                "vol_24h_usd": vol_24h_usd,
                "high_24h": (
                    candidate.get("high_24h")
                    if candidate.get("high_24h") is not None
                    else meta.get("high_24h")
                ),
                "low_24h": (
                    candidate.get("low_24h")
                    if candidate.get("low_24h") is not None
                    else meta.get("low_24h")
                ),
                "change_5m": change_5m,
                "source": source,
                "venue": str(
                    candidate.get("venue")
                    or _venue_key(None, candidate.get("source") or "radar")
                ),
            }
            candidate_id = f"cand:{APC_VERSION}:{event_id}"
            entry["candidate_id"] = candidate_id
            context = {
                "symbol": symbol,
                "event_type": event_type,
                "direction": direction_norm,
                "event_ts": int(event_ts),
                "received_ts": int(received_ts),
                "source": source,
                "venue": entry["venue"],
                "exchange": exchange,
                "oi_change_pct": oi_change_pct,
                "oi_change_coins_pct": oi_change_coins_pct,
                "price_change_5m_pct": price_change_5m_pct,
                "funding_rate_pct": funding_rate_pct,
                "vol_24h_usd": vol_24h_usd,
                "high_24h": entry.get("high_24h"),
                "low_24h": entry.get("low_24h"),
                "change_5m": change_5m,
                "window_seconds": candidate.get("window_seconds"),
                "window_label": candidate.get("window_label"),
                "event_price_before": _optional_float(
                    candidate.get("event_price_before")
                ),
                "event_price_after": _optional_float(
                    candidate.get("event_price_after")
                ),
                "event_move_pct": _optional_float(candidate.get("event_move_pct")),
                "event_window_sec": (
                    int(candidate.get("event_window_sec"))
                    if candidate.get("event_window_sec") is not None
                    else None
                ),
            }
            self._candidate_context[candidate_id] = context
            if preferred_hint:
                self._preferred_venue_hints[candidate_id] = preferred_hint
                self._preferred_venue_hints_by_symbol[symbol] = preferred_hint

            root_opportunity_id: Optional[str] = None
            if self._tracker_enabled():
                try:
                    event_ms = int(event_ts) * 1000
                    recv_ms = max(event_ms, int(received_ts) * 1000)
                    raw_ref_ex = str(entry["venue"] or exchange or "").strip().lower()
                    clean_ref_ex = (
                        raw_ref_ex
                        if raw_ref_ex in ("binance", "bybit", "bingx", "bitunix", "weex")
                        else None
                    )
                    root_opportunity_id = self.opportunity_tracker.register_root_opportunity(
                        primary_event_id=str(event_id),
                        symbol=symbol,
                        direction=direction_norm,
                        registered_market_ts_ms=event_ms,
                        registered_available_ts_ms=recv_ms,
                        primary_trigger_source=source,
                        candidate_id=candidate_id,
                        reference_exchange=clean_ref_ex,
                        metadata={
                            "event_type": event_type,
                            "vol_24h_usd": vol_24h_usd,
                            "candidate_id": candidate_id,
                        },
                    )
                    if root_opportunity_id:
                        self._candidate_root_ids[candidate_id] = root_opportunity_id
                except Exception:
                    logger.debug("OpportunityTracker ROOT registration skipped", exc_info=True)

            if low_liquidity:
                if root_opportunity_id and self._tracker_enabled():
                    try:
                        self.opportunity_tracker.update_root_baseline_outcome(
                            root_opportunity_id,
                            baseline_outcome="REJECTED",
                            baseline_reject_reason="LOW_LIQUIDITY_24H",
                            baseline_stage_reached="LIQUIDITY_FILTER",
                        )
                    except Exception:
                        pass
                self._record_evaluation(
                    entry,
                    now,
                    "REJECTED",
                    "LOW_LIQUIDITY_24H",
                    extra_fields={
                        "candidate_id": candidate_id,
                        "profile_id": "BASELINE",
                        "candidate_policy_version": CANDIDATE_POLICY_VERSION,
                        "execution_policy_version": EXECUTION_POLICY_VERSION,
                        "fill_model_version": FILL_MODEL_VERSION,
                        "risk_model_version": RISK_MODEL_VERSION,
                        "config_hash": self._config_hash(),
                        "structural_signal": False,
                        "executable_signal": False,
                    },
                )
                accepted.append(event_id)
                continue

            if int(event_ts) > now:
                if root_opportunity_id and self._tracker_enabled():
                    try:
                        self.opportunity_tracker.update_root_baseline_outcome(
                            root_opportunity_id,
                            baseline_outcome="REJECTED",
                            baseline_reject_reason="INVALID_EVENT_TIME",
                            baseline_stage_reached="INGESTION",
                        )
                    except Exception:
                        pass
                self._record_evaluation(
                    entry,
                    now,
                    "REJECTED",
                    "INVALID_EVENT_TIME",
                    primary_engine_reason="INVALID_EVENT_TIME",
                    extra_fields={
                        "candidate_id": candidate_id,
                        "profile_id": "BASELINE",
                        "config_hash": self._config_hash(),
                        "structural_signal": False,
                        "executable_signal": False,
                    },
                )
                accepted.append(event_id)
                continue

            hypotheses = build_impulse_hypotheses(int(event_ts), now, lifecycle_cfg)
            try:
                already_signaled = any(
                    storage.has_signal_for_impulse(
                        symbol,
                        int(h.impulse_close_ts),
                        strategy_version=APC_VERSION,
                        profile_id="BASELINE",
                    )
                    for h in hypotheses
                )
            except Exception:
                already_signaled = False
            if already_signaled:
                continue
            latest_close = (
                max(int(h.impulse_close_ts) for h in hypotheses)
                if hypotheses
                else int(event_ts)
            )
            event_age = now - int(event_ts)
            stale_for_registration = (
                event_age > int(self.config.max_event_age_for_registration_sec)
                or not hypotheses
                or now
                > latest_close
                + 60
                + int(self.config.engine_config.entry_ttl_sec)
            )
            if stale_for_registration:
                if root_opportunity_id and self._tracker_enabled():
                    try:
                        self.opportunity_tracker.update_root_baseline_outcome(
                            root_opportunity_id,
                            baseline_outcome="REJECTED",
                            baseline_reject_reason="SIGNAL_EXPIRED",
                            baseline_stage_reached="REGISTRATION_TTL",
                        )
                    except Exception:
                        pass
                self._record_evaluation(
                    entry,
                    now,
                    "REJECTED",
                    "SIGNAL_EXPIRED",
                    primary_engine_reason="SIGNAL_EXPIRED",
                    extra_fields={
                        "candidate_id": candidate_id,
                        "profile_id": "BASELINE",
                        "config_hash": self._config_hash(),
                        "structural_signal": False,
                        "executable_signal": False,
                    },
                )
                accepted.append(event_id)
                continue

            if self.config.candidate_merge_events:
                merged = False
                try:
                    existing_candidates = storage.get_active_candidates(
                        strategy_version=APC_VERSION, symbol=symbol
                    )
                except Exception:
                    existing_candidates = []
                for record in existing_candidates:
                    if int(record.expires_ts) < now:
                        continue
                    same_or_unknown = (
                        record.direction == direction_norm
                        or record.direction == "UNKNOWN"
                        or direction_norm == "UNKNOWN"
                    )
                    if not same_or_unknown:
                        continue
                    try:
                        events = json.loads(record.source_events_json or "[]")
                    except (TypeError, ValueError):
                        events = []
                    if not isinstance(events, list):
                        events = []
                    if event_id not in [str(item) for item in events]:
                        events.append(event_id)
                    updated_direction = (
                        direction_norm
                        if record.direction == "UNKNOWN"
                        and direction_norm in ("LONG", "SHORT")
                        else record.direction
                    )
                    updated = replace(
                        record,
                        direction=updated_direction,
                        source_events_json=json.dumps(
                            events,
                            sort_keys=True,
                            separators=(",", ":"),
                            ensure_ascii=False,
                        ),
                        updated_ts=now,
                    )
                    storage.upsert_candidate(updated)
                    merged_context = dict(
                        self._candidate_context.get(record.candidate_id) or {}
                    )
                    for key, value in context.items():
                        if merged_context.get(key) is None and value is not None:
                            merged_context[key] = value
                    self._candidate_context[record.candidate_id] = merged_context
                    merged = True
                    break
                if merged:
                    continue

            expires_ts = now + int(self.config.candidate_ttl_sec)
            with self._lock:
                symbol_cd_until = int(self._symbol_cooldown_until.get(symbol, 0))
                streak_cd_until = int(self._loss_streak_cooldown_until)
            if streak_cd_until > expires_ts:
                reason = "LOSS_STREAK_COOLDOWN"
            elif symbol_cd_until > expires_ts:
                reason = "SYMBOL_COOLDOWN"
            else:
                reason = None
            if reason is not None:
                self._record_evaluation(
                    entry,
                    now,
                    "REJECTED",
                    reason,
                    extra_fields={
                        "candidate_id": candidate_id,
                        "profile_id": "BASELINE",
                        "candidate_policy_version": CANDIDATE_POLICY_VERSION,
                        "execution_policy_version": EXECUTION_POLICY_VERSION,
                        "fill_model_version": FILL_MODEL_VERSION,
                        "risk_model_version": RISK_MODEL_VERSION,
                        "config_hash": self._config_hash(),
                        "structural_signal": False,
                        "executable_signal": False,
                    },
                )
                with self._lock:
                    self._ingest_notifications.append(
                        {
                            "kind": "evaluation_rejected",
                            "event_id": event_id,
                            "exchange": exchange,
                            "symbol": symbol,
                            "reason": reason,
                        }
                    )
                accepted.append(event_id)
                continue

            closes = [int(h.impulse_close_ts) for h in hypotheses]
            closed = [c for c in closes if c <= now]
            containing_close = ((int(event_ts) // 60) + 1) * 60
            if (
                source == "apc_fast_scan"
                and int(event_ts) // 60 == now // 60
                and containing_close > now
            ):
                next_eval_ts = containing_close
                state = CandidateState.WAIT_IMPULSE_CLOSE.value
            else:
                if closed:
                    check_times = [close_ts + 120 for close_ts in closed]
                    state = CandidateState.DETECTED.value
                else:
                    check_times = list(closes)
                    state = CandidateState.WAIT_IMPULSE_CLOSE.value
                latest_closed_close = (now // 60) * 60
                next_eval_ts = min(check_times) if check_times else latest_closed_close
                if next_eval_ts < latest_closed_close:
                    next_eval_ts = latest_closed_close
            hypotheses_json = json.dumps(
                [
                    {
                        "impulse_open_ts": int(h.impulse_open_ts),
                        "impulse_close_ts": int(h.impulse_close_ts),
                        "offset_sec": int(h.offset_sec),
                        "status": str(h.status),
                        "evaluated_k": [int(k) for k in h.evaluated_k],
                        "reject_reason": h.reject_reason,
                    }
                    for h in hypotheses
                ],
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
            )
            record = APCCandidateRecord(
                candidate_id=candidate_id,
                strategy_version=APC_VERSION,
                symbol=symbol,
                direction=direction_norm,
                primary_event_id=event_id,
                event_market_ts=int(event_ts),
                event_received_ts=int(received_ts),
                created_ts=now,
                expires_ts=expires_ts,
                next_evaluation_ts=int(next_eval_ts),
                state=state,
                candidate_policy_version=CANDIDATE_POLICY_VERSION,
                execution_policy_version=EXECUTION_POLICY_VERSION,
                source_events_json=json.dumps(
                    [event_id], sort_keys=True, separators=(",", ":")
                ),
                event_price_before=context.get("event_price_before"),
                event_price_after=context.get("event_price_after"),
                event_move_pct=context.get("event_move_pct"),
                event_window_sec=context.get("event_window_sec"),
                impulse_hypotheses_json=hypotheses_json,
                evaluated_k_json="[]",
                updated_ts=now,
            )
            storage.upsert_candidate(record)
            accepted.append(event_id)
        return accepted

    def sync_from_radar_db(
        self,
        now_ts: Optional[int] = None,
        lookback_sec: int = 180,
    ) -> list[str]:
        now = int(now_ts) if now_ts is not None else int(time.time())
        self._maybe_recover(now)
        with self._lock:
            last_id = int(self._last_seen_radar_event_id)
        try:
            with db.connect() as conn:
                rows = conn.execute(
                    """
                    SELECT id, source, external_id, symbol, event_type, direction,
                           price, meta_json, window_label, change_pct, vol_24h_usd,
                           created_at
                    FROM radar_events
                    WHERE id > ?
                    ORDER BY id DESC
                    LIMIT 500
                    """,
                    (last_id,),
                ).fetchall()
                rows = list(reversed(rows))
        except sqlite3.OperationalError:
            return []
        if not rows:
            return []
        max_id = max(int(row["id"]) for row in rows)
        with self._lock:
            if max_id > self._last_seen_radar_event_id:
                self._last_seen_radar_event_id = max_id

        cutoff = now - max(0, int(lookback_sec))
        context_cutoff = now - _CONTEXT_WINDOW_SEC
        rows_cutoff = min(cutoff, context_cutoff)

        candidates: list[dict[str, Any]] = []
        context_events: list[dict[str, Any]] = []
        for row in rows:
            event_ts = _parse_ts(row["created_at"])
            if event_ts is None:
                continue
            if event_ts < rows_cutoff or event_ts > now:
                continue
            meta: dict[str, Any] = {}
            raw_meta = row["meta_json"]
            if raw_meta:
                try:
                    parsed = json.loads(raw_meta)
                except (TypeError, ValueError):
                    parsed = {}
                if isinstance(parsed, dict):
                    meta = parsed
            symbol_norm = _normalize_symbol(row["symbol"])
            if not symbol_norm:
                continue
            base = _base_asset(symbol_norm)
            event_type = str(row["event_type"] or "").strip().upper()
            source = str(row["source"] or "radar")
            direction_norm = normalize_direction(row["direction"], event_type)
            window_seconds = _window_seconds_from(meta, row["window_label"])
            venue = _venue_key(meta, source)
            state_ctx = _radar_state_metrics(base, symbol_norm)
            oi_change_pct = _first_optional_float(
                meta.get("oi_change_pct"),
                row["change_pct"] if event_type == "OI_SPIKE" else None,
                state_ctx.get("oi_change_pct"),
            )
            oi_change_coins_pct = _first_optional_float(
                meta.get("oi_change_coins_pct"),
                meta.get("oi_change_coins"),
                state_ctx.get("oi_change_coins_pct"),
            )
            funding_rate_pct = _first_optional_float(
                meta.get("funding_rate_pct"),
                state_ctx.get("funding_rate_pct"),
            )
            vol_24h_usd = _first_optional_float(
                row["vol_24h_usd"],
                meta.get("vol_24h_usd"),
                state_ctx.get("vol_24h_usd"),
            )
            change_5m = _first_optional_float(
                meta.get("change_5m"),
                meta.get("pct_5m"),
                state_ctx.get("change_5m"),
                row["change_pct"]
                if str(row["window_label"] or "").strip().lower() == "5m"
                and event_type not in ("OI_SPIKE", "LIQUIDATION")
                else None,
            )
            price_change_5m_pct = _first_optional_float(
                meta.get("price_change_5m_pct"),
                change_5m,
            )

            if event_type in _CONTEXT_EVENT_TYPES and event_ts >= context_cutoff:
                context_events.append(
                    {
                        "base": base,
                        "ts": int(event_ts),
                        "event_type": event_type,
                        "direction": direction_norm,
                        "source": source,
                        "venue": venue,
                        "meta": meta,
                        "oi_change_pct": _optional_float(oi_change_pct)
                        if event_type == "OI_SPIKE"
                        else None,
                        "oi_change_coins_pct": _optional_float(oi_change_coins_pct),
                        "price_change_5m_pct": _optional_float(price_change_5m_pct),
                    }
                )

            if event_ts < cutoff:
                continue
            if event_type in ("PUMP", "DUMP", "VOLUME_SURGE"):
                can_trigger = window_seconds is None or window_seconds <= _FAST_PRICE_WINDOW_MAX_SEC
            elif event_type in ("BUY_SPIKE", "SELL_SPIKE"):
                can_trigger = (
                    window_seconds is not None
                    and window_seconds <= _FAST_SPIKE_WINDOW_MAX_SEC
                )
            else:
                can_trigger = False
            if not can_trigger:
                continue

            external_id = row["external_id"]
            event_id = str(external_id) if external_id else f"radar:{int(row['id'])}"
            candidate: dict[str, Any] = {
                "event_id": event_id,
                "source": source,
                "symbol": str(row["symbol"] or ""),
                "event_type": event_type,
                "direction": str(row["direction"] or ""),
                "event_ts": int(event_ts),
                "received_ts": now,
                "oi_change_pct": oi_change_pct,
                "oi_change_coins_pct": oi_change_coins_pct,
                "price_change_5m_pct": price_change_5m_pct,
                "funding_rate_pct": funding_rate_pct,
                "vol_24h_usd": vol_24h_usd,
                "change_5m": change_5m,
                "window_seconds": window_seconds,
                "window_label": row["window_label"],
                "venue": venue,
                "raw_payload_json": raw_meta,
                "event_price_after": _optional_float(row["price"]),
                "event_move_pct": _optional_float(row["change_pct"]),
                "event_window_sec": window_seconds,
            }
            price_after = _optional_float(row["price"])
            move_pct = _optional_float(row["change_pct"])
            if price_after is not None and move_pct is not None:
                try:
                    factor = 1.0 + move_pct / 100.0
                    if factor > 0:
                        candidate["event_price_before"] = price_after / factor
                except Exception:
                    pass
            if isinstance(meta.get("exchange"), str) and meta.get("exchange"):
                candidate["exchange"] = meta["exchange"]
            candidates.append(candidate)

        self._record_symbol_context(context_events, now)
        if not candidates:
            return []
        return self.ingest_candidates(candidates, now_ts=now)

    def _record_symbol_context(
        self,
        events: list[dict[str, Any]],
        now: int,
    ) -> None:
        """Keep a rolling 15-minute context buffer per normalized base asset."""
        cutoff = int(now) - _CONTEXT_WINDOW_SEC
        with self._lock:
            for base, records in list(self._symbol_context.items()):
                fresh = [r for r in records if int(r.get("ts") or 0) >= cutoff]
                if fresh:
                    self._symbol_context[base] = fresh
                else:
                    self._symbol_context.pop(base, None)
            for event in events:
                base = str(event.get("base") or "")
                ts = int(event.get("ts") or 0)
                if not base or ts < cutoff:
                    continue
                bucket = self._symbol_context.setdefault(base, [])
                bucket.append(event)
                bucket.sort(key=lambda r: int(r.get("ts") or 0))

    def _safe_fetch_24h_stats(
        self,
        exchange: str,
        symbol: str,
        now: int,
    ) -> Optional[dict[str, Any]]:
        method = getattr(self.market_data, "fetch_24h_ticker_stats", None)
        if not callable(method):
            return None
        try:
            stats = method(
                exchange,
                symbol,
                reference_exchanges=self.config.reference_exchanges,
                now_ts=now,
            )
        except TypeError:
            try:
                stats = method(exchange, symbol)
            except Exception:
                return None
        except Exception:
            return None
        return stats if isinstance(stats, dict) else None

    def _safe_fetch_coin_oi_delta(self, symbol: str, now: int) -> Optional[float]:
        method = getattr(self.market_data, "fetch_coin_oi_delta_5m", None)
        if not callable(method):
            return None
        try:
            value = method(
                symbol,
                reference_exchanges=self.config.reference_exchanges,
                now_ts=now,
            )
        except TypeError:
            try:
                value = method(symbol)
            except Exception:
                return None
        except Exception:
            return None
        return _optional_float(value)

    def _btc_shock_metrics(
        self, now: int
    ) -> tuple[Optional[float], Optional[float]]:
        now = int(now)
        with self._lock:
            cached = self._btc_shock_cache
        if cached is not None and 0 <= now - int(cached[0]) < 10:
            return cached[1], cached[2]

        pct_5m: Optional[float] = None
        range_1m: Optional[float] = None
        candles: list[Any] = []
        get_meta = getattr(self.market_data, "get_contract_meta", None)
        ref_method = getattr(self.market_data, "fetch_reference_1m_candles", None)
        closed_method = getattr(self.market_data, "fetch_closed_1m_candles", None)
        for venue in self.config.preferred_exchanges:
            if venue not in market_data_mod.SUPPORTED_EXCHANGES:
                continue
            meta = None
            if callable(get_meta):
                try:
                    meta = get_meta(venue, "BTCUSDT", now_ts=now)
                except Exception:
                    meta = None
            if meta is None:
                if callable(closed_method):
                    try:
                        result = closed_method(
                            venue, "BTCUSDT", limit=10, now_ts=now
                        )
                        if isinstance(result, tuple) and len(result) >= 2:
                            candles = list(result[1] or [])
                    except Exception:
                        candles = []
                    if candles:
                        break
                continue
            try:
                if callable(ref_method) and self.config.reference_exchanges:
                    result = ref_method(
                        meta,
                        limit=10,
                        now_ts=now,
                        reference_exchanges=self.config.reference_exchanges,
                    )
                    if isinstance(result, tuple) and len(result) >= 3:
                        candles = list(result[1] or [])
                elif callable(closed_method):
                    result = closed_method(
                        venue, "BTCUSDT", limit=10, now_ts=now
                    )
                    if isinstance(result, tuple) and len(result) >= 2:
                        candles = list(result[1] or [])
            except Exception:
                candles = []
            if candles:
                break
            if (
                callable(ref_method)
                and callable(closed_method)
                and self.config.reference_exchanges
            ):
                try:
                    result = closed_method(
                        venue, "BTCUSDT", limit=10, now_ts=now
                    )
                    if isinstance(result, tuple) and len(result) >= 2:
                        candles = list(result[1] or [])
                except Exception:
                    candles = []
                if candles:
                    break

        if candles:
            try:
                ordered = sorted(
                    (c for c in candles if getattr(c, "ts", None) is not None),
                    key=lambda c: int(c.ts),
                )
            except Exception:
                ordered = []
            if ordered:
                last = ordered[-1]
                try:
                    last_low = float(last.low)
                    if last_low > 0:
                        range_1m = (
                            (float(last.high) - last_low) / last_low * 100.0
                        )
                    ref_candle = None
                    target_ts = int(last.ts) - 300
                    for candle in ordered:
                        if int(candle.ts) == target_ts:
                            ref_candle = candle
                            break
                    if ref_candle is None and len(ordered) >= 6:
                        ref_candle = ordered[-6]
                    if ref_candle is not None and float(ref_candle.close) > 0:
                        pct_5m = (
                            (float(last.close) - float(ref_candle.close))
                            / float(ref_candle.close)
                            * 100.0
                        )
                except Exception:
                    pass

        if pct_5m is None:
            try:
                from backend.radar.state import (
                    _LOCK as radar_lock,
                    _STATE as radar_state,
                )

                with radar_lock:
                    klines = radar_state.get("klines_metrics") or {}
                    tickers = radar_state.get("weex_tickers") or {}
                    kmetrics = _metric_dict_for_symbol(klines, "BTC", "BTCUSDT")
                    tmetrics = _metric_dict_for_symbol(tickers, "BTC", "BTCUSDT")
                raw_change = kmetrics.get("change_5m")
                if raw_change is None:
                    raw_change = kmetrics.get("pct_5m")
                if raw_change is None:
                    raw_change = tmetrics.get("change_5m")
                if raw_change is None:
                    raw_change = tmetrics.get("pct_5m")
                pct_5m = _optional_float(raw_change)
            except Exception:
                pct_5m = None

        with self._lock:
            self._btc_shock_cache = (now, pct_5m, range_1m)
            self._btc_shock_last_5m_pct = pct_5m
            self._btc_shock_last_1m_range_pct = range_1m
        return pct_5m, range_1m

    def _update_btc_shock(self, now: int) -> tuple[Optional[float], Optional[float]]:
        pct_5m, range_1m = self._btc_shock_metrics(now)
        shocked = False
        threshold_5m = float(self.config.btc_shock_5m_pct)
        threshold_range = float(self.config.btc_shock_1m_range_pct)
        if (
            threshold_5m > 0
            and pct_5m is not None
            and abs(float(pct_5m)) >= threshold_5m
        ):
            shocked = True
        if (
            threshold_range > 0
            and range_1m is not None
            and float(range_1m) >= threshold_range
        ):
            shocked = True
        if shocked and int(self.config.btc_shock_cooldown_sec) > 0:
            with self._lock:
                self._btc_shock_until_ts = max(
                    int(self._btc_shock_until_ts),
                    int(now) + int(self.config.btc_shock_cooldown_sec),
                )
        return pct_5m, range_1m

    def _fetch_closed_1h_candles_safe(
        self, meta: Any, now: int
    ) -> list[Any]:
        method = getattr(self.market_data, "fetch_closed_1h_candles", None)
        if not callable(method):
            return []
        try:
            result = method(
                meta,
                limit=24,
                reference_exchanges=self.config.reference_exchanges,
                now_ts=now,
            )
        except TypeError:
            try:
                result = method(meta, limit=24, now_ts=now)
            except Exception:
                return []
        except Exception:
            return []
        if not isinstance(result, (list, tuple)):
            return []
        return [
            candle
            for candle in result
            if hasattr(candle, "high")
            and hasattr(candle, "low")
            and hasattr(candle, "close")
            and hasattr(candle, "ts")
        ]

    def _resolve_24h_high_low_ticks(
        self,
        entry: dict[str, Any],
        meta: Any,
        now: int,
    ) -> tuple[Optional[int], Optional[int]]:
        high_value = entry.get("high_24h")
        low_value = entry.get("low_24h")
        if high_value is None or low_value is None:
            stats = self._safe_fetch_24h_stats(
                str(entry.get("exchange") or ""),
                str(entry.get("symbol") or ""),
                now,
            )
            if stats:
                if stats.get("high_24h") is not None:
                    entry["high_24h"] = stats.get("high_24h")
                if stats.get("low_24h") is not None:
                    entry["low_24h"] = stats.get("low_24h")
                high_value = entry.get("high_24h")
                low_value = entry.get("low_24h")

        def _to_ticks(value: Any) -> Optional[int]:
            if value is None or isinstance(value, bool):
                return None
            try:
                dec = Decimal(str(value))
                if not dec.is_finite() or dec <= 0:
                    return None
                return int(price_to_ticks(dec, meta.tick_size))
            except Exception:
                return None

        return _to_ticks(high_value), _to_ticks(low_value)

    def _htf_wall_rejection_reason(
        self,
        entry: dict[str, Any],
        meta: Any,
        signal: Signal,
        confirmation_candle: Any,
        now: int,
    ) -> Optional[str]:
        ratio = float(self.config.htf_wall_tp1_ratio)
        if ratio <= 0:
            return None
        high_ticks, low_ticks = self._resolve_24h_high_low_ticks(
            entry, meta, now
        )
        h1_candles = self._fetch_closed_1h_candles_safe(meta, now)
        levels: set[int] = set()
        if signal.side == "LONG":
            if high_ticks is not None:
                levels.add(int(high_ticks))
            if h1_candles:
                levels.add(max(int(c.high) for c in h1_candles))
                for idx in range(2, len(h1_candles) - 2):
                    pivot = h1_candles[idx].high
                    if pivot >= max(
                        h1_candles[idx - 2].high,
                        h1_candles[idx - 1].high,
                        h1_candles[idx + 1].high,
                        h1_candles[idx + 2].high,
                    ):
                        levels.add(int(pivot))
            confirmation_close = int(confirmation_candle.close)
            recent_cutoff = int(now) - 6 * 3600
            recent_h1 = [
                c for c in h1_candles if int(c.ts) >= recent_cutoff
            ]
            candidates = []
            for level in levels:
                if level <= int(signal.entry):
                    continue
                if confirmation_close >= level:
                    continue
                if any(int(c.close) > level for c in recent_h1):
                    continue
                candidates.append(level)
            if not candidates:
                return None
            nearest_wall = min(candidates)
            distance = nearest_wall - int(signal.entry)
            tp1_dist = abs(int(signal.tp1) - int(signal.entry))
            if tp1_dist > 0 and distance < ratio * tp1_dist:
                return "HTF_WALL_AHEAD"
            return None

        if low_ticks is not None:
            levels.add(int(low_ticks))
        if h1_candles:
            levels.add(min(int(c.low) for c in h1_candles))
            for idx in range(2, len(h1_candles) - 2):
                pivot = h1_candles[idx].low
                if pivot <= min(
                    h1_candles[idx - 2].low,
                    h1_candles[idx - 1].low,
                    h1_candles[idx + 1].low,
                    h1_candles[idx + 2].low,
                ):
                    levels.add(int(pivot))
        confirmation_close = int(confirmation_candle.close)
        recent_cutoff = int(now) - 6 * 3600
        recent_h1 = [c for c in h1_candles if int(c.ts) >= recent_cutoff]
        candidates = []
        for level in levels:
            if level >= int(signal.entry):
                continue
            if confirmation_close <= level:
                continue
            if any(int(c.close) < level for c in recent_h1):
                continue
            candidates.append(level)
        if not candidates:
            return None
        nearest_wall = max(candidates)
        distance = int(signal.entry) - nearest_wall
        tp1_dist = abs(int(signal.entry) - int(signal.tp1))
        if tp1_dist > 0 and distance < ratio * tp1_dist:
            return "HTF_WALL_AHEAD"
        return None

    def _context_extra_features(
        self,
        entry: dict[str, Any],
        now: int,
    ) -> dict[str, Optional[bool]]:
        """Compute taker/oi/cross-exchange confirmation from the rolling radar context."""
        now = int(now)
        base = _base_asset(entry.get("symbol") or "")
        with self._lock:
            records = [
                dict(r)
                for r in self._symbol_context.get(base, [])
                if now - _CONTEXT_WINDOW_SEC <= int(r.get("ts") or 0) <= now
            ]

        side = entry.get("direction")
        if side not in ("LONG", "SHORT"):
            side = None

        def _record_direction(record: dict[str, Any]) -> Optional[str]:
            if record.get("event_type") == "LIQUIDATION":
                liq_side = str((record.get("meta") or {}).get("liquidated_side") or "").upper()
                if liq_side == "SHORT":
                    return "LONG"
                if liq_side == "LONG":
                    return "SHORT"
            return record.get("direction")

        taker_confirmed: Optional[bool] = None
        if side is not None:
            seen = False
            favorable = False
            for record in records:
                if now - int(record.get("ts") or 0) > _TAKER_WINDOW_SEC:
                    continue
                if record.get("event_type") not in ("BUY_SPIKE", "SELL_SPIKE", "LIQUIDATION"):
                    continue
                seen = True
                if _record_direction(record) == side:
                    favorable = True
            if seen:
                taker_confirmed = favorable

        oi_change: Optional[float] = None
        oi_change_coins: Optional[float] = _optional_float(
            entry.get("oi_change_coins_pct")
        )
        try:
            from backend.radar.state import _LOCK as radar_lock, _STATE as radar_state

            with radar_lock:
                raw_deriv = radar_state.get("derivatives_metrics") or {}
                symbol_norm = _normalize_symbol(entry.get("symbol"))
                for key in (base, symbol_norm):
                    metrics = raw_deriv.get(key)
                    if isinstance(metrics, dict):
                        if oi_change is None and metrics.get("oi_change_pct") is not None:
                            oi_change = _optional_float(metrics.get("oi_change_pct"))
                        if oi_change_coins is None:
                            raw_coins = (
                                metrics.get("oi_change_coins_pct")
                                if metrics.get("oi_change_coins_pct") is not None
                                else metrics.get("oi_change_coins")
                            )
                            if raw_coins is not None:
                                oi_change_coins = _optional_float(raw_coins)
                        if oi_change is not None and oi_change_coins is not None:
                            break
        except Exception:
            pass
        if oi_change is None or oi_change_coins is None:
            oi_records = [
                r
                for r in records
                if r.get("event_type") == "OI_SPIKE"
                and now - int(r.get("ts") or 0) <= _OI_SPIKE_WINDOW_SEC
            ]
            oi_records.sort(key=lambda r: int(r.get("ts") or 0), reverse=True)
            for record in oi_records:
                if oi_change is None:
                    value = _optional_float(record.get("oi_change_pct"))
                    if value is None:
                        value = _optional_float(record.get("change_pct"))
                    if value is not None:
                        oi_change = value
                if oi_change_coins is None:
                    coin_value = _optional_float(record.get("oi_change_coins_pct"))
                    if coin_value is not None:
                        oi_change_coins = coin_value
                if oi_change is not None or oi_change_coins is not None:
                    break
        if oi_change_coins is None:
            provider_coins = self._safe_fetch_coin_oi_delta(
                _normalize_symbol(entry.get("symbol")), now
            )
            if provider_coins is not None:
                oi_change_coins = provider_coins
                entry["oi_change_coins_pct"] = provider_coins
        if oi_change is None:
            oi_change = _optional_float(entry.get("oi_change_pct"))
        if oi_change_coins is None:
            oi_change_coins = _optional_float(entry.get("oi_change_coins_pct"))
        price_change_5m = _first_optional_float(
            entry.get("price_change_5m_pct"),
            entry.get("change_5m"),
        )
        if price_change_5m is None:
            symbol_norm = _normalize_symbol(entry.get("symbol"))
            state_ctx = _radar_state_metrics(base, symbol_norm)
            price_change_5m = state_ctx.get("change_5m")
        if price_change_5m is None:
            for record in records:
                meta = record.get("meta") or {}
                value = _first_optional_float(
                    record.get("price_change_5m_pct"),
                    meta.get("price_change_5m_pct"),
                    meta.get("change_5m"),
                    meta.get("pct_5m"),
                )
                if value is not None:
                    price_change_5m = value
                    break

        if oi_change_coins is not None:
            real_oi_delta_pct: Optional[float] = oi_change_coins
        elif (
            oi_change is not None
            and price_change_5m is not None
            and (1.0 + price_change_5m / 100.0) > 0
        ):
            real_oi_delta_pct = (
                (1.0 + oi_change / 100.0)
                / (1.0 + price_change_5m / 100.0)
                - 1.0
            ) * 100.0
        else:
            real_oi_delta_pct = None
        if real_oi_delta_pct is None:
            oi_confirmed = None
        else:
            oi_confirmed = bool(real_oi_delta_pct > 0.25)

        venues: set[str] = set()
        entry_venue = str(entry.get("venue") or "").strip().lower()
        if entry_venue:
            venues.add(entry_venue)
        if side is not None:
            for record in records:
                if now - int(record.get("ts") or 0) > _TAKER_WINDOW_SEC:
                    continue
                if _record_direction(record) != side:
                    continue
                venue = str(record.get("venue") or "").strip().lower()
                if venue:
                    venues.add(venue)
        cross_exchange_confirmed: Optional[bool] = True if len(venues) >= 2 else None

        return {
            "taker_confirmed": taker_confirmed,
            "obi_confirmed": None,
            "cross_exchange_confirmed": cross_exchange_confirmed,
            "oi_confirmed": oi_confirmed,
            "real_oi_delta_pct": real_oi_delta_pct,
        }

    # ------------------------------------------------------------------
    # Evaluation
    # ------------------------------------------------------------------

    def _record_accounting_error(
        self, exc: Exception, now_ts: int, context: str
    ) -> None:
        msg = f"{ACCOUNTING_INTEGRITY_ERROR}:{context}:{exc}"
        logger.error("APC accounting invariant violated (%s): %s", context, exc)
        with self._lock:
            self._accounting_halt = True
            self._accounting_error_count += 1
            self._last_accounting_error = msg
            self._last_accounting_error_ts = int(now_ts)

    def _record_evaluation(
        self,
        entry: dict[str, Any],
        now: int,
        status: str,
        rejection_reason: Optional[str] = None,
        *,
        signal: Optional[Signal] = None,
        metrics: Optional[Any] = None,
        meta: Optional[Any] = None,
        sync_result: Optional[Any] = None,
        primary_engine_reason: Optional[str] = None,
        extra_fields: Optional[dict[str, Any]] = None,
        frozen_snapshot: Optional[dict[str, Any]] = None,
        precomputed_report: Optional[dict[str, Any]] = None,
    ) -> dict[str, Any]:
        candidate_obj = entry.get("candidate")
        candidate_id = (
            (extra_fields or {}).get("candidate_id")
            or entry.get("candidate_id")
            or getattr(candidate_obj, "candidate_id", None)
        )
        snapshot = frozen_snapshot
        if snapshot is None and candidate_id is not None:
            snapshot = self._diag_snapshots.get(str(candidate_id))
        if snapshot is None:
            snapshot = self._make_diag_snapshot(
                candidate_obj if isinstance(candidate_obj, APCCandidateRecord) else None,
                decision_sec=int(now),
                entry=entry,
                sync_result=sync_result,
                meta=meta,
                execution_venue=(
                    getattr(meta, "exchange", None)
                    if meta is not None
                    else (str(entry.get("exchange")) if entry.get("exchange") else None)
                ),
                structural_signal=bool((extra_fields or {}).get("structural_signal")),
                executable_signal=bool((extra_fields or {}).get("executable_signal")),
                status=status,
                primary_reject_reason=primary_engine_reason or rejection_reason,
            )
        else:
            snapshot = dict(snapshot)
        snapshot["decision_sec"] = int(now)
        snapshot["status"] = status
        snapshot["primary_reject_reason"] = (
            None
            if str(status).upper() == "SIGNAL"
            else (primary_engine_reason or rejection_reason)
        )
        if sync_result is not None:
            snapshot["sync_quote"] = sync_result
            snapshot["abs_basis_pct"] = getattr(sync_result, "abs_basis_pct", None)
            snapshot["quote_time_skew_ms"] = getattr(
                sync_result, "quote_time_skew_ms", None
            )
        if meta is not None:
            snapshot["exec_meta"] = meta
            exchange = getattr(meta, "exchange", None)
            if exchange:
                snapshot["execution_venue"] = str(exchange)
        if extra_fields:
            if "structural_signal" in extra_fields:
                snapshot["structural_signal"] = bool(extra_fields["structural_signal"])
            if "executable_signal" in extra_fields:
                snapshot["executable_signal"] = bool(extra_fields["executable_signal"])
            if extra_fields.get("trade_opened"):
                snapshot["trade_opened"] = True
        if not snapshot.get("context"):
            snapshot["context"] = self._diag_context(entry, candidate_obj, int(now))
        snapshot["vol_24h_usd"] = snapshot.get("vol_24h_usd", entry.get("vol_24h_usd"))
        snapshot["funding_rate_pct"] = snapshot.get(
            "funding_rate_pct", entry.get("funding_rate_pct")
        )
        snapshot["oi_change_pct"] = snapshot.get(
            "oi_change_pct", entry.get("oi_change_pct")
        )
        report = (
            precomputed_report
            if precomputed_report is not None
            else build_diagnostic_report(snapshot)
        )
        kwargs: dict[str, Any] = {
            "event_id": entry["event_id"],
            "exchange": entry["exchange"],
            "symbol": entry["symbol"],
            "eval_ts": int(now),
            "status": status,
            "impulse_key": entry.get("impulse_key"),
            "impulse_close_ts": entry.get("impulse_close_ts"),
            "rejection_reason": rejection_reason,
            "oi_change_pct": entry.get("oi_change_pct"),
            "funding_rate_pct": entry.get("funding_rate_pct"),
            "signal_model_version": SIGNAL_MODEL_VERSION,
            "primary_engine_reason": primary_engine_reason,
        }
        if sync_result is not None:
            ref_quote = getattr(sync_result, "ref_quote", None)
            exec_quote = getattr(sync_result, "exec_quote", None)
            kwargs.update(
                reference_exchange=getattr(sync_result, "reference_exchange", None),
                reference_symbol=getattr(sync_result, "reference_symbol", None),
                price_scale=getattr(sync_result, "price_scale", None),
                ref_bid=getattr(ref_quote, "bid_raw", None) if ref_quote is not None else None,
                ref_ask=getattr(ref_quote, "ask_raw", None) if ref_quote is not None else None,
                ref_mid=getattr(ref_quote, "mid_raw", None) if ref_quote is not None else None,
                ref_quote_ts_ms=getattr(ref_quote, "exchange_event_ts_ms", None) if ref_quote is not None else None,
                ref_received_ts_ms=getattr(ref_quote, "response_received_ts_ms", None) if ref_quote is not None else None,
                ref_quote_age_ms=getattr(ref_quote, "quote_age_ms", None) if ref_quote is not None else None,
                ref_rtt_ms=getattr(ref_quote, "network_rtt_ms", None) if ref_quote is not None else None,
                ref_ts_source=getattr(ref_quote, "timestamp_source", None) if ref_quote is not None else None,
                ref_ts_reliability=getattr(ref_quote, "timestamp_reliability", None) if ref_quote is not None else None,
                exec_bid=getattr(exec_quote, "bid_raw", None) if exec_quote is not None else None,
                exec_ask=getattr(exec_quote, "ask_raw", None) if exec_quote is not None else None,
                exec_mid=getattr(exec_quote, "mid_raw", None) if exec_quote is not None else None,
                exec_quote_ts_ms=getattr(exec_quote, "exchange_event_ts_ms", None) if exec_quote is not None else None,
                exec_received_ts_ms=getattr(exec_quote, "response_received_ts_ms", None) if exec_quote is not None else None,
                exec_quote_age_ms=getattr(exec_quote, "quote_age_ms", None) if exec_quote is not None else None,
                exec_rtt_ms=getattr(exec_quote, "network_rtt_ms", None) if exec_quote is not None else None,
                exec_ts_source=getattr(exec_quote, "timestamp_source", None) if exec_quote is not None else None,
                exec_ts_reliability=getattr(exec_quote, "timestamp_reliability", None) if exec_quote is not None else None,
                quote_time_skew_ms=getattr(sync_result, "quote_time_skew_ms", None),
                signed_basis_pct=getattr(sync_result, "signed_basis_pct", None),
                abs_basis_pct=getattr(sync_result, "abs_basis_pct", None),
                basis_threshold_pct=getattr(sync_result, "basis_threshold_pct", None),
                spread_pct_raw=getattr(sync_result, "spread_pct_raw", None),
                spread_ticks=getattr(sync_result, "spread_ticks", None),
            )
            if spread_result := getattr(sync_result, "spread_pct_raw", None):
                kwargs.setdefault("spread_pct", spread_result)
        if extra_fields:
            for key, value in extra_fields.items():
                if value is not None:
                    kwargs[key] = value
        direction = entry.get("direction")
        side = direction if direction in ("LONG", "SHORT") else None
        if meta is not None:
            kwargs["tick_size"] = str(meta.tick_size)
        if signal is not None:
            kwargs.update(
                signal_id=f"{entry['impulse_key']}:signal",
                side=signal.side,
                atr=signal.atr,
                atr_pct=signal.atr_pct,
                rvol=signal.rvol,
                impulse_atr=signal.impulse_atr,
                pullback_ratio=signal.pullback_ratio,
                pullback_candles=signal.pullback_candles,
                spread_pct=signal.spread_pct,
                spread_pct_raw=signal.spread_pct_raw,
                cost_ticks=signal.cost_ticks,
                score=signal.score,
                grade=signal.grade,
                data_coverage=signal.data_coverage,
                net_rr=signal.net_rr,
                stop_pct=signal.stop_pct,
                total_friction_ticks=signal.total_friction_ticks,
                cost_stop_ticks=signal.cost_stop_ticks,
                cost_tp_ticks=signal.cost_tp_ticks,
                lot_split_degraded=signal.lot_split_degraded,
                lot_step_distortion=signal.lot_step_distortion,
            )
            if meta is not None:
                tick = meta.tick_size
                tp2_ticks = signal.tp2 or signal.take_profit
                kwargs.update(
                    entry_price=float(ticks_to_price(signal.entry, tick)),
                    stop_loss_price=float(ticks_to_price(signal.stop_loss, tick)),
                    take_profit_price=float(ticks_to_price(tp2_ticks, tick)),
                    tp1_price=float(ticks_to_price(signal.tp1, tick)),
                    tp2_price=float(ticks_to_price(tp2_ticks, tick)),
                    sl_stage1_price=float(ticks_to_price(signal.sl_stage1, tick)),
                    be_trigger_price=float(ticks_to_price(signal.be_trigger, tick)),
                )
        else:
            kwargs["side"] = side
            if metrics is not None:
                kwargs.update(
                    atr=getattr(metrics, "atr", None),
                    atr_pct=getattr(metrics, "atr_pct", None),
                    rvol=getattr(metrics, "rvol", None),
                    impulse_atr=getattr(metrics, "impulse_atr", None),
                    pullback_ratio=getattr(metrics, "pullback_ratio", None),
                    pullback_candles=getattr(metrics, "pullback_candles", None),
                    spread_pct=getattr(metrics, "spread_pct", None),
                    spread_pct_raw=getattr(metrics, "spread_pct_raw", None),
                    score=getattr(metrics, "score", None),
                    grade=getattr(metrics, "grade", None),
                    data_coverage=getattr(metrics, "data_coverage", None),
                    stop_pct=getattr(metrics, "stop_pct", None),
                    total_friction_ticks=getattr(metrics, "total_friction_ticks", None),
                    cost_stop_ticks=getattr(metrics, "cost_stop_ticks", None),
                    cost_tp_ticks=getattr(metrics, "cost_tp_ticks", None),
                )
        # v1.2.4 full diagnostics & funnel payload (RULE 14/18).
        if kwargs.get("score") is None and report.get("score") is not None:
            kwargs["score"] = int(report["score"])
        if kwargs.get("grade") is None and report.get("grade") is not None:
            kwargs["grade"] = str(report["grade"])
        if kwargs.get("data_coverage") is None:
            kwargs["data_coverage"] = report["data_coverage"].get("score_coverage")
        if kwargs.get("stop_pct") is None and report.get("structural_stop_pct") is not None:
            kwargs["stop_pct"] = report["structural_stop_pct"]
        if kwargs.get("spread_pct") is None:
            spread_check = report["items"].get("spread") or {}
            if spread_check.get("value") is not None:
                kwargs["spread_pct"] = spread_check.get("value")
        kwargs.update(
            {
                "all_reject_reasons_json": report["all_reject_reasons"],
                "checks_json": report["checks"],
                "data_coverage_json": report["data_coverage"],
                "failed_checks_count": report["failed_checks_count"],
                "evaluation_latency_ms": self._evaluation_latency_ms(),
                "event_age_sec": report.get("event_age_sec"),
                "confirmation_age_sec": report.get("confirmation_age_sec"),
                "body_ratio": report.get("body_ratio"),
                "structural_stop_pct": report.get("structural_stop_pct"),
                "effective_min_stop_pct": report.get("effective_min_stop_pct"),
                "friction_pct": report.get("friction_pct"),
                "stop_to_friction_ratio": report.get("stop_to_friction_ratio"),
                "net_risk_pct": report.get("net_risk_pct"),
                "tp1_distance_pct": report.get("tp1_distance_pct"),
                "tp2_distance_pct": report.get("tp2_distance_pct"),
                "tp1_atr_multiple": report.get("tp1_atr_multiple"),
                "tp2_atr_multiple": report.get("tp2_atr_multiple"),
                "pullback_k_evaluated": report.get("pullback_k_evaluated", []),
                "effective_min_stop_ticks": report.get("effective_min_stop_ticks"),
                "min_stop_by_config_ticks": report.get("min_stop_by_config_ticks"),
                "min_stop_by_friction_ticks": report.get("min_stop_by_friction_ticks"),
                "stop_cost_share_pct": report.get("stop_cost_share_pct"),
                "effective_max_stop_pct": report.get("effective_max_stop_pct"),
                "max_stop_by_target_pct": report.get("max_stop_by_target_pct"),
                "feasible_stop_width_ticks": report.get("feasible_stop_width_ticks"),
                "economic_feasibility": report.get("economic_feasibility"),
            }
        )
        storage.save_evaluation(**kwargs)
        return report

    def _risk_rejection_reason(self, entry: dict[str, Any], now: int) -> Optional[str]:
        with self._lock:
            if self._accounting_halt:
                return ACCOUNTING_INTEGRITY_ERROR
        if storage.is_apc_paused():
            return "APC_PAUSED"
        with self._lock:
            if self._loss_streak_cooldown_until > now:
                return "LOSS_STREAK_COOLDOWN"
            if self._symbol_cooldown_until.get(entry["symbol"], 0) > now:
                return "SYMBOL_COOLDOWN"
        open_trades = storage.get_open_virtual_trades()
        if len(open_trades) >= self.config.effective_max_open_positions():
            return "MAX_OPEN_POSITIONS"
        candidate_base = _base_asset(entry["symbol"])
        same_asset = sum(
            1
            for trade in open_trades
            if _base_asset(str(trade.get("symbol") or "")) == candidate_base
        )
        if same_asset >= self.config.max_positions_per_asset:
            return "MAX_ASSET_POSITIONS"
        with self._lock:
            self._sync_daily_locked(now)
            if self._daily_trades_count >= self.config.effective_max_trades_per_day():
                return "MAX_DAILY_TRADES"
            max_loss_usd = (
                self.config.paper_equity_usd * self.config.max_daily_loss_pct / 100.0
            )
            if max_loss_usd > 0 and self._daily_pnl_usd <= -max_loss_usd:
                return "MAX_DAILY_LOSS"
        return None

    def _tracker_enabled(self) -> bool:
        return bool(
            self.opportunity_tracker is not None
            and getattr(self.opportunity_tracker, "enabled", False)
        )

    def is_btc_shock_active(self, now_ts: Optional[int] = None) -> bool:
        cur_sec = int(now_ts) if now_ts is not None else int(self._resolve_now()[1])
        with self._lock:
            return cur_sec < int(self._btc_shock_until_ts)

    def _resolve_root_id_for_candidate(self, candidate: APCCandidateRecord) -> Optional[str]:
        if not self._tracker_enabled():
            return None
        root_id = self._candidate_root_ids.get(candidate.candidate_id)
        if root_id:
            return root_id
        try:
            event_ms = int(candidate.event_market_ts) * 1000
            recv_ms = int(candidate.event_received_ts or candidate.event_market_ts) * 1000
            root_id = self.opportunity_tracker.register_root_opportunity(
                primary_event_id=str(candidate.primary_event_id),
                symbol=str(candidate.symbol),
                direction=str(candidate.direction),
                registered_market_ts_ms=event_ms,
                registered_available_ts_ms=max(event_ms, recv_ms),
                primary_trigger_source="apc_candidate_recovery",
                reference_exchange=candidate.locked_reference_exchange,
            )
            if root_id:
                self._candidate_root_ids[candidate.candidate_id] = root_id
                return root_id
        except Exception:
            logger.debug("OpportunityTracker root recovery skipped", exc_info=True)
        return build_root_opportunity_id(
            primary_event_id=str(candidate.primary_event_id),
            symbol=str(candidate.symbol),
            direction=str(candidate.direction),
            registered_market_ts_ms=int(candidate.event_market_ts) * 1000,
        )

    def _track_candidate_anchors_on_candles(
        self,
        *,
        candidate: APCCandidateRecord,
        outcome: Any,
        raw_candles: Sequence[RawCandle],
        ref_meta: Optional[ContractMeta],
        cur_sec: int,
        baseline_result: Optional[Any] = None,
    ) -> None:
        """Causal E0 / E1 / E2 anchor hooks (v1.2.5.5); strictly read-only wrt BASELINE."""
        if not self._tracker_enabled():
            return
        try:
            root_id = self._resolve_root_id_for_candidate(candidate)
            if not root_id or candidate.impulse_close_ts is None:
                return
            imp_close = int(candidate.impulse_close_ts)
            imp_open = int(candidate.impulse_open_ts or (imp_close - 60))
            ref_ex = str(candidate.locked_reference_exchange or "binance").lower()
            by_ts = {int(c.ts): c for c in raw_candles}
            imp_candle = by_ts.get(imp_close)
            if imp_candle is None:
                return
            tick: Decimal
            if ref_meta is not None and getattr(ref_meta, "tick_size", None):
                tick = Decimal(str(ref_meta.tick_size)).normalize()
            else:
                px_ref = Decimal(str(imp_candle.close))
                tick = Decimal("0.01") if px_ref >= Decimal("100") else Decimal("0.0001")
            if tick <= 0:
                return

            imp_id = build_impulse_hypothesis_id(
                root_opportunity_id=root_id,
                impulse_open_ts=imp_open,
                impulse_close_ts=imp_close,
                direction=str(candidate.direction),
                reference_exchange=ref_ex,
            )
            stream_key = MarketStreamKey(
                exchange=ref_ex,
                symbol=str(candidate.symbol).upper(),
                market_type="PERP",
                data_kind="BEST_QUOTE",
                stream_generation=1,
            )
            now_ms = int(cur_sec) * 1000
            cfg_hash = self._config_hash()

            # E0: at impulse close (causal structural stop from impulse bar).
            e0_key = (candidate.candidate_id, "E0", imp_close)
            if e0_key not in self._tracked_anchor_keys:
                self._tracked_anchor_keys.add(e0_key)
                imp_low_t = price_to_ticks(Decimal(str(imp_candle.low)), tick)
                imp_high_t = price_to_ticks(Decimal(str(imp_candle.high)), tick)
                imp_close_t = price_to_ticks(Decimal(str(imp_candle.close)), tick)
                e0_stop_t = compute_e0_stop_ticks(
                    direction=str(candidate.direction),
                    stop_model=StopModelVersion.E0_STRUCTURAL_IMPULSE_V1,
                    impulse_low_ticks=imp_low_t,
                    impulse_high_ticks=imp_high_t,
                    entry_ticks=imp_close_t,
                )
                seq_id = self.opportunity_tracker.causal_store.reserve_decision_sequence_id(
                    decision_ts_ms=now_ms,
                    symbol=candidate.symbol,
                )
                e0_anchor = build_causal_entry_anchor(
                    root_opportunity_id=root_id,
                    impulse_hypothesis_id=imp_id,
                    anchor_type="E0",
                    direction=str(candidate.direction),
                    anchor_market_ts_ms=imp_close * 1000,
                    anchor_available_ts_ms=min(now_ms, imp_close * 1000 + 500),
                    decision_ts_ms=now_ms,
                    decision_sequence_id=seq_id,
                    entry_eligible_ts_ms=now_ms,
                    reference_price_ticks=imp_close_t,
                    initial_stop_ticks=e0_stop_t,
                    reference_exchange=ref_ex,
                    tick_size=str(tick),
                    config_hash=cfg_hash,
                    stop_model_version=StopModelVersion.E0_STRUCTURAL_IMPULSE_V1.value,
                    build_commit=self._build_commit,
                    run_id=self._run_id,
                )
                self.opportunity_tracker.register_anchor_and_sample(
                    anchor=e0_anchor,
                    cohort=SamplingCohort.E0_IMPULSE,
                    symbol=candidate.symbol,
                    candidate_id=candidate.candidate_id,
                    reference_entry_price=float(Decimal(imp_close_t) * tick),
                    structural_stop_price=(
                        float(Decimal(e0_stop_t) * tick) if e0_stop_t is not None else None
                    ),
                    trajectory_kind=TrajectoryKind.REFERENCE_TRAJECTORY,
                    stream_key=stream_key,
                    strategy_id="APC",
                )

            # E1: at first closed pullback candle (k=1).
            pb1_ts = imp_close + 60
            pb1_candle = by_ts.get(pb1_ts)
            e1_key = (candidate.candidate_id, "E1", pb1_ts)
            if (
                pb1_candle is not None
                and int(candidate.active_pullback_k or 0) >= 1
                and e1_key not in self._tracked_anchor_keys
            ):
                self._tracked_anchor_keys.add(e1_key)
                pb_low_t = price_to_ticks(Decimal(str(pb1_candle.low)), tick)
                pb_high_t = price_to_ticks(Decimal(str(pb1_candle.high)), tick)
                pb_close_t = price_to_ticks(Decimal(str(pb1_candle.close)), tick)
                e1_stop_t = compute_e1_stop_ticks(
                    direction=str(candidate.direction),
                    first_valid_pullback_low_ticks=pb_low_t,
                    first_valid_pullback_high_ticks=pb_high_t,
                )
                seq_id = self.opportunity_tracker.causal_store.reserve_decision_sequence_id(
                    decision_ts_ms=now_ms,
                    symbol=candidate.symbol,
                )
                e1_anchor = build_causal_entry_anchor(
                    root_opportunity_id=root_id,
                    impulse_hypothesis_id=imp_id,
                    anchor_type="E1",
                    direction=str(candidate.direction),
                    anchor_market_ts_ms=pb1_ts * 1000,
                    anchor_available_ts_ms=min(now_ms, pb1_ts * 1000 + 500),
                    decision_ts_ms=now_ms,
                    decision_sequence_id=seq_id,
                    entry_eligible_ts_ms=now_ms,
                    reference_price_ticks=pb_close_t,
                    initial_stop_ticks=e1_stop_t,
                    reference_exchange=ref_ex,
                    tick_size=str(tick),
                    config_hash=cfg_hash,
                    stop_model_version=StopModelVersion.E1_FIRST_PULLBACK_V1.value,
                    build_commit=self._build_commit,
                    run_id=self._run_id,
                )
                self.opportunity_tracker.register_anchor_and_sample(
                    anchor=e1_anchor,
                    cohort=SamplingCohort.E1_PULLBACK,
                    symbol=candidate.symbol,
                    candidate_id=candidate.candidate_id,
                    reference_entry_price=float(Decimal(pb_close_t) * tick),
                    structural_stop_price=(
                        float(Decimal(e1_stop_t) * tick) if e1_stop_t is not None else None
                    ),
                    trajectory_kind=TrajectoryKind.REFERENCE_TRAJECTORY,
                    stream_key=stream_key,
                    strategy_id="APC",
                )

            # E2: on SETUP_READY structural confirmation.
            if outcome.state == CandidateState.SETUP_READY:
                conf_ts = int(candidate.setup_confirmation_close_ts or cur_sec)
                e2_key = (candidate.candidate_id, "E2", conf_ts)
                if e2_key not in self._tracked_anchor_keys:
                    self._tracked_anchor_keys.add(e2_key)
                    conf_candle = by_ts.get(conf_ts) or raw_candles[-1]
                    ref_entry_t = price_to_ticks(Decimal(str(conf_candle.close)), tick)
                    e2_stop_t: Optional[int] = None
                    sig_obj = getattr(baseline_result, "signal", None)
                    if sig_obj is not None and getattr(sig_obj, "stop_loss", None):
                        e2_stop_t = int(sig_obj.stop_loss)
                    else:
                        e2_stop_t = compute_e1_stop_ticks(
                            direction=str(candidate.direction),
                            first_valid_pullback_low_ticks=price_to_ticks(
                                Decimal(str(conf_candle.low)), tick
                            ),
                            first_valid_pullback_high_ticks=price_to_ticks(
                                Decimal(str(conf_candle.high)), tick
                            ),
                        )
                    seq_id = self.opportunity_tracker.causal_store.reserve_decision_sequence_id(
                        decision_ts_ms=now_ms,
                        symbol=candidate.symbol,
                    )
                    e2_anchor = build_causal_entry_anchor(
                        root_opportunity_id=root_id,
                        impulse_hypothesis_id=imp_id,
                        anchor_type="E2",
                        direction=str(candidate.direction),
                        anchor_market_ts_ms=conf_ts * 1000,
                        anchor_available_ts_ms=min(now_ms, conf_ts * 1000 + 500),
                        decision_ts_ms=now_ms,
                        decision_sequence_id=seq_id,
                        entry_eligible_ts_ms=now_ms,
                        reference_price_ticks=ref_entry_t,
                        initial_stop_ticks=e2_stop_t,
                        reference_exchange=ref_ex,
                        tick_size=str(tick),
                        config_hash=cfg_hash,
                        stop_model_version=StopModelVersion.E2_BASELINE_STRUCTURAL_V1.value,
                        build_commit=self._build_commit,
                        run_id=self._run_id,
                    )
                    self.opportunity_tracker.register_anchor_and_sample(
                        anchor=e2_anchor,
                        cohort=SamplingCohort.E2_STRUCTURAL,
                        symbol=candidate.symbol,
                        candidate_id=candidate.candidate_id,
                        reference_entry_price=float(Decimal(ref_entry_t) * tick),
                        structural_stop_price=(
                            float(Decimal(e2_stop_t) * tick)
                            if e2_stop_t is not None
                            else None
                        ),
                        trajectory_kind=TrajectoryKind.REFERENCE_TRAJECTORY,
                        stream_key=stream_key,
                        strategy_id="APC",
                    )
        except Exception:
            logger.debug("OpportunityTracker candle anchor hook skipped", exc_info=True)

    def _drain_ingest_notifications(self) -> list[dict[str, Any]]:
        with self._lock:
            pending = list(self._ingest_notifications)
            self._ingest_notifications.clear()
        return pending

    def _finalize_candidate(
        self,
        candidate: APCCandidateRecord,
        reason: str,
        *,
        state: CandidateState = CandidateState.REJECTED,
        cur_sec: int,
        entry: Optional[dict[str, Any]] = None,
        metrics: Optional[Any] = None,
        signal: Optional[Signal] = None,
        meta: Optional[ContractMeta] = None,
        sync_result: Optional[Any] = None,
        primary_engine_reason: Optional[str] = None,
        structural_signal: bool = False,
        executable_signal: bool = False,
        snapshot_id: Optional[str] = None,
        execution_attempt_no: Optional[int] = None,
        extra_fields: Optional[dict[str, Any]] = None,
        notify: bool = True,
        final_reason: Optional[str] = None,
        frozen_snapshot: Optional[dict[str, Any]] = None,
    ) -> list[dict[str, Any]]:
        new_attempts = int(candidate.execution_attempts)
        if execution_attempt_no is not None:
            new_attempts = max(new_attempts, int(execution_attempt_no))
        terminal = replace(
            candidate,
            state=state.value,
            final_reject_reason=str(final_reason if final_reason is not None else reason),
            last_reject_reason=str(reason),
            execution_attempts=new_attempts,
            next_execution_retry_ts_ms=None,
            updated_ts=int(cur_sec),
        )
        eval_entry = entry or self._entry_from_candidate(
            terminal, exchange=(meta.exchange if meta is not None else None)
        )
        fields = self._candidate_version_fields(
            terminal,
            structural_signal=structural_signal,
            executable_signal=executable_signal,
            execution_attempt_no=execution_attempt_no,
            snapshot_id=snapshot_id,
        )
        if extra_fields:
            fields.update(extra_fields)
        if meta is not None:
            eval_entry["exchange"] = str(meta.exchange)

        # Compute diagnostic report once for both candidate stage_flags and evaluation row.
        snap_for_report = (
            dict(frozen_snapshot)
            if frozen_snapshot is not None
            else dict(self._diag_snapshots.get(str(terminal.candidate_id)) or {})
        )
        if not snap_for_report:
            snap_for_report = self._make_diag_snapshot(
                terminal,
                decision_sec=int(cur_sec),
                entry=eval_entry,
                sync_result=sync_result,
                meta=meta,
                execution_venue=(
                    getattr(meta, "exchange", None)
                    if meta is not None
                    else (str(eval_entry.get("exchange")) if eval_entry.get("exchange") else None)
                ),
                structural_signal=bool(structural_signal),
                executable_signal=bool(executable_signal),
                status="REJECTED",
                primary_reject_reason=primary_engine_reason or reason,
            )
        else:
            snap_for_report["candidate"] = terminal
            snap_for_report["decision_sec"] = int(cur_sec)
            snap_for_report["status"] = "REJECTED"
            snap_for_report["primary_reject_reason"] = primary_engine_reason or reason
            snap_for_report["structural_signal"] = bool(structural_signal)
            snap_for_report["executable_signal"] = bool(executable_signal)
            if sync_result is not None:
                snap_for_report["sync_quote"] = sync_result
                snap_for_report["abs_basis_pct"] = getattr(
                    sync_result, "abs_basis_pct", None
                )
                snap_for_report["quote_time_skew_ms"] = getattr(
                    sync_result, "quote_time_skew_ms", None
                )
            if meta is not None:
                snap_for_report["exec_meta"] = meta
                if getattr(meta, "exchange", None):
                    snap_for_report["execution_venue"] = str(meta.exchange)
            if not snap_for_report.get("context"):
                snap_for_report["context"] = self._diag_context(
                    eval_entry, terminal, int(cur_sec)
                )
        precomputed = build_diagnostic_report(snap_for_report)
        terminal = self._with_stage_flags(terminal, precomputed)
        try:
            storage.upsert_candidate(terminal)
        except sqlite3.Error as exc:
            self._record_db_error(exc, cur_sec)
            raise
        self._record_evaluation(
            eval_entry,
            int(cur_sec),
            "REJECTED",
            reason,
            signal=signal,
            metrics=metrics,
            meta=meta,
            sync_result=sync_result,
            primary_engine_reason=primary_engine_reason,
            extra_fields=fields,
            frozen_snapshot=snap_for_report,
            precomputed_report=precomputed,
        )
        if self._tracker_enabled():
            try:
                root_id = self._resolve_root_id_for_candidate(terminal)
                if root_id:
                    self.opportunity_tracker.update_root_baseline_outcome(
                        root_id,
                        baseline_outcome=state.value,
                        baseline_reject_reason=str(
                            final_reason if final_reason is not None else reason
                        ),
                        baseline_stage_reached=(
                            "EXECUTION" if structural_signal else "STRUCTURAL"
                        ),
                    )
            except Exception:
                logger.debug("OpportunityTracker finalize update skipped", exc_info=True)
        if not notify:
            return []
        return [
            {
                "kind": "evaluation_rejected",
                "event_id": terminal.primary_event_id,
                "exchange": eval_entry.get("exchange"),
                "symbol": terminal.symbol,
                "reason": str(reason),
            }
        ]

    def _record_db_error(self, exc: BaseException, now_sec: int) -> None:
        with self._lock:
            self._db_health = {
                "ok": False,
                "last_error": f"{type(exc).__name__}: {exc}",
                "last_error_ts": int(now_sec),
                "error_count": int(self._db_health.get("error_count") or 0) + 1,
            }
        logger.error("APC database health error: %s: %s", type(exc).__name__, exc)

    def _serialize_hypotheses(self, hypotheses: Sequence[Any]) -> str:
        return json.dumps(
            [
                {
                    "impulse_open_ts": int(h.impulse_open_ts),
                    "impulse_close_ts": int(h.impulse_close_ts),
                    "offset_sec": int(h.offset_sec),
                    "status": str(h.status),
                    "evaluated_k": [int(k) for k in h.evaluated_k],
                    "reject_reason": h.reject_reason,
                }
                for h in hypotheses
            ],
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
        )

    def _to_raw_candles(self, candles: Iterable[Any], tick: Decimal) -> list[RawCandle]:
        raw: list[RawCandle] = []
        for candle in candles or []:
            try:
                if isinstance(getattr(candle, "close", None), Decimal):
                    raw.append(candle)
                    continue
                raw.append(
                    RawCandle(
                        ts=int(candle.ts),
                        open=Decimal(str(int(candle.open))) * tick,
                        high=Decimal(str(int(candle.high))) * tick,
                        low=Decimal(str(int(candle.low))) * tick,
                        close=Decimal(str(int(candle.close))) * tick,
                        volume=float(candle.volume),
                    )
                )
            except Exception:
                continue
        return sorted(raw, key=lambda item: int(item.ts))

    def _call_legacy_reference(
        self,
        meta: ContractMeta,
        *,
        symbol: str,
        cur_sec: int,
        limit: int,
        preferred_reference: Optional[str],
        strict_reference_continuity: bool,
        include_mid: bool = False,
        exec_price_hint: Optional[Decimal] = None,
    ) -> tuple[str, Optional[str], Decimal, list[RawCandle], Optional[Decimal]]:
        method = getattr(self.market_data, "fetch_reference_1m_candles", None)
        if not callable(method):
            raise MarketDataError("REFERENCE_UNAVAILABLE", "no reference method")
        kwargs: dict[str, Any] = {
            "limit": int(limit),
            "now_ts": int(cur_sec),
            "reference_exchanges": self.config.reference_exchanges,
            "include_mid": bool(include_mid),
        }
        if preferred_reference:
            kwargs["preferred_reference"] = str(preferred_reference)
            kwargs["strict_reference_continuity"] = bool(strict_reference_continuity)
        if exec_price_hint is not None:
            kwargs["exec_price_hint"] = exec_price_hint
        result = _call_with_supported_kwargs(method, meta, **kwargs)
        if not isinstance(result, tuple) or len(result) < 3:
            raise MarketDataError("REFERENCE_UNAVAILABLE", "invalid reference result")
        source, candles, mid = result[0], list(result[1] or []), result[2]
        tick = meta.tick_size if meta is not None else Decimal("0.01")
        raw = self._to_raw_candles(candles, tick)
        scale = Decimal("1")
        resolver = getattr(self.market_data, "get_reference_resolution", None)
        if callable(resolver):
            try:
                resolution = resolver(meta, str(source))
            except Exception:
                resolution = None
            if resolution is not None:
                try:
                    _ref_symbol, scale = resolution
                except Exception:
                    pass
        return (
            str(source),
            getattr(meta, "symbol", None) if meta is not None else None,
            scale,
            raw,
            _optional_decimal(mid),
        )

    def _fetch_raw_for_candidate(
        self,
        candidate: APCCandidateRecord,
        cur_sec: int,
        *,
        rebuild_full: bool = False,
        exclude_reference: Optional[str] = None,
    ) -> tuple[APCCandidateRecord, str, Optional[str], Decimal, list[RawCandle], Optional[Decimal], Optional[ContractMeta]]:
        symbol = candidate.symbol
        hint = self._preferred_hint_for(candidate)
        venues = self._available_execution_venues(symbol, cur_sec)
        base_exchange = (
            candidate.locked_execution_exchange
            or hint
            or (venues[0] if venues else None)
            or next(iter(self.config.preferred_exchanges), "bingx")
        )
        meta = self._meta_for(base_exchange, symbol, cur_sec)
        limit = max(32, int(self.config.min_closed_candles) + 2)
        if rebuild_full:
            limit = max(32, int(self.config.min_closed_candles) + 2)
        locked_ref = candidate.locked_reference_exchange
        raw_method = getattr(self.market_data, "fetch_reference_raw_1m_candles", None)
        preferred_ref = None
        strict = False
        refs = self.config.reference_exchanges
        if rebuild_full:
            preferred_ref = None
            strict = False
            if exclude_reference:
                refs = tuple(
                    r for r in refs if str(r).lower() != str(exclude_reference).lower()
                )
        elif locked_ref:
            preferred_ref = str(locked_ref)
            strict = self.config.reference_switch_policy == "STRICT_INVALIDATE"
        if callable(raw_method):
            kwargs: dict[str, Any] = {
                "limit": int(limit),
                "now_ts": int(cur_sec),
                "reference_exchanges": refs,
                "preferred_reference": preferred_ref,
                "strict_reference_continuity": strict,
            }
            result = _call_with_supported_kwargs(raw_method, symbol, **kwargs)
            if not isinstance(result, tuple) or len(result) < 3:
                raise MarketDataError("REFERENCE_UNAVAILABLE", "invalid raw result")
            source = str(result[0])
            ref_symbol = str(result[1])
            raw_candles = list(result[2] or [])
            mid = _optional_decimal(result[3]) if len(result) > 3 else None
            price_scale = Decimal("1")
            resolver = getattr(self.market_data, "get_reference_resolution", None)
            if callable(resolver) and meta is not None:
                try:
                    resolution = resolver(meta, source)
                except Exception:
                    resolution = None
                if resolution is not None:
                    try:
                        _rs, price_scale = resolution
                    except Exception:
                        pass
            raw_candles = sorted(
                [c for c in raw_candles if int(getattr(c, "ts", 0)) <= int(cur_sec)],
                key=lambda item: int(item.ts),
            )
            return (
                candidate,
                source,
                ref_symbol,
                price_scale,
                raw_candles,
                mid,
                meta,
            )
        if callable(getattr(self.market_data, "fetch_reference_1m_candles", None)) and meta is not None:
            source, ref_symbol, price_scale, raw_candles, mid = self._call_legacy_reference(
                meta,
                symbol=symbol,
                cur_sec=cur_sec,
                limit=limit,
                preferred_reference=preferred_ref,
                strict_reference_continuity=strict,
                include_mid=False,
            )
            raw_candles = [c for c in raw_candles if int(c.ts) <= int(cur_sec)]
            return (candidate, source, ref_symbol, price_scale, raw_candles, mid, meta)
        # Final legacy fallback: execution-venue closed candles.
        if meta is None:
            raise MarketDataError("MISSING_CONTRACT_SPEC", f"no contract meta for {symbol}")
        closed_method = getattr(self.market_data, "fetch_closed_1m_candles", None)
        if not callable(closed_method):
            raise MarketDataError("REFERENCE_UNAVAILABLE", "no candle method")
        meta_out, candles = _call_with_supported_kwargs(
            closed_method, meta.exchange, symbol, limit=limit, now_ts=int(cur_sec)
        )
        raw = self._to_raw_candles(candles, meta.tick_size)
        raw = [c for c in raw if int(c.ts) <= int(cur_sec)]
        return (
            candidate,
            str(meta.exchange),
            meta.symbol,
            Decimal("1"),
            raw,
            None,
            meta_out if isinstance(meta_out, ContractMeta) else meta,
        )

    def _handle_candle_delay_timeout(
        self,
        candidate: APCCandidateRecord,
        cur_sec: int,
        *,
        entry: dict[str, Any],
    ) -> tuple[Optional[APCCandidateRecord], list[dict[str, Any]]]:
        state_val = str(candidate.state)
        max_k = int(self.config.engine_config.max_pullback_candles)
        impulse_close = candidate.impulse_close_ts
        if (
            state_val == CandidateState.WAIT_CONFIRMATION.value
            and impulse_close is not None
            and candidate.active_pullback_k is not None
            and int(candidate.active_pullback_k) < max_k
        ):
            try:
                evaluated = [
                    int(k) for k in json.loads(candidate.evaluated_k_json or "[]")
                ]
            except (TypeError, ValueError):
                evaluated = []
            evaluated.append(int(candidate.active_pullback_k))
            next_k = int(candidate.active_pullback_k) + 1
            next_ts = get_confirmation_close_ts(
                int(impulse_close), next_k, max(max_k, next_k)
            )
            updated = replace(
                candidate,
                active_pullback_k=next_k,
                evaluated_k_json=json.dumps(sorted(set(evaluated))),
                next_evaluation_ts=int(next_ts),
                last_reject_reason="CANDLE_DELAY",
                updated_ts=int(cur_sec),
            )
            updated = self._increment_candidate_counters(updated, missed=1)
            storage.upsert_candidate(updated)
            return updated, []
        if state_val == CandidateState.WAIT_CONFIRMATION.value and impulse_close is not None:
            pass
        timed_out = self._increment_candidate_counters(candidate, missed=1)
        snapshot = self._make_diag_snapshot(
            timed_out,
            decision_sec=cur_sec,
            entry=entry,
            primary_reject_reason="CANDLE_DELAY_TIMEOUT",
        )
        self._update_diag_snapshot(timed_out.candidate_id, snapshot)
        notifications = self._finalize_candidate(
            timed_out,
            "CANDLE_DELAY_TIMEOUT",
            cur_sec=cur_sec,
            entry=entry,
            structural_signal=False,
            executable_signal=False,
            extra_fields=entry.get("_version_fields"),
            frozen_snapshot=snapshot,
        )
        return None, notifications

    def _advance_candidate_fetch(
        self,
        candidate: APCCandidateRecord,
        cur_sec: int,
        entry: dict[str, Any],
        cur_ms: Optional[int] = None,
        *,
        fixed_time: bool = False,
    ) -> tuple[Optional[APCCandidateRecord], list[dict[str, Any]]]:
        locked_ref = candidate.locked_reference_exchange
        try:
            if (
                locked_ref
                and self.config.reference_switch_policy == "REBUILD_FULL_WINDOW"
            ):
                try:
                    fetched = self._fetch_raw_for_candidate(candidate, cur_sec)
                    source = fetched[1]
                    if source.lower() != str(locked_ref).lower():
                        raise MarketDataError(
                            "REFERENCE_CONTINUITY_BROKEN",
                            "locked reference changed",
                        )
                except MarketDataError:
                    # Rebuild complete window from the next available reference.
                    reset = replace(
                        candidate,
                        impulse_open_ts=None,
                        impulse_close_ts=None,
                        event_to_impulse_offset_sec=None,
                        impulse_hypotheses_json="[]",
                        last_evaluated_close_ts=None,
                        evaluated_k_json="[]",
                        setup_confirmation_close_ts=None,
                        active_pullback_k=None,
                        structural_setup_json=None,
                        best_score=None,
                        last_reject_reason=None,
                    )
                    fetched = self._fetch_raw_for_candidate(
                        reset,
                        cur_sec,
                        rebuild_full=True,
                        exclude_reference=locked_ref,
                    )
                    candidate = replace(
                        reset,
                        locked_reference_exchange=fetched[1].lower(),
                        reference_symbol=fetched[2],
                        price_scale=float(fetched[3]),
                        updated_ts=int(cur_sec),
                    )
                    fetched = (
                        candidate,
                        fetched[1],
                        fetched[2],
                        fetched[3],
                        fetched[4],
                        fetched[5],
                        fetched[6],
                    )
                    # continue below using rebuilt source
            else:
                fetched = self._fetch_raw_for_candidate(candidate, cur_sec)
                if locked_ref and str(fetched[1]).lower() != str(locked_ref).lower():
                    raise MarketDataError(
                        "REFERENCE_CONTINUITY_BROKEN",
                        "locked reference changed",
                    )
        except MarketDataError as exc:
            reason = str(exc.code or "REFERENCE_UNAVAILABLE")
            if reason in _APC_API_ERROR_REASONS:
                candidate = self._increment_candidate_counters(candidate, api=1)
            elif reason in _APC_MAPPING_ERROR_REASONS:
                candidate = self._increment_candidate_counters(candidate, mapping=1)
            if locked_ref and reason == "REFERENCE_CONTINUITY_BROKEN":
                err_snapshot = self._make_diag_snapshot(
                    candidate,
                    decision_sec=cur_sec,
                    entry=entry,
                    primary_reject_reason="REFERENCE_CONTINUITY_BROKEN",
                )
                self._update_diag_snapshot(candidate.candidate_id, err_snapshot)
                notes = self._finalize_candidate(
                    candidate,
                    "REFERENCE_CONTINUITY_BROKEN",
                    cur_sec=cur_sec,
                    entry=entry,
                    primary_engine_reason="REFERENCE_CONTINUITY_BROKEN",
                    structural_signal=False,
                    executable_signal=False,
                    extra_fields=self._candidate_version_fields(
                        candidate, structural_signal=False, executable_signal=False
                    ),
                    frozen_snapshot=err_snapshot,
                )
                return None, notes
            if reason == "EXCHANGE_HTTP_ERROR" and cur_sec <= int(candidate.expires_ts):
                has_window = (
                    candidate.setup_confirmation_close_ts is None
                    or cur_sec
                    <= int(candidate.setup_confirmation_close_ts)
                    + int(self.config.engine_config.entry_ttl_sec)
                )
                if has_window:
                    next_ts = min(int(candidate.expires_ts), int(cur_sec) + 2)
                    updated = replace(
                        candidate,
                        next_evaluation_ts=max(int(candidate.next_evaluation_ts), next_ts),
                        last_reject_reason="EXCHANGE_HTTP_ERROR",
                        updated_ts=int(cur_sec),
                    )
                    storage.upsert_candidate(updated)
                    return updated, []
            err_snapshot = self._make_diag_snapshot(
                candidate,
                decision_sec=cur_sec,
                entry=entry,
                primary_reject_reason=reason,
            )
            self._update_diag_snapshot(candidate.candidate_id, err_snapshot)
            notes = self._finalize_candidate(
                candidate,
                reason,
                cur_sec=cur_sec,
                entry=entry,
                primary_engine_reason=reason if reason != "INVALID_PRICE_SCALE" else None,
                structural_signal=False,
                executable_signal=False,
                extra_fields=self._candidate_version_fields(
                    candidate, structural_signal=False, executable_signal=False
                ),
                frozen_snapshot=err_snapshot,
            )
            return None, notes
        _cand, source, ref_symbol, price_scale, raw_candles, ref_mid, ref_meta = fetched
        candidate = _cand
        if (
            candidate.locked_reference_exchange is None
            and source.lower()
            not in {str(v).lower() for v in self.config.preferred_exchanges}
            and source.lower() != "bingx"
            and source.lower() != "bitunix"
            and source.lower() != "weex"
        ):
            candidate = replace(
                candidate,
                locked_reference_exchange=source.lower(),
                reference_symbol=ref_symbol,
                price_scale=float(price_scale),
                updated_ts=int(cur_sec),
            )
        else:
            candidate = replace(
                candidate,
                reference_symbol=ref_symbol,
                price_scale=float(price_scale),
                updated_ts=int(cur_sec),
            )
        self._candidate_ref_mid[candidate.candidate_id] = ref_mid
        self._candidate_ref_meta[candidate.candidate_id] = ref_meta
        # Candle availability delay handling.
        need_ts = int(candidate.next_evaluation_ts)
        last_ts = int(raw_candles[-1].ts) if raw_candles else 0
        if not raw_candles or last_ts < need_ts:
            ttl = int(self.config.engine_config.entry_ttl_sec)
            if cur_sec <= need_ts + ttl:
                updated = replace(
                    candidate,
                    last_reject_reason="CANDLE_DELAY",
                    updated_ts=int(cur_sec),
                )
                storage.upsert_candidate(updated)
                return None, []
            return self._handle_candle_delay_timeout(candidate, cur_sec, entry=entry)
        lifecycle_cfg = self._lifecycle_cfg()
        self._update_btc_shock(cur_sec)
        entry_ctx = dict(entry)
        entry_ctx["exchange"] = candidate.locked_reference_exchange or entry.get("exchange")
        extra_features = self._context_extra_features(entry_ctx, cur_sec)
        old_hypotheses = _count_evaluated_hypotheses(candidate.impulse_hypotheses_json)
        outcome = advance_candidate_on_candles(
            candidate,
            raw_candles,
            int(cur_sec),
            lifecycle_cfg=lifecycle_cfg,
            profile_configs={"BASELINE": self.config.engine_config},
            extra_features=extra_features,
        )
        updated_candidate = outcome.candidate
        new_hypotheses = _count_evaluated_hypotheses(
            updated_candidate.impulse_hypotheses_json
        )
        diag_snapshot = self._make_diag_snapshot(
            updated_candidate,
            decision_sec=cur_sec,
            raw_candles=raw_candles,
            entry=entry_ctx,
            extra_features=extra_features,
            structural_signal=(outcome.state == CandidateState.SETUP_READY),
            executable_signal=False,
        )
        self._update_diag_snapshot(updated_candidate.candidate_id, diag_snapshot)
        # Only evaluate diagnostics eagerly when staying in a non-terminal waiting state;
        # SETUP_READY and terminal outcomes compute diagnostics once at decision time (RULE 18).
        if outcome.state not in (
            CandidateState.SETUP_READY,
            CandidateState.REJECTED,
            CandidateState.EXPIRED,
            CandidateState.SIGNAL_EXPIRED,
        ):
            diag_report = build_diagnostic_report(diag_snapshot)
            updated_candidate = self._with_stage_flags(updated_candidate, diag_report)
        updated_candidate = self._increment_candidate_counters(
            updated_candidate,
            hypotheses=max(0, new_hypotheses - old_hypotheses),
        )
        self._candidate_ref_mid[updated_candidate.candidate_id] = ref_mid
        baseline_result = outcome.profile_results.get("BASELINE") or (
            outcome.eligible_profiles.get("BASELINE")
            if outcome.eligible_profiles
            else None
        )
        if self._tracker_enabled():
            self._track_candidate_anchors_on_candles(
                candidate=updated_candidate,
                outcome=outcome,
                raw_candles=raw_candles,
                ref_meta=ref_meta,
                cur_sec=cur_sec,
                baseline_result=baseline_result,
            )
        if outcome.state in (
            CandidateState.REJECTED,
            CandidateState.EXPIRED,
            CandidateState.SIGNAL_EXPIRED,
        ):
            if baseline_result is not None:
                metrics = baseline_result.metrics
            else:
                impulse_result = outcome.impulse_results.get("BASELINE")
                metrics = (
                    impulse_result.metrics
                    if impulse_result is not None
                    else None
                )
                if metrics is not None and metrics.pullback_candles is None:
                    metrics = replace(
                        metrics,
                        pullback_candles=int(candidate.active_pullback_k or 1),
                    )
            notes = self._finalize_candidate(
                updated_candidate,
                outcome.reason,
                state=outcome.state,
                cur_sec=cur_sec,
                entry=entry_ctx,
                metrics=metrics,
                structural_signal=False,
                executable_signal=False,
                extra_fields=self._candidate_version_fields(
                    updated_candidate,
                    structural_signal=False,
                    executable_signal=False,
                ),
            )
            return None, notes
        if outcome.state == CandidateState.SETUP_READY:
            if (
                updated_candidate.impulse_close_ts is not None
                and storage.has_signal_for_impulse(
                    updated_candidate.symbol,
                    int(updated_candidate.impulse_close_ts),
                    strategy_version=APC_VERSION,
                    profile_id="BASELINE",
                )
            ):
                notes = self._finalize_candidate(
                    updated_candidate,
                    "DUPLICATE_IMPULSE_TRADE",
                    cur_sec=cur_sec,
                    entry=entry_ctx,
                    metrics=(
                        baseline_result.metrics if baseline_result is not None else None
                    ),
                    primary_engine_reason="DUPLICATE_IMPULSE_TRADE",
                    structural_signal=True,
                    executable_signal=False,
                    extra_fields=self._candidate_version_fields(
                        updated_candidate,
                        structural_signal=True,
                        executable_signal=False,
                    ),
                )
                return None, notes
            exec_ms, exec_sec = self._refresh_clock(
                int(cur_ms if cur_ms is not None else int(cur_sec) * 1000),
                int(cur_sec),
                fixed_time=fixed_time,
            )
            return updated_candidate, self._execute_setup_attempt(
                updated_candidate,
                exec_ms,
                exec_sec,
                structural_result=baseline_result,
                raw_candles=raw_candles,
                ref_mid=ref_mid,
                source=source,
                ref_symbol=ref_symbol,
                price_scale=price_scale,
                fixed_time=fixed_time,
            )
        storage.upsert_candidate(updated_candidate)
        return updated_candidate, []

    def _process_candidate(
        self,
        candidate: APCCandidateRecord,
        cur_sec: int,
        cur_ms: Optional[int] = None,
        *,
        fixed_time: bool = False,
    ) -> list[dict[str, Any]]:
        entry = self._entry_from_candidate(candidate)
        if self.is_paused():
            return self._finalize_candidate(
                candidate,
                "APC_PAUSED",
                cur_sec=cur_sec,
                entry=entry,
                structural_signal=False,
                executable_signal=False,
                extra_fields=self._candidate_version_fields(
                    candidate, structural_signal=False, executable_signal=False
                ),
            )
        if (
            cur_sec > int(candidate.expires_ts)
            and str(candidate.state)
            not in (
                CandidateState.SETUP_READY.value,
                CandidateState.EXECUTION_PENDING.value,
            )
        ):
            return self._finalize_candidate(
                candidate,
                "CANDIDATE_TTL_EXPIRED",
                state=CandidateState.EXPIRED,
                cur_sec=cur_sec,
                entry=entry,
                structural_signal=False,
                executable_signal=False,
                extra_fields=self._candidate_version_fields(
                    candidate, structural_signal=False, executable_signal=False
                ),
            )
        _cand, notes = self._advance_candidate_fetch(
            candidate, cur_sec, entry, cur_ms=cur_ms, fixed_time=fixed_time
        )
        return notes

    # ------------------------------------------------------------------
    # Execution attempts / atomic opening
    # ------------------------------------------------------------------

    def _build_synthetic_sync_result(
        self,
        venue: str,
        meta: ContractMeta,
        quote: Quote,
        *,
        cur_sec: int,
        cur_ms: int,
        ref_mid: Optional[Decimal],
        source: Optional[str],
        ref_symbol: Optional[str],
        price_scale: Decimal,
        basis_threshold: Decimal,
        request_sent_ts_ms: Optional[int] = None,
        response_received_ts_ms: Optional[int] = None,
        max_exec_age_ms: Optional[int] = None,
    ) -> SynchronizedQuoteResult:
        tick = meta.tick_size
        bid_raw = quote.bid_raw if quote.bid_raw is not None else Decimal(int(quote.bid)) * tick
        ask_raw = quote.ask_raw if quote.ask_raw is not None else Decimal(int(quote.ask)) * tick
        mid_raw = (bid_raw + ask_raw) / Decimal("2")
        spread_raw = (
            quote.spread_pct_raw
            if quote.spread_pct_raw is not None
            else ((ask_raw - bid_raw) / mid_raw * Decimal("100")) if mid_raw > 0 else Decimal("0")
        )
        req_sent = int(
            quote.request_sent_ts_ms
            if quote.request_sent_ts_ms is not None
            else (request_sent_ts_ms if request_sent_ts_ms is not None else cur_ms)
        )
        resp_recv = int(
            quote.response_received_ts_ms
            if quote.response_received_ts_ms is not None
            else (response_received_ts_ms if response_received_ts_ms is not None else cur_ms)
        )
        eval_ms = max(int(cur_ms), resp_recv)
        ts_source = quote.timestamp_source or (
            TS_SOURCE_EXCHANGE_EVENT
            if quote.exchange_ts_ms is not None
            else TS_SOURCE_LOCAL_RECEIVE
        )
        ts_reliability = quote.timestamp_reliability or (
            TS_RELIABLE
            if quote.exchange_ts_ms is not None or quote.timestamp_source is None
            else TS_UNKNOWN
        )
        if quote.exchange_ts_ms is not None:
            event_ts_ms: Optional[int] = int(quote.exchange_ts_ms)
            raw_age = eval_ms - event_ts_ms
            future_invalid = raw_age < -2000
            age_ms = 0 if raw_age < 0 else raw_age
            clock_offset_ms: Optional[int] = raw_age
        elif quote.timestamp_source == TS_SOURCE_LOCAL_RECEIVE:
            event_ts_ms = None
            future_invalid = False
            age_ms = max(0, eval_ms - req_sent)
            clock_offset_ms = None
        else:
            event_ts_ms = int(quote.ts) * 1000
            raw_age = eval_ms - event_ts_ms
            future_invalid = raw_age < -2000
            age_ms = 0 if raw_age < 0 else raw_age
            clock_offset_ms = raw_age
        if quote.quote_age_ms is not None:
            age_ms = max(age_ms, int(quote.quote_age_ms))
        snap = VenueQuoteSnapshot(
            venue=venue,
            symbol=meta.symbol,
            api_symbol=meta.raw_symbol,
            bid_raw=bid_raw,
            ask_raw=ask_raw,
            mid_raw=mid_raw,
            spread_pct_raw=spread_raw,
            bid_ticks=int(quote.bid),
            ask_ticks=int(quote.ask),
            spread_ticks=int(quote.ask) - int(quote.bid),
            exchange_event_ts_ms=event_ts_ms,
            request_sent_ts_ms=req_sent,
            response_received_ts_ms=resp_recv,
            network_rtt_ms=max(0, resp_recv - req_sent),
            quote_age_ms=age_ms,
            clock_offset_ms=clock_offset_ms,
            timestamp_source=ts_source,
            timestamp_reliability=ts_reliability,
        )
        signed_basis: Optional[Decimal] = None
        abs_basis: Optional[Decimal] = None
        if ref_mid is not None and ref_mid > 0:
            signed_basis = (mid_raw - ref_mid) / ref_mid * Decimal("100")
            abs_basis = abs(signed_basis)
        status = SYNC_OK
        reject_reason: Optional[str] = None
        if future_invalid:
            status = REJECT_INVALID_EXECUTION_QUOTE
            reject_reason = REJECT_INVALID_EXECUTION_QUOTE
        elif (
            bool(self.config.require_reliable_quote_timestamps)
            and ts_reliability == TS_UNKNOWN
        ):
            status = REJECT_STALE_EXECUTION_QUOTE
            reject_reason = REJECT_STALE_EXECUTION_QUOTE
        else:
            age_limit_ms = (
                int(max_exec_age_ms)
                if max_exec_age_ms is not None
                else int(self.config.max_execution_quote_age_ms)
            )
            if age_ms > age_limit_ms:
                status = REJECT_STALE_EXECUTION_QUOTE
                reject_reason = REJECT_STALE_EXECUTION_QUOTE
        return SynchronizedQuoteResult(
            status=status,
            reject_reason=reject_reason,
            reference_exchange=source if source and source != venue else None,
            reference_symbol=ref_symbol,
            execution_exchange=venue,
            execution_symbol=meta.symbol,
            price_scale=price_scale,
            ref_quote=None,
            exec_quote=snap,
            ref_mid_scaled=ref_mid,
            exec_mid_raw=mid_raw,
            signed_basis_pct=signed_basis,
            abs_basis_pct=abs_basis,
            spread_pct_raw=spread_raw,
            spread_ticks=int(quote.ask) - int(quote.bid),
            quote_time_skew_ms=None,
            basis_threshold_pct=basis_threshold,
        )

    def _fetch_venue_quotes_and_metas(
        self,
        candidate: APCCandidateRecord,
        entry: dict[str, Any],
        cur_sec: int,
        cur_ms: int,
        *,
        source: str,
        ref_symbol: Optional[str],
        price_scale: Decimal,
        ref_mid: Optional[Decimal],
        fixed_time: bool = False,
    ) -> tuple[dict[str, Any], dict[str, ContractMeta], int, int]:
        symbol = candidate.symbol
        venues = self._available_execution_venues(symbol, cur_sec)
        metas = {
            venue: self._meta_for(venue, symbol, cur_sec) for venue in venues
        }
        quotes: dict[str, Any] = {}
        threshold = Decimal(str(self.config.max_venue_desync_pct))
        multi = getattr(
            self.market_data, "fetch_multi_venue_synchronized_quotes", None
        )
        sync_single = getattr(self.market_data, "fetch_synchronized_quotes", None)
        reference_exchange = (
            source if source and source != "bingx" and source != "bitunix" and source != "weex" else None
        )
        # In live wall-clock mode, never pin provider now_ms to pre-I/O step_started.
        provider_now_ms: Optional[int] = (
            int(cur_ms)
            if (fixed_time or self._clock_ms_fn is not None or self._clock_fn is not None)
            else None
        )
        if callable(multi) and venues:
            try:
                result_map = _call_with_supported_kwargs(
                    multi,
                    symbol,
                    venues=venues,
                    reference_exchange=reference_exchange,
                    reference_symbol=ref_symbol,
                    now_ms=provider_now_ms,
                    max_ref_age_ms=int(self.config.max_reference_quote_age_ms),
                    max_exec_age_ms=int(self.config.max_execution_quote_age_ms),
                    max_skew_ms=int(self.config.max_quote_skew_ms),
                    basis_threshold_pct=threshold,
                    require_reliable_timestamps=bool(
                        self.config.require_reliable_quote_timestamps
                    ),
                )
                if isinstance(result_map, dict):
                    for venue, item in result_map.items():
                        quotes[str(venue).lower()] = item
            except Exception as exc:
                logger.warning("APC multi-venue quotes failed: %s", exc)
        for venue in venues:
            if venue in quotes:
                continue
            meta = metas.get(venue)
            if meta is None:
                quotes[venue] = MarketDataError(
                    "MISSING_CONTRACT_SPEC", f"no meta for {venue}"
                )
                continue
            if callable(sync_single):
                sync_kwargs: dict[str, Any] = {
                    "now_ms": provider_now_ms,
                    "max_ref_age_ms": int(self.config.max_reference_quote_age_ms),
                    "max_exec_age_ms": int(self.config.max_execution_quote_age_ms),
                    "max_skew_ms": int(self.config.max_quote_skew_ms),
                    "basis_threshold_pct": threshold,
                    "require_reliable_timestamps": bool(
                        self.config.require_reliable_quote_timestamps
                    ),
                }
                if reference_exchange is not None:
                    sync_kwargs.update(
                        reference_exchange=reference_exchange,
                        reference_symbol=ref_symbol,
                        price_scale=price_scale,
                        reference_exchanges=self.config.reference_exchanges,
                    )
                else:
                    sync_kwargs.update(reference_exchange=None, reference_exchanges=())
                try:
                    value = _call_with_supported_kwargs(
                        sync_single, venue, symbol, meta, **sync_kwargs
                    )
                    # Legacy INVALID_PRICE_SCALE reference refinement.
                    if (
                        isinstance(value, SynchronizedQuoteResult)
                        and value.reject_reason == "INVALID_PRICE_SCALE"
                        and reference_exchange is not None
                        and callable(getattr(self.market_data, "fetch_reference_1m_candles", None))
                    ):
                        try:
                            _s, _rs, _ps, _rc, _mid = self._call_legacy_reference(
                                meta,
                                symbol=symbol,
                                cur_sec=cur_sec,
                                limit=max(32, int(self.config.min_closed_candles) + 2),
                                preferred_reference=reference_exchange,
                                strict_reference_continuity=True,
                                include_mid=False,
                                exec_price_hint=getattr(value, "exec_mid_raw", None),
                            )
                            value = _call_with_supported_kwargs(
                                sync_single, venue, symbol, meta, **sync_kwargs
                            )
                        except Exception:
                            pass
                    quotes[venue] = value
                except MarketDataError as exc:
                    quotes[venue] = exc
                except Exception as exc:
                    quotes[venue] = MarketDataError(
                        "EXCHANGE_HTTP_ERROR", str(exc)
                    )
                continue
            req_sent_ms, req_sent_sec = self._refresh_clock(
                cur_ms, cur_sec, fixed_time=fixed_time
            )
            try:
                quote = self.market_data.fetch_best_quote(
                    venue,
                    symbol,
                    now_ts=(
                        int(req_sent_sec)
                        if (fixed_time or self._clock_ms_fn is not None or self._clock_fn is not None)
                        else None
                    ),
                )
            except MarketDataError as exc:
                quotes[venue] = exc
                continue
            except Exception as exc:
                quotes[venue] = MarketDataError("EXCHANGE_HTTP_ERROR", str(exc))
                continue
            resp_ms, resp_sec = self._refresh_clock(
                req_sent_ms, req_sent_sec, fixed_time=fixed_time
            )
            quotes[venue] = self._build_synthetic_sync_result(
                venue,
                meta,
                quote,
                cur_sec=resp_sec,
                cur_ms=resp_ms,
                ref_mid=ref_mid,
                source=source,
                ref_symbol=ref_symbol,
                price_scale=price_scale,
                basis_threshold=threshold,
                request_sent_ts_ms=req_sent_ms,
                response_received_ts_ms=resp_ms,
                max_exec_age_ms=int(self.config.max_execution_quote_age_ms),
            )
        post_ms, post_sec = self._refresh_clock(cur_ms, cur_sec, fixed_time=fixed_time)
        # Re-evaluate all fetched SynchronizedQuoteResult objects at the single
        # common post-I/O clock so fast venues reflect time spent waiting for slow venues.
        if not fixed_time:
            for venue_key, item in list(quotes.items()):
                if isinstance(item, SynchronizedQuoteResult) and item.exec_quote is not None:
                    quotes[venue_key] = reevaluate_synchronized_quote_at(
                        item,
                        eval_now_ms=post_ms,
                        max_ref_age_ms=int(self.config.max_reference_quote_age_ms),
                        max_exec_age_ms=int(self.config.max_execution_quote_age_ms),
                        max_skew_ms=int(self.config.max_quote_skew_ms),
                        basis_threshold_pct=threshold,
                        require_reliable_timestamps=bool(
                            self.config.require_reliable_quote_timestamps
                        ),
                    )
        return quotes, metas, post_ms, post_sec

    def _evaluate_venues(
        self,
        candidate: APCCandidateRecord,
        entry: dict[str, Any],
        raw_candles: list[RawCandle],
        quotes: dict[str, Any],
        metas: dict[str, ContractMeta],
        *,
        cur_sec: int,
        extra_features: Optional[dict[str, Any]] = None,
    ) -> list[VenueExecutionCandidate]:
        results: list[VenueExecutionCandidate] = []
        if extra_features is None:
            extra_features = self._context_extra_features(entry, cur_sec)
        for venue in [str(v).lower() for v in self.config.preferred_exchanges]:
            if venue not in metas:
                continue
            meta = metas.get(venue)
            if meta is None:
                continue
            quote_data = quotes.get(venue)
            if isinstance(quote_data, BaseException):
                reason = (
                    str(getattr(quote_data, "code", None) or "EXCHANGE_HTTP_ERROR")
                    if isinstance(quote_data, MarketDataError)
                    else "EXCHANGE_HTTP_ERROR"
                )
                vc = VenueExecutionCandidate(
                    venue=venue,
                    eligible=False,
                    reject_reason=reason,
                    meta=meta,
                )
                results.append(vc)
                continue
            if quote_data is None:
                results.append(
                    VenueExecutionCandidate(
                        venue=venue,
                        eligible=False,
                        reject_reason="EXCHANGE_HTTP_ERROR",
                        meta=meta,
                    )
                )
                continue
            event = Event(
                event_id=candidate.primary_event_id,
                exchange=venue,
                symbol=candidate.symbol,
                ts=int(candidate.event_market_ts),
                received_ts=int(candidate.event_received_ts),
                direction=candidate.direction,
                event_type=str(entry.get("event_type") or "VOLUME_SURGE"),
            )
            try:
                vc = evaluate_venue_execution(
                    venue,
                    meta,
                    raw_candles,
                    quote_data,
                    event=event,
                    decision_now_sec=int(cur_sec),
                    engine_cfg=self.config.engine_config,
                    paper_equity_usd=float(self.config.paper_equity_usd),
                    max_leverage=float(self.config.max_leverage),
                    available_venue_equity_usd=self._venue_equity_usd(venue),
                    extra_features=extra_features,
                )
            except Exception as exc:
                logger.exception("APC venue execution evaluation failed for %s", venue)
                vc = VenueExecutionCandidate(
                    venue=venue,
                    eligible=False,
                    reject_reason="EXCHANGE_HTTP_ERROR",
                    meta=meta,
                    sync_quote=quote_data if isinstance(quote_data, SynchronizedQuoteResult) else None,
                )
            if vc.eligible:
                sync_obj = vc.sync_quote
                basis_value = (
                    getattr(sync_obj, "abs_basis_pct", None)
                    if sync_obj is not None
                    else None
                )
                if (
                    basis_value is not None
                    and getattr(sync_obj, "status", SYNC_OK) == SYNC_OK
                    and Decimal(str(basis_value))
                    > Decimal(str(self.config.max_venue_desync_pct))
                ):
                    vc = replace(vc, eligible=False, reject_reason="VENUE_PRICE_DESYNC")
            if vc.eligible and vc.signal is not None and float(self.config.htf_wall_tp1_ratio) > 0:
                confirmation_close_ts = candidate.setup_confirmation_close_ts
                confirmation_candle = None
                for candle in raw_candles:
                    if (
                        confirmation_close_ts is not None
                        and int(candle.ts) == int(confirmation_close_ts)
                    ):
                        confirmation_candle = candle
                        break
                if confirmation_candle is None and raw_candles:
                    confirmation_candle = raw_candles[-1]
                if confirmation_candle is not None:
                    try:
                        close_ticks = int(
                            price_to_ticks(confirmation_candle.close, meta.tick_size)
                        )
                        wall_entry = dict(entry)
                        wall_entry["exchange"] = venue
                        wall_reason = self._htf_wall_rejection_reason(
                            wall_entry,
                            meta,
                            vc.signal,
                            SimpleNamespace(close=close_ticks),
                            cur_sec,
                        )
                    except Exception:
                        wall_reason = None
                    if wall_reason:
                        vc = replace(vc, eligible=False, reject_reason=wall_reason)
            results.append(vc)
        return results

    def _execution_primary_reason(
        self, primary: Optional[VenueExecutionCandidate], reason: str
    ) -> Optional[str]:
        if reason == "INVALID_PRICE_SCALE":
            return None
        sync = primary.sync_quote if primary is not None else None
        if (
            sync is not None
            and getattr(sync, "status", None) != SYNC_OK
            and getattr(sync, "reject_reason", None)
        ):
            return "SIGNAL"
        if primary is not None and primary.signal is not None:
            return "SIGNAL"
        return reason

    def _attempt_rows(
        self,
        candidate: APCCandidateRecord,
        vcs: list[VenueExecutionCandidate],
        *,
        winner: Optional[VenueExecutionCandidate],
        snapshot_id: str,
        attempt_no: int,
        cur_ms: int,
    ) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for vc in vcs:
            sync = vc.sync_quote
            exec_quote = getattr(sync, "exec_quote", None) if sync is not None else None
            rows.append(
                {
                    "candidate_id": candidate.candidate_id,
                    "profile_id": "BASELINE",
                    "snapshot_id": snapshot_id,
                    "attempt_no": int(attempt_no),
                    "attempt_ts_ms": int(cur_ms),
                    "impulse_close_ts": candidate.impulse_close_ts,
                    "confirmation_close_ts": candidate.setup_confirmation_close_ts,
                    "pullback_k": candidate.active_pullback_k,
                    "venue": vc.venue,
                    "eligible": bool(vc.eligible),
                    "selected": bool(winner is not None and winner.venue == vc.venue),
                    "reject_reason": vc.reject_reason,
                    "reliability_tier": vc.reliability_tier,
                    "spread_bps": float(vc.spread_bps),
                    "abs_basis_pct": (
                        float(vc.abs_basis_pct) if vc.abs_basis_pct is not None else None
                    ),
                    "reference_exchange": (
                        getattr(sync, "reference_exchange", None)
                        if sync is not None
                        else candidate.locked_reference_exchange
                    ),
                    "signed_basis_pct": (
                        float(vc.signed_basis_pct)
                        if vc.signed_basis_pct is not None
                        else (
                            float(getattr(sync, "signed_basis_pct", None))
                            if sync is not None
                            and getattr(sync, "signed_basis_pct", None) is not None
                            else None
                        )
                    ),
                    "spread_pct_raw": (
                        float(getattr(sync, "spread_pct_raw", None))
                        if sync is not None
                        and getattr(sync, "spread_pct_raw", None) is not None
                        else None
                    ),
                    "quote_age_ms": getattr(exec_quote, "quote_age_ms", None),
                    "quote_skew_ms": getattr(sync, "quote_time_skew_ms", None),
                    "network_rtt_ms": getattr(exec_quote, "network_rtt_ms", None),
                    "total_cost_bps": float(vc.total_cost_bps),
                    "friction_to_stop_ratio": float(vc.friction_to_stop_ratio),
                    "entry_price": float(vc.entry_price) if vc.entry_price is not None else None,
                    "stop_price": float(vc.stop_price) if vc.stop_price is not None else None,
                    "tp1_price": float(vc.tp1_price) if vc.tp1_price is not None else None,
                    "tp2_price": float(vc.tp2_price) if vc.tp2_price is not None else None,
                    "qty": float(vc.qty) if vc.qty is not None else None,
                    "initial_risk_usd": (
                        float(vc.initial_risk_usd)
                        if vc.initial_risk_usd is not None
                        else None
                    ),
                }
            )
        return rows

    def _save_snapshot(
        self,
        candidate: APCCandidateRecord,
        *,
        attempt_no: int,
        cur_sec: int,
        cur_ms: int,
        raw_candles: list[RawCandle],
        quotes: dict[str, Any],
        source: Optional[str],
        ref_symbol: Optional[str],
        price_scale: Decimal,
        entry: dict[str, Any],
    ) -> str:
        candles_payload = [
            {
                "ts": int(c.ts),
                "o": str(c.open),
                "h": str(c.high),
                "l": str(c.low),
                "c": str(c.close),
                "v": float(c.volume),
            }
            for c in raw_candles
        ]
        quotes_payload: dict[str, Any] = {}
        for venue in sorted(quotes.keys()):
            item = quotes[venue]
            if isinstance(item, BaseException):
                quotes_payload[venue] = {
                    "status": "ERROR",
                    "reject_reason": str(getattr(item, "code", None) or type(item).__name__),
                }
            else:
                exec_quote = getattr(item, "exec_quote", None)
                quotes_payload[venue] = {
                    "status": getattr(item, "status", None),
                    "reject_reason": getattr(item, "reject_reason", None),
                    "execution_symbol": getattr(item, "execution_symbol", None),
                    "price_scale": str(getattr(item, "price_scale", "")),
                    "bid_raw": str(getattr(exec_quote, "bid_raw", ""))
                    if exec_quote is not None
                    else None,
                    "ask_raw": str(getattr(exec_quote, "ask_raw", ""))
                    if exec_quote is not None
                    else None,
                    "spread_pct_raw": str(getattr(item, "spread_pct_raw", ""))
                    if getattr(item, "spread_pct_raw", None) is not None
                    else None,
                    "abs_basis_pct": str(getattr(item, "abs_basis_pct", ""))
                    if getattr(item, "abs_basis_pct", None) is not None
                    else None,
                    "quote_time_skew_ms": getattr(item, "quote_time_skew_ms", None),
                    "exec_quote_ts_ms": getattr(exec_quote, "exchange_event_ts_ms", None)
                    if exec_quote is not None
                    else None,
                    "exec_received_ts_ms": getattr(exec_quote, "response_received_ts_ms", None)
                    if exec_quote is not None
                    else None,
                }
        context = {
            "event_id": candidate.primary_event_id,
            "direction": candidate.direction,
            "event_type": entry.get("event_type"),
            "config_hash": self._config_hash(),
            "attempt_no": int(attempt_no),
        }
        digest_payload = json.dumps(
            {
                "candidate_id": candidate.candidate_id,
                "attempt_no": int(attempt_no),
                "decision_ts_ms": int(cur_ms),
                "candles": candles_payload,
                "quotes": quotes_payload,
                "context": context,
            },
            sort_keys=True,
            separators=(",", ":"),
            default=str,
        )
        snapshot_id = "snap:" + hashlib.sha256(
            digest_payload.encode("utf-8")
        ).hexdigest()[:16]
        storage.save_market_snapshot(
            snapshot_id,
            candidate.symbol,
            created_ts=cur_sec,
            decision_ts_ms=cur_ms,
            reference_exchange=(source if source and source not in ("bingx", "bitunix", "weex") else candidate.locked_reference_exchange),
            reference_symbol=ref_symbol,
            price_scale=price_scale,
            last_candle_close_ts=int(raw_candles[-1].ts) if raw_candles else None,
            candles_count=len(raw_candles),
            candles_json=candles_payload,
            venue_quotes_json=quotes_payload,
            context_json=context,
        )
        return snapshot_id

    def _signal_payload(
        self,
        candidate: APCCandidateRecord,
        winner: VenueExecutionCandidate,
        entry: dict[str, Any],
        *,
        cur_sec: int,
        trade_id: Optional[int],
        signal_id: str,
        tp1_fraction: float,
    ) -> dict[str, Any]:
        signal = winner.signal
        plan = winner.plan
        meta = winner.meta
        tick = meta.tick_size if meta is not None else Decimal("0.01")
        tp2_ticks = int(signal.tp2 or signal.take_profit)
        entry_price = float(winner.entry_price)
        stop_price = float(winner.stop_price)
        take_profit_price = float(ticks_to_price(tp2_ticks, tick))
        tp1_price = float(ticks_to_price(signal.tp1, tick))
        be_stop_price = float(ticks_to_price(signal.be_stop, tick))
        be_trigger_price = float(ticks_to_price(signal.be_trigger, tick))
        sl_stage1_price = float(ticks_to_price(signal.sl_stage1, tick))
        mult_dec = (
            meta.contract_multiplier
            if meta is not None and meta.contract_multiplier > 0
            else Decimal("1")
        )
        base_qty_dec = winner.qty * mult_dec
        quantity = float(base_qty_dec)
        notional_usd = float(base_qty_dec * winner.entry_price)
        initial_risk_usd = float(winner.initial_risk_usd or 0.0)
        payload = {
            "kind": "signal_opened",
            "trade_id": trade_id,
            "candidate_id": candidate.candidate_id,
            "signal_id": signal_id,
            "event_id": entry.get("event_id"),
            "exchange": winner.venue,
            "symbol": candidate.symbol,
            "side": signal.side,
            "entry_ticks": int(signal.entry),
            "stop_loss_ticks": int(signal.stop_loss),
            "take_profit_ticks": tp2_ticks,
            "tp2_ticks": tp2_ticks,
            "tp1_ticks": int(signal.tp1),
            "be_stop_ticks": int(signal.be_stop),
            "be_trigger_ticks": int(signal.be_trigger),
            "sl_stage1_ticks": int(signal.sl_stage1),
            "entry_price": entry_price,
            "stop_loss_price": stop_price,
            "take_profit_price": take_profit_price,
            "tp1_price": tp1_price,
            "be_stop_price": be_stop_price,
            "be_trigger_price": be_trigger_price,
            "sl_stage1_price": sl_stage1_price,
            "tp1_fraction": tp1_fraction,
            "pullback_candles": signal.pullback_candles,
            "risk_pct": float(plan.risk_pct),
            "risk_profile": plan.risk_profile or signal.risk_profile,
            "tp1": int(signal.tp1),
            "tp2": tp2_ticks,
            "sl_stage1": int(signal.sl_stage1),
            "be_trigger": int(signal.be_trigger),
            "exit_stage": ExitStage.STAGE_0_INIT.value,
            "current_sl": int(signal.stop_loss),
            "remaining_steps": int(plan.total_steps),
            "tp1_steps": int(plan.tp1_steps),
            "tp2_steps": int(plan.tp2_steps),
            "runner_steps": int(plan.runner_steps),
            "lot_split_degraded": bool(plan.lot_split_degraded),
            "lot_step_distortion": bool(plan.lot_step_distortion),
            "quantity": quantity,
            "contracts_qty": float(winner.qty),
            "contract_multiplier": float(mult_dec),
            "notional_usd": notional_usd,
            "risk_usd": float(
                self.config.paper_equity_usd * float(plan.risk_pct) / 100.0
            ),
            "initial_risk_usd": initial_risk_usd,
            "net_rr": signal.net_rr,
            "score": signal.score,
            "grade": signal.grade,
            "data_coverage": signal.data_coverage,
            "created_ts": int(signal.created_ts),
            "expires_ts": int(signal.expires_ts),
            "opened_ts": int(cur_sec),
            "tick_size": str(tick),
            "atr": signal.atr,
            "atr_pct": signal.atr_pct,
            "rvol": signal.rvol,
            "impulse_atr": signal.impulse_atr,
            "pullback_ratio": signal.pullback_ratio,
            "stop_pct": signal.stop_pct,
            "spread_pct": signal.spread_pct,
            "spread_pct_raw": signal.spread_pct_raw,
            "cost_ticks": signal.cost_ticks,
            "oi_change_pct": entry.get("oi_change_pct"),
            "funding_rate_pct": entry.get("funding_rate_pct"),
            "paper_equity_usd": self.config.paper_equity_usd,
            "risk_per_trade_pct": float(plan.risk_pct),
            "max_position_sec": self.config.trade_timeout_sec,
            "fee_bps_per_side": self.config.engine_config.taker_fee_bps,
            "strategy_version": APC_VERSION,
            **self._v121_config_payload(),
        }
        return payload

    def _execute_setup_attempt(
        self,
        candidate: APCCandidateRecord,
        cur_ms: int,
        cur_sec: int,
        *,
        structural_result: Optional[Any] = None,
        raw_candles: Optional[list[RawCandle]] = None,
        ref_mid: Optional[Decimal] = None,
        source: Optional[str] = None,
        ref_symbol: Optional[str] = None,
        price_scale: Optional[Decimal] = None,
        fixed_time: bool = False,
    ) -> list[dict[str, Any]]:
        cur_ms, cur_sec = self._refresh_clock(cur_ms, cur_sec, fixed_time=fixed_time)
        lc_cfg = self._lifecycle_cfg()
        entry = self._entry_from_candidate(candidate)
        c_close = candidate.setup_confirmation_close_ts
        if c_close is None and candidate.impulse_close_ts is not None:
            k = int(candidate.active_pullback_k or 1)
            c_close = get_confirmation_close_ts(
                int(candidate.impulse_close_ts),
                k,
                max(int(self.config.engine_config.max_pullback_candles), k),
            )
        entry_ttl = int(self.config.engine_config.entry_ttl_sec)
        if c_close is not None and cur_ms > (int(c_close) + entry_ttl) * 1000:
            reason = candidate.last_reject_reason or "SIGNAL_EXPIRED"
            metrics = (
                structural_result.metrics if structural_result is not None else None
            )
            last_ctx = self._last_attempt_context.get(candidate.candidate_id) or {}
            return self._finalize_candidate(
                candidate,
                reason,
                state=CandidateState.SIGNAL_EXPIRED,
                final_reason="SIGNAL_EXPIRED",
                cur_sec=cur_sec,
                entry=entry,
                metrics=last_ctx.get("metrics") or metrics,
                signal=last_ctx.get("signal"),
                meta=last_ctx.get("meta"),
                sync_result=last_ctx.get("sync_result"),
                primary_engine_reason="SIGNAL",
                structural_signal=True,
                executable_signal=False,
                execution_attempt_no=candidate.execution_attempts,
                extra_fields=self._candidate_version_fields(
                    candidate,
                    structural_signal=True,
                    executable_signal=False,
                    execution_attempt_no=candidate.execution_attempts,
                ),
            )
        if self.is_paused():
            return self._finalize_candidate(
                candidate,
                "APC_PAUSED",
                cur_sec=cur_sec,
                entry=entry,
                metrics=structural_result.metrics if structural_result is not None else None,
                structural_signal=True,
                executable_signal=False,
                execution_attempt_no=candidate.execution_attempts,
                extra_fields=self._candidate_version_fields(
                    candidate,
                    structural_signal=True,
                    executable_signal=False,
                    execution_attempt_no=candidate.execution_attempts,
                ),
            )
        attempt_no = int(candidate.execution_attempts) + 1
        if attempt_no >= 2:
            self._update_btc_shock(cur_sec)
            if raw_candles is None:
                try:
                    (
                        candidate,
                        source,
                        ref_symbol,
                        price_scale,
                        raw_candles,
                        ref_mid,
                        _meta,
                    ) = self._fetch_raw_for_candidate(candidate, cur_sec)
                except MarketDataError as exc:
                    ref_error = str(exc.code or "")
                    if ref_error in _APC_API_ERROR_REASONS:
                        candidate = self._increment_candidate_counters(candidate, api=1)
                    elif ref_error in _APC_MAPPING_ERROR_REASONS:
                        candidate = self._increment_candidate_counters(candidate, mapping=1)
                    if ref_error == "REFERENCE_CONTINUITY_BROKEN":
                        err_snapshot = self._make_diag_snapshot(
                            candidate,
                            decision_sec=cur_sec,
                            entry=entry,
                            primary_reject_reason="REFERENCE_CONTINUITY_BROKEN",
                            structural_signal=True,
                            executable_signal=False,
                        )
                        self._update_diag_snapshot(candidate.candidate_id, err_snapshot)
                        return self._finalize_candidate(
                            candidate,
                            "REFERENCE_CONTINUITY_BROKEN",
                            cur_sec=cur_sec,
                            entry=entry,
                            primary_engine_reason="REFERENCE_CONTINUITY_BROKEN",
                            structural_signal=True,
                            executable_signal=False,
                            execution_attempt_no=attempt_no,
                            extra_fields=self._candidate_version_fields(
                                candidate,
                                structural_signal=True,
                                executable_signal=False,
                                execution_attempt_no=attempt_no,
                            ),
                            frozen_snapshot=err_snapshot,
                        )
                    # transient candle error: continue to quote evaluation
                    raw_candles = []
            if raw_candles and candidate.impulse_close_ts is not None and c_close is not None:
                side = normalize_direction(candidate.direction)
                if side not in ("LONG", "SHORT") and structural_result is not None:
                    side = structural_result.side
                break_reason = check_irreversible_pullback_break(
                    raw_candles,
                    int(candidate.impulse_close_ts),
                    int(c_close),
                    side,
                    self.config.engine_config.max_pullback_ratio,
                )
                if break_reason is not None:
                    return self._finalize_candidate(
                        candidate,
                        break_reason,
                        cur_sec=cur_sec,
                        entry=entry,
                        metrics=(
                            structural_result.metrics
                            if structural_result is not None
                            else None
                        ),
                        structural_signal=True,
                        executable_signal=False,
                        execution_attempt_no=attempt_no,
                        extra_fields=self._candidate_version_fields(
                            candidate,
                            structural_signal=True,
                            executable_signal=False,
                            execution_attempt_no=attempt_no,
                        ),
                    )
        if raw_candles is None:
            try:
                (
                    candidate,
                    source,
                    ref_symbol,
                    price_scale,
                    raw_candles,
                    ref_mid,
                    _meta,
                ) = self._fetch_raw_for_candidate(candidate, cur_sec)
            except MarketDataError as exc:
                reason = str(exc.code or "REFERENCE_UNAVAILABLE")
                if reason in _APC_API_ERROR_REASONS:
                    candidate = self._increment_candidate_counters(candidate, api=1)
                elif reason in _APC_MAPPING_ERROR_REASONS:
                    candidate = self._increment_candidate_counters(candidate, mapping=1)
                err_snapshot = self._make_diag_snapshot(
                    candidate,
                    decision_sec=cur_sec,
                    entry=entry,
                    primary_reject_reason=reason,
                    structural_signal=True,
                    executable_signal=False,
                )
                self._update_diag_snapshot(candidate.candidate_id, err_snapshot)
                return self._finalize_candidate(
                    candidate,
                    reason,
                    cur_sec=cur_sec,
                    entry=entry,
                    primary_engine_reason=reason,
                    structural_signal=True,
                    executable_signal=False,
                    execution_attempt_no=attempt_no,
                    extra_fields=self._candidate_version_fields(
                        candidate,
                        structural_signal=True,
                        executable_signal=False,
                        execution_attempt_no=attempt_no,
                    ),
                    frozen_snapshot=err_snapshot,
                )
        if source is None:
            source = str(
                candidate.locked_reference_exchange
                or entry.get("exchange")
                or "bingx"
            )
        if price_scale is None:
            price_scale = Decimal(str(candidate.price_scale or 1))
        if ref_mid is None:
            ref_mid = self._candidate_ref_mid.get(candidate.candidate_id)
        raw_candles = [
            c for c in (raw_candles or []) if int(c.ts) <= int(cur_sec)
        ]
        # Hard risk / cooldown guards before spending quote requests.
        with self._lock:
            accounting_halted = bool(self._accounting_halt)
        if accounting_halted:
            return self._finalize_candidate(
                candidate,
                ACCOUNTING_INTEGRITY_ERROR,
                cur_sec=cur_sec,
                entry=entry,
                metrics=structural_result.metrics if structural_result is not None else None,
                structural_signal=True,
                executable_signal=False,
                execution_attempt_no=attempt_no,
                extra_fields=self._candidate_version_fields(
                    candidate,
                    structural_signal=True,
                    executable_signal=False,
                    execution_attempt_no=attempt_no,
                ),
            )
        if self.is_paused():
            return self._finalize_candidate(
                candidate,
                "APC_PAUSED",
                cur_sec=cur_sec,
                entry=entry,
                metrics=structural_result.metrics if structural_result is not None else None,
                structural_signal=True,
                executable_signal=False,
                execution_attempt_no=attempt_no,
                extra_fields=self._candidate_version_fields(
                    candidate,
                    structural_signal=True,
                    executable_signal=False,
                    execution_attempt_no=attempt_no,
                ),
            )
        with self._lock:
            streak_until = int(self._loss_streak_cooldown_until)
            symbol_cd_until = int(self._symbol_cooldown_until.get(candidate.symbol, 0))
        if streak_until > cur_sec:
            return self._finalize_candidate(
                candidate,
                "LOSS_STREAK_COOLDOWN",
                cur_sec=cur_sec,
                entry=entry,
                metrics=structural_result.metrics if structural_result is not None else None,
                structural_signal=True,
                executable_signal=False,
                execution_attempt_no=attempt_no,
                extra_fields=self._candidate_version_fields(
                    candidate,
                    structural_signal=True,
                    executable_signal=False,
                    execution_attempt_no=attempt_no,
                ),
            )
        if symbol_cd_until > cur_sec:
            return self._finalize_candidate(
                candidate,
                "SYMBOL_COOLDOWN",
                cur_sec=cur_sec,
                entry=entry,
                metrics=structural_result.metrics if structural_result is not None else None,
                structural_signal=True,
                executable_signal=False,
                execution_attempt_no=attempt_no,
                extra_fields=self._candidate_version_fields(
                    candidate,
                    structural_signal=True,
                    executable_signal=False,
                    execution_attempt_no=attempt_no,
                ),
            )
        vol_24h = _optional_float(entry.get("vol_24h_usd"))
        if vol_24h is None:
            stats = self._safe_fetch_24h_stats(
                str(entry.get("exchange") or ""), candidate.symbol, cur_sec
            )
            if stats:
                vol_24h = _optional_float(stats.get("vol_24h_usd"))
                entry["vol_24h_usd"] = vol_24h
                if stats.get("high_24h") is not None:
                    entry["high_24h"] = stats.get("high_24h")
                if stats.get("low_24h") is not None:
                    entry["low_24h"] = stats.get("low_24h")
        if (
            self.config.min_vol_24h_usd > 0
            and vol_24h is not None
            and 0 < vol_24h < self.config.min_vol_24h_usd
        ):
            return self._finalize_candidate(
                candidate,
                "LOW_LIQUIDITY_24H",
                cur_sec=cur_sec,
                entry=entry,
                metrics=structural_result.metrics if structural_result is not None else None,
                structural_signal=True,
                executable_signal=False,
                execution_attempt_no=attempt_no,
                extra_fields=self._candidate_version_fields(
                    candidate,
                    structural_signal=True,
                    executable_signal=False,
                    execution_attempt_no=attempt_no,
                ),
            )
        quotes, metas, cur_ms, cur_sec = self._fetch_venue_quotes_and_metas(
            candidate,
            entry,
            cur_sec,
            cur_ms,
            source=source,
            ref_symbol=ref_symbol,
            price_scale=price_scale,
            ref_mid=ref_mid,
            fixed_time=fixed_time,
        )
        # Re-check confirmation TTL AFTER network I/O (RULE 08 / Gate 3A).
        if c_close is not None and cur_ms > (int(c_close) + entry_ttl) * 1000:
            return self._finalize_candidate(
                candidate,
                "SIGNAL_EXPIRED",
                state=CandidateState.SIGNAL_EXPIRED,
                final_reason="SIGNAL_EXPIRED",
                cur_sec=cur_sec,
                entry=entry,
                metrics=structural_result.metrics if structural_result is not None else None,
                primary_engine_reason="SIGNAL_EXPIRED",
                structural_signal=True,
                executable_signal=False,
                execution_attempt_no=attempt_no,
                extra_fields=self._candidate_version_fields(
                    candidate,
                    structural_signal=True,
                    executable_signal=False,
                    execution_attempt_no=attempt_no,
                ),
            )
        extra_features = self._context_extra_features(entry, cur_sec)
        vcs = self._evaluate_venues(
            candidate,
            entry,
            raw_candles,
            quotes,
            metas,
            cur_sec=cur_sec,
            extra_features=extra_features,
        )
        # Re-read clock after HTF wall / venue evaluation and revalidate quote
        # freshness and confirmation TTL before selecting a winner.
        cur_ms, cur_sec = self._refresh_clock(cur_ms, cur_sec, fixed_time=fixed_time)
        if not fixed_time:
            threshold_dec = Decimal(str(self.config.max_venue_desync_pct))
            revalidated_vcs: list[VenueExecutionCandidate] = []
            for vc in vcs:
                if vc.eligible and isinstance(vc.sync_quote, SynchronizedQuoteResult) and vc.sync_quote.exec_quote is not None:
                    reaged = reevaluate_synchronized_quote_at(
                        vc.sync_quote,
                        eval_now_ms=cur_ms,
                        max_ref_age_ms=int(self.config.max_reference_quote_age_ms),
                        max_exec_age_ms=int(self.config.max_execution_quote_age_ms),
                        max_skew_ms=int(self.config.max_quote_skew_ms),
                        basis_threshold_pct=threshold_dec,
                        require_reliable_timestamps=bool(
                            self.config.require_reliable_quote_timestamps
                        ),
                    )
                    if reaged.status != SYNC_OK:
                        vc = replace(
                            vc,
                            eligible=False,
                            reject_reason=reaged.reject_reason or REJECT_STALE_EXECUTION_QUOTE,
                            sync_quote=reaged,
                        )
                    else:
                        vc = replace(vc, sync_quote=reaged)
                revalidated_vcs.append(vc)
            vcs = revalidated_vcs
        if c_close is not None and cur_ms > (int(c_close) + entry_ttl) * 1000:
            return self._finalize_candidate(
                candidate,
                "SIGNAL_EXPIRED",
                state=CandidateState.SIGNAL_EXPIRED,
                final_reason="SIGNAL_EXPIRED",
                cur_sec=cur_sec,
                entry=entry,
                metrics=structural_result.metrics if structural_result is not None else None,
                primary_engine_reason="SIGNAL_EXPIRED",
                structural_signal=True,
                executable_signal=False,
                execution_attempt_no=attempt_no,
                extra_fields=self._candidate_version_fields(
                    candidate,
                    structural_signal=True,
                    executable_signal=False,
                    execution_attempt_no=attempt_no,
                ),
            )
        # Market context checks using the freshest venue evaluation metrics.
        preferred_first = next(
            (
                v
                for v in vcs
                if v.eligible
            ),
            vcs[0] if vcs else None,
        )
        if not preferred_first:
            preferred_first = next(
                (
                    v
                    for v in vcs
                    if str(v.venue) == str(self.config.preferred_exchanges[0]).lower()
                ),
                None,
            )
        primary_for_context = preferred_first
        side_for_context = normalize_direction(candidate.direction)
        if side_for_context not in ("LONG", "SHORT"):
            if primary_for_context is not None and primary_for_context.signal is not None:
                side_for_context = primary_for_context.signal.side
        vc_reject_reasons = {
            str(vc.reject_reason) for vc in vcs if vc.reject_reason
        }
        if vc_reject_reasons & _APC_API_ERROR_REASONS:
            candidate = self._increment_candidate_counters(candidate, api=1)
        if vc_reject_reasons & _APC_MAPPING_ERROR_REASONS:
            candidate = self._increment_candidate_counters(candidate, mapping=1)
        htf_wall_reasons = [
            str(vc.reject_reason)
            for vc in vcs
            if str(vc.reject_reason) == "HTF_WALL_AHEAD"
        ]
        htf_checked = bool(
            primary_for_context is not None
            and (
                primary_for_context.signal is not None
                or str(primary_for_context.reject_reason) == "HTF_WALL_AHEAD"
            )
        )
        risk_reason = self._risk_rejection_reason(entry, cur_sec)
        portfolio_diag = {
            "risk_ok": risk_reason is None,
            "risk_reason": risk_reason,
            "open_positions": len(storage.get_open_virtual_trades()),
            "max_open_positions": self.config.effective_max_open_positions(),
            "paused": risk_reason == "APC_PAUSED",
        }
        context_diag: dict[str, Any] = {
            "htf_wall_checked": htf_checked,
            "htf_wall_reason": htf_wall_reasons[0] if htf_wall_reasons else None,
        }
        diag_snapshot = self._make_diag_snapshot(
            candidate,
            decision_sec=cur_sec,
            raw_candles=raw_candles,
            entry=entry,
            sync_result=(
                primary_for_context.sync_quote
                if primary_for_context is not None
                else None
            ),
            meta=(primary_for_context.meta if primary_for_context is not None else None),
            execution_venue=(
                primary_for_context.venue
                if primary_for_context is not None
                else None
            ),
            extra_features=extra_features,
            context_extra=context_diag,
            portfolio=portfolio_diag,
            structural_signal=True,
            executable_signal=False,
        )
        # Cache snapshot without blocking the critical execution path (RULE 18).
        self._update_diag_snapshot(candidate.candidate_id, diag_snapshot)
        context_reason: Optional[str] = None
        with self._lock:
            shock_until = int(self._btc_shock_until_ts)
        if candidate.symbol != "BTCUSDT" and cur_sec < shock_until:
            context_reason = "BTC_VOLATILITY_SHOCK"
        if context_reason is None:
            funding_rate_pct = _optional_float(entry.get("funding_rate_pct"))
            if funding_rate_pct is not None and side_for_context in ("LONG", "SHORT"):
                if (
                    side_for_context == "LONG"
                    and funding_rate_pct >= self.config.max_abs_funding_pct
                ) or (
                    side_for_context == "SHORT"
                    and funding_rate_pct <= -self.config.max_abs_funding_pct
                ):
                    context_reason = "FUNDING_OVERHEATED"
        if context_reason is None and candidate.symbol != "BTCUSDT":
            btc_change_5m = _btc_change_5m_from_state()
            if btc_change_5m is not None and side_for_context in ("LONG", "SHORT"):
                if (
                    side_for_context == "LONG"
                    and btc_change_5m <= -self.config.btc_max_adverse_5m_pct
                ) or (
                    side_for_context == "SHORT"
                    and btc_change_5m >= self.config.btc_max_adverse_5m_pct
                ):
                    context_reason = "BTC_ADVERSE_MOVE"
        if context_reason is not None:
            primary = primary_for_context
            return self._finalize_candidate(
                candidate,
                context_reason,
                cur_sec=cur_sec,
                entry=entry,
                metrics=(
                    primary.metrics
                    if primary is not None and primary.metrics is not None
                    else (structural_result.metrics if structural_result is not None else None)
                ),
                signal=primary.signal if primary is not None else None,
                meta=primary.meta if primary is not None else None,
                sync_result=primary.sync_quote if primary is not None else None,
                primary_engine_reason="SIGNAL",
                structural_signal=True,
                executable_signal=False,
                execution_attempt_no=attempt_no,
                extra_fields=self._candidate_version_fields(
                    candidate,
                    structural_signal=True,
                    executable_signal=False,
                    execution_attempt_no=attempt_no,
                ),
            )
        hint = self._preferred_hint_for(candidate)
        winner = select_best_execution_venue(
            vcs,
            preferred_order=self.config.preferred_exchanges,
            preferred_venue_hint=hint,
        )
        if winner is not None:
            diag_snapshot = self._make_diag_snapshot(
                candidate,
                decision_sec=cur_sec,
                raw_candles=raw_candles,
                entry=entry,
                sync_result=winner.sync_quote,
                meta=winner.meta,
                execution_venue=winner.venue,
                extra_features=extra_features,
                context_extra=context_diag,
                portfolio=portfolio_diag,
                structural_signal=True,
                executable_signal=True,
            )
            # Defer build_diagnostic_report until after open_virtual_trade_atomic (RULE 18).
            self._update_diag_snapshot(candidate.candidate_id, diag_snapshot)
        snapshot_id = self._save_snapshot(
            candidate,
            attempt_no=attempt_no,
            cur_sec=cur_sec,
            cur_ms=cur_ms,
            raw_candles=raw_candles,
            quotes=quotes,
            source=source,
            ref_symbol=ref_symbol,
            price_scale=price_scale,
            entry=entry,
        )
        try:
            storage.save_execution_attempts(
                self._attempt_rows(
                    candidate,
                    vcs,
                    winner=winner,
                    snapshot_id=snapshot_id,
                    attempt_no=attempt_no,
                    cur_ms=cur_ms,
                )
            )
        except sqlite3.Error as exc:
            self._record_db_error(exc, cur_sec)
            raise
        if winner is not None:
            return self._open_winner_trade(
                candidate,
                winner,
                entry,
                attempt_no=attempt_no,
                snapshot_id=snapshot_id,
                cur_sec=cur_sec,
                cur_ms=cur_ms,
                fixed_time=fixed_time,
                c_close=c_close,
                all_vcs=vcs,
            )
        should_retry, next_retry_ms, reason = classify_execution_retry(
            vcs,
            attempt_no=attempt_no,
            now_ms=int(cur_ms),
            confirmation_close_ts=int(c_close or cur_sec),
            lifecycle_cfg=lc_cfg,
        )
        primary = next(
            (
                v
                for v in vcs
                if str(v.venue) == str(self.config.preferred_exchanges[0]).lower()
            ),
            vcs[0] if vcs else None,
        )
        if should_retry:
            retry_report = build_diagnostic_report(diag_snapshot)
            candidate = self._with_stage_flags(candidate, retry_report)
            self._last_attempt_context[candidate.candidate_id] = {
                "metrics": primary.metrics if primary is not None else None,
                "signal": primary.signal if primary is not None else None,
                "meta": primary.meta if primary is not None else None,
                "sync_result": primary.sync_quote if primary is not None else None,
                "snapshot_id": snapshot_id,
                "attempt_no": attempt_no,
            }
            updated = replace(
                candidate,
                state=CandidateState.EXECUTION_PENDING.value,
                execution_attempts=attempt_no,
                next_execution_retry_ts_ms=int(next_retry_ms),
                last_reject_reason=str(reason),
                updated_ts=int(cur_sec),
            )
            storage.upsert_candidate(updated)
            return []
        window_end_ms = (int(c_close or cur_sec) + entry_ttl) * 1000
        final_state = (
            CandidateState.SIGNAL_EXPIRED
            if cur_ms > window_end_ms
            else CandidateState.REJECTED
        )
        primary_metrics = primary.metrics if primary is not None else None
        if primary_metrics is None or all(
            getattr(primary_metrics, field_name, None) is None
            for field_name in (
                "atr",
                "atr_pct",
                "rvol",
                "impulse_atr",
                "pullback_ratio",
                "spread_pct",
                "score",
                "grade",
                "data_coverage",
                "stop_pct",
                "total_friction_ticks",
            )
        ):
            if structural_result is not None:
                primary_metrics = structural_result.metrics
        metrics = primary_metrics
        return self._finalize_candidate(
            candidate,
            str(reason),
            state=final_state,
            cur_sec=cur_sec,
            entry=entry,
            metrics=metrics,
            signal=primary.signal if primary is not None else None,
            meta=primary.meta if primary is not None else None,
            sync_result=primary.sync_quote if primary is not None else None,
            primary_engine_reason=self._execution_primary_reason(primary, str(reason)),
            structural_signal=True,
            executable_signal=False,
            snapshot_id=snapshot_id,
            execution_attempt_no=attempt_no,
            extra_fields=self._candidate_version_fields(
                candidate,
                structural_signal=True,
                executable_signal=False,
                execution_attempt_no=attempt_no,
                snapshot_id=snapshot_id,
            ),
        )

    def _open_winner_trade(
        self,
        candidate: APCCandidateRecord,
        winner: VenueExecutionCandidate,
        entry: dict[str, Any],
        *,
        attempt_no: int,
        snapshot_id: str,
        cur_sec: int,
        cur_ms: int,
        fixed_time: bool = False,
        c_close: Optional[int] = None,
        all_vcs: Optional[list[VenueExecutionCandidate]] = None,
    ) -> list[dict[str, Any]]:
        # Re-read wall/fake clock right before final commit and re-verify
        # confirmation TTL, quote freshness, and risk limits (RULE 08 / RULE 13).
        cur_ms, cur_sec = self._refresh_clock(cur_ms, cur_sec, fixed_time=fixed_time)
        entry_ttl = int(self.config.engine_config.entry_ttl_sec)
        if c_close is not None and cur_ms > (int(c_close) + entry_ttl) * 1000:
            return self._finalize_candidate(
                candidate,
                "SIGNAL_EXPIRED",
                state=CandidateState.SIGNAL_EXPIRED,
                final_reason="SIGNAL_EXPIRED",
                cur_sec=cur_sec,
                entry=entry,
                metrics=winner.metrics,
                signal=winner.signal,
                meta=winner.meta,
                sync_result=winner.sync_quote,
                primary_engine_reason="SIGNAL_EXPIRED",
                structural_signal=True,
                executable_signal=False,
                snapshot_id=snapshot_id,
                execution_attempt_no=attempt_no,
                extra_fields=self._candidate_version_fields(
                    candidate,
                    structural_signal=True,
                    executable_signal=False,
                    execution_attempt_no=attempt_no,
                    snapshot_id=snapshot_id,
                ),
            )
        if not fixed_time and isinstance(winner.sync_quote, SynchronizedQuoteResult) and winner.sync_quote.exec_quote is not None:
            reaged_winner = reevaluate_synchronized_quote_at(
                winner.sync_quote,
                eval_now_ms=cur_ms,
                max_ref_age_ms=int(self.config.max_reference_quote_age_ms),
                max_exec_age_ms=int(self.config.max_execution_quote_age_ms),
                max_skew_ms=int(self.config.max_quote_skew_ms),
                basis_threshold_pct=Decimal(str(self.config.max_venue_desync_pct)),
                require_reliable_timestamps=bool(
                    self.config.require_reliable_quote_timestamps
                ),
            )
            if reaged_winner.status != SYNC_OK:
                stale_reason = reaged_winner.reject_reason or REJECT_STALE_EXECUTION_QUOTE
                reselected: Optional[VenueExecutionCandidate] = None
                if all_vcs:
                    remaining_vcs = []
                    for vc in all_vcs:
                        if vc.venue == winner.venue:
                            remaining_vcs.append(
                                replace(vc, eligible=False, reject_reason=stale_reason, sync_quote=reaged_winner)
                            )
                        elif vc.eligible and isinstance(vc.sync_quote, SynchronizedQuoteResult) and vc.sync_quote.exec_quote is not None:
                            r_vc = reevaluate_synchronized_quote_at(
                                vc.sync_quote,
                                eval_now_ms=cur_ms,
                                max_ref_age_ms=int(self.config.max_reference_quote_age_ms),
                                max_exec_age_ms=int(self.config.max_execution_quote_age_ms),
                                max_skew_ms=int(self.config.max_quote_skew_ms),
                                basis_threshold_pct=Decimal(str(self.config.max_venue_desync_pct)),
                                require_reliable_timestamps=bool(
                                    self.config.require_reliable_quote_timestamps
                                ),
                            )
                            if r_vc.status == SYNC_OK:
                                remaining_vcs.append(replace(vc, sync_quote=r_vc))
                            else:
                                remaining_vcs.append(
                                    replace(vc, eligible=False, reject_reason=r_vc.reject_reason or REJECT_STALE_EXECUTION_QUOTE, sync_quote=r_vc)
                                )
                        else:
                            remaining_vcs.append(vc)
                    reselected = select_best_execution_venue(
                        remaining_vcs,
                        preferred_order=self.config.preferred_exchanges,
                        preferred_venue_hint=self._preferred_hint_for(candidate),
                    )
                if reselected is not None:
                    winner = reselected
                else:
                    lc_cfg = self._lifecycle_cfg()
                    stale_vc = replace(winner, eligible=False, reject_reason=stale_reason, sync_quote=reaged_winner)
                    should_retry, next_retry_ms, retry_reason = classify_execution_retry(
                        [stale_vc],
                        attempt_no=attempt_no,
                        now_ms=int(cur_ms),
                        confirmation_close_ts=int(c_close or cur_sec),
                        lifecycle_cfg=lc_cfg,
                    )
                    if should_retry and next_retry_ms is not None:
                        updated = replace(
                            candidate,
                            state=CandidateState.EXECUTION_PENDING.value,
                            execution_attempts=attempt_no,
                            next_execution_retry_ts_ms=int(next_retry_ms),
                            last_reject_reason=str(retry_reason),
                            updated_ts=int(cur_sec),
                        )
                        storage.upsert_candidate(updated)
                        return []
                    return self._finalize_candidate(
                        candidate,
                        str(retry_reason),
                        cur_sec=cur_sec,
                        entry=entry,
                        metrics=winner.metrics,
                        signal=winner.signal,
                        meta=winner.meta,
                        sync_result=reaged_winner,
                        primary_engine_reason="SIGNAL",
                        structural_signal=True,
                        executable_signal=False,
                        snapshot_id=snapshot_id,
                        execution_attempt_no=attempt_no,
                        extra_fields=self._candidate_version_fields(
                            candidate,
                            structural_signal=True,
                            executable_signal=False,
                            execution_attempt_no=attempt_no,
                            snapshot_id=snapshot_id,
                        ),
                    )
        # Ensure accepted_entry_ms >= max(available_ts_ms of used data) and <= deadline.
        max_avail_ms = int(cur_ms)
        if isinstance(winner.sync_quote, SynchronizedQuoteResult):
            for snap in (winner.sync_quote.exec_quote, winner.sync_quote.ref_quote):
                if snap is not None and snap.response_received_ts_ms:
                    # Only enforce when snap is in the same epoch as cur_ms.
                    if abs(int(snap.response_received_ts_ms) - int(cur_ms)) <= 86_400_000:
                        max_avail_ms = max(max_avail_ms, int(snap.response_received_ts_ms))
        accepted_entry_ms = max(int(cur_ms), max_avail_ms)
        if c_close is not None and accepted_entry_ms > (int(c_close) + entry_ttl) * 1000:
            return self._finalize_candidate(
                candidate,
                "SIGNAL_EXPIRED",
                state=CandidateState.SIGNAL_EXPIRED,
                final_reason="SIGNAL_EXPIRED",
                cur_sec=accepted_entry_ms // 1000,
                entry=entry,
                metrics=winner.metrics,
                signal=winner.signal,
                meta=winner.meta,
                sync_result=winner.sync_quote,
                primary_engine_reason="SIGNAL_EXPIRED",
                structural_signal=True,
                executable_signal=False,
                snapshot_id=snapshot_id,
                execution_attempt_no=attempt_no,
                extra_fields=self._candidate_version_fields(
                    candidate,
                    structural_signal=True,
                    executable_signal=False,
                    execution_attempt_no=attempt_no,
                    snapshot_id=snapshot_id,
                ),
            )
        cur_ms = accepted_entry_ms
        cur_sec = accepted_entry_ms // 1000
        # Re-check portfolio / daily / pause risk at exact commit time (handles midnight UTC rollover).
        commit_risk_reason = self._risk_rejection_reason(entry, cur_sec)
        if commit_risk_reason is not None:
            return self._finalize_candidate(
                candidate,
                commit_risk_reason,
                cur_sec=cur_sec,
                entry=entry,
                metrics=winner.metrics,
                signal=winner.signal,
                meta=winner.meta,
                sync_result=winner.sync_quote,
                primary_engine_reason=self._execution_primary_reason(winner, commit_risk_reason),
                structural_signal=True,
                executable_signal=False,
                snapshot_id=snapshot_id,
                execution_attempt_no=attempt_no,
                extra_fields=self._candidate_version_fields(
                    candidate,
                    structural_signal=True,
                    executable_signal=False,
                    execution_attempt_no=attempt_no,
                    snapshot_id=snapshot_id,
                ),
            )
        signal = winner.signal
        plan = winner.plan
        meta = winner.meta
        if signal is None or plan is None or meta is None:
            return self._finalize_candidate(
                candidate,
                "INVALID_POSITION_SIZE",
                cur_sec=cur_sec,
                entry=entry,
                primary_engine_reason="SIGNAL",
                structural_signal=True,
                executable_signal=False,
                snapshot_id=snapshot_id,
                execution_attempt_no=attempt_no,
                extra_fields=self._candidate_version_fields(
                    candidate,
                    structural_signal=True,
                    executable_signal=False,
                    execution_attempt_no=attempt_no,
                    snapshot_id=snapshot_id,
                ),
            )
        tick = meta.tick_size
        tp2_ticks = int(signal.tp2 or signal.take_profit)
        entry_price_dec = Decimal(str(winner.entry_price))
        stop_price_dec = Decimal(str(winner.stop_price))
        tp2_price_dec = Decimal(str(winner.tp2_price)) if winner.tp2_price is not None else ticks_to_price(tp2_ticks, tick)
        tp1_price = float(ticks_to_price(int(signal.tp1), tick))
        be_stop_price = float(ticks_to_price(int(signal.be_stop), tick))
        total_steps = int(plan.total_steps)
        tp1_steps = int(plan.tp1_steps)
        tp2_steps = int(plan.tp2_steps)
        runner_steps = int(plan.runner_steps)
        qty_step_dec = Decimal(str(meta.qty_step))
        if qty_step_dec <= 0:
            qty_step_dec = Decimal("0.0001")
        mult_dec = (
            meta.contract_multiplier
            if meta.contract_multiplier is not None and meta.contract_multiplier > 0
            else Decimal("1")
        )
        base_qty_step_dec = qty_step_dec * mult_dec
        base_qty_dec = winner.qty * mult_dec
        quantity = float(base_qty_dec)
        notional_usd_val = float(base_qty_dec * entry_price_dec)
        initial_risk_usd = float(winner.initial_risk_usd or plan.actual_risk_usd or 0.0)
        if total_steps > 0 and plan.lot_split_degraded:
            tp1_fraction = tp1_steps / total_steps
        else:
            tp1_fraction = float(signal.tp1_fraction)
        signal_id = f"{candidate.candidate_id}:signal"
        impulse_close_ts = candidate.impulse_close_ts
        impulse_key = (
            f"APC:{APC_VERSION}:{winner.venue}:{candidate.symbol}:{impulse_close_ts}"
            if impulse_close_ts is not None
            else f"APC:{APC_VERSION}:{winner.venue}:{candidate.symbol}:{entry.get('event_id')}"
        )
        entry["exchange"] = winner.venue
        entry["impulse_key"] = impulse_key
        entry["impulse_close_ts"] = impulse_close_ts
        entry["confirmation_close_ts"] = candidate.setup_confirmation_close_ts
        day_start_ts = (int(cur_sec) // 86400) * 86400
        config_hash = self._config_hash()
        contract_spec_payload = json.dumps(
            {
                "contract_multiplier": str(mult_dec),
                "tick_size": str(tick),
                "qty_step": str(qty_step_dec),
                "qty_unit": "CONTRACT" if mult_dec != Decimal("1") else "BASE",
                "base_units_per_qty": str(mult_dec),
                "contract_type": "LINEAR_USDT",
                "price_scale": str(entry.get("price_scale") or "1"),
            },
            ensure_ascii=False,
            sort_keys=True,
        )
        try:
            res = storage.open_virtual_trade_atomic(
                signal_id=signal_id,
                event_id=candidate.primary_event_id,
                exchange=winner.venue,
                symbol=candidate.symbol,
                side=signal.side,
                tick_size=str(tick),
                entry_ticks=int(signal.entry),
                stop_loss_ticks=int(signal.stop_loss),
                take_profit_ticks=tp2_ticks,
                signal_ts=int(signal.created_ts),
                entry_ts=int(cur_sec),
                planned_entry=float(entry_price_dec),
                actual_entry=float(entry_price_dec),
                stop_loss=float(stop_price_dec),
                take_profit=float(tp2_price_dec),
                quantity=quantity,
                notional_usd=notional_usd_val,
                fee_bps_per_side=self.config.engine_config.taker_fee_bps,
                initial_risk_usd=initial_risk_usd,
                strategy_version=APC_VERSION,
                score=signal.score,
                grade=signal.grade,
                stop_pct=signal.stop_pct,
                risk_pct=float(plan.risk_pct),
                pullback_candles=signal.pullback_candles,
                exit_stage=ExitStage.STAGE_0_INIT.value,
                current_sl=int(signal.stop_loss),
                sl_armed_ts=int(cur_sec),
                sl_stage1=int(signal.sl_stage1),
                be_trigger=int(signal.be_trigger),
                tp2=tp2_ticks,
                qty_step=float(base_qty_step_dec),
                tp1_steps=tp1_steps,
                tp2_steps=tp2_steps,
                runner_steps=runner_steps,
                remaining_steps=total_steps,
                tp1_ticks=int(signal.tp1),
                be_stop_ticks=int(signal.be_stop),
                tp1_price=tp1_price,
                be_stop_price=be_stop_price,
                tp1_fraction=tp1_fraction,
                lot_split_degraded=bool(plan.lot_split_degraded),
                lot_step_distortion=bool(plan.lot_step_distortion),
                atr_ticks=max(1, int(round(signal.atr))),
                candidate_id=candidate.candidate_id,
                profile_id="BASELINE",
                impulse_close_ts=impulse_close_ts,
                confirmation_close_ts=candidate.setup_confirmation_close_ts,
                config_hash=config_hash,
                build_commit=self._build_commit,
                max_open_positions=self.config.effective_max_open_positions(),
                max_positions_per_asset=int(self.config.max_positions_per_asset),
                day_start_ts=day_start_ts,
                max_daily_trades=self.config.effective_max_trades_per_day(),
                max_daily_loss_usd=(
                    float(self.config.paper_equity_usd)
                    * float(self.config.max_daily_loss_pct)
                    / 100.0
                ),
                stop_slip_bps=self.config.engine_config.stop_slip_bps,
                taker_fee_bps=self.config.engine_config.taker_fee_bps,
                entry_notified=0,
                contract_spec_json=contract_spec_payload,
            )
        except sqlite3.Error as exc:
            self._record_db_error(exc, cur_sec)
            retry_ms = (
                int(cur_ms) + int(self.config.execution_retry_interval_ms)
                if self.config.execution_retry_enabled
                else None
            )
            updated = replace(
                candidate,
                state=CandidateState.EXECUTION_PENDING.value,
                execution_attempts=attempt_no,
                next_execution_retry_ts_ms=retry_ms,
                last_reject_reason="DB_ERROR",
                updated_ts=int(cur_sec),
            )
            try:
                storage.upsert_candidate(updated)
            except sqlite3.Error:
                pass
            return []
        if not res.get("opened"):
            reason = str(res.get("reject_reason") or "EXECUTION_REJECTED")
            return self._finalize_candidate(
                candidate,
                reason,
                cur_sec=cur_sec,
                entry=entry,
                metrics=winner.metrics,
                signal=signal,
                meta=meta,
                sync_result=winner.sync_quote,
                primary_engine_reason=self._execution_primary_reason(winner, reason),
                structural_signal=True,
                executable_signal=False,
                snapshot_id=snapshot_id,
                execution_attempt_no=attempt_no,
                extra_fields=self._candidate_version_fields(
                    candidate,
                    structural_signal=True,
                    executable_signal=False,
                    execution_attempt_no=attempt_no,
                    snapshot_id=snapshot_id,
                ),
            )
        trade_id = int(res["trade_id"])
        if self._tracker_enabled():
            try:
                root_id = self._resolve_root_id_for_candidate(candidate)
                if root_id:
                    self.opportunity_tracker.update_root_baseline_outcome(
                        root_id,
                        baseline_outcome="POSITION_OPENED",
                        baseline_reject_reason=None,
                        baseline_stage_reached="POSITION_OPENED",
                    )
                    imp_close = int(
                        impulse_close_ts
                        or candidate.impulse_close_ts
                        or cur_sec
                    )
                    imp_id = build_impulse_hypothesis_id(
                        root_opportunity_id=root_id,
                        impulse_open_ts=int(candidate.impulse_open_ts or (imp_close - 60)),
                        impulse_close_ts=imp_close,
                        direction=str(signal.side),
                        reference_exchange=candidate.locked_reference_exchange,
                    )
                    seq_id = self.opportunity_tracker.causal_store.reserve_decision_sequence_id(
                        decision_ts_ms=int(cur_ms),
                        symbol=candidate.symbol,
                    )
                    open_anchor = build_causal_entry_anchor(
                        root_opportunity_id=root_id,
                        impulse_hypothesis_id=imp_id,
                        anchor_type="E2",
                        direction=str(signal.side),
                        anchor_market_ts_ms=int(
                            candidate.setup_confirmation_close_ts or cur_sec
                        )
                        * 1000,
                        anchor_available_ts_ms=int(cur_ms),
                        decision_ts_ms=int(cur_ms),
                        decision_sequence_id=seq_id,
                        entry_eligible_ts_ms=int(cur_ms),
                        reference_price_ticks=int(signal.entry),
                        executable_quote_ticks=int(signal.entry),
                        entry_quote_available_ts_ms=int(cur_ms),
                        simulated_fill_ts_ms=int(cur_ms),
                        initial_stop_ticks=int(signal.stop_loss),
                        initial_risk_usd=float(initial_risk_usd),
                        reference_exchange=candidate.locked_reference_exchange,
                        execution_exchange=winner.venue,
                        tick_size=str(tick),
                        config_hash=config_hash,
                        stop_model_version=StopModelVersion.E2_BASELINE_STRUCTURAL_V1.value,
                        build_commit=self._build_commit,
                        run_id=self._run_id,
                        metadata={"trade_id": trade_id, "signal_id": signal_id},
                    )
                    self.opportunity_tracker.register_anchor_and_sample(
                        anchor=open_anchor,
                        cohort=SamplingCohort.BASELINE_OPENED,
                        symbol=candidate.symbol,
                        candidate_id=candidate.candidate_id,
                        reference_entry_price=float(entry_price_dec),
                        executable_entry_price=float(entry_price_dec),
                        structural_stop_price=float(stop_price_dec),
                        trajectory_kind=TrajectoryKind.EXECUTION_TRAJECTORY,
                        stream_key=MarketStreamKey(
                            exchange=winner.venue,
                            symbol=candidate.symbol,
                            market_type="PERP",
                            data_kind="BEST_QUOTE",
                            stream_generation=1,
                        ),
                        strategy_id="APC",
                    )
            except Exception:
                logger.debug("OpportunityTracker trade-open hook skipped", exc_info=True)
        self._register_trade_monitor(
            trade_id,
            signal_id=signal_id,
            exchange=winner.venue,
            symbol=candidate.symbol,
            entry_ts_ms=int(cur_ms),
            restarted=False,
        )
        allocated_steps = tp1_steps + tp2_steps + runner_steps
        try:
            validate_trade_accounting(
                initial_steps=allocated_steps,
                tp1_filled_steps=0,
                tp2_filled_steps=0,
                other_exit_steps=0,
                remaining_steps=total_steps,
                gross_pnl_usd=Decimal("0"),
                fees_usd=Decimal("0"),
                signed_funding_usd=Decimal("0"),
                net_pnl_usd=Decimal("0"),
            )
        except ArithmeticError as acc_exc:
            self._record_accounting_error(acc_exc, cur_sec, f"open:{signal_id}")
        diag_snapshot = dict(self._diag_snapshots.get(candidate.candidate_id) or {})
        if not diag_snapshot:
            diag_snapshot = self._make_diag_snapshot(
                candidate,
                decision_sec=cur_sec,
                entry=entry,
                sync_result=winner.sync_quote,
                meta=meta,
                execution_venue=winner.venue,
                structural_signal=True,
                executable_signal=True,
            )
        diag_snapshot.update(
            {
                "decision_sec": int(cur_sec),
                "trade_opened": True,
                "executable_signal": True,
                "structural_signal": True,
                "status": "SIGNAL",
                "primary_reject_reason": None,
                "sync_quote": winner.sync_quote,
                "exec_meta": meta,
                "execution_venue": winner.venue,
            }
        )
        diag_report = build_diagnostic_report(diag_snapshot)
        self._update_diag_snapshot(candidate.candidate_id, diag_snapshot)
        candidate = self._with_stage_flags(candidate, diag_report)
        signed = replace(
            candidate,
            state=CandidateState.SIGNAL.value,
            locked_execution_exchange=winner.venue,
            execution_attempts=attempt_no,
            next_execution_retry_ts_ms=None,
            last_reject_reason=None,
            final_reject_reason=None,
            updated_ts=int(cur_sec),
        )
        storage.upsert_candidate(signed)
        eval_fields = self._candidate_version_fields(
            signed,
            structural_signal=True,
            executable_signal=True,
            execution_attempt_no=attempt_no,
            snapshot_id=snapshot_id,
        )
        eval_fields["config_hash"] = config_hash
        self._record_evaluation(
            entry,
            int(cur_sec),
            "SIGNAL",
            None,
            signal=signal,
            metrics=winner.metrics,
            meta=meta,
            sync_result=winner.sync_quote,
            primary_engine_reason="SIGNAL",
            extra_fields=eval_fields,
            frozen_snapshot=diag_snapshot,
            precomputed_report=diag_report,
        )
        with self._lock:
            self._sync_daily_locked(cur_sec)
            self._daily_trades_count += 1
        payload = self._signal_payload(
            signed,
            winner,
            entry,
            cur_sec=cur_sec,
            trade_id=trade_id,
            signal_id=signal_id,
            tp1_fraction=tp1_fraction,
        )
        payload["accepted_entry_ms"] = int(cur_ms)
        payload["decision_ts_ms"] = int(cur_ms)
        payload["build_commit"] = self._build_commit
        payload["run_id"] = self._run_id
        self._emit(self._on_signal_opened, payload)
        return [payload]

    def step(
        self,
        now_ts: Optional[int] = None,
        *,
        now_ms: Optional[int] = None,
    ) -> list[dict[str, Any]]:
        fixed_time = now_ts is not None or now_ms is not None
        cur_ms, cur_sec = self._resolve_now(now_ts, now_ms)
        loop_started = self._monotonic()
        self._maybe_recover(cur_sec)
        self._update_btc_shock(cur_sec)
        notifications: list[dict[str, Any]] = []
        notifications.extend(self._drain_ingest_notifications())
        try:
            active = storage.get_active_candidates(strategy_version=APC_VERSION)
        except sqlite3.Error as exc:
            self._record_db_error(exc, cur_sec)
            self._record_step_latency(cur_sec, loop_started)
            return notifications
        queue_hot: list[APCCandidateRecord] = []
        queue_plan: list[APCCandidateRecord] = []
        for candidate in active:
            state_value = str(candidate.state)
            if state_value in (
                CandidateState.EXECUTION_PENDING.value,
                CandidateState.SETUP_READY.value,
            ):
                retry_at = candidate.next_execution_retry_ts_ms
                if retry_at is None or cur_ms >= int(retry_at):
                    queue_hot.append(candidate)
                continue
            if (
                cur_sec >= int(candidate.next_evaluation_ts)
                or cur_sec > int(candidate.expires_ts)
            ):
                queue_plan.append(candidate)
        queue_hot.sort(
            key=lambda c: (
                int(c.next_execution_retry_ts_ms or 0),
                int(c.created_ts),
                c.candidate_id,
            )
        )
        queue_plan.sort(
            key=lambda c: (
                int(c.next_evaluation_ts),
                int(c.created_ts),
                c.candidate_id,
            )
        )
        limit = max(1, int(self.config.max_candidates_per_step))
        processed = 0
        started = self._monotonic()
        opened_count = len(storage.get_open_virtual_trades())
        for candidate in queue_hot + queue_plan:
            if processed >= limit:
                break
            cand_ms, cand_sec = self._refresh_clock(
                cur_ms, cur_sec, fixed_time=fixed_time
            )
            if (
                opened_count > 0
                and (self._monotonic() - started)
                >= float(self.config.position_poll_sla_sec)
            ):
                try:
                    notifications.extend(
                        self.poll_open_trades(
                            now_ts=(int(cand_sec) if fixed_time else None)
                        )
                    )
                except sqlite3.Error as exc:
                    self._record_db_error(exc, cand_sec)
                started = self._monotonic()
                cand_ms, cand_sec = self._refresh_clock(
                    cur_ms, cur_sec, fixed_time=fixed_time
                )
            self._eval_started_monotonic = self._monotonic()
            try:
                if str(candidate.state) in (
                    CandidateState.EXECUTION_PENDING.value,
                    CandidateState.SETUP_READY.value,
                ):
                    notifications.extend(
                        self._execute_setup_attempt(
                            candidate,
                            int(cand_ms),
                            int(cand_sec),
                            fixed_time=fixed_time,
                        )
                    )
                else:
                    notifications.extend(
                        self._process_candidate(
                            candidate,
                            int(cand_sec),
                            cur_ms=int(cand_ms),
                            fixed_time=fixed_time,
                        )
                    )
            except sqlite3.Error as exc:
                self._record_db_error(exc, cand_sec)
                logger.exception("APC step database failure")
            processed += 1
            opened_count = len(storage.get_open_virtual_trades())
        end_ms, end_sec = self._refresh_clock(cur_ms, cur_sec, fixed_time=fixed_time)
        self._record_step_latency(end_sec, loop_started)
        return notifications

    # ------------------------------------------------------------------
    # Fast ticker-pulse scanner (10s)
    # ------------------------------------------------------------------

    def fast_scan_market(self, now_ts: Optional[int] = None) -> list[str]:
        now = int(now_ts) if now_ts is not None else int(time.time())
        if storage.is_apc_paused():
            return []
        min_move = float(self.config.fast_scan_min_move_pct)
        if min_move <= 0:
            return []
        method = getattr(self.market_data, "fetch_batch_market_tickers", None)
        if not callable(method):
            return []
        try:
            rows = method(now_ts=now)
        except TypeError:
            try:
                rows = method()
            except Exception:
                return []
        except Exception:
            return []
        if not isinstance(rows, (list, tuple)):
            return []

        min_vol = max(0.0, float(self.config.min_vol_24h_usd))
        parsed_rows: dict[str, tuple[float, float, dict[str, Any]]] = {}
        for row in rows:
            if not isinstance(row, dict):
                continue
            symbol = _normalize_symbol(row.get("symbol"))
            if not symbol:
                continue
            price = _optional_float(row.get("last_price"))
            vol = _optional_float(row.get("vol_24h_usd"))
            if price is None or price <= 0 or vol is None:
                continue
            if min_vol > 0 and vol < min_vol:
                continue
            parsed_rows[symbol] = (price, vol, row)

        selected: list[dict[str, Any]] = []
        with self._lock:
            for symbol, snaps in list(self._fast_scan_snapshots.items()):
                fresh = [s for s in snaps if 0 <= now - int(s[0]) <= 90]
                if fresh:
                    self._fast_scan_snapshots[symbol] = fresh
                else:
                    self._fast_scan_snapshots.pop(symbol, None)
            for symbol, (price, vol, _row) in parsed_rows.items():
                snapshots = self._fast_scan_snapshots.setdefault(symbol, [])
                if snapshots and int(snapshots[-1][0]) == now:
                    snapshots[-1] = (now, price, vol)
                else:
                    snapshots.append((now, price, vol))
            for symbol, (price, vol, row) in parsed_rows.items():
                snapshots = self._fast_scan_snapshots.get(symbol) or []
                if not snapshots:
                    continue
                if int(snapshots[-1][0]) != now:
                    continue
                refs = [
                    snap
                    for snap in snapshots[:-1]
                    if 10 <= now - int(snap[0]) <= 60
                ]
                if not refs:
                    continue
                ref_ts, ref_price, ref_vol = refs[0]
                if ref_price <= 0:
                    continue
                if vol < ref_vol:
                    continue
                move_pct = (price - ref_price) / ref_price * 100.0
                if abs(move_pct) < min_move:
                    continue
                last_emit = self._fast_scan_last_emit.get(symbol)
                if last_emit is not None and 0 <= now - int(last_emit) < 180:
                    continue
                self._fast_scan_last_emit[symbol] = now
                candidate: dict[str, Any] = {
                    "symbol": symbol,
                    "event_type": (
                        "PRICE_IMPULSE_UP"
                        if move_pct > 0
                        else "PRICE_IMPULSE_DOWN"
                    ),
                    "direction": "LONG" if move_pct > 0 else "SHORT",
                    "event_ts": now,
                    "received_ts": now,
                    "vol_24h_usd": vol,
                    "source": "apc_fast_scan",
                    "price_change_5m_pct": move_pct,
                    "change_5m": move_pct,
                    "event_price_before": float(ref_price),
                    "event_price_after": float(price),
                    "event_move_pct": float(move_pct),
                    "event_window_sec": int(now - ref_ts),
                }
                if row.get("high_24h") is not None:
                    candidate["high_24h"] = row.get("high_24h")
                if row.get("low_24h") is not None:
                    candidate["low_24h"] = row.get("low_24h")
                selected.append(candidate)
        if not selected:
            return []
        return self.ingest_candidates(selected, now_ts=now)

    # ------------------------------------------------------------------
    # Open virtual trade monitoring
    # ------------------------------------------------------------------

    def _validate_monitoring_quote(
        self,
        quote: Quote,
        *,
        entry_ts: int,
        sl_armed_ts: int,
        last_valid_quote_ts_ms: Optional[int],
        obs_ms: int,
        req_sent_ms: int,
        max_future_drift_ms: int = 2000,
    ) -> tuple[bool, Optional[str], Optional[int], Optional[int]]:
        """Validate monitoring quote freshness, timestamp provenance, and chronology."""
        if int(quote.ts) <= 0 and quote.exchange_ts_ms is None:
            return False, "missing_timestamp", None, None
        if (
            bool(self.config.require_reliable_quote_timestamps)
            and quote.timestamp_reliability == TS_UNKNOWN
        ):
            return False, "unreliable_timestamp", None, None

        if quote.exchange_ts_ms is not None:
            effective_ts_ms = int(quote.exchange_ts_ms)
            raw_age_ms = int(obs_ms) - effective_ts_ms
            if raw_age_ms < -int(max_future_drift_ms):
                return False, "unreliable_timestamp", effective_ts_ms, None
            quote_age_ms = 0 if raw_age_ms < 0 else raw_age_ms
        elif quote.timestamp_source == TS_SOURCE_LOCAL_RECEIVE:
            effective_ts_ms = int(
                quote.request_sent_ts_ms
                if quote.request_sent_ts_ms is not None
                else req_sent_ms
            )
            raw_age_ms = int(obs_ms) - effective_ts_ms
            if raw_age_ms < -int(max_future_drift_ms):
                return False, "unreliable_timestamp", effective_ts_ms, None
            quote_age_ms = max(0, raw_age_ms)
        else:
            effective_ts_ms = int(quote.ts) * 1000
            raw_age_ms = int(obs_ms) - effective_ts_ms
            if raw_age_ms < -int(max_future_drift_ms):
                return False, "unreliable_timestamp", effective_ts_ms, None
            quote_age_ms = 0 if raw_age_ms < 0 else raw_age_ms

        if quote.quote_age_ms is not None:
            quote_age_ms = max(quote_age_ms, int(quote.quote_age_ms))

        if effective_ts_ms < int(entry_ts) * 1000:
            return False, "before_entry", effective_ts_ms, quote_age_ms
        if int(sl_armed_ts) > int(entry_ts) and effective_ts_ms < int(sl_armed_ts) * 1000:
            return False, "before_level_armed", effective_ts_ms, quote_age_ms
        if last_valid_quote_ts_ms is not None and effective_ts_ms < int(last_valid_quote_ts_ms):
            return False, "out_of_order", effective_ts_ms, quote_age_ms

        max_age_ms = max(1, int(self.config.max_execution_quote_age_ms))
        if quote_age_ms > max_age_ms:
            return False, "stale", effective_ts_ms, quote_age_ms

        return True, None, effective_ts_ms, quote_age_ms

    def _record_monitoring_failure(
        self,
        trade_id: int,
        *,
        exchange: str,
        entry_ts: int,
        obs_ms: int,
        rtt_ms: int,
        category: str,
        is_transport_error: bool,
    ) -> None:
        obs_sec = int(obs_ms) // 1000
        episode_id: Optional[int] = None
        gap_sec = 0
        with self._lock:
            st = self._position_monitor.get(int(trade_id))
            if st is not None:
                st["attempt_count"] += 1
                st["invalid_observation_count"] += 1
                if is_transport_error:
                    st["error_count"] += 1
                st["invalid_reasons"][category] = (
                    int(st["invalid_reasons"].get(category, 0)) + 1
                )
                if st["active_episode_start_ms"] is None:
                    self._episode_seq += 1
                    st["episode_count"] += 1
                    st["active_episode_id"] = self._episode_seq
                    anchor_ms = (
                        int(st["last_valid_ts_ms"])
                        if st["last_valid_ts_ms"] is not None
                        else int(st["entry_ts_ms"])
                    )
                    st["active_episode_start_ms"] = anchor_ms
                episode_id = st["active_episode_id"]
                elapsed_ms = max(0, int(obs_ms) - int(st["active_episode_start_ms"]))
                st["max_gap_ms"] = max(int(st["max_gap_ms"]), elapsed_ms)
                gap_sec = elapsed_ms // 1000
                timeout_deadline = int(entry_ts) + int(self.config.trade_timeout_sec)
                if obs_sec >= timeout_deadline:
                    st["timeout_delayed_sec"] = max(
                        int(st["timeout_delayed_sec"]), obs_sec - timeout_deadline
                    )
        if trade_id > 0:
            gap_start = self._trade_gap_state.get(trade_id)
            if gap_start is None:
                gap_start = int(
                    self._trade_last_poll_ts.get(trade_id)
                    or entry_ts
                    or obs_sec
                )
                self._trade_gap_state[trade_id] = gap_start
            db_gap_sec = max(gap_sec, max(0, obs_sec - int(gap_start)))
            try:
                storage.record_trade_data_gap(trade_id, db_gap_sec, increment_count=True)
            except sqlite3.Error as db_exc:
                self._record_db_error(db_exc, obs_sec)
            self._trade_gap_state[trade_id] = int(gap_start)
        self._append_monitoring_event(
            {
                "event_type": "position_poll",
                "trade_id": int(trade_id),
                "exchange": str(exchange).lower(),
                "ts_ms": int(obs_ms),
                "quote_status": "INVALID",
                "reject_reason": str(category),
                "episode_id": episode_id,
                "rtt_ms": int(rtt_ms),
            }
        )

    def poll_open_trades(
        self,
        now_ts: Optional[int] = None,
        *,
        now_ms: Optional[int] = None,
    ) -> list[dict[str, Any]]:
        with self._poll_lock:
            return self._poll_open_trades_locked(now_ts=now_ts, now_ms=now_ms)

    def _poll_open_trades_locked(
        self,
        now_ts: Optional[int] = None,
        *,
        now_ms: Optional[int] = None,
    ) -> list[dict[str, Any]]:
        fixed_time = now_ts is not None or now_ms is not None
        poll_start_ms, poll_start_sec = self._resolve_now(now_ts, now_ms)
        notifications: list[dict[str, Any]] = []
        engine_cfg = self.config.engine_config
        taker_bps = float(engine_cfg.taker_fee_bps)
        maker_bps = float(engine_cfg.maker_fee_bps)
        entry_slip_bps = float(engine_cfg.entry_slip_bps)
        stop_slip_bps = float(engine_cfg.stop_slip_bps)
        taker_rate = Decimal(str(taker_bps)) / Decimal(10000)
        maker_rate = Decimal(str(maker_bps)) / Decimal(10000)
        for trade in storage.get_open_virtual_trades():
            signal_id = str(trade.get("signal_id"))
            trade_id = int(trade.get("id") or 0)
            entry_ts = int(trade.get("entry_ts") or 0)
            sl_armed_ts_init = int(trade.get("sl_armed_ts") or entry_ts)
            req_sent_ms, req_sent_sec = self._refresh_clock(
                poll_start_ms, poll_start_sec, fixed_time=fixed_time
            )
            try:
                verify_trade_record_accounting(trade)
            except ArithmeticError as acc_exc:
                self._record_accounting_error(acc_exc, req_sent_sec, f"restore:{signal_id}")
            exchange = str(trade.get("exchange"))
            symbol = _normalize_symbol(trade.get("symbol"))
            side = str(trade.get("side"))
            if side not in ("LONG", "SHORT"):
                continue
            if trade_id > 0:
                st_reg = self._register_trade_monitor(
                    trade_id,
                    signal_id=signal_id,
                    exchange=exchange,
                    symbol=symbol,
                    entry_ts_ms=entry_ts * 1000,
                    restarted=(trade_id in self._restored_trade_ids),
                )
                with self._lock:
                    prev_poll_start = st_reg.get("last_poll_started_ts_ms")
                    if prev_poll_start is not None:
                        st_reg["poll_started_intervals_ms"].append(
                            max(0, int(req_sent_ms) - int(prev_poll_start))
                        )
                    st_reg["last_poll_started_ts_ms"] = int(req_sent_ms)
            mono_start = self._monotonic()
            try:
                fetch_kwargs: dict[str, Any] = {
                    "now_ts": (
                        req_sent_sec
                        if (
                            fixed_time
                            or self._clock_ms_fn is not None
                            or self._clock_fn is not None
                        )
                        else None
                    ),
                }
                if isinstance(self.market_data, market_data_mod.APCMarketDataProvider):
                    fetch_kwargs["monitor_priority"] = True
                quote = self.market_data.fetch_best_quote(
                    exchange,
                    symbol,
                    **fetch_kwargs,
                )
            except MarketDataError as exc:
                obs_ms, _obs_sec = self._refresh_clock(
                    req_sent_ms, req_sent_sec, fixed_time=fixed_time
                )
                rtt_ms = max(0, int(round((self._monotonic() - mono_start) * 1000)))
                logger.warning(
                    "APC quote failed for %s %s on %s: %s",
                    symbol,
                    signal_id,
                    exchange,
                    exc.code,
                )
                fail_cat = (
                    "unreliable_timestamp"
                    if str(exc.code) == "INVALID_QUOTE_TIMESTAMP"
                    else "transport_error"
                )
                self._record_monitoring_failure(
                    trade_id,
                    exchange=exchange,
                    entry_ts=entry_ts,
                    obs_ms=obs_ms,
                    rtt_ms=rtt_ms,
                    category=fail_cat,
                    is_transport_error=(fail_cat == "transport_error"),
                )
                continue

            obs_ms, now = self._refresh_clock(
                req_sent_ms, req_sent_sec, fixed_time=fixed_time
            )
            rtt_ms = max(0, int(round((self._monotonic() - mono_start) * 1000)))
            if (
                quote.request_sent_ts_ms is not None
                and quote.response_received_ts_ms is not None
            ):
                rtt_ms = max(
                    rtt_ms,
                    max(
                        0,
                        int(quote.response_received_ts_ms)
                        - int(quote.request_sent_ts_ms),
                    ),
                )
            with self._lock:
                mon_st = self._position_monitor.get(trade_id) if trade_id > 0 else None
                last_valid_quote_ts_ms = (
                    mon_st["last_valid_quote_ts_ms"] if mon_st is not None else None
                )
            quote_valid, invalid_cat, effective_quote_ts_ms, quote_age_ms = (
                self._validate_monitoring_quote(
                    quote,
                    entry_ts=entry_ts,
                    sl_armed_ts=sl_armed_ts_init,
                    last_valid_quote_ts_ms=last_valid_quote_ts_ms,
                    obs_ms=obs_ms,
                    req_sent_ms=req_sent_ms,
                )
            )
            if not quote_valid:
                self._record_monitoring_failure(
                    trade_id,
                    exchange=exchange,
                    entry_ts=entry_ts,
                    obs_ms=obs_ms,
                    rtt_ms=rtt_ms,
                    category=str(invalid_cat or "stale"),
                    is_transport_error=False,
                )
                continue

            missed_minutes = 0
            valid_interval_ms: Optional[int] = None
            is_first_interval = False
            closed_episode_id: Optional[int] = None
            closed_gap_ms: Optional[int] = None
            if trade_id > 0:
                with self._lock:
                    st = self._position_monitor.get(trade_id)
                    if st is not None:
                        st["attempt_count"] += 1
                        st["valid_observation_count"] += 1
                        if st["restarted"] and not st["first_poll_seen"]:
                            st["first_poll_seen"] = True
                            st["restarted_gaps_excluded"] += 1
                        elif not st["first_poll_seen"]:
                            st["first_poll_seen"] = True
                            valid_interval_ms = max(
                                0, int(obs_ms) - int(st["entry_ts_ms"])
                            )
                            st["first_interval_ms"] = valid_interval_ms
                            st["valid_intervals_ms"].append(valid_interval_ms)
                            is_first_interval = True
                        elif st["last_valid_ts_ms"] is not None:
                            valid_interval_ms = max(
                                0, int(obs_ms) - int(st["last_valid_ts_ms"])
                            )
                            st["valid_intervals_ms"].append(valid_interval_ms)

                        if st["active_episode_start_ms"] is not None:
                            closed_gap_ms = max(
                                0, int(obs_ms) - int(st["active_episode_start_ms"])
                            )
                            closed_episode_id = st["active_episode_id"]
                            st["max_gap_ms"] = max(
                                int(st["max_gap_ms"]), closed_gap_ms
                            )
                            if closed_gap_ms > 10_000:
                                st["gaps_over_10s"] += 1
                            st["active_episode_id"] = None
                            st["active_episode_start_ms"] = None
                        elif valid_interval_ms is not None and valid_interval_ms > 10_000:
                            st["gaps_over_10s"] += 1
                            st["max_gap_ms"] = max(
                                int(st["max_gap_ms"]), int(valid_interval_ms)
                            )

                        if valid_interval_ms is not None:
                            st["successful_quote_intervals_ms"].append(int(valid_interval_ms))
                        prev_upd = st.get("last_state_update_ts_ms")
                        if prev_upd is not None:
                            st["position_state_update_intervals_ms"].append(
                                max(0, int(obs_ms) - int(prev_upd))
                            )
                        st["last_state_update_ts_ms"] = int(obs_ms)
                        st["last_valid_ts_ms"] = int(obs_ms)
                        st["last_valid_quote_ts_ms"] = effective_quote_ts_ms
                        st["last_valid_age_ms"] = quote_age_ms

                gap_start = self._trade_gap_state.pop(trade_id, None)
                if gap_start is not None:
                    recovered_sec = max(0, int(now) - int(gap_start))
                    if closed_gap_ms is not None:
                        recovered_sec = max(recovered_sec, int(closed_gap_ms) // 1000)
                    missed_minutes = recovered_sec // 60
                    try:
                        storage.record_trade_data_gap(
                            trade_id, recovered_sec, increment_count=False
                        )
                    except sqlite3.Error as db_exc:
                        self._record_db_error(db_exc, now)
                self._trade_last_poll_ts[trade_id] = int(now)

            self._append_monitoring_event(
                {
                    "event_type": "position_poll",
                    "trade_id": int(trade_id),
                    "exchange": str(exchange).lower(),
                    "ts_ms": int(obs_ms),
                    "quote_status": "VALID",
                    "valid_interval_ms": valid_interval_ms,
                    "is_first_interval": is_first_interval,
                    "gap_ms": closed_gap_ms,
                    "episode_id": closed_episode_id,
                    "rtt_ms": int(rtt_ms),
                    "quote_age_ms": quote_age_ms,
                }
            )

            recent_limit = max(5, int(missed_minutes) + 2)
            recent_candles: list[Any] = []
            try:
                if hasattr(self.market_data, "fetch_recent_1m_candles"):
                    _, recent_candles = self.market_data.fetch_recent_1m_candles(
                        exchange,
                        symbol,
                        limit=recent_limit,
                        include_open=True,
                        now_ts=now,
                    )
                else:
                    _, recent_candles = self.market_data.fetch_closed_1m_candles(
                        exchange, symbol, limit=5, now_ts=now
                    )
            except Exception as exc:
                logger.warning(
                    "APC recent candles failed for %s %s on %s: %s",
                    symbol,
                    signal_id,
                    exchange,
                    exc,
                )
                recent_candles = []
            recent_candles = list(recent_candles or [])

            entry_ticks = int(trade["entry_ticks"])
            if entry_ticks <= 0:
                continue
            entry_ts = int(trade.get("entry_ts") or 0)
            tick = Decimal(str(trade["tick_size"]))
            entry_price_dec = ticks_to_price(entry_ticks, tick)
            initial_risk_usd = float(trade.get("initial_risk_usd") or 0.0)

            tp1_ticks = int(trade.get("tp1_ticks") or 0)
            tp2_ticks = int(
                trade.get("tp2") or trade.get("take_profit_ticks") or 0
            )
            be_stop_ticks = int(trade.get("be_stop_ticks") or 0)
            be_trigger = int(trade.get("be_trigger") or 0)
            sl_stage1 = int(trade.get("sl_stage1") or 0)
            stop_loss_ticks = int(trade.get("stop_loss_ticks") or 0)
            current_sl = int(trade.get("current_sl") or stop_loss_ticks or 0)
            sl_armed_ts = int(trade.get("sl_armed_ts") or entry_ts)
            if stop_loss_ticks > 0:
                d_ticks = abs(entry_ticks - stop_loss_ticks)
            else:
                d_ticks = abs(entry_ticks - current_sl)
            if be_stop_ticks > 0:
                cost_stop_ticks = abs(be_stop_ticks - entry_ticks)
            else:
                cost_stop_ticks = 0
            try:
                stage = ExitStage(
                    str(trade.get("exit_stage") or ExitStage.STAGE_0_INIT.value)
                )
            except ValueError:
                stage = ExitStage.STAGE_0_INIT
            state = ExitState(
                stage=stage,
                sl_ticks=current_sl,
                sl_active_since_ms=sl_armed_ts * 1000,
            )

            tp1_hit = bool(trade.get("tp1_hit"))
            tp1_exit_ticks_local = (
                int(trade["tp1_exit_ticks"])
                if trade.get("tp1_exit_ticks") is not None
                else None
            )
            tp1_exit_price_local = (
                float(trade["tp1_exit_price"])
                if trade.get("tp1_exit_price") is not None
                else None
            )
            tp1_exit_ts_local = (
                int(trade["tp1_exit_ts"])
                if trade.get("tp1_exit_ts") is not None
                else None
            )
            tp2_exit_price_local = (
                float(trade["tp2_exit_price"])
                if trade.get("tp2_exit_price") is not None
                else None
            )
            tp2_exit_ts_local = (
                int(trade["tp2_exit_ts"])
                if trade.get("tp2_exit_ts") is not None
                else None
            )
            tp1_steps = int(trade.get("tp1_steps") or 0)
            tp2_steps = int(trade.get("tp2_steps") or 0)
            runner_steps = int(trade.get("runner_steps") or 0)
            total_steps = tp1_steps + tp2_steps + runner_steps
            raw_remaining = trade.get("remaining_steps")
            remaining = int(raw_remaining) if raw_remaining is not None else total_steps
            qty_step_dec = Decimal(str(trade.get("qty_step") or 0))
            quantity_dec = Decimal(str(trade.get("quantity") or 0))
            if qty_step_dec <= 0:
                qty_step_dec = (
                    quantity_dec / Decimal(remaining)
                    if remaining > 0
                    else quantity_dec
                )
            if remaining <= 0 and total_steps <= 0:
                remaining = 1
                total_steps = 1
                tp1_steps = 0
                tp2_steps = 0
                runner_steps = 0
                qty_step_dec = quantity_dec
            elif remaining <= 0:
                remaining = total_steps

            raw_tp1_fraction = trade.get("tp1_fraction")
            if raw_tp1_fraction is not None:
                tp1_fraction = float(raw_tp1_fraction)
            elif total_steps > 0:
                tp1_fraction = tp1_steps / total_steps
            else:
                tp1_fraction = 0.60
            atr_ticks = int(trade.get("atr_ticks") or 0)
            trail_buffer_ticks = (
                max(1, int(round(engine_cfg.stop_buffer_atr * atr_ticks)))
                if atr_ticks > 0
                else 1
            )
            last_trail_ts = int(trade.get("last_trail_candle_ts") or 0)
            realized_gross = float(trade.get("realized_gross_pnl_usd") or 0.0)
            realized_comm = float(trade.get("realized_commission_usd") or 0.0)

            mae_pct = float(trade.get("mae_pct") or 0.0)
            mfe_pct = float(trade.get("mfe_pct") or 0.0)
            live_px = quote.bid if side == "LONG" else quote.ask
            excursion_prices = [int(live_px)]
            for candle in recent_candles:
                if int(candle.ts) - 60 >= entry_ts and int(candle.ts) <= now:
                    excursion_prices.extend((int(candle.high), int(candle.low)))
            for px in excursion_prices:
                if side == "LONG":
                    move_pct = (px - entry_ticks) / entry_ticks * 100.0
                else:
                    move_pct = (entry_ticks - px) / entry_ticks * 100.0
                if move_pct > mfe_pct:
                    mfe_pct = move_pct
                if -move_pct > mae_pct:
                    mae_pct = -move_pct
            storage.update_trade_excursions(signal_id, mae_pct, mfe_pct)

            def _candle_open_ts(candle: Any) -> int:
                return int(candle.ts) - 60

            def _sl_touched() -> bool:
                quote_after_armed = (
                    effective_quote_ts_ms is None
                    or int(effective_quote_ts_ms) >= int(sl_armed_ts) * 1000
                )
                if quote_after_armed:
                    if side == "LONG":
                        if int(quote.bid) <= current_sl:
                            return True
                    else:
                        if int(quote.ask) >= current_sl:
                            return True
                candle_cutoff = max(entry_ts, sl_armed_ts)
                for candle in recent_candles:
                    if _candle_open_ts(candle) < candle_cutoff or int(candle.ts) > now:
                        continue
                    if side == "LONG" and int(candle.low) <= current_sl:
                        return True
                    if side == "SHORT" and int(candle.high) >= current_sl:
                        return True
                return False

            def _tp_touched(level: int) -> bool:
                if level <= 0:
                    return False
                if side == "LONG":
                    if int(quote.bid) >= level:
                        return True
                else:
                    if int(quote.ask) <= level:
                        return True
                for candle in recent_candles:
                    if _candle_open_ts(candle) < entry_ts or int(candle.ts) > now:
                        continue
                    if side == "LONG" and int(candle.high) >= level:
                        return True
                    if side == "SHORT" and int(candle.low) <= level:
                        return True
                return False

            def _leg_for_steps(
                steps: int,
                exit_ticks: int,
                exit_rate: Decimal,
            ) -> tuple[float, float, Decimal]:
                qty = qty_step_dec * Decimal(int(steps))
                exit_dec = ticks_to_price(int(exit_ticks), tick)
                if side == "LONG":
                    gross = (exit_dec - entry_price_dec) * qty
                else:
                    gross = (entry_price_dec - exit_dec) * qty
                commission = (
                    entry_price_dec * qty * taker_rate
                    + exit_dec * qty * exit_rate
                )
                return float(gross), float(commission), exit_dec

            def _market_exit_ticks(base_ticks: int, slip_bps: float) -> int:
                slip = ceil_bps_ticks(int(base_ticks), float(slip_bps))
                if side == "LONG":
                    return max(1, int(base_ticks) - slip)
                return int(base_ticks) + slip

            def _stop_exit_ticks() -> int:
                if side == "LONG":
                    trigger = min(int(quote.bid), current_sl)
                else:
                    trigger = max(int(quote.ask), current_sl)
                return _market_exit_ticks(trigger, stop_slip_bps)

            def _count_funding_settlements_crossed(
                open_ts: int,
                close_ts: int,
                interval_sec: int = 28800,
            ) -> int:
                if close_ts <= open_ts or interval_sec <= 0:
                    return 0
                return (int(close_ts) // interval_sec) - (int(open_ts) // interval_sec)

            def _evaluate_funding_audit(
                open_ts: int,
                close_ts: int,
                trade_row: Mapping[str, Any],
            ) -> dict[str, Any]:
                raw_interval_ms = trade_row.get("funding_interval_ms")
                schedule_source = str(
                    trade_row.get("funding_schedule_source") or ""
                ).strip()
                if raw_interval_ms is not None and int(raw_interval_ms) > 0:
                    interval_ms = int(raw_interval_ms)
                    interval_sec = max(1, interval_ms // 1000)
                    schedule_reliability = (
                        "CONFIRMED"
                        if schedule_source and schedule_source != "ESTIMATED_8H_UTC"
                        else "ESTIMATED"
                    )
                    if not schedule_source:
                        schedule_source = "EXCHANGE_METADATA"
                else:
                    interval_ms = 28_800_000
                    interval_sec = 28800
                    schedule_source = "ESTIMATED_8H_UTC"
                    schedule_reliability = "ESTIMATED"
                crossings = _count_funding_settlements_crossed(
                    open_ts, close_ts, interval_sec=interval_sec
                )
                crossed = bool(crossings > 0)
                if not crossed:
                    boundary_status = "NONE_CROSSED"
                    cost_status = "FUNDING_COST_KNOWN"
                    acct_status = "NONE_CROSSED"
                elif schedule_reliability == "CONFIRMED":
                    boundary_status = "FUNDING_SETTLEMENT_CONFIRMED"
                    cost_status = "FUNDING_COST_UNKNOWN"
                    acct_status = "UNKNOWN_NOT_APPLIED"
                else:
                    boundary_status = "FUNDING_BOUNDARY_ESTIMATED"
                    cost_status = "FUNDING_COST_UNKNOWN"
                    acct_status = "UNKNOWN_NOT_APPLIED"
                return {
                    "funding_interval_ms": interval_ms,
                    "funding_schedule_source": schedule_source,
                    "funding_schedule_reliability": schedule_reliability,
                    "funding_settlements_crossed": crossings,
                    "funding_settlement_crossed": crossed,
                    "funding_boundary_status": boundary_status,
                    "funding_cost_status": cost_status,
                    "funding_accounting_status": acct_status,
                }

            def _detect_ambiguous_sl_bar_targets() -> list[str]:
                """Detect if a closed bar simultaneously touched current_sl and an active target."""
                targets: list[str] = []
                candle_cutoff = max(entry_ts, sl_armed_ts)
                for candle in recent_candles:
                    if _candle_open_ts(candle) < candle_cutoff or int(candle.ts) > now:
                        continue
                    sl_hit_bar = (
                        (side == "LONG" and int(candle.low) <= current_sl)
                        or (side == "SHORT" and int(candle.high) >= current_sl)
                    )
                    if not sl_hit_bar:
                        continue
                    if not tp1_hit and tp1_ticks > 0:
                        if (side == "LONG" and int(candle.high) >= tp1_ticks) or (
                            side == "SHORT" and int(candle.low) <= tp1_ticks
                        ):
                            if "TP1" not in targets:
                                targets.append("TP1")
                    if (
                        state.stage.order < ExitStage.STAGE_2_BE.order
                        and be_trigger > 0
                    ):
                        if (side == "LONG" and int(candle.high) >= be_trigger) or (
                            side == "SHORT" and int(candle.low) <= be_trigger
                        ):
                            if "BE_TRIGGER" not in targets:
                                targets.append("BE_TRIGGER")
                    if tp2_ticks > 0 and tp2_exit_ts_local is None:
                        if (side == "LONG" and int(candle.high) >= tp2_ticks) or (
                            side == "SHORT" and int(candle.low) <= tp2_ticks
                        ):
                            if "TP2" not in targets:
                                targets.append("TP2")
                return targets

            def _finalize_close(
                exit_ticks: int,
                exit_rate: Decimal,
                reason: str,
                *,
                tp2_exit_price_val: Optional[float],
                exit_stage_val: str,
                current_sl_val: int,
                sl_armed_val: int,
                last_trail_val: int,
                ambiguous_bar_targets: Optional[list[str]] = None,
            ) -> dict[str, Any]:
                steps_to_close = max(0, int(remaining))
                if steps_to_close > 0:
                    gross_leg, comm_leg, exit_dec = _leg_for_steps(
                        steps_to_close, exit_ticks, exit_rate
                    )
                else:
                    gross_leg = 0.0
                    comm_leg = 0.0
                    exit_dec = ticks_to_price(int(exit_ticks), tick)
                total_gross = realized_gross + gross_leg
                total_comm = realized_comm + comm_leg
                total_net = total_gross - total_comm
                actual_exit = float(exit_dec)
                result_r = total_net / initial_risk_usd if initial_risk_usd > 0 else 0.0
                initial_total_steps = tp1_steps + tp2_steps + runner_steps
                if initial_total_steps > 0:
                    tp1_f = min(tp1_steps, initial_total_steps) if tp1_hit else 0
                    tp2_f = (
                        min(tp2_steps, max(0, initial_total_steps - tp1_f))
                        if tp2_exit_ts_local is not None
                        else 0
                    )
                    other_f = steps_to_close
                    try:
                        validate_trade_accounting(
                            initial_steps=initial_total_steps,
                            tp1_filled_steps=tp1_f,
                            tp2_filled_steps=tp2_f,
                            other_exit_steps=other_f,
                            remaining_steps=0,
                            gross_pnl_usd=Decimal(str(total_gross)),
                            fees_usd=Decimal(str(total_comm)),
                            signed_funding_usd=Decimal("0"),
                            net_pnl_usd=Decimal(str(total_net)),
                            tolerance_usd=Decimal("0.000001"),
                        )
                    except ArithmeticError as acc_exc:
                        self._record_accounting_error(
                            acc_exc, now, f"close:{signal_id}:{reason}"
                        )
                storage.close_virtual_trade(
                    signal_id,
                    exit_ts=now,
                    exit_ticks=int(exit_ticks),
                    actual_exit=actual_exit,
                    gross_pnl_usd=total_gross,
                    commission_usd=total_comm,
                    net_pnl_usd=total_net,
                    result_r=result_r,
                    mae_pct=mae_pct,
                    mfe_pct=mfe_pct,
                    exit_reason=reason,
                    remaining_steps=0,
                    exit_stage=exit_stage_val,
                    current_sl=current_sl_val,
                    sl_armed_ts=sl_armed_val,
                    realized_gross_pnl_usd=total_gross,
                    realized_commission_usd=total_comm,
                    tp1_hit=tp1_hit,
                    tp1_exit_ticks=tp1_exit_ticks_local,
                    tp1_exit_price=tp1_exit_price_local,
                    tp1_exit_ts=tp1_exit_ts_local,
                    tp2_exit_price=tp2_exit_price_val,
                    tp2_exit_ticks=(
                        tp2_ticks if tp2_exit_ts_local is not None else None
                    ),
                    tp2_exit_ts=tp2_exit_ts_local,
                    last_trail_candle_ts=last_trail_val,
                )
                is_loss = total_net <= 0
                with self._lock:
                    if trade_id > 0 and trade_id in self._position_monitor:
                        self._position_monitor[trade_id]["closed"] = True
                    self._sync_daily_locked(now)
                    self._daily_pnl_usd += total_net
                    cooldown = (
                        self.config.cooldown_after_loss_sec
                        if is_loss
                        else self.config.cooldown_sec
                    )
                    if symbol:
                        until = now + cooldown
                        self._symbol_cooldown_until[symbol] = max(
                            self._symbol_cooldown_until.get(symbol, 0), until
                        )
                    if is_loss:
                        self._consecutive_losses += 1
                        if (
                            self.config.max_consecutive_losses > 0
                            and self._consecutive_losses
                            >= self.config.max_consecutive_losses
                        ):
                            self._loss_streak_cooldown_until = max(
                                self._loss_streak_cooldown_until,
                                now + self.config.cooldown_after_loss_streak_sec,
                            )
                            self._consecutive_losses = 0
                    else:
                        self._consecutive_losses = 0

                ambiguous_targets = list(ambiguous_bar_targets or ())
                ambiguous_exit = bool(ambiguous_targets)
                funding_audit = _evaluate_funding_audit(entry_ts, now, trade)
                funding_crossings = int(funding_audit["funding_settlements_crossed"])
                funding_crossed = bool(funding_audit["funding_settlement_crossed"])
                funding_status = str(funding_audit["funding_accounting_status"])
                if (
                    self.opportunity_tracker is not None
                    and getattr(self.opportunity_tracker, "enabled", False)
                ):
                    try:
                        self.opportunity_tracker.notify_baseline_trade_closed(
                            candidate_id=trade.get("candidate_id"),
                            closed_ts_ms=int(obs_ms),
                        )
                    except Exception:
                        pass
                self._append_monitoring_event(
                    {
                        "event_type": "trade_exit_audit",
                        "trade_id": int(trade_id),
                        "exchange": str(exchange).lower(),
                        "ts_ms": int(obs_ms),
                        "exit_reason": str(reason),
                        "ambiguous_bar_exit": ambiguous_exit,
                        "ambiguous_bar_targets": ambiguous_targets,
                        **funding_audit,
                    }
                )
                payload = {
                    "kind": "trade_closed",
                    "signal_id": signal_id,
                    "event_id": trade.get("event_id"),
                    "exchange": exchange,
                    "symbol": symbol,
                    "side": side,
                    "exit_reason": reason,
                    "ambiguous_bar_exit": ambiguous_exit,
                    "ambiguous_bar_targets": ambiguous_targets,
                    **funding_audit,
                    "signed_funding_usd": None if funding_crossed else 0.0,
                    "exit_ticks": int(exit_ticks),
                    "actual_exit": actual_exit,
                    "gross_pnl_usd": total_gross,
                    "commission_usd": total_comm,
                    "net_pnl_usd": total_net,
                    "result_r": result_r,
                    "mae_pct": mae_pct,
                    "mfe_pct": mfe_pct,
                    "duration_sec": max(0, now - entry_ts),
                    "closed_ts": now,
                    "tick_size": str(trade.get("tick_size") or tick),
                    "entry_ticks": entry_ticks,
                    "stop_loss_ticks": stop_loss_ticks,
                    "take_profit_ticks": tp2_ticks,
                    "tp2_ticks": tp2_ticks,
                    "tp1_ticks": tp1_ticks,
                    "be_stop_ticks": be_stop_ticks,
                    "be_trigger_ticks": be_trigger,
                    "sl_stage1_ticks": sl_stage1,
                    "tp1_hit": tp1_hit,
                    "tp1_fraction": tp1_fraction,
                    "tp1_exit_ticks": tp1_exit_ticks_local,
                    "tp1_exit_price": tp1_exit_price_local,
                    "tp2_exit_price": tp2_exit_price_val,
                    "current_sl": current_sl_val,
                    "exit_stage": exit_stage_val,
                    "actual_entry": float(trade.get("actual_entry") or entry_price_dec),
                    "planned_entry": float(trade.get("planned_entry") or entry_price_dec),
                    "quantity": float(quantity_dec),
                    "fee_bps_per_side": taker_bps,
                    "initial_risk_usd": initial_risk_usd,
                    "entry_ts": entry_ts,
                    "remaining_steps": 0,
                    **self._v121_trade_payload_fields(
                        trade,
                        tp1_ticks=tp1_ticks,
                        tp2_ticks=tp2_ticks,
                        sl_stage1=sl_stage1,
                        be_trigger=be_trigger,
                        tp1_steps=tp1_steps,
                        tp2_steps=tp2_steps,
                        runner_steps=runner_steps,
                        exit_stage=exit_stage_val,
                        current_sl=current_sl_val,
                        remaining_steps=0,
                    ),
                    **self._v121_config_payload(),
                }
                self._emit(self._on_trade_closed, payload)
                notifications.append(payload)
                return payload

            while True:
                if current_sl > 0 and _sl_touched():
                    reason = {
                        ExitStage.STAGE_1_TP1: "STAGE1_STOP",
                        ExitStage.STAGE_2_BE: "BREAKEVEN_STOP",
                        ExitStage.STAGE_3_RUNNER: "RUNNER_TRAIL_STOP",
                    }.get(state.stage, "STOP_LOSS")
                    ambiguous_targets = _detect_ambiguous_sl_bar_targets()
                    _finalize_close(
                        _stop_exit_ticks(),
                        taker_rate,
                        reason,
                        tp2_exit_price_val=tp2_exit_price_local,
                        exit_stage_val=state.stage.value,
                        current_sl_val=current_sl,
                        sl_armed_val=sl_armed_ts,
                        last_trail_val=last_trail_ts,
                        ambiguous_bar_targets=ambiguous_targets,
                    )
                    break

                if (
                    not tp1_hit
                    and tp1_steps > 0
                    and tp1_ticks > 0
                    and _tp_touched(tp1_ticks)
                ):
                    steps = min(tp1_steps, remaining)
                    gross_leg, comm_leg, exit_dec = _leg_for_steps(
                        steps, tp1_ticks, maker_rate
                    )
                    realized_gross += gross_leg
                    realized_comm += comm_leg
                    remaining -= steps
                    tp1_hit = True
                    tp1_exit_ticks_local = tp1_ticks
                    tp1_exit_price_local = float(exit_dec)
                    tp1_exit_ts_local = now
                    state = advance_exit_stage(
                        state,
                        side=side,
                        event="TP1_FILLED",
                        event_ts_ms=now * 1000,
                        entry_ticks=entry_ticks,
                        d_ticks=d_ticks,
                        cost_stop_ticks=cost_stop_ticks,
                        stage1_sl_retain_d_ratio=float(
                            engine_cfg.stage1_sl_retain_d_ratio
                        ),
                    )
                    current_sl = state.sl_ticks
                    sl_armed_ts = now
                    if remaining <= 0:
                        _finalize_close(
                            tp1_ticks,
                            maker_rate,
                            "TAKE_PROFIT",
                            tp2_exit_price_val=tp2_exit_price_local,
                            exit_stage_val=state.stage.value,
                            current_sl_val=current_sl,
                            sl_armed_val=sl_armed_ts,
                            last_trail_val=last_trail_ts,
                        )
                        break
                    initial_total_steps = tp1_steps + tp2_steps + runner_steps
                    if initial_total_steps > 0:
                        try:
                            validate_trade_accounting(
                                initial_steps=initial_total_steps,
                                tp1_filled_steps=min(tp1_steps, initial_total_steps),
                                tp2_filled_steps=0,
                                other_exit_steps=0,
                                remaining_steps=int(remaining),
                                gross_pnl_usd=Decimal(str(realized_gross)),
                                fees_usd=Decimal(str(realized_comm)),
                                signed_funding_usd=Decimal("0"),
                                net_pnl_usd=Decimal(str(realized_gross - realized_comm)),
                                tolerance_usd=Decimal("0.000001"),
                            )
                        except ArithmeticError as acc_exc:
                            self._record_accounting_error(
                                acc_exc, now, f"tp1:{signal_id}"
                            )
                    storage.mark_trade_tp1_hit(
                        signal_id,
                        tp1_exit_ts=now,
                        tp1_exit_ticks=tp1_ticks,
                        tp1_exit_price=float(exit_dec),
                        exit_stage=state.stage.value,
                        current_sl=current_sl,
                        sl_armed_ts=sl_armed_ts,
                        remaining_steps=remaining,
                        realized_gross_pnl_usd=realized_gross,
                        realized_commission_usd=realized_comm,
                    )
                    tp1_target_price = (
                        float(ticks_to_price(tp1_ticks, tick))
                        if tp1_ticks > 0
                        else None
                    )
                    be_stop_price = (
                        float(ticks_to_price(be_stop_ticks, tick))
                        if be_stop_ticks > 0
                        else None
                    )
                    payload = {
                        "kind": "trade_tp1",
                        "signal_id": signal_id,
                        "event_id": trade.get("event_id"),
                        "exchange": exchange,
                        "symbol": symbol,
                        "side": side,
                        "exit_reason": "TP1_PARTIAL",
                        "tp1_hit": True,
                        "tp1_exit_ts": now,
                        "tp1_exit_ticks": tp1_ticks,
                        "tp1_exit_price": float(exit_dec),
                        "tp1_ticks": tp1_ticks,
                        "be_stop_ticks": be_stop_ticks,
                        "be_trigger_ticks": be_trigger,
                        "sl_stage1_ticks": sl_stage1,
                        "take_profit_ticks": tp2_ticks,
                        "tp1_price": tp1_target_price,
                        "tp1_fraction": tp1_fraction,
                        "be_stop_price": be_stop_price,
                        "take_profit_price": (
                            float(ticks_to_price(tp2_ticks, tick))
                            if tp2_ticks > 0
                            else None
                        ),
                        "tick_size": str(trade.get("tick_size") or tick),
                        "entry_ticks": entry_ticks,
                        "actual_entry": float(
                            trade.get("actual_entry") or entry_price_dec
                        ),
                        "planned_entry": float(
                            trade.get("planned_entry") or entry_price_dec
                        ),
                        "quantity": float(quantity_dec),
                        "mae_pct": mae_pct,
                        "mfe_pct": mfe_pct,
                        "entry_ts": entry_ts,
                        "duration_sec": max(0, now - entry_ts),
                        "tp1": tp1_ticks,
                        "tp2": tp2_ticks,
                        "sl_stage1": sl_stage1,
                        "be_trigger": be_trigger,
                        "sl_stage1_price": (
                            float(ticks_to_price(sl_stage1, tick))
                            if sl_stage1 > 0
                            else None
                        ),
                        "be_trigger_price": (
                            float(ticks_to_price(be_trigger, tick))
                            if be_trigger > 0
                            else None
                        ),
                        "current_sl": current_sl,
                        "exit_stage": state.stage.value,
                        "remaining_steps": remaining,
                        **self._v121_trade_payload_fields(
                            trade,
                            tp1_ticks=tp1_ticks,
                            tp2_ticks=tp2_ticks,
                            sl_stage1=sl_stage1,
                            be_trigger=be_trigger,
                            tp1_steps=tp1_steps,
                            tp2_steps=tp2_steps,
                            runner_steps=runner_steps,
                            exit_stage=state.stage.value,
                            current_sl=current_sl,
                            remaining_steps=remaining,
                        ),
                        **self._v121_config_payload(),
                    }
                    self._emit(self._on_trade_tp1, payload)
                    notifications.append(payload)
                    continue

                if (
                    state.stage.order < ExitStage.STAGE_2_BE.order
                    and be_trigger > 0
                    and _tp_touched(be_trigger)
                ):
                    previous_sl = current_sl
                    state = advance_exit_stage(
                        state,
                        side=side,
                        event="BE_TRIGGER",
                        event_ts_ms=now * 1000,
                        entry_ticks=entry_ticks,
                        d_ticks=d_ticks,
                        cost_stop_ticks=cost_stop_ticks,
                    )
                    current_sl = state.sl_ticks
                    if current_sl != previous_sl:
                        sl_armed_ts = now
                    storage.update_trade_stop(
                        signal_id,
                        current_sl=current_sl,
                        sl_armed_ts=sl_armed_ts,
                        exit_stage=state.stage.value,
                    )
                    continue

                if (
                    tp1_hit
                    and tp2_ticks > 0
                    and tp2_exit_ts_local is None
                    and (tp2_steps > 0 or runner_steps > 0)
                    and _tp_touched(tp2_ticks)
                ):
                    steps = min(tp2_steps, remaining)
                    if steps > 0:
                        gross_leg, comm_leg, exit_dec = _leg_for_steps(
                            steps, tp2_ticks, maker_rate
                        )
                        realized_gross += gross_leg
                        realized_comm += comm_leg
                        remaining -= steps
                        tp2_exit_price_local = float(exit_dec)
                    else:
                        exit_dec = ticks_to_price(tp2_ticks, tick)
                    tp2_exit_ts_local = now
                    previous_sl = current_sl
                    state = advance_exit_stage(
                        state,
                        side=side,
                        event="TP2_FILLED",
                        event_ts_ms=now * 1000,
                        entry_ticks=entry_ticks,
                        d_ticks=d_ticks,
                        cost_stop_ticks=cost_stop_ticks,
                        runner_steps=runner_steps,
                    )
                    current_sl = state.sl_ticks
                    if current_sl != previous_sl:
                        sl_armed_ts = now
                    if remaining <= 0:
                        _finalize_close(
                            tp2_ticks,
                            maker_rate,
                            "TAKE_PROFIT",
                            tp2_exit_price_val=tp2_exit_price_local,
                            exit_stage_val=state.stage.value,
                            current_sl_val=current_sl,
                            sl_armed_val=sl_armed_ts,
                            last_trail_val=last_trail_ts,
                        )
                        break
                    initial_total_steps = tp1_steps + tp2_steps + runner_steps
                    if initial_total_steps > 0:
                        tp1_f = min(tp1_steps, initial_total_steps) if tp1_hit else 0
                        tp2_f = min(tp2_steps, max(0, initial_total_steps - tp1_f))
                        try:
                            validate_trade_accounting(
                                initial_steps=initial_total_steps,
                                tp1_filled_steps=tp1_f,
                                tp2_filled_steps=tp2_f,
                                other_exit_steps=0,
                                remaining_steps=int(remaining),
                                gross_pnl_usd=Decimal(str(realized_gross)),
                                fees_usd=Decimal(str(realized_comm)),
                                signed_funding_usd=Decimal("0"),
                                net_pnl_usd=Decimal(str(realized_gross - realized_comm)),
                                tolerance_usd=Decimal("0.000001"),
                            )
                        except ArithmeticError as acc_exc:
                            self._record_accounting_error(
                                acc_exc, now, f"tp2:{signal_id}"
                            )
                    storage.mark_trade_tp2_hit(
                        signal_id,
                        tp2_exit_ts=now,
                        tp2_exit_ticks=tp2_ticks,
                        tp2_exit_price=float(tp2_exit_price_local or exit_dec),
                        exit_stage=state.stage.value,
                        current_sl=current_sl,
                        sl_armed_ts=sl_armed_ts,
                        remaining_steps=remaining,
                        realized_gross_pnl_usd=realized_gross,
                        realized_commission_usd=realized_comm,
                    )
                    if remaining > 0 and runner_steps > 0:
                        tp2_payload = {
                            "kind": "trade_tp2",
                            "signal_id": signal_id,
                            "event_id": trade.get("event_id"),
                            "exchange": exchange,
                            "symbol": symbol,
                            "side": side,
                            "exit_reason": "TP2_RUNNER",
                            "tp2_exit_ts": now,
                            "tp2_exit_ticks": tp2_ticks,
                            "tp2_exit_price": float(
                                tp2_exit_price_local or exit_dec
                            ),
                            "tp2_ticks": tp2_ticks,
                            "tp2_price": (
                                float(ticks_to_price(tp2_ticks, tick))
                                if tp2_ticks > 0
                                else None
                            ),
                            "tp1_hit": tp1_hit,
                            "tp1_ticks": tp1_ticks,
                            "tp1_fraction": tp1_fraction,
                            "tick_size": str(trade.get("tick_size") or tick),
                            "entry_ticks": entry_ticks,
                            "actual_entry": float(
                                trade.get("actual_entry") or entry_price_dec
                            ),
                            "planned_entry": float(
                                trade.get("planned_entry") or entry_price_dec
                            ),
                            "quantity": float(quantity_dec),
                            "mae_pct": mae_pct,
                            "mfe_pct": mfe_pct,
                            "entry_ts": entry_ts,
                            "duration_sec": max(0, now - entry_ts),
                            **self._v121_trade_payload_fields(
                                trade,
                                tp1_ticks=tp1_ticks,
                                tp2_ticks=tp2_ticks,
                                sl_stage1=sl_stage1,
                                be_trigger=be_trigger,
                                tp1_steps=tp1_steps,
                                tp2_steps=tp2_steps,
                                runner_steps=runner_steps,
                                exit_stage=state.stage.value,
                                current_sl=current_sl,
                                remaining_steps=remaining,
                            ),
                            **self._v121_config_payload(),
                        }
                        self._emit(self._on_trade_tp2, tp2_payload)
                        if self._on_trade_tp2 is not None:
                            notifications.append(tp2_payload)
                    continue

                if (
                    state.stage is ExitStage.STAGE_3_RUNNER
                    and runner_steps > 0
                    and remaining > 0
                ):
                    closed_candles = sorted(
                        (
                            candle
                            for candle in recent_candles
                            if int(candle.ts) <= now
                            and int(candle.ts) - 60 >= entry_ts
                        ),
                        key=lambda candle: int(candle.ts),
                    )
                    if (
                        len(closed_candles) >= 2
                        and int(closed_candles[-1].ts) > last_trail_ts
                    ):
                        c_prev2 = closed_candles[-1]
                        c_prev1 = closed_candles[-2]
                        previous_sl = current_sl
                        state = advance_exit_stage(
                            state,
                            side=side,
                            event="TRAIL_UPDATE",
                            event_ts_ms=now * 1000,
                            entry_ticks=entry_ticks,
                            d_ticks=d_ticks,
                            cost_stop_ticks=cost_stop_ticks,
                            trail_buffer_ticks=trail_buffer_ticks,
                            c_prev1=c_prev1,
                            c_prev2=c_prev2,
                            current_bid_ticks=int(quote.bid),
                            current_ask_ticks=int(quote.ask),
                        )
                        current_sl = state.sl_ticks
                        if current_sl != previous_sl:
                            sl_armed_ts = now
                        last_trail_ts = int(c_prev2.ts)
                        storage.update_trade_stop(
                            signal_id,
                            current_sl=current_sl,
                            sl_armed_ts=sl_armed_ts,
                            exit_stage=state.stage.value,
                            last_trail_candle_ts=last_trail_ts,
                        )
                        continue

                if now - entry_ts >= int(self.config.trade_timeout_sec):
                    base_ticks = (
                        int(quote.bid) if side == "LONG" else int(quote.ask)
                    )
                    _finalize_close(
                        _market_exit_ticks(base_ticks, entry_slip_bps),
                        taker_rate,
                        "TIMEOUT",
                        tp2_exit_price_val=tp2_exit_price_local,
                        exit_stage_val=state.stage.value,
                        current_sl_val=current_sl,
                        sl_armed_val=sl_armed_ts,
                        last_trail_val=last_trail_ts,
                    )
                    break
                break
        return notifications

    # ------------------------------------------------------------------
    # Status
    # ------------------------------------------------------------------

    def get_runtime_status(self, now_ts: Optional[int] = None) -> dict[str, Any]:
        now = int(now_ts) if now_ts is not None else int(time.time())
        open_trades = storage.get_open_virtual_trades()
        try:
            pending_count = len(
                storage.get_active_candidates(strategy_version=APC_VERSION)
            )
        except Exception:
            pending_count = len(self._pending)
        with self._lock:
            db_health = dict(self._db_health)
            active_cooldowns = {
                symbol: int(until)
                for symbol, until in self._symbol_cooldown_until.items()
                if until > now
            }
            streak_until = (
                int(self._loss_streak_cooldown_until)
                if self._loss_streak_cooldown_until > now
                else 0
            )
            consecutive_losses = int(self._consecutive_losses)
            shock_until = int(self._btc_shock_until_ts)
            shock_5m_pct = self._btc_shock_last_5m_pct
            shock_1m_range_pct = self._btc_shock_last_1m_range_pct
            loop_latency_ms = self._last_loop_latency_ms
            loop_samples = list(self._step_latency_samples)
            db_error_count = int(self._db_health.get("error_count") or 0)
            accounting_halt = bool(self._accounting_halt)
            accounting_error_count = int(self._accounting_error_count)
            last_accounting_error = self._last_accounting_error
        loop_latency_p95 = (
            round(float(market_data_mod._percentile_value(loop_samples, 95.0)), 3)
            if loop_samples
            else None
        )
        exchange_health: dict[str, Any] = {}
        health_fn = getattr(self.market_data, "get_exchange_health_metrics", None)
        if callable(health_fn):
            try:
                exchange_health = health_fn(now_ms=int(now) * 1000)
            except Exception:
                exchange_health = {}
        return {
            "paused": bool(storage.is_apc_paused()),
            "run_id": self._run_id,
            "build_commit": self._build_commit,
            "build_verified": bool(
                self._build_commit and str(self._build_commit).upper() != "UNKNOWN"
            ),
            "config_hash": self._config_hash(),
            "strategy_version": APC_VERSION,
            "run_started_ts_utc": self._run_started_ts_utc,
            "pending_candidates": pending_count,
            "open_trades": len(open_trades),
            "open_virtual_trades": [dict(trade) for trade in open_trades],
            "position_monitoring": self.get_position_monitoring_metrics(
                now_ms=int(now) * 1000
            ),
            "monitoring_sla": aggregate_monitoring_journal(
                self.get_monitoring_events(),
                window_end_ms=int(now) * 1000,
            ),
            "db_health": db_health,
            "db_error_count": db_error_count,
            "accounting_halt": accounting_halt,
            "accounting_error_count": accounting_error_count,
            "last_accounting_error": last_accounting_error,
            "exchange_health": exchange_health,
            "last_step_ts": self._last_step_ts,
            "loop_latency_ms": loop_latency_ms,
            "loop_latency_p95_ms": loop_latency_p95,
            "symbol_cooldowns": active_cooldowns,
            "loss_streak_cooldown_until": streak_until,
            "loss_streak_cooldown_active": bool(streak_until > now),
            "consecutive_losses": consecutive_losses,
            "btc_shock_until": shock_until,
            "btc_shock_until_ts": shock_until,
            "btc_shock_active": bool(shock_until > now),
            "btc_shock_cooldown_until": shock_until,
            "btc_shock_cooldown_active": bool(shock_until > now),
            "btc_shock_5m_pct": shock_5m_pct,
            "btc_shock_1m_range_pct": shock_1m_range_pct,
            **self._v121_config_payload(),
        }


__all__ = [
    "RunnerConfig",
    "APCShadowRunner",
    "IGNORED_EVENT_TYPES",
    "SUPPORTED_EVENT_TYPES",
]
