"""Effective runtime configuration introspection for APC Shadow (v1.2.4).

Separates three distinct baselines without ever touching or exposing secrets:
- ``DOCUMENTED_BASELINE``: values described in the original v1.2.1 specification / master plan;
- ``DEPLOYED_BASELINE``: verified parameters of a concrete deployed runtime (or
  ``HISTORICAL_CONFIG_UNKNOWN`` when historical runtime values were not captured);
- ``RESEARCH_BASELINE``: effective runtime configuration passed into the trading core,
  fingerprinted by ``config_hash``.

Detects parameters present on ``Config`` that are ignored by the actual mathematical
formulas (``CONFIG_PARAMETER_UNUSED``) without altering frozen ``BASELINE`` behavior.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass
import math
import os
import threading
from typing import Any, Mapping, Optional

from .. import db
from .engine import APC_VERSION, Config, SIGNAL_MODEL_VERSION, STRATEGY_VERSION
from .lifecycle import (
    CANDIDATE_POLICY_VERSION,
    EXECUTION_POLICY_VERSION,
    FILL_MODEL_VERSION,
    LifecycleConfig,
    RISK_MODEL_VERSION,
    compute_config_hash,
)

CONFIG_PARAMETER_UNUSED = "CONFIG_PARAMETER_UNUSED"
HISTORICAL_CONFIG_UNKNOWN = "HISTORICAL_CONFIG_UNKNOWN"
STATUS_EFFECTIVE = "EFFECTIVE"

# Strictly whitelisted non-secret trading/timing environment variable names.
ALLOWED_APC_ENV_VARS: frozenset[str] = frozenset(
    {
        "APC_ENABLED",
        "APC_POLL_INTERVAL_SEC",
        "APC_ENTRY_TTL_SEC",
        "APC_TRADE_TIMEOUT_SEC",
        "APC_SHADOW_MAX_OPEN_POSITIONS",
        "APC_LIVE_MAX_OPEN_POSITIONS",
        "APC_MAX_OPEN_POSITIONS",
        "APC_SHADOW_MAX_TRADES_PER_DAY",
        "APC_MAX_TRADES_PER_DAY",
        "APC_MAX_QUOTE_AGE_SEC",
        "APC_MIN_ATR_PCT",
        "APC_MAX_ATR_PCT",
        "APC_MAX_SPREAD_PCT",
        "APC_MIN_STOP_PCT",
        "APC_MAX_STOP_PCT",
        "APC_MIN_STOP_TO_FRICTION_RATIO",
        "APC_MAX_ENTRY_DEVIATION_PCT",
        "APC_EVENT_GRACE_SEC",
        "APC_FEE_BPS_PER_SIDE",
        "APC_SLIPPAGE_TICKS",
        "APC_TAKER_FEE_BPS",
        "APC_MAKER_FEE_BPS",
        "APC_ENTRY_SLIP_BPS",
        "APC_STOP_SLIP_BPS",
        "APC_CONFIRM_MIN_CLV",
        "APC_TP1_R",
        "APC_BE_TRIGGER_R",
        "APC_TP2_R",
        "APC_STAGE1_SL_RETAIN_D_RATIO",
        "APC_MIN_EXECUTION_SCORE",
        "APC_RISK_PCT_GRADE_B",
        "APC_RISK_PCT_GRADE_A",
        "APC_RISK_PCT_GRADE_A_PLUS",
        "APC_MIN_VOL_24H_USD",
        "APC_MAX_ABS_FUNDING_PCT",
        "APC_BTC_MAX_ADVERSE_5M_PCT",
        "APC_REFERENCE_EXCHANGES",
        "APC_MAX_VENUE_DESYNC_PCT",
        "APC_MAX_REFERENCE_QUOTE_AGE_MS",
        "APC_MAX_EXECUTION_QUOTE_AGE_MS",
        "APC_MAX_QUOTE_SKEW_MS",
        "APC_REQUIRE_RELIABLE_QUOTE_TIMESTAMPS",
        "APC_HTF_WALL_TP1_RATIO",
        "APC_BTC_SHOCK_5M_PCT",
        "APC_BTC_SHOCK_1M_RANGE_PCT",
        "APC_BTC_SHOCK_COOLDOWN_SEC",
        "APC_FAST_SCAN_INTERVAL_SEC",
        "APC_FAST_SCAN_MIN_MOVE_PCT",
        "APC_PAPER_EQUITY_USD",
        "APC_MAX_EVENT_AGE_FOR_REGISTRATION_SEC",
        "APC_CANDIDATE_TTL_SEC",
        "APC_CANDIDATE_REEVALUATE_ON_CLOSE",
        "APC_CANDIDATE_PERSIST_ENABLED",
        "APC_CANDIDATE_MERGE_EVENTS",
        "APC_MIN_CLOSED_CANDLES",
        "APC_EXECUTION_RETRY_ENABLED",
        "APC_EXECUTION_RETRY_INTERVAL_MS",
        "APC_EXECUTION_MAX_ATTEMPTS",
        "APC_REFERENCE_SWITCH_POLICY",
        "APC_MAX_CANDIDATES_PER_STEP",
        "APC_POSITION_POLL_SLA_SEC",
    }
)

# Original specification values from APC v1.2.1 technical documentation & Master Plan.
DOCUMENTED_BASELINE: dict[str, Any] = {
    "min_atr_pct": 0.05,
    "max_atr_pct": 2.20,
    "min_impulse_atr": 1.80,
    "max_impulse_atr": 6.00,
    "min_body_ratio": 0.60,
    "min_rvol": 2.00,
    "min_pullback_ratio": 0.20,
    "max_pullback_ratio": 0.60,
    "max_pullback_volume_ratio": 0.80,
    "max_pullback_candles": 3,
    "min_confirmation_volume": 1.20,
    "confirmation_reclaim_tol": 0.15,
    "confirm_min_clv": 0.60,
    "max_confirmation_extension_atr": 0.55,
    "stop_buffer_atr": 0.10,
    "min_stop_pct": 0.45,
    "max_stop_pct": 3.20,
    "min_stop_to_friction_ratio": 4.00,
    "max_target_atr": 5.50,
    "max_spread_pct": 0.04,
    "max_entry_deviation_pct": 0.20,
    "max_quote_age_sec": 3,
    "entry_ttl_sec": 30,
    "event_grace_sec": 185,
    "taker_fee_bps": 5.0,
    "maker_fee_bps": 2.0,
    "entry_slip_bps": 2.0,
    "stop_slip_bps": 8.0,
    "tp1_r": 1.00,
    "be_trigger_r": 1.30,
    "tp2_r": 1.80,
    "stage1_sl_retain_d_ratio": 0.35,
    "min_execution_score": 70,
    "risk_pct_grade_b": 0.20,
    "risk_pct_grade_a": 0.35,
    "risk_pct_grade_a_plus": 0.40,
    "trade_timeout_sec": 1200,
    "paper_equity_usd": 1000.0,
    "max_leverage": 3.0,
    "max_daily_loss_pct": 1.50,
    "shadow_max_open_positions": 8,
    "live_max_open_positions": 2,
    "shadow_max_trades_per_day": 50,
    "min_vol_24h_usd": 15_000_000.0,
    "max_abs_funding_pct": 0.05,
    "btc_max_adverse_5m_pct": 0.35,
    "btc_shock_5m_pct": 0.90,
    "btc_shock_1m_range_pct": 0.50,
    "btc_shock_cooldown_sec": 300,
    "htf_wall_tp1_ratio": 0.85,
    "max_venue_desync_pct": 0.08,
    "max_reference_quote_age_ms": 2000,
    "max_execution_quote_age_ms": 1500,
    "max_quote_skew_ms": 1000,
    "reference_exchanges": ("binance", "bybit"),
    "preferred_exchanges": ("bingx", "bitunix", "weex"),
    "max_event_age_for_registration_sec": 180,
    "candidate_ttl_sec": 420,
    "min_closed_candles": 30,
    "execution_retry_enabled": True,
    "execution_retry_interval_ms": 2000,
    "execution_max_attempts": 10,
    "reference_switch_policy": "STRICT_INVALIDATE",
    "poll_interval_sec": 2.0,
    "position_poll_sla_sec": 1.5,
}


# Metadata tuple: (param_name, owner, env_var, consumed_by, is_effective, hardcoded_effective_val)
_PARAMETER_SPECS: tuple[tuple[str, str, Optional[str], str, bool, Any], ...] = (
    ("min_atr_pct", "engine", "APC_MIN_ATR_PCT", "engine.analyze / lifecycle.validate_impulse_on_close", True, None),
    ("max_atr_pct", "engine", "APC_MAX_ATR_PCT", "engine.analyze / lifecycle.validate_impulse_on_close", True, None),
    ("min_impulse_atr", "engine", None, "engine.analyze / lifecycle.validate_impulse_on_close", True, None),
    ("max_impulse_atr", "engine", None, "engine.analyze / lifecycle.validate_impulse_on_close", True, None),
    ("min_body_ratio", "engine", None, "engine.analyze / lifecycle.validate_impulse_on_close", True, None),
    ("min_rvol", "engine", None, "engine.analyze / lifecycle.validate_impulse_on_close", True, None),
    ("min_pullback_ratio", "engine", None, "engine.analyze / lifecycle.evaluate_structural_setup_on_close", True, None),
    ("max_pullback_ratio", "engine", None, "engine.analyze / lifecycle.evaluate_structural_setup_on_close", True, None),
    ("max_pullback_volume_ratio", "engine", None, "engine.analyze / lifecycle.evaluate_structural_setup_on_close", True, None),
    ("max_pullback_candles", "engine", None, "engine.analyze / lifecycle.advance_candidate_on_candles", True, None),
    ("min_confirmation_volume", "engine", None, "engine.analyze / lifecycle.evaluate_structural_setup_on_close", True, None),
    ("confirmation_reclaim_tol", "engine", None, "engine.check_confirmation_candle", True, None),
    ("confirm_min_clv", "engine", "APC_CONFIRM_MIN_CLV", "engine.check_confirmation_candle", True, None),
    (
        "max_confirmation_extension_atr",
        "engine",
        None,
        "UNUSED (engine.check_confirmation_candle uses hardcoded 0.55 * ATR)",
        False,
        0.55,
    ),
    ("stop_buffer_atr", "engine", None, "engine.analyze / engine.check_confirmation_candle", True, None),
    ("min_stop_pct", "engine", "APC_MIN_STOP_PCT", "engine.analyze / diagnostics.build_diagnostic_report", True, None),
    ("max_stop_pct", "engine", "APC_MAX_STOP_PCT", "engine.analyze / diagnostics.build_diagnostic_report", True, None),
    (
        "min_stop_to_friction_ratio",
        "engine",
        "APC_MIN_STOP_TO_FRICTION_RATIO",
        "engine.analyze / lifecycle.evaluate_venue_execution",
        True,
        None,
    ),
    (
        "max_target_atr",
        "engine",
        None,
        "UNUSED (engine.analyze uses hardcoded 5.5 * ATR)",
        False,
        5.50,
    ),
    ("max_spread_pct", "engine", "APC_MAX_SPREAD_PCT", "engine.compute_entry_and_friction / lifecycle.evaluate_venue_execution", True, None),
    ("max_entry_deviation_pct", "engine", "APC_MAX_ENTRY_DEVIATION_PCT", "engine.analyze / lifecycle.evaluate_venue_execution", True, None),
    ("max_quote_age_sec", "engine", "APC_MAX_QUOTE_AGE_SEC", "engine.analyze (superseded in runner by ms quote limits)", True, None),
    ("entry_ttl_sec", "engine", "APC_ENTRY_TTL_SEC", "engine.analyze / runner._execute_setup_attempt", True, None),
    ("event_grace_sec", "engine", "APC_EVENT_GRACE_SEC", "engine.analyze / lifecycle.build_impulse_hypotheses", True, None),
    ("taker_fee_bps", "engine", "APC_TAKER_FEE_BPS", "engine.compute_entry_and_friction / runner.poll_open_trades", True, None),
    ("maker_fee_bps", "engine", "APC_MAKER_FEE_BPS", "engine.compute_entry_and_friction / runner.poll_open_trades", True, None),
    ("entry_slip_bps", "engine", "APC_ENTRY_SLIP_BPS", "engine.compute_entry_and_friction / runner.poll_open_trades", True, None),
    ("stop_slip_bps", "engine", "APC_STOP_SLIP_BPS", "engine.compute_entry_and_friction / runner.poll_open_trades", True, None),
    ("tp1_r", "engine", "APC_TP1_R", "engine.analyze", True, None),
    ("be_trigger_r", "engine", "APC_BE_TRIGGER_R", "engine.analyze / runner.poll_open_trades", True, None),
    ("tp2_r", "engine", "APC_TP2_R", "engine.analyze", True, None),
    ("stage1_sl_retain_d_ratio", "engine", "APC_STAGE1_SL_RETAIN_D_RATIO", "engine.compute_stage1_sl_ticks", True, None),
    ("min_execution_score", "engine", "APC_MIN_EXECUTION_SCORE", "engine.analyze / lifecycle.evaluate_venue_execution", True, None),
    ("risk_pct_grade_b", "engine", "APC_RISK_PCT_GRADE_B", "engine.build_trade_plan", True, None),
    ("risk_pct_grade_a", "engine", "APC_RISK_PCT_GRADE_A", "engine.build_trade_plan", True, None),
    ("risk_pct_grade_a_plus", "engine", "APC_RISK_PCT_GRADE_A_PLUS", "engine.build_trade_plan", True, None),
    ("trade_timeout_sec", "runner", "APC_TRADE_TIMEOUT_SEC", "runner.poll_open_trades / Config.max_position_sec", True, None),
    ("paper_equity_usd", "runner", "APC_PAPER_EQUITY_USD", "runner._open_winner_trade / engine.build_trade_plan", True, None),
    ("max_leverage", "runner", None, "runner._open_winner_trade / engine.build_trade_plan", True, None),
    ("max_daily_loss_pct", "runner", None, "storage.open_virtual_trade_atomic / runner._risk_rejection_reason", True, None),
    ("shadow_max_open_positions", "runner", "APC_SHADOW_MAX_OPEN_POSITIONS", "runner.effective_max_open_positions", True, None),
    ("live_max_open_positions", "runner", "APC_LIVE_MAX_OPEN_POSITIONS", "runner.effective_max_open_positions", True, None),
    ("shadow_max_trades_per_day", "runner", "APC_SHADOW_MAX_TRADES_PER_DAY", "runner.effective_max_trades_per_day", True, None),
    ("min_vol_24h_usd", "runner", "APC_MIN_VOL_24H_USD", "runner._prefilter_liquidity / runner.fast_scan_market", True, None),
    ("max_abs_funding_pct", "runner", "APC_MAX_ABS_FUNDING_PCT", "runner._execute_setup_attempt", True, None),
    ("btc_max_adverse_5m_pct", "runner", "APC_BTC_MAX_ADVERSE_5M_PCT", "runner._execute_setup_attempt", True, None),
    ("btc_shock_5m_pct", "runner", "APC_BTC_SHOCK_5M_PCT", "runner._refresh_btc_shock_state", True, None),
    ("btc_shock_1m_range_pct", "runner", "APC_BTC_SHOCK_1M_RANGE_PCT", "runner._refresh_btc_shock_state", True, None),
    ("btc_shock_cooldown_sec", "runner", "APC_BTC_SHOCK_COOLDOWN_SEC", "runner._refresh_btc_shock_state", True, None),
    ("htf_wall_tp1_ratio", "runner", "APC_HTF_WALL_TP1_RATIO", "runner._check_htf_wall", True, None),
    ("max_venue_desync_pct", "runner", "APC_MAX_VENUE_DESYNC_PCT", "market_data.fetch_synchronized_multi_venue_quotes", True, None),
    ("max_reference_quote_age_ms", "runner", "APC_MAX_REFERENCE_QUOTE_AGE_MS", "market_data.fetch_synchronized_multi_venue_quotes", True, None),
    ("max_execution_quote_age_ms", "runner", "APC_MAX_EXECUTION_QUOTE_AGE_MS", "market_data.fetch_synchronized_multi_venue_quotes", True, None),
    ("max_quote_skew_ms", "runner", "APC_MAX_QUOTE_SKEW_MS", "market_data.fetch_synchronized_multi_venue_quotes", True, None),
    ("reference_exchanges", "runner", "APC_REFERENCE_EXCHANGES", "market_data.fetch_reference_raw_candles_1m", True, None),
    ("preferred_exchanges", "runner", None, "lifecycle.select_best_execution_venue", True, None),
    ("max_event_age_for_registration_sec", "runner", "APC_MAX_EVENT_AGE_FOR_REGISTRATION_SEC", "lifecycle.is_event_registration_eligible", True, None),
    ("candidate_ttl_sec", "runner", "APC_CANDIDATE_TTL_SEC", "runner._register_candidate / lifecycle.advance_candidate_on_candles", True, None),
    ("min_closed_candles", "runner", "APC_MIN_CLOSED_CANDLES", "runner._evaluate_active_candidate", True, None),
    ("execution_retry_enabled", "runner", "APC_EXECUTION_RETRY_ENABLED", "lifecycle.classify_execution_retry", True, None),
    ("execution_retry_interval_ms", "runner", "APC_EXECUTION_RETRY_INTERVAL_MS", "lifecycle.classify_execution_retry", True, None),
    ("execution_max_attempts", "runner", "APC_EXECUTION_MAX_ATTEMPTS", "lifecycle.classify_execution_retry", True, None),
    ("reference_switch_policy", "runner", "APC_REFERENCE_SWITCH_POLICY", "runner._evaluate_active_candidate", True, None),
    ("poll_interval_sec", "runner", "APC_POLL_INTERVAL_SEC", "notifier.APCBackgroundWorker", True, None),
    ("position_poll_sla_sec", "runner", "APC_POSITION_POLL_SLA_SEC", "runner.step", True, None),
)


@dataclass(frozen=True, slots=True)
class EffectiveParameterEntry:
    parameter: str
    env_var: Optional[str]
    documented_value: Any
    code_default_value: Any
    configured_value: Any
    effective_value: Any
    value_source: str
    consumed_by: str
    is_effective: bool
    status: str
    discrepancy: bool

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _values_equal(a: Any, b: Any) -> bool:
    if isinstance(a, bool) or isinstance(b, bool):
        return type(a) is type(b) and a == b
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        if math.isfinite(float(a)) and math.isfinite(float(b)):
            return abs(float(a) - float(b)) <= 1e-9
        return False
    if isinstance(a, (list, tuple)) and isinstance(b, (list, tuple)):
        return tuple(a) == tuple(b)
    return a == b


def _sanitize_env(environ: Optional[Mapping[str, str]]) -> dict[str, str]:
    src = os.environ if environ is None else environ
    out: dict[str, str] = {}
    for key in ALLOWED_APC_ENV_VARS:
        raw = src.get(key)
        if raw is not None and str(raw).strip() != "":
            out[key] = str(raw).strip()
    return out


_ENV_BUILD_LOCK = threading.Lock()


def _build_runner_config_from_mapping(env_map: Mapping[str, str]) -> Any:
    """Construct ``RunnerConfig`` against an isolated whitelisted env dict."""
    from .runner import RunnerConfig

    with _ENV_BUILD_LOCK:
        saved: dict[str, Optional[str]] = {}
        for key in ALLOWED_APC_ENV_VARS:
            saved[key] = os.environ.get(key)
        try:
            for key in ALLOWED_APC_ENV_VARS:
                if key in env_map:
                    os.environ[key] = str(env_map[key])
                else:
                    os.environ.pop(key, None)
            return RunnerConfig.from_env()
        finally:
            for key, prev in saved.items():
                if prev is None:
                    os.environ.pop(key, None)
                else:
                    os.environ[key] = prev


_BUILD_COMMIT_ENV_KEYS = ("APC_BUILD_COMMIT", "BUILD_COMMIT", "GIT_COMMIT")


def resolve_build_commit(
    explicit: Optional[str] = None,
    *,
    environ: Optional[Mapping[str, str]] = None,
) -> str:
    """Resolve trusted build commit metadata without shelling out to git.

    Returns ``"UNKNOWN"`` when no trusted build identifier is supplied so
    unidentified runs are never treated as verified release series.
    """
    if explicit is not None:
        cleaned = str(explicit).strip()
        if cleaned:
            return cleaned
    source = environ if environ is not None else os.environ
    for key in _BUILD_COMMIT_ENV_KEYS:
        raw = source.get(key)
        if raw is not None:
            cleaned = str(raw).strip()
            if cleaned:
                return cleaned
    return "UNKNOWN"


def collect_effective_configuration(
    runner_config: Optional[Any] = None,
    *,
    environ: Optional[Mapping[str, str]] = None,
    deployed_baseline: Optional[Mapping[str, Any]] = None,
    build_commit: Optional[str] = None,
) -> dict[str, Any]:
    """Collect Effective Runtime Configuration and compare all three baselines.

    Never reads `.env` files directly and never touches secret variables.
    """
    from .runner import RunnerConfig

    clean_env = _sanitize_env(environ)
    default_runner = RunnerConfig()
    default_engine = default_runner.engine_config

    explicit_override = runner_config is not None
    active_runner = (
        runner_config
        if runner_config is not None
        else (
            _build_runner_config_from_mapping(clean_env)
            if environ is not None
            else RunnerConfig.from_env()
        )
    )
    active_engine = active_runner.engine_config

    lifecycle_cfg = LifecycleConfig(
        max_event_age_for_registration_sec=int(
            active_runner.max_event_age_for_registration_sec
        ),
        candidate_ttl_sec=int(active_runner.candidate_ttl_sec),
        event_impulse_grace_sec=int(active_engine.event_grace_sec),
        confirmation_entry_ttl_sec=int(active_engine.entry_ttl_sec),
        max_pullback_candles=int(active_engine.max_pullback_candles),
        min_closed_candles=int(active_runner.min_closed_candles),
        reevaluate_on_close=bool(active_runner.candidate_reevaluate_on_close),
        merge_events=bool(active_runner.candidate_merge_events),
        execution_retry_enabled=bool(active_runner.execution_retry_enabled),
        execution_retry_interval_ms=int(active_runner.execution_retry_interval_ms),
        execution_max_attempts=int(active_runner.execution_max_attempts),
    )
    cfg_hash = compute_config_hash(
        active_engine,
        active_runner,
        lifecycle_cfg,
        profile_id="BASELINE",
    )

    entries: list[EffectiveParameterEntry] = []
    by_parameter: dict[str, dict[str, Any]] = {}
    research_baseline_params: dict[str, Any] = {}
    discrepancies: list[str] = []
    unused_parameters: list[str] = []

    for param, owner, env_var, consumed_by, is_eff, hardcoded_val in _PARAMETER_SPECS:
        documented = DOCUMENTED_BASELINE.get(param)
        if owner == "engine":
            code_default = getattr(default_engine, param)
            configured = getattr(active_engine, param)
        else:
            code_default = getattr(default_runner, param)
            configured = getattr(active_runner, param)

        # Account for legacy fallback overrides in RunnerConfig (e.g. APC_MAX_OPEN_POSITIONS / APC_FEE_BPS_PER_SIDE).
        effective = hardcoded_val if not is_eff else configured
        if param == "shadow_max_open_positions" and active_runner.max_open_positions is not None:
            effective = active_runner.effective_max_open_positions(live=False)
        elif param == "shadow_max_trades_per_day" and active_runner.max_trades_per_day is not None:
            effective = active_runner.effective_max_trades_per_day()

        if not is_eff:
            source = "HARDCODED_FORMULA"
            status = CONFIG_PARAMETER_UNUSED
            unused_parameters.append(param)
        elif not explicit_override and env_var and env_var in clean_env:
            source = "ENV"
            status = STATUS_EFFECTIVE
        elif (
            not explicit_override
            and param == "taker_fee_bps"
            and "APC_TAKER_FEE_BPS" not in clean_env
            and "APC_FEE_BPS_PER_SIDE" in clean_env
        ):
            source = "ENV"
            status = STATUS_EFFECTIVE
        elif (
            not explicit_override
            and param == "shadow_max_open_positions"
            and "APC_SHADOW_MAX_OPEN_POSITIONS" not in clean_env
            and "APC_MAX_OPEN_POSITIONS" in clean_env
        ):
            source = "ENV"
            status = STATUS_EFFECTIVE
        elif (
            not explicit_override
            and param == "shadow_max_trades_per_day"
            and "APC_SHADOW_MAX_TRADES_PER_DAY" not in clean_env
            and "APC_MAX_TRADES_PER_DAY" in clean_env
        ):
            source = "ENV"
            status = STATUS_EFFECTIVE
        elif explicit_override and not _values_equal(configured, code_default):
            source = "OVERRIDE"
            status = STATUS_EFFECTIVE
        else:
            source = "DEFAULT"
            status = STATUS_EFFECTIVE

        has_discrepancy = (
            not is_eff
            or (documented is not None and not _values_equal(effective, documented))
            or not _values_equal(configured, effective)
        )
        if has_discrepancy:
            discrepancies.append(param)

        entry = EffectiveParameterEntry(
            parameter=param,
            env_var=env_var,
            documented_value=documented,
            code_default_value=code_default,
            configured_value=configured,
            effective_value=effective,
            value_source=source,
            consumed_by=consumed_by,
            is_effective=is_eff,
            status=status,
            discrepancy=has_discrepancy,
        )
        entries.append(entry)
        entry_dict = entry.to_dict()
        by_parameter[param] = entry_dict
        research_baseline_params[param] = effective

    deployed_info = (
        {
            "status": "VERIFIED",
            "parameters": dict(deployed_baseline),
        }
        if deployed_baseline is not None
        else {
            "status": HISTORICAL_CONFIG_UNKNOWN,
            "parameters": None,
        }
    )

    return {
        "strategy_version": STRATEGY_VERSION,
        "apc_version": APC_VERSION,
        "signal_model_version": SIGNAL_MODEL_VERSION,
        "candidate_policy_version": CANDIDATE_POLICY_VERSION,
        "execution_policy_version": EXECUTION_POLICY_VERSION,
        "fill_model_version": FILL_MODEL_VERSION,
        "risk_model_version": RISK_MODEL_VERSION,
        "schema_version": int(db.SCHEMA_VERSION),
        "config_hash": cfg_hash,
        "build_commit": resolve_build_commit(build_commit, environ=environ),
        "historical_v121_status": (
            "VERIFIED" if deployed_baseline is not None else HISTORICAL_CONFIG_UNKNOWN
        ),
        "documented_baseline": dict(DOCUMENTED_BASELINE),
        "deployed_baseline": deployed_info,
        "research_baseline": {
            "profile_id": "BASELINE",
            "config_hash": cfg_hash,
            "parameters": research_baseline_params,
        },
        "parameters": [e.to_dict() for e in entries],
        "by_parameter": by_parameter,
        "discrepancies": discrepancies,
        "unused_parameters": unused_parameters,
    }


def format_effective_configuration_report(
    report: Mapping[str, Any],
    *,
    only_discrepancies: bool = False,
) -> str:
    """Render human-readable Effective Configuration report without secrets."""
    lines = [
        "APC Effective Configuration",
        "━━━━━━━━━━━━━━━━━━━━━━━━━━━",
        f"Build: v{report.get('strategy_version')} (signal model {report.get('signal_model_version')})",
        f"Commit: {report.get('build_commit')}",
        f"Schema: {report.get('schema_version')}",
        f"Config Hash: {report.get('config_hash')}",
        f"Deployed v1.2.1 Baseline: {report.get('historical_v121_status')}",
        "",
    ]
    for item in report.get("parameters", ()):
        if only_discrepancies and not item.get("discrepancy"):
            continue
        lines.extend(
            [
                f"Parameter: {item['parameter']}",
                f"  Documented:       {item['documented_value']}",
                f"  Code default:     {item['code_default_value']}",
                f"  Configured:       {item['configured_value']}",
                f"  Effective value:  {item['effective_value']}",
                f"  Source:           {item['value_source']}",
                f"  Consumed by:      {item['consumed_by']}",
                f"  Effective:        {'YES' if item['is_effective'] else 'NO (' + str(item['status']) + ')'}",
                f"  Discrepancy:      {'YES' if item['discrepancy'] else 'NO'}",
                "",
            ]
        )
    return "\n".join(lines).rstrip()


__all__ = [
    "ALLOWED_APC_ENV_VARS",
    "CONFIG_PARAMETER_UNUSED",
    "DOCUMENTED_BASELINE",
    "EffectiveParameterEntry",
    "HISTORICAL_CONFIG_UNKNOWN",
    "STATUS_EFFECTIVE",
    "collect_effective_configuration",
    "format_effective_configuration_report",
]
