"""Pure deterministic candidate lifecycle and execution-venue policy (APC v1.2.3)."""
from __future__ import annotations

from dataclasses import dataclass, field, fields, is_dataclass, replace
from decimal import Decimal
from enum import Enum
import hashlib
import json
import math
import statistics
from typing import Any, Mapping, Optional, Sequence

from .engine import (
    Candle,
    Config,
    EvalMetrics,
    Event,
    LotSpec,
    Signal,
    TradePlan,
    calculate_atr,
    calculate_score,
    check_confirmation_candle,
    normalize_direction,
    price_to_ticks,
)
from .market_data import (
    ContractMeta,
    RawCandle,
    SYNC_OK,
    TS_ESTIMATED,
    TS_RELIABLE,
    TS_UNKNOWN,
    SynchronizedQuoteResult,
    quantize_raw_candles,
)

CANDIDATE_POLICY_VERSION = "1.2.3"
EXECUTION_POLICY_VERSION = "1.2.3"
FILL_MODEL_VERSION = "1.2.1"
RISK_MODEL_VERSION = "1.2.1"

_SECRET_KEY_PARTS = (
    "key",
    "secret",
    "token",
    "password",
    "chat_id",
    "path",
    "url",
    "admin",
)

_UNKNOWN_SIDE = "UNKNOWN"


class CandidateState(str, Enum):
    DETECTED = "DETECTED"
    WAIT_IMPULSE_CLOSE = "WAIT_IMPULSE_CLOSE"
    WAIT_PULLBACK = "WAIT_PULLBACK"
    WAIT_CONFIRMATION = "WAIT_CONFIRMATION"
    SETUP_READY = "SETUP_READY"
    EXECUTION_PENDING = "EXECUTION_PENDING"
    SIGNAL = "SIGNAL"
    REJECTED = "REJECTED"
    EXPIRED = "EXPIRED"
    SIGNAL_EXPIRED = "SIGNAL_EXPIRED"


TERMINAL_CANDIDATE_STATES = frozenset(
    {
        CandidateState.SIGNAL,
        CandidateState.REJECTED,
        CandidateState.EXPIRED,
        CandidateState.SIGNAL_EXPIRED,
    }
)
_TERMINAL_STATE_VALUES = frozenset(state.value for state in TERMINAL_CANDIDATE_STATES)


@dataclass(frozen=True)
class LifecycleConfig:
    max_event_age_for_registration_sec: int = 180
    candidate_ttl_sec: int = 420
    event_impulse_grace_sec: int = 185
    confirmation_entry_ttl_sec: int = 30
    max_pullback_candles: int = 3
    min_closed_candles: int = 30
    reevaluate_on_close: bool = True
    merge_events: bool = True
    execution_retry_enabled: bool = True
    execution_retry_interval_ms: int = 2000
    execution_max_attempts: int = 10


@dataclass(frozen=True)
class APCCandidateRecord:
    """Persistent observation candidate (mirrors the apc_candidates table)."""

    candidate_id: str
    strategy_version: str
    symbol: str
    direction: str
    primary_event_id: str
    event_market_ts: int
    event_received_ts: int
    created_ts: int
    expires_ts: int
    next_evaluation_ts: int
    state: str = CandidateState.DETECTED.value
    candidate_policy_version: str = CANDIDATE_POLICY_VERSION
    execution_policy_version: str = EXECUTION_POLICY_VERSION
    source_events_json: str = "[]"
    event_price_before: Optional[float] = None
    event_price_after: Optional[float] = None
    event_move_pct: Optional[float] = None
    event_window_sec: Optional[int] = None
    locked_reference_exchange: Optional[str] = None
    reference_symbol: Optional[str] = None
    price_scale: Optional[float] = None
    impulse_open_ts: Optional[int] = None
    impulse_close_ts: Optional[int] = None
    event_to_impulse_offset_sec: Optional[int] = None
    impulse_hypotheses_json: str = "[]"
    last_evaluated_close_ts: Optional[int] = None
    evaluated_k_json: str = "[]"
    setup_confirmation_close_ts: Optional[int] = None
    active_pullback_k: Optional[int] = None
    execution_attempts: int = 0
    next_execution_retry_ts_ms: Optional[int] = None
    locked_execution_exchange: Optional[str] = None
    structural_setup_json: Optional[str] = None
    best_score: Optional[int] = None
    last_reject_reason: Optional[str] = None
    final_reject_reason: Optional[str] = None
    updated_ts: int = 0
    stage_flags_json: str = "{}"
    hypotheses_evaluated_count: int = 0
    missed_confirmation_count: int = 0
    api_error_count: int = 0
    mapping_error_count: int = 0


# ---------------------------------------------------------------------------
# Component versioning / configuration fingerprint (RULE 15)
# ---------------------------------------------------------------------------

def _is_secret_field(name: str) -> bool:
    lowered = str(name).lower()
    return any(part in lowered for part in _SECRET_KEY_PARTS)


def _sanitize_config_value(value: Any, depth: int = 0) -> Any:
    if depth > 8:
        return None
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else str(value)
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, Enum):
        return _sanitize_config_value(value.value, depth + 1)
    if is_dataclass(value) and not isinstance(value, type):
        out: dict[str, Any] = {}
        for item in fields(value):
            if _is_secret_field(item.name):
                continue
            out[item.name] = _sanitize_config_value(
                getattr(value, item.name), depth + 1
            )
        return out
    if isinstance(value, Mapping):
        out = {}
        for key in sorted(value.keys(), key=lambda item: str(item)):
            if _is_secret_field(str(key)):
                continue
            out[str(key)] = _sanitize_config_value(value[key], depth + 1)
        return out
    if isinstance(value, (list, tuple)):
        return [_sanitize_config_value(item, depth + 1) for item in value]
    if hasattr(value, "__dict__"):
        out = {}
        for key in sorted(vars(value).keys()):
            if _is_secret_field(key):
                continue
            out[key] = _sanitize_config_value(getattr(value, key), depth + 1)
        return out
    return None


def compute_config_hash(
    engine_cfg: Any,
    runner_cfg: Optional[Any] = None,
    lifecycle_cfg: Optional[Any] = None,
    profile_id: str = "BASELINE",
) -> str:
    """Deterministic SHA-256[:16] fingerprint excluding all secret-like fields."""
    payload = {
        "profile_id": str(profile_id),
        "engine": _sanitize_config_value(engine_cfg),
        "runner": (
            _sanitize_config_value(runner_cfg) if runner_cfg is not None else None
        ),
        "lifecycle": _sanitize_config_value(
            lifecycle_cfg if lifecycle_cfg is not None else LifecycleConfig()
        ),
    }
    encoded = json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()[:16]


# ---------------------------------------------------------------------------
# Impulse hypotheses around a market event
# ---------------------------------------------------------------------------

def get_confirmation_close_ts(
    impulse_close_ts: int,
    pullback_candles: int,
    max_pullback_candles: int = 3,
) -> int:
    k = int(pullback_candles)
    if k < 1 or k > int(max_pullback_candles):
        raise ValueError(
            f"pullback_candles must be in 1..{max_pullback_candles}, got {pullback_candles}"
        )
    return int(impulse_close_ts) + (k + 1) * 60


@dataclass
class ImpulseHypothesis:
    impulse_open_ts: int
    impulse_close_ts: int
    offset_sec: int
    status: str = "PENDING_CLOSE"
    evaluated_k: list[int] = field(default_factory=list)
    reject_reason: Optional[str] = None


def build_impulse_hypotheses(
    event_market_ts: int,
    now_ts: int,
    cfg: LifecycleConfig,
) -> list[ImpulseHypothesis]:
    """Build all not-yet-finally-valid hypotheses around the event minute."""
    event_ts = int(event_market_ts)
    now = int(now_ts)
    containing_close = ((event_ts // 60) + 1) * 60
    earlier: list[ImpulseHypothesis] = []
    prev_close = containing_close - 60
    while prev_close > 0:
        if event_ts >= prev_close + int(cfg.event_impulse_grace_sec):
            break
        final_close = get_confirmation_close_ts(
            prev_close, cfg.max_pullback_candles, cfg.max_pullback_candles
        )
        if final_close + int(cfg.confirmation_entry_ttl_sec) < now:
            break
        impulse_open = prev_close - 60
        earlier.append(
            ImpulseHypothesis(
                impulse_open_ts=impulse_open,
                impulse_close_ts=prev_close,
                offset_sec=event_ts - impulse_open,
            )
        )
        prev_close -= 60
    earlier.reverse()
    earlier.append(
        ImpulseHypothesis(
            impulse_open_ts=containing_close - 60,
            impulse_close_ts=containing_close,
            offset_sec=event_ts - (containing_close - 60),
        )
    )
    return earlier


def is_event_registration_eligible(
    event_market_ts: int,
    now_ts: int,
    cfg: LifecycleConfig,
) -> bool:
    age = int(now_ts) - int(event_market_ts)
    return 0 <= age <= int(cfg.max_event_age_for_registration_sec)


def can_register_event(
    event_market_ts: int,
    now_ts: int,
    cfg: LifecycleConfig,
) -> bool:
    return is_event_registration_eligible(event_market_ts, now_ts, cfg)


# ---------------------------------------------------------------------------
# Structural analysis independent of the execution venue (RULE 06/07)
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class StructuralImpulseResult:
    passed: bool
    reason: str
    side: Optional[str]
    metrics: EvalMetrics = EvalMetrics()


@dataclass(frozen=True)
class StructuralEvalResult:
    passed: bool
    reason: str
    side: str
    score: Optional[int]
    grade: Optional[str]
    data_coverage: Optional[float]
    metrics: EvalMetrics = EvalMetrics()


def _decimal_step(value: Decimal) -> Decimal:
    exp = value.normalize().as_tuple().exponent
    if not isinstance(exp, int):
        return Decimal("1e-8")
    if exp >= 0:
        return Decimal(1)
    return Decimal(1).scaleb(exp)


def infer_reference_tick_size(raw_candles: Sequence[RawCandle]) -> Decimal:
    """Infer a synthetic thin reference tick (never coarser than 1e-8)."""
    step: Optional[Decimal] = None
    for raw in raw_candles:
        for value in (raw.open, raw.high, raw.low, raw.close):
            if not isinstance(value, Decimal) or not value.is_finite() or value <= 0:
                continue
            candidate = _decimal_step(value)
            if candidate > 0 and (step is None or candidate < step):
                step = candidate
    if step is None:
        return Decimal("1e-8")
    return min(step, Decimal("1e-8"))


def _raw_map_upto(
    raw_candles: Sequence[RawCandle],
    cutoff_ts: int,
) -> dict[int, RawCandle]:
    out: dict[int, RawCandle] = {}
    for raw in raw_candles:
        ts = int(raw.ts)
        if ts <= int(cutoff_ts):
            out[ts] = raw
    return out


def _validate_impulse_candle(
    history: Sequence[Candle],
    impulse: Candle,
    direction: str,
    engine_cfg: Config,
) -> StructuralImpulseResult:
    metrics = EvalMetrics()
    side: Optional[str] = None
    try:
        atr = calculate_atr(list(history))
    except (ValueError, statistics.StatisticsError):
        return StructuralImpulseResult(False, "INVALID_ATR", side, metrics)
    if not math.isfinite(atr) or atr <= 0:
        return StructuralImpulseResult(False, "INVALID_ATR", side, metrics)
    atr_pct = atr / history[-1].close * 100.0
    metrics = replace(metrics, atr=atr, atr_pct=atr_pct)
    if not (engine_cfg.min_atr_pct <= atr_pct <= engine_cfg.max_atr_pct):
        return StructuralImpulseResult(False, "ATR_OUT_OF_RANGE", side, metrics)
    baseline_volume = statistics.median([c.volume for c in history[-20:]])
    if not math.isfinite(baseline_volume) or baseline_volume <= 0:
        return StructuralImpulseResult(False, "INVALID_BASE_VOLUME", side, metrics)
    rvol = impulse.volume / baseline_volume
    impulse_body = abs(impulse.close - impulse.open)
    impulse_atr = impulse_body / atr
    metrics = replace(metrics, rvol=rvol, impulse_atr=impulse_atr)
    if rvol < engine_cfg.min_rvol:
        return StructuralImpulseResult(False, "LOW_RELATIVE_VOLUME", side, metrics)
    impulse_range = impulse.high - impulse.low
    if impulse_range <= 0 or impulse_body <= 0:
        return StructuralImpulseResult(False, "INVALID_IMPULSE", side, metrics)
    if impulse_body / impulse_range < engine_cfg.min_body_ratio:
        return StructuralImpulseResult(False, "WEAK_IMPULSE_BODY", side, metrics)
    if not (engine_cfg.min_impulse_atr <= impulse_atr <= engine_cfg.max_impulse_atr):
        return StructuralImpulseResult(False, "IMPULSE_OUT_OF_RANGE", side, metrics)
    side = "LONG" if impulse.close > impulse.open else "SHORT"
    normalized = normalize_direction(direction)
    if normalized not in (side, _UNKNOWN_SIDE):
        return StructuralImpulseResult(False, "DIRECTION_CONFLICT", side, metrics)
    if side == "LONG":
        if not (impulse.close > max(c.high for c in history[-20:])):
            return StructuralImpulseResult(False, "NO_BREAKOUT", side, metrics)
    else:
        if not (impulse.close < min(c.low for c in history[-20:])):
            return StructuralImpulseResult(False, "NO_BREAKOUT", side, metrics)
    return StructuralImpulseResult(True, "IMPULSE_OK", side, metrics)


def validate_impulse_on_close(
    raw_candles: Sequence[RawCandle],
    impulse_close_ts: int,
    direction: str,
    engine_cfg: Config,
) -> StructuralImpulseResult:
    close_ts = int(impulse_close_ts)
    raw_by_ts = _raw_map_upto(raw_candles, close_ts)
    expected_hist = [close_ts - 60 * i for i in range(21, 0, -1)]
    missing = [ts for ts in expected_hist if ts not in raw_by_ts]
    if close_ts not in raw_by_ts:
        return StructuralImpulseResult(
            False,
            "NOT_ENOUGH_CANDLES",
            None,
            EvalMetrics(),
        )
    if missing:
        reason = "NOT_ENOUGH_CANDLES" if len(raw_by_ts) < 22 else "CANDLE_GAP"
        return StructuralImpulseResult(False, reason, None, EvalMetrics())
    selected = [raw_by_ts[ts] for ts in expected_hist] + [raw_by_ts[close_ts]]
    tick = infer_reference_tick_size(selected)
    candles = quantize_raw_candles(selected, tick, Decimal("1"))
    return _validate_impulse_candle(
        candles[:21], candles[21], direction, engine_cfg
    )


def check_irreversible_pullback_break(
    raw_candles: Sequence[RawCandle],
    impulse_close_ts: int,
    upto_close_ts: int,
    side: str,
    max_pullback_ratio: float,
) -> Optional[str]:
    """Return an irreversible structural break code for the profile, if any."""
    close_ts = int(impulse_close_ts)
    raw_by_ts = _raw_map_upto(raw_candles, int(upto_close_ts))
    impulse_raw = raw_by_ts.get(close_ts)
    if impulse_raw is None:
        return None
    pullback_raw = [
        raw_by_ts[ts] for ts in sorted(raw_by_ts) if ts > close_ts
    ]
    if not pullback_raw:
        return None
    normalized_side = normalize_direction(side)
    if normalized_side not in ("LONG", "SHORT"):
        return None
    tick = infer_reference_tick_size([impulse_raw] + pullback_raw)
    quantized = quantize_raw_candles([impulse_raw] + pullback_raw, tick, Decimal("1"))
    impulse = quantized[0]
    pullback = quantized[1:]
    body = abs(impulse.close - impulse.open)
    if body <= 0:
        return None
    extreme: Optional[int] = None
    for p in pullback:
        if normalized_side == "LONG":
            if p.close <= impulse.open:
                return "INVALID_PULLBACK"
        else:
            if p.close >= impulse.open:
                return "INVALID_PULLBACK"
        if p.volume > impulse.volume:
            return "EXCESS_PULLBACK_VOLUME"
        if normalized_side == "LONG":
            extreme = p.low if extreme is None else min(extreme, p.low)
            ratio = (impulse.close - extreme) / body
        else:
            extreme = p.high if extreme is None else max(extreme, p.high)
            ratio = (extreme - impulse.close) / body
        if ratio > float(max_pullback_ratio):
            return "PULLBACK_OUT_OF_RANGE"
    return None


def evaluate_structural_setup_on_close(
    raw_candles: Sequence[RawCandle],
    *,
    impulse_close_ts: int,
    k: int,
    direction: str,
    engine_cfg: Config,
    extra_features: Optional[dict] = None,
) -> StructuralEvalResult:
    impulse_close = int(impulse_close_ts)
    pullback_k = int(k)
    try:
        confirmation_close = get_confirmation_close_ts(
            impulse_close, pullback_k, max(3, pullback_k)
        )
    except ValueError:
        return StructuralEvalResult(
            False, "NOT_ENOUGH_CANDLES", normalize_direction(direction), None, None, None, EvalMetrics()
        )
    raw_by_ts = _raw_map_upto(raw_candles, confirmation_close)
    expected_hist = [impulse_close - 60 * i for i in range(21, 0, -1)]
    expected = expected_hist + [impulse_close]
    expected += [impulse_close + 60 * i for i in range(1, pullback_k + 2)]
    if any(ts not in raw_by_ts for ts in expected):
        total_available = len(raw_by_ts)
        reason = "NOT_ENOUGH_CANDLES" if total_available < len(expected) else "CANDLE_GAP"
        return StructuralEvalResult(
            False,
            reason,
            normalize_direction(direction),
            None,
            None,
            None,
            EvalMetrics(),
        )
    raw_selected = [raw_by_ts[ts] for ts in expected]
    tick = infer_reference_tick_size(raw_selected)
    candles = quantize_raw_candles(raw_selected, tick, Decimal("1"))
    history = candles[:21]
    impulse = candles[21]
    pullback = candles[22 : 22 + pullback_k]
    confirmation = candles[22 + pullback_k]

    impulse_result = _validate_impulse_candle(history, impulse, direction, engine_cfg)
    if not impulse_result.passed:
        return StructuralEvalResult(
            False,
            impulse_result.reason,
            impulse_result.side or normalize_direction(direction),
            impulse_result.metrics.score,
            impulse_result.metrics.grade,
            impulse_result.metrics.data_coverage,
            impulse_result.metrics,
        )
    side = impulse_result.side or normalize_direction(direction)
    metrics = replace(impulse_result.metrics, pullback_candles=pullback_k)
    impulse_body = abs(impulse.close - impulse.open)
    last_pullback = pullback[-1]
    if side == "LONG":
        pb_low = min(p.low for p in pullback)
        pb_high = max(p.high for p in pullback)
        valid_pullback = (
            all(p.close > impulse.open for p in pullback)
            and last_pullback.close < impulse.close
            and (pullback_k > 1 or last_pullback.close < last_pullback.open)
        )
        if not valid_pullback:
            return StructuralEvalResult(False, "INVALID_PULLBACK", side, None, None, None, metrics)
        pullback_ratio = (impulse.close - pb_low) / impulse_body
    else:
        pb_high = max(p.high for p in pullback)
        pb_low = min(p.low for p in pullback)
        valid_pullback = (
            all(p.close < impulse.open for p in pullback)
            and last_pullback.close > impulse.close
            and (pullback_k > 1 or last_pullback.close > last_pullback.open)
        )
        if not valid_pullback:
            return StructuralEvalResult(False, "INVALID_PULLBACK", side, None, None, None, metrics)
        pullback_ratio = (pb_high - impulse.close) / impulse_body
    metrics = replace(metrics, pullback_ratio=pullback_ratio)
    score_result = calculate_score(
        impulse_result.metrics.rvol,
        impulse_result.metrics.impulse_atr,
        pullback_ratio,
        extra_features,
    )
    metrics = replace(
        metrics,
        score=score_result.score,
        grade=score_result.grade,
        data_coverage=score_result.data_coverage,
    )
    if not (engine_cfg.min_pullback_ratio <= pullback_ratio <= engine_cfg.max_pullback_ratio):
        return StructuralEvalResult(
            False, "PULLBACK_OUT_OF_RANGE", side, score_result.score,
            score_result.grade, score_result.data_coverage, metrics,
        )
    pullback_volumes = [p.volume for p in pullback]
    if (
        statistics.mean(pullback_volumes)
        > impulse.volume * engine_cfg.max_pullback_volume_ratio
        or max(pullback_volumes) > impulse.volume
    ):
        return StructuralEvalResult(
            False, "EXCESS_PULLBACK_VOLUME", side, score_result.score,
            score_result.grade, score_result.data_coverage, metrics,
        )
    baseline_volume = statistics.median([c.volume for c in history[-20:]])
    if confirmation.volume < baseline_volume * engine_cfg.min_confirmation_volume:
        return StructuralEvalResult(
            False, "LOW_CONFIRMATION_VOLUME", side, score_result.score,
            score_result.grade, score_result.data_coverage, metrics,
        )
    atr_ticks = max(1, int(round(float(impulse_result.metrics.atr or 0))))
    sl_buffer_ticks = max(1, int(round(atr_ticks * engine_cfg.stop_buffer_atr)))
    confirmation_result = check_confirmation_candle(
        side,
        impulse,
        pullback,
        confirmation,
        atr_ticks,
        sl_buffer_ticks,
        min_clv=engine_cfg.confirm_min_clv,
    )
    if not confirmation_result.get("ok"):
        return StructuralEvalResult(
            False, "NO_CONFIRMATION", side, score_result.score,
            score_result.grade, score_result.data_coverage, metrics,
        )
    return StructuralEvalResult(
        True,
        "STRUCTURAL_OK",
        side,
        score_result.score,
        score_result.grade,
        score_result.data_coverage,
        metrics,
    )


# ---------------------------------------------------------------------------
# Candidate persistence helpers / state transitions
# ---------------------------------------------------------------------------

@dataclass
class CandidateStepOutcome:
    candidate: APCCandidateRecord
    state: CandidateState
    reason: str
    eligible_profiles: dict[str, StructuralEvalResult] = field(default_factory=dict)
    profile_results: dict[str, StructuralEvalResult] = field(default_factory=dict)
    impulse_results: dict[str, StructuralImpulseResult] = field(default_factory=dict)
    next_evaluation_ts: Optional[int] = None


def _dumps(obj: Any) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _loads_list(raw: Any) -> list[Any]:
    if isinstance(raw, list):
        return list(raw)
    try:
        parsed = json.loads(raw or "[]")
    except (TypeError, ValueError):
        return []
    return parsed if isinstance(parsed, list) else []


def _hypotheses_to_json(hypotheses: Sequence[ImpulseHypothesis]) -> str:
    return _dumps(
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
        ]
    )


def _hypotheses_from_json(raw: Any) -> list[ImpulseHypothesis]:
    result: list[ImpulseHypothesis] = []
    for item in _loads_list(raw):
        if not isinstance(item, Mapping):
            continue
        try:
            result.append(
                ImpulseHypothesis(
                    impulse_open_ts=int(item["impulse_open_ts"]),
                    impulse_close_ts=int(item["impulse_close_ts"]),
                    offset_sec=int(item.get("offset_sec", 0)),
                    status=str(item.get("status", "PENDING_CLOSE")),
                    evaluated_k=[int(k) for k in item.get("evaluated_k", [])],
                    reject_reason=item.get("reject_reason"),
                )
            )
        except (KeyError, TypeError, ValueError):
            continue
    return result


def _sorted_profile_names(profile_configs: Mapping[str, Config]) -> list[str]:
    return sorted(str(name) for name in profile_configs.keys())


def _primary_profile_reason(
    results: Mapping[str, StructuralEvalResult],
) -> str:
    for name in sorted(results.keys()):
        return results[name].reason
    return "NO_SETUP"


def _serialize_profile_results(
    results: Mapping[str, StructuralEvalResult],
) -> str:
    return _dumps(
        {
            name: {
                "passed": bool(res.passed),
                "reason": res.reason,
                "side": res.side,
                "score": res.score,
                "grade": res.grade,
                "data_coverage": res.data_coverage,
            }
            for name, res in sorted(results.items())
        }
    )


def _impulse_side_from_raw(
    raw_candles: Sequence[RawCandle],
    impulse_close_ts: int,
    direction: str,
) -> str:
    normalized = normalize_direction(direction)
    if normalized in ("LONG", "SHORT"):
        return normalized
    raw_by_ts = _raw_map_upto(raw_candles, int(impulse_close_ts))
    impulse = raw_by_ts.get(int(impulse_close_ts))
    if impulse is None:
        return _UNKNOWN_SIDE
    if impulse.close > impulse.open:
        return "LONG"
    if impulse.close < impulse.open:
        return "SHORT"
    return _UNKNOWN_SIDE


def advance_candidate_on_candles(
    candidate: APCCandidateRecord,
    raw_candles: Sequence[RawCandle],
    now_ts: int,
    *,
    lifecycle_cfg: LifecycleConfig,
    profile_configs: Mapping[str, Config] = {"BASELINE": Config()},
    extra_features: Optional[dict] = None,
) -> CandidateStepOutcome:
    """Advance a candidate through impulse, pullback and confirmation windows."""
    now = int(now_ts)
    cfg = lifecycle_cfg
    state_value = str(
        candidate.state.value
        if isinstance(candidate.state, CandidateState)
        else candidate.state
    )
    if state_value in _TERMINAL_STATE_VALUES:
        return CandidateStepOutcome(
            candidate=candidate,
            state=CandidateState(state_value),
            reason="TERMINAL",
            next_evaluation_ts=candidate.next_evaluation_ts,
        )

    prof_names = _sorted_profile_names(profile_configs)

    # Ready-for-execution candidates have a short confirmation freshness window.
    if state_value in (
        CandidateState.SETUP_READY.value,
        CandidateState.EXECUTION_PENDING.value,
    ) and candidate.setup_confirmation_close_ts is not None:
        if now > int(candidate.setup_confirmation_close_ts) + int(
            cfg.confirmation_entry_ttl_sec
        ):
            updated = replace(
                candidate,
                state=CandidateState.SIGNAL_EXPIRED.value,
                final_reject_reason="SIGNAL_EXPIRED",
                last_reject_reason="SIGNAL_EXPIRED",
                updated_ts=now,
            )
            return CandidateStepOutcome(
                candidate=updated,
                state=CandidateState.SIGNAL_EXPIRED,
                reason="SIGNAL_EXPIRED",
                next_evaluation_ts=updated.next_evaluation_ts,
            )
        # An active confirmation inside its 30s window stays ready even if the
        # candidate lifetime counter itself has already elapsed.
        return CandidateStepOutcome(
            candidate=candidate,
            state=CandidateState(state_value),
            reason="SETUP_READY_ACTIVE",
            next_evaluation_ts=candidate.next_evaluation_ts,
        )

    if now > int(candidate.expires_ts):
        updated = replace(
            candidate,
            state=CandidateState.EXPIRED.value,
            final_reject_reason="CANDIDATE_TTL_EXPIRED",
            last_reject_reason="CANDIDATE_TTL_EXPIRED",
            updated_ts=now,
        )
        return CandidateStepOutcome(
            candidate=updated,
            state=CandidateState.EXPIRED,
            reason="CANDIDATE_TTL_EXPIRED",
            next_evaluation_ts=updated.next_evaluation_ts,
        )

    # Phase 1: pick/validate an impulse hypothesis if none is locked yet.
    updated_candidate = candidate
    stored_hypotheses = _hypotheses_from_json(candidate.impulse_hypotheses_json)
    if updated_candidate.impulse_close_ts is None:
        fresh = build_impulse_hypotheses(
            candidate.event_market_ts, now, cfg
        )
        by_close: dict[int, ImpulseHypothesis] = {
            int(h.impulse_close_ts): h for h in fresh
        }
        for stored in stored_hypotheses:
            target = by_close.get(int(stored.impulse_close_ts))
            if target is not None:
                target.evaluated_k = list(stored.evaluated_k)
                target.status = stored.status
                target.reject_reason = stored.reject_reason
            else:
                by_close[int(stored.impulse_close_ts)] = stored
        hypotheses = sorted(by_close.values(), key=lambda h: int(h.impulse_close_ts))
        chosen: Optional[ImpulseHypothesis] = None
        last_impulse_results: dict[str, StructuralImpulseResult] = {}
        for hyp in hypotheses:
            if int(hyp.impulse_close_ts) > now:
                continue
            results: dict[str, StructuralImpulseResult] = {}
            for name in prof_names:
                results[name] = validate_impulse_on_close(
                    raw_candles,
                    hyp.impulse_close_ts,
                    candidate.direction,
                    profile_configs[name],
                )
            if any(r.passed for r in results.values()):
                hyp.status = "VALID_IMPULSE"
                hyp.reject_reason = None
                if chosen is None:
                    chosen = hyp
                    last_impulse_results = results
            else:
                hyp.status = "INVALID_IMPULSE"
                hyp.reject_reason = next(
                    (results[name].reason for name in prof_names if name in results),
                    "INVALID_IMPULSE",
                )
                if not last_impulse_results:
                    last_impulse_results = results
        if chosen is None:
            pending = [h for h in hypotheses if int(h.impulse_close_ts) > now]
            if pending:
                next_close = min(int(h.impulse_close_ts) for h in pending)
                updated = replace(
                    updated_candidate,
                    state=CandidateState.WAIT_IMPULSE_CLOSE.value,
                    impulse_hypotheses_json=_hypotheses_to_json(hypotheses),
                    next_evaluation_ts=next_close,
                    updated_ts=now,
                )
                return CandidateStepOutcome(
                    candidate=updated,
                    state=CandidateState.WAIT_IMPULSE_CLOSE,
                    reason="WAIT_IMPULSE_CLOSE",
                    next_evaluation_ts=next_close,
                )
            reason = "INVALID_IMPULSE"
            for hyp in hypotheses:
                if hyp.reject_reason:
                    reason = hyp.reject_reason
                    break
            updated = replace(
                updated_candidate,
                state=CandidateState.REJECTED.value,
                impulse_hypotheses_json=_hypotheses_to_json(hypotheses),
                final_reject_reason=reason,
                last_reject_reason=reason,
                updated_ts=now,
            )
            return CandidateStepOutcome(
                candidate=updated,
                state=CandidateState.REJECTED,
                reason=reason,
                impulse_results=last_impulse_results,
                next_evaluation_ts=updated.next_evaluation_ts,
            )
        # A valid impulse exists for at least one profile.
        updated_candidate = replace(
            updated_candidate,
            impulse_open_ts=int(chosen.impulse_open_ts),
            impulse_close_ts=int(chosen.impulse_close_ts),
            event_to_impulse_offset_sec=int(chosen.offset_sec),
            impulse_hypotheses_json=_hypotheses_to_json(hypotheses),
            updated_ts=now,
        )
        # Store selected hypothesis back into the serialized list later.
        chosen_hypothesis = chosen
        hypotheses_for_store = hypotheses
    else:
        chosen_hypothesis = None
        hypotheses_for_store = stored_hypotheses
        if not hypotheses_for_store:
            hypotheses_for_store = build_impulse_hypotheses(
                candidate.event_market_ts, now, cfg
            )

    impulse_close = int(updated_candidate.impulse_close_ts or 0)
    if impulse_close <= 0:
        updated = replace(
            updated_candidate,
            state=CandidateState.REJECTED.value,
            final_reject_reason="INVALID_IMPULSE",
            last_reject_reason="INVALID_IMPULSE",
            updated_ts=now,
        )
        return CandidateStepOutcome(
            candidate=updated,
            state=CandidateState.REJECTED,
            reason="INVALID_IMPULSE",
            next_evaluation_ts=updated.next_evaluation_ts,
        )
    first_confirmation_close = get_confirmation_close_ts(
        impulse_close, 1, cfg.max_pullback_candles
    )
    if now < impulse_close + 60:
        next_ts = impulse_close + 60
        updated = replace(
            updated_candidate,
            state=CandidateState.WAIT_PULLBACK.value,
            next_evaluation_ts=next_ts,
            updated_ts=now,
        )
        return CandidateStepOutcome(
            candidate=updated,
            state=CandidateState.WAIT_PULLBACK,
            reason="WAIT_PULLBACK",
            next_evaluation_ts=next_ts,
        )
    if now < first_confirmation_close:
        next_ts = first_confirmation_close
        updated = replace(
            updated_candidate,
            state=CandidateState.WAIT_CONFIRMATION.value,
            active_pullback_k=1,
            next_evaluation_ts=next_ts,
            updated_ts=now,
        )
        return CandidateStepOutcome(
            candidate=updated,
            state=CandidateState.WAIT_CONFIRMATION,
            reason="WAIT_CONFIRMATION",
            next_evaluation_ts=next_ts,
        )

    # Phase 2: evaluate every k whose confirmation close is already reached.
    side = _impulse_side_from_raw(raw_candles, impulse_close, candidate.direction)
    evaluated_ks = [
        int(item)
        for item in _loads_list(updated_candidate.evaluated_k_json)
        if isinstance(item, (int, float))
    ]
    max_k = int(cfg.max_pullback_candles)
    last_results: dict[str, StructuralEvalResult] = {}
    last_reason = "NO_CONFIRMATION"
    for k in range(1, max_k + 1):
        confirmation_close = get_confirmation_close_ts(impulse_close, k, max_k)
        if confirmation_close > now:
            next_ts = confirmation_close
            updated = replace(
                updated_candidate,
                state=CandidateState.WAIT_CONFIRMATION.value,
                active_pullback_k=k,
                evaluated_k_json=_dumps(sorted(set(evaluated_ks))),
                impulse_hypotheses_json=_hypotheses_to_json(hypotheses_for_store),
                next_evaluation_ts=next_ts,
                updated_ts=now,
            )
            return CandidateStepOutcome(
                candidate=updated,
                state=CandidateState.WAIT_CONFIRMATION,
                reason="WAIT_CONFIRMATION",
                profile_results=last_results,
                next_evaluation_ts=next_ts,
            )
        if k in evaluated_ks:
            continue
        results: dict[str, StructuralEvalResult] = {}
        for name in prof_names:
            results[name] = evaluate_structural_setup_on_close(
                raw_candles,
                impulse_close_ts=impulse_close,
                k=k,
                direction=candidate.direction,
                engine_cfg=profile_configs[name],
                extra_features=extra_features,
            )
        last_results = results
        eligible = {
            name: result for name, result in results.items() if result.passed
        }
        evaluated_ks.append(k)
        if chosen_hypothesis is not None:
            chosen_hypothesis.evaluated_k.append(k)
        if eligible:
            if chosen_hypothesis is not None:
                chosen_hypothesis.status = "CONFIRMED"
            best_score: Optional[int] = None
            for result in eligible.values():
                if result.score is not None and (
                    best_score is None or result.score > best_score
                ):
                    best_score = result.score
            updated = replace(
                updated_candidate,
                state=CandidateState.SETUP_READY.value,
                setup_confirmation_close_ts=confirmation_close,
                active_pullback_k=k,
                evaluated_k_json=_dumps(sorted(set(evaluated_ks))),
                impulse_hypotheses_json=_hypotheses_to_json(hypotheses_for_store),
                last_evaluated_close_ts=confirmation_close,
                next_evaluation_ts=confirmation_close,
                structural_setup_json=_serialize_profile_results(eligible),
                best_score=best_score,
                last_reject_reason=None,
                updated_ts=now,
            )
            return CandidateStepOutcome(
                candidate=updated,
                state=CandidateState.SETUP_READY,
                reason="STRUCTURAL_OK",
                eligible_profiles=eligible,
                profile_results=results,
                next_evaluation_ts=confirmation_close,
            )

        # No profile passed at this k. Check whether any profile may still
        # extend the pullback to k+1 (or has just insufficient data).
        alive_any = False
        irreversible_reason: Optional[str] = None
        for name in prof_names:
            result = results[name]
            break_reason = check_irreversible_pullback_break(
                raw_candles,
                impulse_close,
                confirmation_close,
                side,
                profile_configs[name].max_pullback_ratio,
            )
            if break_reason is not None:
                if irreversible_reason is None:
                    irreversible_reason = break_reason
                continue
            if result.reason in (
                "NO_CONFIRMATION",
                "LOW_CONFIRMATION_VOLUME",
                "NOT_ENOUGH_CANDLES",
                "CANDLE_GAP",
            ):
                alive_any = True
        last_reason = _primary_profile_reason(results)
        if chosen_hypothesis is not None:
            if not alive_any and k >= max_k:
                chosen_hypothesis.status = "EXHAUSTED_K"
            elif not alive_any:
                chosen_hypothesis.status = (
                    "BROKEN_PULLBACK"
                    if irreversible_reason is not None
                    else "INVALID_IMPULSE"
                )
        if alive_any and k < max_k:
            # Continue to k+1; loop handles it if its C_close <= now.
            updated_candidate = replace(
                updated_candidate,
                last_evaluated_close_ts=confirmation_close,
                last_reject_reason=last_reason,
                updated_ts=now,
            )
            continue
        if alive_any and k == max_k:
            final_reason = last_reason
        else:
            final_reason = irreversible_reason or last_reason
        if chosen_hypothesis is not None:
            chosen_hypothesis.status = "EXHAUSTED_K" if alive_any else (
                "BROKEN_PULLBACK" if irreversible_reason is not None else "INVALID_IMPULSE"
            )
            chosen_hypothesis.reject_reason = final_reason
        updated = replace(
            updated_candidate,
            state=CandidateState.REJECTED.value,
            active_pullback_k=k,
            evaluated_k_json=_dumps(sorted(set(evaluated_ks))),
            impulse_hypotheses_json=_hypotheses_to_json(hypotheses_for_store),
            last_evaluated_close_ts=confirmation_close,
            next_evaluation_ts=confirmation_close,
            last_reject_reason=final_reason,
            final_reject_reason=final_reason,
            updated_ts=now,
        )
        return CandidateStepOutcome(
            candidate=updated,
            state=CandidateState.REJECTED,
            reason=final_reason,
            profile_results=results,
            next_evaluation_ts=confirmation_close,
        )

    # If all closed k values were already evaluated on a previous pass.
    next_unfinished = None
    for k in range(1, max_k + 1):
        if k not in evaluated_ks:
            next_unfinished = k
            break
    if next_unfinished is None:
        updated = replace(
            updated_candidate,
            state=CandidateState.WAIT_CONFIRMATION.value,
            evaluated_k_json=_dumps(sorted(set(evaluated_ks))),
            updated_ts=now,
        )
        return CandidateStepOutcome(
            candidate=updated,
            state=CandidateState.WAIT_CONFIRMATION,
            reason="WAIT_CONFIRMATION",
            profile_results=last_results,
            next_evaluation_ts=updated.next_evaluation_ts,
        )
    next_ts = get_confirmation_close_ts(
        impulse_close, next_unfinished, max_k
    )
    updated = replace(
        updated_candidate,
        state=CandidateState.WAIT_CONFIRMATION.value,
        active_pullback_k=next_unfinished,
        evaluated_k_json=_dumps(sorted(set(evaluated_ks))),
        impulse_hypotheses_json=_hypotheses_to_json(hypotheses_for_store),
        next_evaluation_ts=next_ts,
        updated_ts=now,
    )
    return CandidateStepOutcome(
        candidate=updated,
        state=CandidateState.WAIT_CONFIRMATION,
        reason="WAIT_CONFIRMATION",
        profile_results=last_results,
        next_evaluation_ts=next_ts,
    )


# ---------------------------------------------------------------------------
# Independent per-venue TradePlan and deterministic execution venue policy
# ---------------------------------------------------------------------------

TEMPORARY_EXECUTION_REASONS = frozenset(
    {
        "SPREAD_TOO_HIGH",
        "VENUE_PRICE_DESYNC",
        "QUOTE_TIME_SKEW",
        "STALE_REFERENCE_QUOTE",
        "STALE_EXECUTION_QUOTE",
        "EXCHANGE_HTTP_ERROR",
        "TEMPORARY_API_UNAVAILABLE",
    }
)

_DEFAULT_VENUE_ORDER = ("bingx", "bitunix", "weex")


@dataclass(frozen=True)
class VenueExecutionCandidate:
    venue: str
    eligible: bool
    reject_reason: Optional[str] = None
    reliability_tier: int = 2
    spread_bps: Decimal = Decimal("0")
    total_cost_bps: Decimal = Decimal("0")
    abs_basis_pct: Optional[Decimal] = None
    signed_basis_pct: Optional[Decimal] = None
    available_depth_usd: Decimal = Decimal("0")
    latency_score_ms: int = 0
    friction_to_stop_ratio: Decimal = Decimal("0")
    entry_price: Optional[Decimal] = None
    stop_price: Optional[Decimal] = None
    tp1_price: Optional[Decimal] = None
    tp2_price: Optional[Decimal] = None
    qty: Optional[Decimal] = None
    initial_risk_usd: Optional[Decimal] = None
    margin_required_usd: Optional[Decimal] = None
    signal: Optional[Signal] = None
    plan: Optional[TradePlan] = None
    sync_quote: Optional[SynchronizedQuoteResult] = None
    meta: Optional[ContractMeta] = None
    metrics: EvalMetrics = EvalMetrics()
    score: Optional[int] = None
    grade: Optional[str] = None


def _reliability_tier(reliability: Optional[str]) -> int:
    if reliability == TS_RELIABLE:
        return 0
    if reliability == TS_ESTIMATED:
        return 1
    return 2


def _reject_venue(
    venue: str,
    reason: str,
    *,
    meta: Optional[ContractMeta] = None,
    sync_quote: Optional[SynchronizedQuoteResult] = None,
    metrics: EvalMetrics = EvalMetrics(),
    reliability_tier: int = 2,
    spread_bps: Decimal = Decimal("0"),
    latency_score_ms: int = 0,
) -> VenueExecutionCandidate:
    return VenueExecutionCandidate(
        venue=venue,
        eligible=False,
        reject_reason=reason,
        reliability_tier=reliability_tier,
        spread_bps=spread_bps,
        sync_quote=sync_quote,
        meta=meta,
        metrics=metrics,
        latency_score_ms=latency_score_ms,
    )


def evaluate_venue_execution(
    venue: str,
    meta: ContractMeta,
    raw_candles: Sequence[RawCandle],
    sync_quote: SynchronizedQuoteResult,
    *,
    event: Event,
    decision_now_sec: int,
    engine_cfg: Config,
    paper_equity_usd: float,
    max_leverage: float = 3.0,
    available_venue_equity_usd: Optional[float] = None,
    extra_features: Optional[dict] = None,
    lot_spec: Optional[LotSpec] = None,
) -> VenueExecutionCandidate:
    """Build an independent TradePlan for one venue from shared raw candles."""
    if available_venue_equity_usd is not None:
        if not math.isfinite(float(available_venue_equity_usd)) or float(
            available_venue_equity_usd
        ) <= 0:
            return _reject_venue(venue, "INSUFFICIENT_AVAILABLE_MARGIN", meta=meta, sync_quote=sync_quote)
    if sync_quote.status != SYNC_OK or sync_quote.reject_reason is not None:
        reason = sync_quote.reject_reason or sync_quote.status
        return _reject_venue(venue, str(reason), meta=meta, sync_quote=sync_quote)
    if meta.symbol != sync_quote.execution_symbol:
        return _reject_venue(venue, "INVALID_SYMBOL_MAPPING", meta=meta, sync_quote=sync_quote)
    exec_quote = sync_quote.exec_quote
    if exec_quote is None:
        return _reject_venue(venue, "INVALID_EXECUTION_QUOTE", meta=meta, sync_quote=sync_quote)

    effective_equity = (
        float(available_venue_equity_usd)
        if available_venue_equity_usd is not None
        else float(paper_equity_usd)
    )
    if max_leverage <= 0 or not math.isfinite(float(max_leverage)):
        return _reject_venue(venue, "INSUFFICIENT_AVAILABLE_MARGIN", meta=meta, sync_quote=sync_quote)
    if available_venue_equity_usd is not None:
        try:
            min_margin = (
                float(meta.min_qty) * float(exec_quote.ask_raw) / float(max_leverage)
            )
        except (AttributeError, TypeError, ValueError, ArithmeticError):
            min_margin = 0.0
        if effective_equity < min_margin:
            return _reject_venue(venue, "INSUFFICIENT_AVAILABLE_MARGIN", meta=meta, sync_quote=sync_quote)

    reliability_tier = _reliability_tier(exec_quote.timestamp_reliability)
    latency_score_ms = int(exec_quote.quote_age_ms) + int(exec_quote.network_rtt_ms)
    spread_bps = (
        sync_quote.spread_pct_raw * Decimal("100")
        if sync_quote.spread_pct_raw is not None
        else Decimal("0")
    )
    try:
        bid_ticks = price_to_ticks(exec_quote.bid_raw, meta.tick_size)
        ask_ticks = price_to_ticks(exec_quote.ask_raw, meta.tick_size)
    except Exception:
        return _reject_venue(
            venue,
            "INVALID_EXECUTION_QUOTE",
            meta=meta,
            sync_quote=sync_quote,
            reliability_tier=reliability_tier,
            spread_bps=spread_bps,
            latency_score_ms=latency_score_ms,
        )
    try:
        from .engine import Quote

        venue_quote = Quote(
            ts=int(decision_now_sec),
            bid=int(bid_ticks),
            ask=int(ask_ticks),
            bid_raw=exec_quote.bid_raw,
            ask_raw=exec_quote.ask_raw,
            spread_pct_raw=(
                sync_quote.spread_pct_raw
                if sync_quote.spread_pct_raw is not None
                else Decimal("0")
            ),
        )
    except Exception:
        return _reject_venue(venue, "INVALID_EXECUTION_QUOTE", meta=meta, sync_quote=sync_quote)

    quantized = quantize_raw_candles(
        raw_candles, meta.tick_size, sync_quote.price_scale
    )
    if lot_spec is not None:
        effective_lot = lot_spec
    else:
        effective_lot = LotSpec(
            equity_usd=effective_equity,
            tick_size=float(meta.tick_size),
            qty_step=float(meta.qty_step),
            min_qty=float(meta.min_qty),
            max_leverage=float(max_leverage),
            contract_multiplier=float(meta.contract_multiplier),
        )
    from .engine import analyze

    decision = analyze(
        event,
        quantized,
        venue_quote,
        int(decision_now_sec),
        engine_cfg,
        extra_features,
        lot_spec=effective_lot,
    )
    if decision.status != "SIGNAL" or decision.signal is None:
        reason = str(decision.reason or "NO_SETUP")
        return _reject_venue(
            venue,
            reason,
            meta=meta,
            sync_quote=sync_quote,
            metrics=decision.metrics,
            reliability_tier=reliability_tier,
            spread_bps=spread_bps,
            latency_score_ms=latency_score_ms,
        )
    signal = decision.signal
    plan = decision.plan
    tick_dec = meta.tick_size
    entry_price = Decimal(int(signal.entry)) * tick_dec
    stop_price = Decimal(int(signal.stop_loss)) * tick_dec
    tp1_price = Decimal(int(signal.tp1)) * tick_dec
    tp2_price = Decimal(int(signal.take_profit)) * tick_dec
    if plan is None or plan.total_steps <= 0:
        return _reject_venue(
            venue,
            "INVALID_POSITION_SIZE",
            meta=meta,
            sync_quote=sync_quote,
            metrics=decision.metrics,
            reliability_tier=reliability_tier,
            spread_bps=spread_bps,
            latency_score_ms=latency_score_ms,
        )
    qty = Decimal(plan.total_steps) * meta.qty_step
    mult_dec = (
        meta.contract_multiplier
        if meta.contract_multiplier is not None and meta.contract_multiplier > 0
        else Decimal("1")
    )
    notional = qty * entry_price * mult_dec
    actual_risk = Decimal(str(plan.actual_risk_usd or 0.0))
    if qty <= 0 or actual_risk <= 0:
        return _reject_venue(
            venue,
            "INVALID_POSITION_SIZE",
            meta=meta,
            sync_quote=sync_quote,
            metrics=decision.metrics,
            reliability_tier=reliability_tier,
            spread_bps=spread_bps,
            latency_score_ms=latency_score_ms,
        )
    if meta.min_notional > 0 and notional < meta.min_notional:
        return _reject_venue(
            venue,
            "INVALID_POSITION_SIZE",
            meta=meta,
            sync_quote=sync_quote,
            metrics=decision.metrics,
            reliability_tier=reliability_tier,
            spread_bps=spread_bps,
            latency_score_ms=latency_score_ms,
        )
    max_notional = Decimal(str(effective_equity)) * Decimal(str(max_leverage))
    margin_required = notional / Decimal(str(max_leverage))
    if notional > max_notional * Decimal("1.0000001"):
        return _reject_venue(
            venue,
            "INSUFFICIENT_AVAILABLE_MARGIN",
            meta=meta,
            sync_quote=sync_quote,
            metrics=decision.metrics,
            reliability_tier=reliability_tier,
            spread_bps=spread_bps,
            latency_score_ms=latency_score_ms,
        )
    total_friction_ticks = Decimal(int(signal.total_friction_ticks))
    total_cost_bps = (
        total_friction_ticks / Decimal(max(1, int(signal.entry))) * Decimal("10000")
    )
    friction_to_stop_ratio = total_friction_ticks / Decimal(
        max(1, abs(int(signal.entry) - int(signal.stop_loss)))
    )
    available_depth_usd = max_notional
    return VenueExecutionCandidate(
        venue=str(venue),
        eligible=True,
        reject_reason=None,
        reliability_tier=reliability_tier,
        spread_bps=spread_bps,
        total_cost_bps=total_cost_bps,
        abs_basis_pct=sync_quote.abs_basis_pct,
        signed_basis_pct=sync_quote.signed_basis_pct,
        available_depth_usd=available_depth_usd,
        latency_score_ms=latency_score_ms,
        friction_to_stop_ratio=friction_to_stop_ratio,
        entry_price=entry_price,
        stop_price=stop_price,
        tp1_price=tp1_price,
        tp2_price=tp2_price,
        qty=qty,
        initial_risk_usd=actual_risk,
        margin_required_usd=margin_required,
        signal=signal,
        plan=plan,
        sync_quote=sync_quote,
        meta=meta,
        metrics=decision.metrics,
        score=signal.score,
        grade=signal.grade,
    )


def select_best_execution_venue(
    venue_candidates: Sequence[VenueExecutionCandidate],
    preferred_order: Sequence[str] = _DEFAULT_VENUE_ORDER,
    preferred_venue_hint: Optional[str] = None,
) -> Optional[VenueExecutionCandidate]:
    """Deterministic venue ranking among currently eligible venues (RULE 11)."""
    eligible = [item for item in venue_candidates if item.eligible]
    if not eligible:
        return None
    order = [str(v) for v in preferred_order]

    def _sort_key(item: VenueExecutionCandidate):
        try:
            venue_index = order.index(item.venue)
        except ValueError:
            venue_index = len(order)
        abs_basis = (
            item.abs_basis_pct
            if item.abs_basis_pct is not None
            else Decimal("0")
        )
        depth = item.available_depth_usd or Decimal("0")
        return (
            int(item.reliability_tier),
            (item.friction_to_stop_ratio * Decimal("10000")).quantize(Decimal("0.1")),
            item.total_cost_bps.quantize(Decimal("0.1")),
            (abs(abs_basis) * Decimal("100")).quantize(Decimal("0.1")),
            -Decimal(depth),
            int(item.latency_score_ms),
            0
            if preferred_venue_hint
            and str(item.venue).lower() == str(preferred_venue_hint).lower()
            else 1,
            venue_index,
        )

    return min(eligible, key=_sort_key)


def classify_execution_retry(
    venue_candidates: Sequence[VenueExecutionCandidate],
    *,
    attempt_no: int,
    now_ms: int,
    confirmation_close_ts: int,
    lifecycle_cfg: LifecycleConfig,
) -> tuple[bool, Optional[int], str]:
    """Decide whether EXECUTION_PENDING may retry within the confirmation TTL."""
    attempt = int(attempt_no)
    now = int(now_ms)
    window_end_ms = (
        int(confirmation_close_ts) + int(lifecycle_cfg.confirmation_entry_ttl_sec)
    ) * 1000
    if any(item.eligible for item in venue_candidates):
        return False, None, "ELIGIBLE"
    if attempt > 1 and now > window_end_ms:
        return False, None, "SIGNAL_EXPIRED"

    def _order_index(venue: str) -> int:
        try:
            return _DEFAULT_VENUE_ORDER.index(venue)
        except ValueError:
            return len(_DEFAULT_VENUE_ORDER)

    temp_candidates = sorted(
        [
            item
            for item in venue_candidates
            if item.reject_reason in TEMPORARY_EXECUTION_REASONS
        ],
        key=lambda item: (
            int(item.reliability_tier),
            _order_index(item.venue),
            str(item.venue),
        ),
    )
    non_temp_candidates = sorted(
        [
            item
            for item in venue_candidates
            if item.reject_reason not in TEMPORARY_EXECUTION_REASONS
        ],
        key=lambda item: (
            int(item.reliability_tier),
            _order_index(item.venue),
            str(item.venue),
        ),
    )
    primary_temp = (
        str(temp_candidates[0].reject_reason) if temp_candidates else None
    )
    primary_non_temp = (
        str(non_temp_candidates[0].reject_reason)
        if non_temp_candidates
        else None
    )
    if (
        temp_candidates
        and lifecycle_cfg.execution_retry_enabled
        and attempt < int(lifecycle_cfg.execution_max_attempts)
        and now + int(lifecycle_cfg.execution_retry_interval_ms) <= window_end_ms
    ):
        return (
            True,
            now + int(lifecycle_cfg.execution_retry_interval_ms),
            primary_temp or "TEMPORARY_API_UNAVAILABLE",
        )
    if temp_candidates and primary_non_temp is None:
        if now > window_end_ms and attempt > 0:
            return False, None, "SIGNAL_EXPIRED"
        return False, None, primary_temp or "TEMPORARY_API_UNAVAILABLE"
    if primary_non_temp is not None:
        return False, None, primary_non_temp
    if now > window_end_ms:
        return False, None, "SIGNAL_EXPIRED"
    return False, None, primary_temp or "EXECUTION_REJECTED"


__all__ = [
    "APCCandidateRecord",
    "CANDIDATE_POLICY_VERSION",
    "CandidateState",
    "CandidateStepOutcome",
    "EXECUTION_POLICY_VERSION",
    "FILL_MODEL_VERSION",
    "ImpulseHypothesis",
    "LifecycleConfig",
    "RISK_MODEL_VERSION",
    "StructuralEvalResult",
    "StructuralImpulseResult",
    "TEMPORARY_EXECUTION_REASONS",
    "TERMINAL_CANDIDATE_STATES",
    "VenueExecutionCandidate",
    "advance_candidate_on_candles",
    "build_impulse_hypotheses",
    "can_register_event",
    "check_irreversible_pullback_break",
    "classify_execution_retry",
    "compute_config_hash",
    "evaluate_structural_setup_on_close",
    "evaluate_venue_execution",
    "get_confirmation_close_ts",
    "infer_reference_tick_size",
    "is_event_registration_eligible",
    "select_best_execution_venue",
    "validate_impulse_on_close",
]
