"""Pure computational core of the APC (Anomaly Pullback Continuation) strategy v1.2.4.

No third-party dependencies: standard library only. All prices in the public API of
this module are integer ``ticks`` unless explicitly converted with the helpers below.
"""
from __future__ import annotations

from dataclasses import dataclass, replace
from decimal import Decimal, ROUND_HALF_UP
from enum import Enum
import math
import statistics
from typing import Any, Optional

APC_VERSION = "1.2.4"
STRATEGY_VERSION = APC_VERSION
SIGNAL_MODEL_VERSION = "1.2.1"


class RejectReason(str, Enum):
    """Enumeration of stable rejection codes emitted by ``analyze``."""

    INVALID_CONFIG = "INVALID_CONFIG"
    NOT_ENOUGH_CANDLES = "NOT_ENOUGH_CANDLES"
    INVALID_CANDLE = "INVALID_CANDLE"
    INVALID_QUOTE = "INVALID_QUOTE"
    INVALID_EVENT_DIRECTION = "INVALID_EVENT_DIRECTION"
    INVALID_EVENT_TIME = "INVALID_EVENT_TIME"
    CANDLE_GAP = "CANDLE_GAP"
    FUTURE_CANDLE = "FUTURE_CANDLE"
    SIGNAL_EXPIRED = "SIGNAL_EXPIRED"
    INVALID_QUOTE_TIME = "INVALID_QUOTE_TIME"
    STALE_QUOTE = "STALE_QUOTE"
    SPREAD_TOO_HIGH = "SPREAD_TOO_HIGH"
    NO_SETUP = "NO_SETUP"
    EVENT_CANDLE_MISMATCH = "EVENT_CANDLE_MISMATCH"
    INVALID_ATR = "INVALID_ATR"
    ATR_OUT_OF_RANGE = "ATR_OUT_OF_RANGE"
    INVALID_BASE_VOLUME = "INVALID_BASE_VOLUME"
    LOW_RELATIVE_VOLUME = "LOW_RELATIVE_VOLUME"
    INVALID_IMPULSE = "INVALID_IMPULSE"
    WEAK_IMPULSE_BODY = "WEAK_IMPULSE_BODY"
    IMPULSE_OUT_OF_RANGE = "IMPULSE_OUT_OF_RANGE"
    DIRECTION_CONFLICT = "DIRECTION_CONFLICT"
    NO_BREAKOUT = "NO_BREAKOUT"
    INVALID_PULLBACK = "INVALID_PULLBACK"
    PULLBACK_OUT_OF_RANGE = "PULLBACK_OUT_OF_RANGE"
    EXCESS_PULLBACK_VOLUME = "EXCESS_PULLBACK_VOLUME"
    LOW_CONFIRMATION_VOLUME = "LOW_CONFIRMATION_VOLUME"
    NO_CONFIRMATION = "NO_CONFIRMATION"
    INVALID_PRICE = "INVALID_PRICE"
    ENTRY_TOO_FAR = "ENTRY_TOO_FAR"
    INVALID_STOP = "INVALID_STOP"
    STOP_OUT_OF_RANGE = "STOP_OUT_OF_RANGE"
    STOP_DOMINATED_BY_FRICTION = "STOP_DOMINATED_BY_FRICTION"
    TARGET_TOO_FAR = "TARGET_TOO_FAR"
    INSUFFICIENT_NET_RR = "INSUFFICIENT_NET_RR"
    INVALID_TARGET = "INVALID_TARGET"
    SCORE_BELOW_MIN_EXECUTION = "SCORE_BELOW_MIN_EXECUTION"
    STALE_REFERENCE_QUOTE = "STALE_REFERENCE_QUOTE"
    STALE_EXECUTION_QUOTE = "STALE_EXECUTION_QUOTE"
    QUOTE_TIME_SKEW = "QUOTE_TIME_SKEW"
    INVALID_REFERENCE_QUOTE = "INVALID_REFERENCE_QUOTE"
    INVALID_EXECUTION_QUOTE = "INVALID_EXECUTION_QUOTE"
    INVALID_SYMBOL_MAPPING = "INVALID_SYMBOL_MAPPING"
    INVALID_PRICE_SCALE = "INVALID_PRICE_SCALE"
    VENUE_PRICE_DESYNC = "VENUE_PRICE_DESYNC"
    REFERENCE_CONTINUITY_BROKEN = "REFERENCE_CONTINUITY_BROKEN"
    CANDIDATE_TTL_EXPIRED = "CANDIDATE_TTL_EXPIRED"
    DUPLICATE_IMPULSE_TRADE = "DUPLICATE_IMPULSE_TRADE"
    DAILY_RISK_BUDGET_EXCEEDED = "DAILY_RISK_BUDGET_EXCEEDED"
    INSUFFICIENT_AVAILABLE_MARGIN = "INSUFFICIENT_AVAILABLE_MARGIN"
    EXPIRED_DURING_DOWNTIME = "EXPIRED_DURING_DOWNTIME"
    CONFIRMATION_TTL_EXPIRED_ON_RESTART = "CONFIRMATION_TTL_EXPIRED_ON_RESTART"


# Rejection codes introduced in v1.2.1 (kept as strings for storage compatibility).
REJECT_STOP_DOMINATED_BY_FRICTION = RejectReason.STOP_DOMINATED_BY_FRICTION.value
REJECT_SCORE_BELOW_MIN_EXECUTION = RejectReason.SCORE_BELOW_MIN_EXECUTION.value
REJECT_STALE_REFERENCE_QUOTE = RejectReason.STALE_REFERENCE_QUOTE.value
REJECT_STALE_EXECUTION_QUOTE = RejectReason.STALE_EXECUTION_QUOTE.value
REJECT_QUOTE_TIME_SKEW = RejectReason.QUOTE_TIME_SKEW.value
REJECT_INVALID_REFERENCE_QUOTE = RejectReason.INVALID_REFERENCE_QUOTE.value
REJECT_INVALID_EXECUTION_QUOTE = RejectReason.INVALID_EXECUTION_QUOTE.value
REJECT_INVALID_SYMBOL_MAPPING = RejectReason.INVALID_SYMBOL_MAPPING.value
REJECT_INVALID_PRICE_SCALE = RejectReason.INVALID_PRICE_SCALE.value
REJECT_VENUE_PRICE_DESYNC = RejectReason.VENUE_PRICE_DESYNC.value
REJECT_REFERENCE_CONTINUITY_BROKEN = RejectReason.REFERENCE_CONTINUITY_BROKEN.value

_LONG_DIRECTIONS = frozenset({"LONG", "UP", "BUY"})
_SHORT_DIRECTIONS = frozenset({"SHORT", "DOWN", "SELL"})
_LONG_EVENT_TYPES = frozenset({"PUMP", "PRICE_IMPULSE_UP", "AGGRESSIVE_BUY", "BUY_SPIKE"})
_SHORT_EVENT_TYPES = frozenset({"DUMP", "PRICE_IMPULSE_DOWN", "AGGRESSIVE_SELL", "SELL_SPIKE"})
_VALID_EVENT_DIRECTIONS = frozenset({"LONG", "SHORT", "UNKNOWN"})

_OPTIONAL_FEATURE_KEYS = (
    "taker_confirmed",
    "obi_confirmed",
    "cross_exchange_confirmed",
    "oi_confirmed",
)


@dataclass(frozen=True)
class Config:
    min_atr_pct: float = 0.05
    max_atr_pct: float = 2.20
    min_impulse_atr: float = 1.8
    max_impulse_atr: float = 4.5
    min_body_ratio: float = 0.60
    min_rvol: float = 2.0
    min_confirmation_volume: float = 1.2
    min_pullback_ratio: float = 0.20
    max_pullback_ratio: float = 0.60
    max_pullback_volume_ratio: float = 0.80
    max_pullback_candles: int = 3
    confirmation_reclaim_tol: float = 0.15
    max_confirmation_extension_atr: float = 0.45
    stop_buffer_atr: float = 0.10
    min_stop_pct: float = 0.45
    max_stop_pct: float = 3.20
    tp1_net_rr: float = 1.00
    tp1_fraction: float = 0.60
    min_net_rr: float = 1.50
    max_target_atr: float = 5.0
    max_spread_pct: float = 0.04
    max_entry_deviation_pct: float = 0.25
    fee_bps_per_side: float = 5.0
    slippage_ticks: int = 2
    max_quote_age_sec: int = 2
    entry_ttl_sec: int = 15
    max_position_sec: int = 600
    event_grace_sec: int = 5
    # v1.2.1 microstructure, separate cost model and risk profiles.
    min_stop_to_friction_ratio: float = 2.2
    taker_fee_bps: float = 5.0
    maker_fee_bps: float = 2.0
    entry_slip_bps: float = 2.0
    stop_slip_bps: float = 8.0
    confirm_min_clv: float = 0.60
    tp1_r: float = 1.00
    be_trigger_r: float = 1.30
    tp2_r: float = 1.80
    stage1_sl_retain_d_ratio: float = 0.35
    min_execution_score: int = 70
    risk_pct_grade_b: float = 0.20
    risk_pct_grade_a: float = 0.35
    risk_pct_grade_a_plus: float = 0.40


@dataclass(frozen=True)
class Candle:
    ts: int
    open: int
    high: int
    low: int
    close: int
    volume: float


@dataclass(frozen=True)
class Quote:
    ts: int
    bid: int
    ask: int
    bid_raw: Optional[Decimal] = None
    ask_raw: Optional[Decimal] = None
    spread_pct_raw: Optional[Decimal] = None
    exchange_ts_ms: Optional[int] = None
    quote_age_ms: Optional[int] = None
    timestamp_source: Optional[str] = None
    timestamp_reliability: Optional[str] = None
    request_sent_ts_ms: Optional[int] = None
    response_received_ts_ms: Optional[int] = None


@dataclass(frozen=True)
class Event:
    event_id: str
    exchange: str
    symbol: str
    ts: int
    received_ts: int
    direction: str
    event_type: str = "VOLUME_SURGE"


@dataclass(frozen=True)
class ScoreResult:
    score: int
    grade: str
    data_coverage: float
    details: dict[str, Optional[bool]]


@dataclass(frozen=True)
class EvalMetrics:
    atr: Optional[float] = None
    atr_pct: Optional[float] = None
    rvol: Optional[float] = None
    impulse_atr: Optional[float] = None
    pullback_ratio: Optional[float] = None
    pullback_candles: Optional[int] = None
    spread_pct: Optional[float] = None
    score: Optional[int] = None
    grade: Optional[str] = None
    data_coverage: Optional[float] = None
    stop_pct: Optional[float] = None
    total_friction_ticks: Optional[int] = None
    cost_stop_ticks: Optional[int] = None
    cost_tp_ticks: Optional[int] = None
    spread_pct_raw: Optional[float] = None


@dataclass(frozen=True)
class Signal:
    event_id: str
    exchange: str
    symbol: str
    side: str
    created_ts: int
    expires_ts: int
    entry: int
    stop_loss: int
    take_profit: int
    atr: float
    atr_pct: float
    rvol: float
    impulse_atr: float
    pullback_ratio: float
    stop_pct: float
    spread_pct: float
    cost_ticks: int
    net_rr: float
    # Defaulted to 0 for backwards compatibility with signals restored from
    # older storage rows (check_exit treats 0 as "TP1/BE disabled").
    tp1: int = 0
    be_stop: int = 0
    tp1_fraction: float = 0.60
    pullback_candles: int = 1
    score: int = 60
    grade: str = "C"
    data_coverage: float = 0.4286
    # v1.2.1 exit geometry and execution plan (defaulted for storage rows created
    # by older releases).
    be_trigger: int = 0
    sl_stage1: int = 0
    tp2: int = 0
    cost_stop_ticks: int = 0
    cost_tp_ticks: int = 0
    total_friction_ticks: int = 0
    spread_ticks: int = 0
    entry_slip_ticks: int = 0
    risk_pct: float = 0.0
    risk_profile: str = ""
    tp1_steps: int = 0
    tp2_steps: int = 0
    runner_steps: int = 0
    lot_split_degraded: bool = False
    lot_step_distortion: bool = False
    spread_pct_raw: Optional[float] = None


@dataclass(frozen=True)
class RiskProfile:
    risk_pct: float
    profile: str
    want_runner: bool


@dataclass(frozen=True)
class LotSpec:
    equity_usd: float = 1000.0
    tick_size: float = 0.01
    qty_step: float = 0.0001
    min_qty: float = 0.0001
    max_leverage: Optional[float] = None
    contract_multiplier: float = 1.0


@dataclass(frozen=True)
class TradePlan:
    """Deterministic lot allocation plan for a signal."""

    risk_pct: float
    risk_profile: str
    want_runner: bool
    total_steps: int = 0
    min_order_steps: int = 0
    tp1_steps: int = 0
    tp2_steps: int = 0
    runner_steps: int = 0
    lot_split_degraded: bool = False
    lot_step_distortion: bool = False
    target_risk_usd: Optional[float] = None
    actual_risk_usd: Optional[float] = None


@dataclass(frozen=True)
class Decision:
    status: str
    reason: str
    signal: Optional[Signal] = None
    metrics: EvalMetrics = EvalMetrics()
    score: Optional[int] = None
    grade: Optional[str] = None
    plan: Optional[TradePlan] = None


@dataclass(frozen=True)
class ExitResult:
    status: str
    exit_price: Optional[int] = None


class ExitStage(str, Enum):
    """Position management stages used by the shadow runner.

    ``STAGE_0_INIT``: initial structural stop.
    ``STAGE_1_TP1``: TP1 filled, stop moved to Entry -/+ 0.35 * D.
    ``STAGE_2_BE``: +1.30R trigger, stop moved to full breakeven (incl. costs).
    ``STAGE_3_RUNNER``: TP2 filled with a runner left, 2-bar closed-candle trail.
    """

    STAGE_0_INIT = "STAGE_0_INIT"
    STAGE_1_TP1 = "STAGE_1_TP1"
    STAGE_2_BE = "STAGE_2_BE"
    STAGE_3_RUNNER = "STAGE_3_RUNNER"

    @property
    def order(self) -> int:
        return _EXIT_STAGE_ORDER[self]


_EXIT_STAGE_ORDER = {
    ExitStage.STAGE_0_INIT: 0,
    ExitStage.STAGE_1_TP1: 1,
    ExitStage.STAGE_2_BE: 2,
    ExitStage.STAGE_3_RUNNER: 3,
}


@dataclass(frozen=True)
class ExitState:
    stage: ExitStage = ExitStage.STAGE_0_INIT
    sl_ticks: int = 0
    sl_active_since_ms: int = 0


def _as_decimal(value: Any) -> Decimal:
    return Decimal(str(value))


def price_to_ticks(
    price: str | int | float | Decimal,
    tick_size: str | int | float | Decimal,
) -> int:
    """Convert a price to integer ticks using ROUND_HALF_UP."""
    d_price = _as_decimal(price)
    d_tick = _as_decimal(tick_size)
    if not d_price.is_finite() or not d_tick.is_finite():
        raise ValueError("price and tick_size must be finite")
    if d_price <= 0 or d_tick <= 0:
        raise ValueError("price and tick_size must be positive")
    ticks = (d_price / d_tick).quantize(Decimal("1"), rounding=ROUND_HALF_UP)
    return int(ticks)


def ticks_to_price(
    ticks: int,
    tick_size: str | int | float | Decimal,
) -> Decimal:
    """Convert integer ticks to a Decimal price quantized to the tick size."""
    d_tick = _as_decimal(tick_size)
    if not d_tick.is_finite() or d_tick <= 0:
        raise ValueError("tick_size must be a positive finite number")
    return (_as_decimal(ticks) * d_tick).quantize(d_tick)


def open_ms_to_close_sec(open_time_ms: int, interval_sec: int = 60) -> int:
    """Return the Unix timestamp (seconds) of a candle close from its open time in ms."""
    return (int(open_time_ms) // 1000) + int(interval_sec)


def normalize_direction(
    direction: Optional[str],
    event_type: Optional[str] = None,
) -> str:
    """Normalize exchange direction / event type to LONG, SHORT or UNKNOWN."""
    d = str(direction or "").strip().upper()
    if d in _LONG_DIRECTIONS or d in _LONG_EVENT_TYPES:
        return "LONG"
    if d in _SHORT_DIRECTIONS or d in _SHORT_EVENT_TYPES:
        return "SHORT"
    et = str(event_type or "").strip().upper()
    if et in _LONG_EVENT_TYPES:
        return "LONG"
    if et in _SHORT_EVENT_TYPES:
        return "SHORT"
    return "UNKNOWN"


def calculate_score(
    rvol: float,
    impulse_atr: float,
    pullback_ratio: float,
    extra_features: Optional[dict[str, Optional[bool]]] = None,
) -> ScoreResult:
    """Deterministic 0..100 quality score with data-coverage tracking."""
    extras = extra_features or {}

    rvol_high = bool(rvol >= 3.0)
    impulse_in_range = bool(2.0 <= impulse_atr <= 3.5)
    pullback_in_range = bool(0.30 <= pullback_ratio <= 0.50)

    score = 60
    if rvol_high:
        score += 5
    if impulse_in_range:
        score += 5
    if pullback_in_range:
        score += 5

    details: dict[str, Optional[bool]] = {
        "rvol_high": rvol_high,
        "impulse_in_range": impulse_in_range,
        "pullback_in_range": pullback_in_range,
    }

    feature_points = {
        "taker_confirmed": 10,
        "obi_confirmed": 5,
        "cross_exchange_confirmed": 5,
        "oi_confirmed": 5,
    }
    available_optional = 0
    for key in _OPTIONAL_FEATURE_KEYS:
        value = extras.get(key)
        if value is not None:
            available_optional += 1
            value = bool(value)
            if value:
                score += feature_points[key]
        details[key] = value

    available = 3 + available_optional
    data_coverage = round(available / 7.0, 4)

    if score >= 90:
        grade = "A+"
    elif score >= 80:
        grade = "A"
    elif score >= 70:
        grade = "B"
    else:
        grade = "C"

    return ScoreResult(
        score=int(score),
        grade=grade,
        data_coverage=data_coverage,
        details=details,
    )


def calculate_atr(candles: list[Candle], period: int = 14) -> float:
    """Simple average of the last ``period`` True Range values."""
    if period < 1:
        raise ValueError("period must be >= 1")
    if len(candles) < period + 1:
        raise ValueError("not enough candles for ATR")
    true_ranges: list[float] = []
    for prev, cur in zip(candles[:-1], candles[1:]):
        tr = max(
            cur.high - cur.low,
            abs(cur.high - prev.close),
            abs(cur.low - prev.close),
        )
        true_ranges.append(float(tr))
    return float(statistics.mean(true_ranges[-period:]))


def ceil_bps_ticks(price_ticks: int, bps: float) -> int:
    """Целочисленный ceil(price_ticks * bps / 10_000) с точностью до 0.1 bps без float-ошибок."""
    if price_ticks <= 0 or bps <= 0:
        return 0
    bps_x10 = int(round(bps * 10))  # доли на 100_000
    return (price_ticks * bps_x10 + 99_999) // 100_000


def compute_entry_and_friction(
    side: str,               # "LONG" | "SHORT"
    bid_ticks: int,
    ask_ticks: int,
    max_spread_pct: float,
    taker_fee_bps: float,
    maker_fee_bps: float,
    entry_slip_bps: float,
    stop_slip_bps: float,
    *,
    spread_pct_raw: Optional[Decimal] = None,
) -> dict:
    if bid_ticks <= 0 or ask_ticks < bid_ticks:
        raise ValueError("Invalid orderbook ticks")
    if ask_ticks == bid_ticks and spread_pct_raw is None:
        raise ValueError("Invalid orderbook ticks")

    spread_ticks = ask_ticks - bid_ticks
    # spread / mid = 2 * (ask - bid) / (ask + bid), strictly in Decimal.
    if spread_pct_raw is not None:
        spread_dec = (
            spread_pct_raw
            if isinstance(spread_pct_raw, Decimal)
            else Decimal(str(spread_pct_raw))
        )
    else:
        spread_dec = (
            (Decimal(ask_ticks) - Decimal(bid_ticks)) * Decimal("200")
        ) / (Decimal(ask_ticks) + Decimal(bid_ticks))
    spread_pct = float(spread_dec)
    if spread_dec > Decimal(str(max_spread_pct)):
        return {
            "ok": False,
            "reject_reason": "SPREAD_TOO_HIGH",
            "spread_pct": spread_pct,
            "spread_pct_raw": spread_pct,
        }

    if side == "LONG":
        slip_entry_ticks = ceil_bps_ticks(ask_ticks, entry_slip_bps)
        entry_ticks = ask_ticks + slip_entry_ticks
    else:
        slip_entry_ticks = ceil_bps_ticks(bid_ticks, entry_slip_bps)
        entry_ticks = max(1, bid_ticks - slip_entry_ticks)

    cost_stop_bps = (2.0 * taker_fee_bps) + stop_slip_bps
    cost_tp_bps = taker_fee_bps + maker_fee_bps

    cost_stop_ticks = ceil_bps_ticks(entry_ticks, cost_stop_bps)
    cost_tp_ticks = ceil_bps_ticks(entry_ticks, cost_tp_bps)
    total_friction_ticks = spread_ticks + slip_entry_ticks + cost_stop_ticks

    return {
        "ok": True,
        "spread_ticks": spread_ticks,
        "spread_pct": spread_pct,
        "spread_pct_raw": spread_pct,
        "slip_entry_ticks": slip_entry_ticks,
        "entry_ticks": entry_ticks,
        "cost_stop_ticks": cost_stop_ticks,
        "cost_tp_ticks": cost_tp_ticks,
        "total_friction_ticks": total_friction_ticks,
    }


def check_confirmation_candle(
    side: str,
    impulse,                 # свеча I (.open, .high, .low, .close в тиках)
    pullback: list,          # список свечей P_1..P_k (1 <= k <= 3)
    confirm,                 # свеча C (.open, .high, .low, .close в тиках)
    atr_ticks: int,          # допробойный ATR(14) в тиках (>= 1)
    sl_buffer_ticks: int,    # буфер стопа (например max(1, round(0.20 * atr_ticks)))
    min_clv: float = 0.60,
) -> dict:
    atr_safe = max(1, atr_ticks)
    b_i_ticks = abs(impulse.close - impulse.open)
    r_i_ticks = max(1, impulse.high - impulse.low)

    p_high = max(p.high for p in pullback)
    p_low = min(p.low for p in pullback)
    p_body_high = max(max(p.open, p.close) for p in pullback)
    p_body_low = min(min(p.open, p.close) for p in pullback)
    p_last = pullback[-1]
    k = len(pullback)

    # Защита от обнуления на грубом tick_size
    sweep_max_ticks = max(2, int(round(0.15 * atr_safe)), int(round(0.05 * r_i_ticks)))
    max_chase_ticks = max(1, int(0.55 * atr_safe), int(0.25 * b_i_ticks))
    k1_margin_ticks = max(1, int(round(0.10 * atr_safe)))
    clv_threshold_pct = int(round(min_clv * 100))

    c_range = confirm.high - confirm.low
    if c_range <= 0:
        return {"ok": False, "reject_reason": "NO_CONFIRMATION"}

    if side == "LONG":
        if k == 1:
            breakout_ok = confirm.close > (p_body_high + k1_margin_ticks)
        else:
            breakout_ok = confirm.close > max(p_body_high, p_last.high)

        c_body_low = min(confirm.open, confirm.close)
        sweep_ok = (confirm.low >= p_low - sweep_max_ticks) and (c_body_low >= p_low)
        chase_ok = (confirm.close - impulse.close) <= max_chase_ticks
        clv_ok = (confirm.close > confirm.open) and (
            (confirm.close - confirm.low) * 100 >= clv_threshold_pct * c_range
        )

        if not (breakout_ok and sweep_ok and chase_ok and clv_ok):
            return {"ok": False, "reject_reason": "NO_CONFIRMATION"}

        structure_extreme = min(p_low, confirm.low)
        sl_ticks = max(1, structure_extreme - sl_buffer_ticks)
    else:
        if k == 1:
            breakout_ok = confirm.close < (p_body_low - k1_margin_ticks)
        else:
            breakout_ok = confirm.close < min(p_body_low, p_last.low)

        c_body_high = max(confirm.open, confirm.close)
        sweep_ok = (confirm.high <= p_high + sweep_max_ticks) and (
            c_body_high <= p_high
        )
        chase_ok = (impulse.close - confirm.close) <= max_chase_ticks
        clv_ok = (confirm.close < confirm.open) and (
            (confirm.high - confirm.close) * 100 >= clv_threshold_pct * c_range
        )

        if not (breakout_ok and sweep_ok and chase_ok and clv_ok):
            return {"ok": False, "reject_reason": "NO_CONFIRMATION"}

        structure_extreme = max(p_high, confirm.high)
        sl_ticks = structure_extreme + sl_buffer_ticks

    return {
        "ok": True,
        "sl_ticks": sl_ticks,
        "structure_extreme_ticks": structure_extreme,
        "micro_swept": (confirm.low < p_low) if side == "LONG" else (confirm.high > p_high),
    }


def allocate_leg_steps(
    total_steps: int,
    min_order_steps: int,
    want_runner: bool,
) -> tuple[int, int, int, bool]:
    """
    Возвращает (tp1_steps, tp2_steps, runner_steps, lot_split_degraded).
    Гарантирует, что каждый ненулевой ордер >= min_order_steps и сумма == total_steps.
    """
    if total_steps < min_order_steps:
        return (0, 0, 0, True)

    if want_runner:
        s3 = total_steps // 4
        s2 = total_steps // 4
        s1 = total_steps - s2 - s3
        if s2 >= min_order_steps and s3 >= min_order_steps:
            return (s1, s2, s3, False)
        # Деградация 50/25/25 -> 70/30
        if total_steps >= 2 * min_order_steps:
            s2_deg = max(min_order_steps, int(round(total_steps * 0.30)))
            s2_deg = min(s2_deg, total_steps - min_order_steps)
            return (total_steps - s2_deg, s2_deg, 0, True)
        # Деградация -> 100% TP1
        return (total_steps, 0, 0, True)

    # Профиль Grade B: 70/30 без раннера
    if total_steps >= 2 * min_order_steps:
        s2 = int(round(total_steps * 0.30))
        degraded = False
        if s2 < min_order_steps:
            s2 = min_order_steps
            degraded = True
        elif (total_steps - s2) < min_order_steps:
            s2 = total_steps - min_order_steps
            degraded = True
        return (total_steps - s2, s2, 0, degraded)

    return (total_steps, 0, 0, True)


def risk_profile_for_grade(grade: str, config: Config = Config()) -> RiskProfile:
    """Return the v1.2.1 risk budget and split profile for a score grade."""
    if grade == "A+":
        return RiskProfile(
            risk_pct=float(config.risk_pct_grade_a_plus),
            profile="3_LEG_50_25_25",
            want_runner=True,
        )
    if grade == "A":
        return RiskProfile(
            risk_pct=float(config.risk_pct_grade_a),
            profile="3_LEG_50_25_25",
            want_runner=True,
        )
    if grade == "B":
        return RiskProfile(
            risk_pct=float(config.risk_pct_grade_b),
            profile="2_LEG_70_30",
            want_runner=False,
        )
    return RiskProfile(risk_pct=0.0, profile="", want_runner=False)


def build_trade_plan(
    *,
    grade: str,
    equity_usd: float,
    entry_ticks: int,
    stop_ticks: int,
    cost_stop_ticks: int,
    tick_size: float,
    qty_step: float,
    min_qty: float,
    max_leverage: Optional[float] = None,
    contract_multiplier: float = 1.0,
    config: Config = Config(),
) -> TradePlan:
    """Build a deterministic integer-step lot plan for a signal.

    Quantity is rounded down to whole ``qty_step`` increments and split with
    :func:`allocate_leg_steps`. ``lot_step_distortion`` is raised when the
    discretised risk deviates from the target risk by more than 25%.
    ``contract_multiplier`` scales base-asset units per 1 contract (distinct
    from symbol price scaling such as 1000PEPE).
    """
    profile = risk_profile_for_grade(grade, config)
    target_risk_usd = max(0.0, float(equity_usd) * profile.risk_pct / 100.0)
    mult = float(contract_multiplier)
    if not math.isfinite(mult) or mult <= 0:
        return TradePlan(
            risk_pct=profile.risk_pct,
            risk_profile=profile.profile,
            want_runner=profile.want_runner,
            total_steps=0,
            min_order_steps=max(1, int(math.ceil(min_qty / qty_step))) if qty_step > 0 else 1,
            lot_split_degraded=True,
            lot_step_distortion=True,
            target_risk_usd=target_risk_usd,
            actual_risk_usd=0.0,
        )
    risk_per_unit = (int(stop_ticks) + int(cost_stop_ticks)) * float(tick_size) * mult
    if risk_per_unit <= 0 or qty_step <= 0 or target_risk_usd <= 0:
        return TradePlan(
            risk_pct=profile.risk_pct,
            risk_profile=profile.profile,
            want_runner=profile.want_runner,
            total_steps=0,
            min_order_steps=max(1, int(math.ceil(min_qty / qty_step))) if qty_step > 0 else 1,
            lot_split_degraded=True,
            lot_step_distortion=True,
            target_risk_usd=target_risk_usd,
            actual_risk_usd=0.0,
        )
    raw_qty = target_risk_usd / risk_per_unit
    if (
        max_leverage is not None
        and float(max_leverage) > 0
        and int(entry_ticks) > 0
        and float(tick_size) > 0
    ):
        max_notional = float(equity_usd) * float(max_leverage)
        max_qty = max_notional / (int(entry_ticks) * float(tick_size) * mult)
        raw_qty = min(raw_qty, max_qty)
    total_steps = int(raw_qty // qty_step)
    min_order_steps = max(1, int(math.ceil(min_qty / qty_step)))
    tp1_steps, tp2_steps, runner_steps, degraded = allocate_leg_steps(
        total_steps, min_order_steps, profile.want_runner
    )
    actual_risk_usd = total_steps * float(qty_step) * risk_per_unit
    distortion = (
        abs(actual_risk_usd - target_risk_usd) / target_risk_usd > 0.25
        if target_risk_usd > 0
        else True
    )
    return TradePlan(
        risk_pct=profile.risk_pct,
        risk_profile=profile.profile,
        want_runner=profile.want_runner,
        total_steps=total_steps,
        min_order_steps=min_order_steps,
        tp1_steps=tp1_steps,
        tp2_steps=tp2_steps,
        runner_steps=runner_steps,
        lot_split_degraded=bool(degraded),
        lot_step_distortion=bool(distortion),
        target_risk_usd=target_risk_usd,
        actual_risk_usd=actual_risk_usd,
    )


def _is_finite_number(value: Any) -> bool:
    if isinstance(value, bool):
        return False
    if not isinstance(value, (int, float, Decimal)):
        return False
    try:
        return math.isfinite(float(value))
    except (TypeError, ValueError, OverflowError):
        return False


def _is_valid_config(config: Config) -> bool:
    if not isinstance(config, Config):
        return False
    float_fields = (
        "min_atr_pct", "max_atr_pct",
        "min_impulse_atr", "max_impulse_atr",
        "min_body_ratio", "min_rvol", "min_confirmation_volume",
        "min_pullback_ratio", "max_pullback_ratio", "max_pullback_volume_ratio",
        "confirmation_reclaim_tol", "max_confirmation_extension_atr",
        "stop_buffer_atr", "min_stop_pct", "max_stop_pct",
        "tp1_net_rr", "tp1_fraction", "min_net_rr", "max_target_atr",
        "max_spread_pct", "max_entry_deviation_pct",
        "fee_bps_per_side",
        "min_stop_to_friction_ratio",
        "taker_fee_bps", "maker_fee_bps", "entry_slip_bps", "stop_slip_bps",
        "confirm_min_clv", "tp1_r", "be_trigger_r", "tp2_r",
        "stage1_sl_retain_d_ratio",
        "risk_pct_grade_b", "risk_pct_grade_a", "risk_pct_grade_a_plus",
    )
    int_fields = (
        "max_pullback_candles", "slippage_ticks", "max_quote_age_sec",
        "entry_ttl_sec", "max_position_sec", "event_grace_sec",
        "min_execution_score",
    )
    for name in float_fields:
        value = getattr(config, name)
        if not _is_finite_number(value) or not isinstance(value, (int, float, Decimal)) or isinstance(value, bool):
            return False
    for name in int_fields:
        value = getattr(config, name)
        if not isinstance(value, int) or isinstance(value, bool):
            return False

    if config.min_atr_pct < 0 or config.max_atr_pct <= 0:
        return False
    if config.min_atr_pct > config.max_atr_pct:
        return False
    if config.min_impulse_atr < 0 or config.max_impulse_atr <= 0:
        return False
    if config.min_impulse_atr > config.max_impulse_atr:
        return False
    if not (0 < config.min_body_ratio <= 1):
        return False
    if config.min_rvol <= 0 or config.min_confirmation_volume < 0:
        return False
    if config.min_pullback_ratio < 0 or config.max_pullback_ratio < config.min_pullback_ratio:
        return False
    if config.max_pullback_volume_ratio <= 0:
        return False
    if config.max_pullback_candles < 1:
        return False
    if config.confirmation_reclaim_tol < 0:
        return False
    if config.max_confirmation_extension_atr < 0 or config.stop_buffer_atr < 0:
        return False
    if config.min_stop_pct < 0 or config.max_stop_pct <= 0:
        return False
    if config.min_stop_pct > config.max_stop_pct:
        return False
    if config.tp1_net_rr <= 0 or config.min_net_rr <= 0:
        return False
    if not (0 < config.tp1_fraction < 1):
        return False
    if config.max_target_atr <= 0:
        return False
    if config.max_spread_pct < 0 or config.max_entry_deviation_pct < 0:
        return False
    if config.fee_bps_per_side < 0 or config.fee_bps_per_side >= 10000:
        return False
    if config.min_stop_to_friction_ratio < 0:
        return False
    for name in ("taker_fee_bps", "maker_fee_bps", "entry_slip_bps", "stop_slip_bps"):
        value = getattr(config, name)
        if value < 0 or value >= 10000:
            return False
    if not (0 <= config.confirm_min_clv <= 1):
        return False
    if config.tp1_r <= 0 or config.be_trigger_r <= 0 or config.tp2_r <= 0:
        return False
    if not (0 <= config.stage1_sl_retain_d_ratio <= 1):
        return False
    if not (0 <= config.min_execution_score <= 100):
        return False
    for name in ("risk_pct_grade_b", "risk_pct_grade_a", "risk_pct_grade_a_plus"):
        value = getattr(config, name)
        if value < 0 or value > 100:
            return False
    if config.slippage_ticks < 0:
        return False
    if config.max_quote_age_sec < 0 or config.entry_ttl_sec < 0:
        return False
    if config.max_position_sec <= 0:
        return False
    if config.event_grace_sec < 0:
        return False
    return True


def _is_valid_candle(candle: Any) -> bool:
    if not isinstance(candle, Candle):
        return False
    for value in (candle.ts, candle.open, candle.high, candle.low, candle.close):
        if not _is_finite_number(value):
            return False
    if not _is_finite_number(candle.volume):
        return False
    if candle.ts < 0 or candle.volume < 0:
        return False
    if min(candle.open, candle.high, candle.low, candle.close) <= 0:
        return False
    if candle.high < max(candle.open, candle.close):
        return False
    if candle.low > min(candle.open, candle.close):
        return False
    if candle.high < candle.low:
        return False
    return True


def _is_valid_quote(quote: Any) -> bool:
    if not isinstance(quote, Quote):
        return False
    if not all(_is_finite_number(v) for v in (quote.ts, quote.bid, quote.ask)):
        return False
    if quote.ts < 0:
        return False
    if quote.bid <= 0 or quote.ask <= 0:
        return False
    if quote.ask < quote.bid:
        return False
    has_raw = quote.bid_raw is not None or quote.ask_raw is not None
    if has_raw:
        if not isinstance(quote.bid_raw, Decimal) or not isinstance(quote.ask_raw, Decimal):
            return False
        if not quote.bid_raw.is_finite() or not quote.ask_raw.is_finite():
            return False
        if quote.bid_raw <= 0 or quote.ask_raw <= quote.bid_raw:
            return False
        if quote.bid_raw <= 0 or quote.ask_raw <= 0:
            return False
        return True
    if quote.ask <= quote.bid:
        return False
    return True


def _quote_spread_pct_decimal(quote: Quote) -> Decimal:
    if quote.spread_pct_raw is not None:
        return Decimal(str(quote.spread_pct_raw))
    if quote.bid_raw is not None and quote.ask_raw is not None:
        return (
            (quote.ask_raw - quote.bid_raw) * Decimal("200")
        ) / (quote.ask_raw + quote.bid_raw)
    return (
        (Decimal(quote.ask) - Decimal(quote.bid)) * Decimal("200")
    ) / (Decimal(quote.ask) + Decimal(quote.bid))


def _reject(reason: str, metrics: Optional[EvalMetrics] = None) -> Decision:
    resolved = metrics if metrics is not None else EvalMetrics()
    return Decision(
        status="REJECTED",
        reason=reason,
        metrics=resolved,
        score=resolved.score,
        grade=resolved.grade,
    )


def analyze(
    event: Event,
    candles: list[Candle],
    quote: Quote,
    now: int,
    config: Config = Config(),
    extra_features: Optional[dict[str, Optional[bool]]] = None,
    *,
    lot_spec: Optional[LotSpec | dict[str, Any]] = None,
) -> Decision:
    """Evaluate APC v1.2.1 on a closed-candle window and return a Decision."""
    if not _is_valid_config(config):
        return _reject("INVALID_CONFIG")

    if not isinstance(candles, (list, tuple)) or len(candles) < 24:
        return _reject("NOT_ENOUGH_CANDLES")
    max_window = 21 + config.max_pullback_candles + 2
    window = list(candles[-max_window:])
    if not all(_is_valid_candle(c) for c in window):
        return _reject("INVALID_CANDLE")

    if not _is_valid_quote(quote):
        return _reject("INVALID_QUOTE")
    spread_dec = _quote_spread_pct_decimal(quote)
    spread_pct = float(spread_dec)
    early_metrics = EvalMetrics(spread_pct=spread_pct, spread_pct_raw=spread_pct)

    if not isinstance(event, Event) or event.direction not in _VALID_EVENT_DIRECTIONS:
        return _reject("INVALID_EVENT_DIRECTION", early_metrics)

    try:
        event_time_ok = 0 <= event.ts <= event.received_ts <= now
    except TypeError:
        event_time_ok = False
    if not event_time_ok:
        return _reject("INVALID_EVENT_TIME", early_metrics)

    for prev, cur in zip(window[:-1], window[1:]):
        if cur.ts - prev.ts != 60:
            return _reject("CANDLE_GAP", early_metrics)

    confirmation = window[-1]

    # Freshness of confirmation candle and quote.
    if confirmation.ts > now:
        return _reject("FUTURE_CANDLE", early_metrics)
    if now - confirmation.ts > config.entry_ttl_sec:
        return _reject("SIGNAL_EXPIRED", early_metrics)
    if not (confirmation.ts <= quote.ts <= now):
        return _reject("INVALID_QUOTE_TIME", early_metrics)
    if now - quote.ts > config.max_quote_age_sec:
        return _reject("STALE_QUOTE", early_metrics)
    if spread_dec > Decimal(str(config.max_spread_pct)):
        # Still expose baseline ATR% so spread rejections are diagnosable.
        metrics = early_metrics
        base_history = window[:-3]
        try:
            base_atr = calculate_atr(base_history)
        except (ValueError, statistics.StatisticsError):
            base_atr = 0.0
        if math.isfinite(base_atr) and base_atr > 0:
            metrics = replace(
                metrics,
                atr=base_atr,
                atr_pct=base_atr / base_history[-1].close * 100.0,
            )
        return _reject("SPREAD_TOO_HIGH", metrics)

    best_stage = -1
    best_reason = "NO_SETUP"
    best_metrics = early_metrics

    def _fail(stage: int, reason: str, metrics: EvalMetrics) -> None:
        nonlocal best_stage, best_reason, best_metrics
        if stage > best_stage:
            best_stage = stage
            best_reason = reason
            best_metrics = metrics

    max_k = min(config.max_pullback_candles, len(window) - 23)
    for k in range(1, max_k + 1):
        impulse = window[-(k + 2)]
        pullback_window = window[-(k + 1):-1]
        history = window[:-(k + 2)]
        metrics = EvalMetrics(
            pullback_candles=k, spread_pct=spread_pct, spread_pct_raw=spread_pct
        )

        # Event must belong to this candidate impulse candle.
        event_upper = min(confirmation.ts + 1, impulse.ts + config.event_grace_sec)
        if not (impulse.ts - 60 <= event.ts < event_upper):
            _fail(0, "EVENT_CANDLE_MISMATCH", metrics)
            continue

        # ATR and baseline volume from history (at least 21 candles).
        try:
            atr = calculate_atr(history)
        except (ValueError, statistics.StatisticsError):
            _fail(1, "INVALID_ATR", metrics)
            continue
        if not math.isfinite(atr) or atr <= 0:
            _fail(1, "INVALID_ATR", metrics)
            continue
        atr_pct = atr / history[-1].close * 100.0
        metrics = replace(metrics, atr=atr, atr_pct=atr_pct)
        if not (config.min_atr_pct <= atr_pct <= config.max_atr_pct):
            _fail(1, "ATR_OUT_OF_RANGE", metrics)
            continue
        baseline_volume = statistics.median([c.volume for c in history[-20:]])
        if not math.isfinite(baseline_volume) or baseline_volume <= 0:
            _fail(1, "INVALID_BASE_VOLUME", metrics)
            continue
        rvol = impulse.volume / baseline_volume
        impulse_body = abs(impulse.close - impulse.open)
        impulse_atr = impulse_body / atr
        metrics = replace(metrics, rvol=rvol, impulse_atr=impulse_atr)
        if rvol < config.min_rvol:
            _fail(1, "LOW_RELATIVE_VOLUME", metrics)
            continue

        # Impulse candle.
        impulse_range = impulse.high - impulse.low
        if impulse_range <= 0 or impulse_body <= 0:
            _fail(1, "INVALID_IMPULSE", metrics)
            continue
        if impulse_body / impulse_range < config.min_body_ratio:
            _fail(1, "WEAK_IMPULSE_BODY", metrics)
            continue
        if not (config.min_impulse_atr <= impulse_atr <= config.max_impulse_atr):
            _fail(1, "IMPULSE_OUT_OF_RANGE", metrics)
            continue

        # Side from impulse direction and breakout check.
        side = "LONG" if impulse.close > impulse.open else "SHORT"
        if event.direction not in (side, "UNKNOWN"):
            _fail(1, "DIRECTION_CONFLICT", metrics)
            continue
        if side == "LONG":
            if not (impulse.close > max(c.high for c in history[-20:])):
                _fail(1, "NO_BREAKOUT", metrics)
                continue
        else:
            if not (impulse.close < min(c.low for c in history[-20:])):
                _fail(1, "NO_BREAKOUT", metrics)
                continue

        # Pullback window (1..max_pullback_candles closed 1m candles).
        last_pullback = pullback_window[-1]
        if side == "LONG":
            pb_low = min(p.low for p in pullback_window)
            pb_high = max(p.high for p in pullback_window)
            valid_pullback = (
                all(p.close > impulse.open for p in pullback_window)
                and last_pullback.close < impulse.close
                and (k > 1 or last_pullback.close < last_pullback.open)
            )
            if not valid_pullback:
                _fail(2, "INVALID_PULLBACK", metrics)
                continue
            pullback_ratio = (impulse.close - pb_low) / impulse_body
        else:
            pb_high = max(p.high for p in pullback_window)
            pb_low = min(p.low for p in pullback_window)
            valid_pullback = (
                all(p.close < impulse.open for p in pullback_window)
                and last_pullback.close > impulse.close
                and (k > 1 or last_pullback.close > last_pullback.open)
            )
            if not valid_pullback:
                _fail(2, "INVALID_PULLBACK", metrics)
                continue
            pullback_ratio = (pb_high - impulse.close) / impulse_body
        metrics = replace(metrics, pullback_ratio=pullback_ratio)
        # Score is always computed before any execution filter so the evaluation
        # table keeps the real score/grade even when the signal is rejected.
        score_result = calculate_score(rvol, impulse_atr, pullback_ratio, extra_features)
        metrics = replace(
            metrics,
            score=score_result.score,
            grade=score_result.grade,
            data_coverage=score_result.data_coverage,
        )
        if not (config.min_pullback_ratio <= pullback_ratio <= config.max_pullback_ratio):
            _fail(2, "PULLBACK_OUT_OF_RANGE", metrics)
            continue
        pullback_volumes = [p.volume for p in pullback_window]
        if (
            statistics.mean(pullback_volumes) > impulse.volume * config.max_pullback_volume_ratio
            or max(pullback_volumes) > impulse.volume
        ):
            _fail(2, "EXCESS_PULLBACK_VOLUME", metrics)
            continue

        # Confirmation candle (always the last closed candle).
        if confirmation.volume < baseline_volume * config.min_confirmation_volume:
            _fail(3, "LOW_CONFIRMATION_VOLUME", metrics)
            continue
        atr_ticks = max(1, int(round(atr)))
        sl_buffer_ticks = max(1, int(round(atr_ticks * config.stop_buffer_atr)))
        confirmation_result = check_confirmation_candle(
            side,
            impulse,
            pullback_window,
            confirmation,
            atr_ticks,
            sl_buffer_ticks,
            min_clv=config.confirm_min_clv,
        )
        if not confirmation_result.get("ok"):
            _fail(3, "NO_CONFIRMATION", metrics)
            continue
        stop_loss = int(confirmation_result["sl_ticks"])

        # Entry and strict integer cost model.
        friction = compute_entry_and_friction(
            side,
            quote.bid,
            quote.ask,
            config.max_spread_pct,
            config.taker_fee_bps,
            config.maker_fee_bps,
            config.entry_slip_bps,
            config.stop_slip_bps,
            spread_pct_raw=spread_dec,
        )
        if not friction.get("ok"):
            _fail(4, str(friction.get("reject_reason") or "SPREAD_TOO_HIGH"), metrics)
            continue
        entry = int(friction["entry_ticks"])
        spread_ticks = int(friction["spread_ticks"])
        entry_slip_ticks = int(friction["slip_entry_ticks"])
        cost_stop_ticks = int(friction["cost_stop_ticks"])
        cost_tp_ticks = int(friction["cost_tp_ticks"])
        total_friction_ticks = int(friction["total_friction_ticks"])

        if entry <= 0 or stop_loss <= 0:
            _fail(4, "INVALID_PRICE", metrics)
            continue
        deviation_pct = abs(entry - confirmation.close) / confirmation.close * 100.0
        if deviation_pct > config.max_entry_deviation_pct:
            _fail(4, "ENTRY_TOO_FAR", metrics)
            continue
        if side == "LONG":
            if stop_loss >= entry:
                _fail(4, "INVALID_STOP", metrics)
                continue
        else:
            if stop_loss <= entry:
                _fail(4, "INVALID_STOP", metrics)
                continue
        stop_ticks = abs(entry - stop_loss)
        stop_pct = stop_ticks / entry * 100.0
        metrics = replace(
            metrics,
            stop_pct=stop_pct,
            total_friction_ticks=total_friction_ticks,
            cost_stop_ticks=cost_stop_ticks,
            cost_tp_ticks=cost_tp_ticks,
        )
        if not (config.min_stop_pct <= stop_pct <= config.max_stop_pct):
            _fail(4, "STOP_OUT_OF_RANGE", metrics)
            continue
        min_friction_stop_ticks = int(
            math.ceil(config.min_stop_to_friction_ratio * total_friction_ticks)
        )
        if stop_ticks < min_friction_stop_ticks:
            _fail(4, REJECT_STOP_DOMINATED_BY_FRICTION, metrics)
            continue

        # Targets and exit geometry in integer ticks.
        net_risk_ticks = stop_ticks + cost_stop_ticks

        def _target_distance(multiple: float) -> int:
            return int(math.ceil(multiple * net_risk_ticks)) + cost_tp_ticks

        tp1_dist_ticks = _target_distance(config.tp1_r)
        be_trigger_dist_ticks = _target_distance(config.be_trigger_r)
        tp2_dist_ticks = _target_distance(config.tp2_r)
        if side == "LONG":
            tp1 = entry + tp1_dist_ticks
            be_trigger = entry + be_trigger_dist_ticks
            take_profit = entry + tp2_dist_ticks
            sl_stage1 = max(
                stop_loss,
                entry - int(round(config.stage1_sl_retain_d_ratio * stop_ticks)),
            )
            be_stop = entry + cost_stop_ticks
        else:
            tp1 = entry - tp1_dist_ticks
            be_trigger = entry - be_trigger_dist_ticks
            take_profit = entry - tp2_dist_ticks
            sl_stage1 = min(
                stop_loss,
                entry + int(round(config.stage1_sl_retain_d_ratio * stop_ticks)),
            )
            be_stop = entry - cost_stop_ticks
        if tp1 <= 0 or be_trigger <= 0 or take_profit <= 0:
            _fail(4, "INVALID_TARGET", metrics)
            continue

        # Adaptive reachability filter: a strong 5 ATR impulse from a narrow base
        # is allowed as long as 1.65 * R_I supports the TP2 distance.
        r_i_ticks = impulse.high - impulse.low
        max_reachable_tp_ticks = max(
            int(math.ceil(5.5 * atr_ticks)),
            int(math.ceil(1.65 * r_i_ticks)),
        )
        if tp2_dist_ticks > max_reachable_tp_ticks:
            _fail(4, "TARGET_TOO_FAR", metrics)
            continue

        # Grade C is still stored with its score, but cannot open a trade.
        if score_result.score < config.min_execution_score:
            _fail(6, REJECT_SCORE_BELOW_MIN_EXECUTION, metrics)
            continue

        profile = risk_profile_for_grade(score_result.grade, config)
        plan: Optional[TradePlan] = None
        if lot_spec is not None:
            spec: Optional[LotSpec] = None
            if isinstance(lot_spec, LotSpec):
                spec = lot_spec
            elif isinstance(lot_spec, dict):
                try:
                    spec = LotSpec(
                        equity_usd=float(lot_spec["equity_usd"]),
                        tick_size=float(lot_spec["tick_size"]),
                        qty_step=float(lot_spec["qty_step"]),
                        min_qty=float(lot_spec["min_qty"]),
                        max_leverage=(
                            float(lot_spec["max_leverage"])
                            if lot_spec.get("max_leverage") is not None
                            else None
                        ),
                        contract_multiplier=float(
                            lot_spec.get("contract_multiplier", 1.0)
                        ),
                    )
                except (KeyError, TypeError, ValueError):
                    spec = None
            if spec is not None:
                plan = build_trade_plan(
                    grade=score_result.grade,
                    equity_usd=spec.equity_usd,
                    entry_ticks=entry,
                    stop_ticks=stop_ticks,
                    cost_stop_ticks=cost_stop_ticks,
                    tick_size=spec.tick_size,
                    qty_step=spec.qty_step,
                    min_qty=spec.min_qty,
                    max_leverage=spec.max_leverage,
                    contract_multiplier=spec.contract_multiplier,
                    config=config,
                )

        net_rr = (tp2_dist_ticks - cost_tp_ticks) / net_risk_ticks
        tp1_fraction = 0.70 if profile.profile == "2_LEG_70_30" else 0.50
        signal = Signal(
            event_id=event.event_id,
            exchange=event.exchange,
            symbol=event.symbol,
            side=side,
            created_ts=confirmation.ts,
            expires_ts=confirmation.ts + config.entry_ttl_sec,
            entry=int(entry),
            stop_loss=int(stop_loss),
            take_profit=int(take_profit),
            atr=atr,
            atr_pct=atr_pct,
            rvol=rvol,
            impulse_atr=impulse_atr,
            pullback_ratio=pullback_ratio,
            stop_pct=stop_pct,
            spread_pct=spread_pct,
            cost_ticks=int(cost_stop_ticks),
            net_rr=net_rr,
            tp1=int(tp1),
            be_stop=int(be_stop),
            tp1_fraction=tp1_fraction,
            pullback_candles=k,
            score=score_result.score,
            grade=score_result.grade,
            data_coverage=score_result.data_coverage,
            be_trigger=int(be_trigger),
            sl_stage1=int(sl_stage1),
            tp2=int(take_profit),
            cost_stop_ticks=int(cost_stop_ticks),
            cost_tp_ticks=int(cost_tp_ticks),
            total_friction_ticks=int(total_friction_ticks),
            spread_ticks=int(spread_ticks),
            entry_slip_ticks=int(entry_slip_ticks),
            risk_pct=float(profile.risk_pct),
            risk_profile=profile.profile,
            tp1_steps=int(plan.tp1_steps) if plan is not None else 0,
            tp2_steps=int(plan.tp2_steps) if plan is not None else 0,
            runner_steps=int(plan.runner_steps) if plan is not None else 0,
            lot_split_degraded=bool(plan.lot_split_degraded) if plan is not None else False,
            lot_step_distortion=bool(plan.lot_step_distortion) if plan is not None else False,
            spread_pct_raw=spread_pct,
        )
        return Decision(
            status="SIGNAL",
            reason="APC_CONFIRMED",
            signal=signal,
            metrics=metrics,
            score=score_result.score,
            grade=score_result.grade,
            plan=plan,
        )

    return _reject(best_reason, best_metrics)


def check_exit(
    signal: Signal,
    quote: Quote,
    opened_ts: int,
    config: Config = Config(),
    tp1_hit: bool = False,
) -> ExitResult:
    """Check an open APC position against a fresh quote.

    Stop-loss / take-profit fills already include exit slippage, so the returned
    ``exit_price`` is the actual fill price to feed into ``calculate_net_pnl``.
    When ``tp1_hit`` is True the active stop is ``signal.be_stop``.
    """
    if not isinstance(signal, Signal) or not _is_valid_quote(quote):
        return ExitResult(status="ACTIVE")
    if signal.side == "LONG":
        if not tp1_hit:
            if quote.bid <= signal.stop_loss:
                return ExitResult(
                    status="STOP_LOSS",
                    exit_price=signal.stop_loss - config.slippage_ticks,
                )
            if quote.bid >= signal.take_profit:
                return ExitResult(
                    status="TAKE_PROFIT",
                    exit_price=signal.take_profit - config.slippage_ticks,
                )
            if signal.tp1 > 0 and quote.bid >= signal.tp1:
                return ExitResult(
                    status="TP1_PARTIAL",
                    exit_price=signal.tp1 - config.slippage_ticks,
                )
        else:
            if signal.be_stop > 0 and quote.bid <= signal.be_stop:
                return ExitResult(
                    status="BREAKEVEN_STOP",
                    exit_price=signal.be_stop - config.slippage_ticks,
                )
            if quote.bid >= signal.take_profit:
                return ExitResult(
                    status="TAKE_PROFIT",
                    exit_price=signal.take_profit - config.slippage_ticks,
                )
        if quote.ts - opened_ts >= config.max_position_sec:
            return ExitResult(status="TIMEOUT", exit_price=quote.bid - config.slippage_ticks)
    elif signal.side == "SHORT":
        if not tp1_hit:
            if quote.ask >= signal.stop_loss:
                return ExitResult(
                    status="STOP_LOSS",
                    exit_price=signal.stop_loss + config.slippage_ticks,
                )
            if quote.ask <= signal.take_profit:
                return ExitResult(
                    status="TAKE_PROFIT",
                    exit_price=signal.take_profit + config.slippage_ticks,
                )
            if signal.tp1 > 0 and quote.ask <= signal.tp1:
                return ExitResult(
                    status="TP1_PARTIAL",
                    exit_price=signal.tp1 + config.slippage_ticks,
                )
        else:
            if signal.be_stop > 0 and quote.ask >= signal.be_stop:
                return ExitResult(
                    status="BREAKEVEN_STOP",
                    exit_price=signal.be_stop + config.slippage_ticks,
                )
            if quote.ask <= signal.take_profit:
                return ExitResult(
                    status="TAKE_PROFIT",
                    exit_price=signal.take_profit + config.slippage_ticks,
                )
        if quote.ts - opened_ts >= config.max_position_sec:
            return ExitResult(status="TIMEOUT", exit_price=quote.ask + config.slippage_ticks)
    return ExitResult(status="ACTIVE")


def monotonic_stop_ticks(
    side: str,
    current_sl_ticks: int,
    candidate_sl_ticks: int,
) -> int:
    """Never move the protective stop backwards."""
    if side == "LONG":
        return max(int(current_sl_ticks), int(candidate_sl_ticks))
    if side == "SHORT":
        return min(int(current_sl_ticks), int(candidate_sl_ticks))
    raise ValueError("side must be LONG or SHORT")


def _trail_candidate_ticks(
    side: str,
    c_prev1: Optional[Candle],
    c_prev2: Optional[Candle],
    trail_buffer_ticks: int,
    current_bid_ticks: Optional[int],
    current_ask_ticks: Optional[int],
) -> Optional[int]:
    """2-bar closed-candle structural trail candidate, or None when invalid."""
    if c_prev1 is None or c_prev2 is None:
        return None
    if side == "LONG":
        if current_bid_ticks is None:
            return None
        candidate = min(int(c_prev1.low), int(c_prev2.low)) - int(trail_buffer_ticks)
        return candidate if candidate < int(current_bid_ticks) else None
    if side == "SHORT":
        if current_ask_ticks is None:
            return None
        candidate = max(int(c_prev1.high), int(c_prev2.high)) + int(trail_buffer_ticks)
        return candidate if candidate > int(current_ask_ticks) else None
    raise ValueError("side must be LONG or SHORT")


def advance_exit_stage(
    state: "ExitState | ExitStage | str",
    *,
    side: str,
    event: str,
    event_ts_ms: int,
    entry_ticks: int,
    d_ticks: int,
    cost_stop_ticks: int,
    current_sl_ticks: Optional[int] = None,
    sl_active_since_ms: Optional[int] = None,
    stage1_sl_retain_d_ratio: float = 0.35,
    trail_buffer_ticks: int = 0,
    runner_steps: int = 1,
    c_prev1: Optional[Candle] = None,
    c_prev2: Optional[Candle] = None,
    current_bid_ticks: Optional[int] = None,
    current_ask_ticks: Optional[int] = None,
) -> ExitState:
    """Pure, deterministic exit-stage transition for runner.py.

    Events (case-insensitive): ``TP1``/``TP1_FILLED``, ``BE``/``BE_TRIGGER``,
    ``TP2``/``TP2_FILLED``, ``TRAIL``/``TRAIL_UPDATE``. Transitions only move
    forward, and the stop is monotonic in the position's favour. Whenever the
    stop changes, ``sl_active_since_ms`` becomes ``event_ts_ms``.
    """
    if isinstance(state, ExitState):
        current_stage = state.stage
        if current_sl_ticks is None:
            current_sl_ticks = state.sl_ticks
        if sl_active_since_ms is None:
            sl_active_since_ms = state.sl_active_since_ms
    elif isinstance(state, ExitStage):
        current_stage = state
    else:
        current_stage = ExitStage(str(state))
    if current_sl_ticks is None:
        raise ValueError("current_sl_ticks is required when state is not ExitState")
    if side not in ("LONG", "SHORT"):
        raise ValueError("side must be LONG or SHORT")

    since_ms = int(sl_active_since_ms or 0)
    ts_ms = int(event_ts_ms)
    event_key = str(event or "").strip().upper()
    candidate_sl = int(current_sl_ticks)
    target_stage = current_stage

    if event_key in ("TP1", "TP1_FILLED", "TP1_PARTIAL", "STAGE_1_TP1"):
        target_stage = ExitStage.STAGE_1_TP1
        retain = int(round(stage1_sl_retain_d_ratio * int(d_ticks)))
        if side == "LONG":
            candidate_sl = int(entry_ticks) - retain
        else:
            candidate_sl = int(entry_ticks) + retain
    elif event_key in ("BE", "BE_TRIGGER", "BE_TRIGGERED", "STAGE_2_BE"):
        target_stage = ExitStage.STAGE_2_BE
        if side == "LONG":
            candidate_sl = int(entry_ticks) + int(cost_stop_ticks)
        else:
            candidate_sl = int(entry_ticks) - int(cost_stop_ticks)
    elif event_key in ("TP2", "TP2_FILLED", "TAKE_PROFIT", "STAGE_3_RUNNER"):
        target_stage = (
            ExitStage.STAGE_3_RUNNER if int(runner_steps) > 0 else ExitStage.STAGE_2_BE
        )
    elif event_key in ("TRAIL", "TRAIL_UPDATE"):
        if current_stage.order >= ExitStage.STAGE_3_RUNNER.order:
            target_stage = ExitStage.STAGE_3_RUNNER
    else:
        raise ValueError(f"unknown exit event: {event}")

    new_stage = (
        target_stage
        if target_stage.order > current_stage.order
        else current_stage
    )

    # Runner trailing is evaluated only in STAGE_3_RUNNER and only from the two
    # last closed 1m candles. TP2 can enter stage 3 and trail in the same call.
    if new_stage is ExitStage.STAGE_3_RUNNER:
        trail = _trail_candidate_ticks(
            side,
            c_prev1,
            c_prev2,
            trail_buffer_ticks,
            current_bid_ticks,
            current_ask_ticks,
        )
        if trail is not None:
            candidate_sl = trail

    new_sl = monotonic_stop_ticks(side, int(current_sl_ticks), candidate_sl)
    new_since = ts_ms if new_sl != int(current_sl_ticks) else since_ms
    return ExitState(stage=new_stage, sl_ticks=new_sl, sl_active_since_ms=new_since)


# Backwards/alternative names kept for callers and tests.
update_exit_stage = advance_exit_stage
transition_exit_stage = advance_exit_stage


def calculate_net_pnl(
    signal: Signal,
    exit_price: int,
    quantity: float,
    tick_size: float,
    fee_bps_per_side: float,
) -> float:
    """Net PnL in quote currency for an actual fill price (already including
    exit slippage) and fees charged on both sides."""
    d_tick = _as_decimal(tick_size)
    if not d_tick.is_finite() or d_tick <= 0:
        raise ValueError("tick_size must be a positive finite number")
    d_qty = _as_decimal(quantity)
    if not d_qty.is_finite() or d_qty <= 0:
        raise ValueError("quantity must be a positive finite number")
    d_fee_bps = _as_decimal(fee_bps_per_side)
    if not d_fee_bps.is_finite() or d_fee_bps < 0:
        raise ValueError("fee_bps_per_side must be a non-negative finite number")
    if signal.side not in ("LONG", "SHORT"):
        raise ValueError("signal.side must be LONG or SHORT")

    entry_price = ticks_to_price(signal.entry, tick_size)
    exit_fill = ticks_to_price(int(exit_price), tick_size)
    if signal.side == "LONG":
        gross = (exit_fill - entry_price) * d_qty
    else:
        gross = (entry_price - exit_fill) * d_qty
    fee_rate = d_fee_bps / Decimal(10000)
    fees = (entry_price + exit_fill) * d_qty * fee_rate
    return float(gross - fees)


def calculate_blended_pnl(
    signal: Signal,
    *,
    tp1_exit_price: Optional[int],
    final_exit_price: int,
    quantity: float,
    tick_size: float,
    fee_bps_per_side: float,
) -> float:
    """Net PnL for a position that may have taken partial profit at TP1."""
    if tp1_exit_price is None:
        return calculate_net_pnl(
            signal, final_exit_price, quantity, tick_size, fee_bps_per_side
        )
    tp1_quantity = quantity * signal.tp1_fraction
    final_quantity = quantity * (1.0 - signal.tp1_fraction)
    return calculate_net_pnl(
        signal, tp1_exit_price, tp1_quantity, tick_size, fee_bps_per_side
    ) + calculate_net_pnl(
        signal, final_exit_price, final_quantity, tick_size, fee_bps_per_side
    )


__all__ = [
    "APC_VERSION",
    "STRATEGY_VERSION",
    "SIGNAL_MODEL_VERSION",
    "RejectReason",
    "REJECT_STOP_DOMINATED_BY_FRICTION",
    "REJECT_SCORE_BELOW_MIN_EXECUTION",
    "REJECT_STALE_REFERENCE_QUOTE",
    "REJECT_STALE_EXECUTION_QUOTE",
    "REJECT_QUOTE_TIME_SKEW",
    "REJECT_INVALID_REFERENCE_QUOTE",
    "REJECT_INVALID_EXECUTION_QUOTE",
    "REJECT_INVALID_SYMBOL_MAPPING",
    "REJECT_INVALID_PRICE_SCALE",
    "REJECT_VENUE_PRICE_DESYNC",
    "REJECT_REFERENCE_CONTINUITY_BROKEN",
    "Config",
    "Candle",
    "Quote",
    "Event",
    "ScoreResult",
    "EvalMetrics",
    "Signal",
    "Decision",
    "ExitResult",
    "RiskProfile",
    "LotSpec",
    "TradePlan",
    "ExitStage",
    "ExitState",
    "ceil_bps_ticks",
    "compute_entry_and_friction",
    "check_confirmation_candle",
    "allocate_leg_steps",
    "risk_profile_for_grade",
    "build_trade_plan",
    "monotonic_stop_ticks",
    "advance_exit_stage",
    "update_exit_stage",
    "transition_exit_stage",
    "price_to_ticks",
    "ticks_to_price",
    "open_ms_to_close_sec",
    "normalize_direction",
    "calculate_score",
    "calculate_atr",
    "analyze",
    "check_exit",
    "calculate_net_pnl",
    "calculate_blended_pnl",
]
