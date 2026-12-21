"""Shared causal candle math & Market Regime classification (v1.2.5.1, RULE 23 & 27).

All math uses Decimal and integer ticks. Regime classification uses strictly
past closed candles (never future price action).
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, ROUND_CEILING
from statistics import median
from typing import Optional, Sequence

from .types import SUPPORTED_BAR_INTERVALS_MS, ClosedCandle

D = Decimal


def ceil_ticks(value: Decimal) -> int:
    if not isinstance(value, Decimal):
        value = Decimal(str(value))
    if not value.is_finite():
        raise ValueError("Non-finite tick value")
    return int(value.to_integral_value(rounding=ROUND_CEILING))


def validate_history(
    candles: tuple[ClosedCandle, ...],
    decision_ts_ms: int,
    minimum_length: int,
    *,
    expected_interval_ms: Optional[int] = None,
) -> bool:
    """Verify causal completeness, uniform timeframe, and contiguity of closed candles (#162, #163)."""
    if len(candles) < int(minimum_length):
        return False
    d_ts = int(decision_ts_ms)
    interval_ms = (
        int(expected_interval_ms)
        if expected_interval_ms is not None
        else (candles[0].close_ts_ms - candles[0].open_ts_ms)
    )
    if interval_ms not in SUPPORTED_BAR_INTERVALS_MS:
        return False
    for index, candle in enumerate(candles):
        if candle.close_ts_ms > d_ts:
            return False
        if candle.available_ts_ms > d_ts:
            return False
        if (candle.close_ts_ms - candle.open_ts_ms) != interval_ms:
            return False
        if index == 0:
            continue
        previous = candles[index - 1]
        if previous.close_ts_ms != candle.open_ts_ms:
            return False
    return True


def true_ranges(candles: tuple[ClosedCandle, ...]) -> tuple[int, ...]:
    """Compute True Range in integer ticks over contiguous closed candles."""
    values: list[int] = []
    for previous, current in zip(candles, candles[1:]):
        values.append(
            max(
                current.high_ticks - current.low_ticks,
                abs(current.high_ticks - previous.close_ticks),
                abs(current.low_ticks - previous.close_ticks),
            )
        )
    return tuple(values)


def decimal_mean(values: Sequence[int | Decimal]) -> Decimal:
    if not values:
        raise ValueError("Empty sample")
    total = sum((v if isinstance(v, Decimal) else D(v) for v in values), D("0"))
    return total / D(len(values))


def median_volume(candles: tuple[ClosedCandle, ...]) -> Decimal:
    if not candles:
        raise ValueError("Empty volume history")
    return D(median(candle.volume for candle in candles))


def efficiency_ratio(
    closes: tuple[int, ...],
    period: int = 20,
) -> Optional[Decimal]:
    """Causal directional Efficiency Ratio over last ``period`` closed intervals (Audit §20)."""
    if type(period) is not int or period < 2:
        raise ValueError("Invalid period")
    if len(closes) < period + 1:
        return None
    values = closes[-(period + 1) :]
    if any(type(v) is not int or v <= 0 for v in values):
        raise ValueError("Invalid close price")
    displacement = abs(values[-1] - values[0])
    total_path = sum(
        abs(current - previous) for previous, current in zip(values, values[1:])
    )
    if total_path <= 0:
        return None
    return D(displacement) / D(total_path)


@dataclass(frozen=True, slots=True)
class MarketRegimeSnapshot:
    efficiency_ratio: Optional[Decimal]
    direction_regime: str  # RANGE | MIXED | TREND_UP | TREND_DOWN | UNKNOWN
    volatility_regime: str  # LOW_VOLATILITY | NORMAL_VOLATILITY | HIGH_VOLATILITY | SHOCK | UNKNOWN
    atr_pct: Optional[Decimal]


def classify_market_regime(
    candles: tuple[ClosedCandle, ...],
    *,
    decision_ts_ms: int,
    er_period: int = 20,
    atr_period: int = 14,
    baseline_window: int = 60,
) -> MarketRegimeSnapshot:
    """Classify directional and volatility regime strictly causally from past closed candles."""
    valid_candles = tuple(
        c for c in candles if c.close_ts_ms <= int(decision_ts_ms) and c.available_ts_ms <= int(decision_ts_ms)
    )
    closes = tuple(c.close_ticks for c in valid_candles)
    er = efficiency_ratio(closes, period=er_period) if len(closes) >= er_period + 1 else None

    if er is None:
        dir_regime = "UNKNOWN"
    elif er < D("0.25"):
        dir_regime = "RANGE"
    elif er <= D("0.50"):
        dir_regime = "MIXED"
    else:
        net_delta = closes[-1] - closes[-(er_period + 1)]
        dir_regime = "TREND_UP" if net_delta >= 0 else "TREND_DOWN"

    atr_pct: Optional[Decimal] = None
    vol_regime = "UNKNOWN"
    if len(valid_candles) >= atr_period + 2:
        trs = true_ranges(valid_candles)
        if len(trs) >= atr_period:
            cur_atr = decimal_mean(trs[-atr_period:])
            last_close = valid_candles[-1].close_ticks
            if last_close > 0:
                atr_pct = (cur_atr / D(last_close)) * D("100")
            # Causal historical volatility percentiles strictly from past bars before current.
            hist_trs = trs[-min(len(trs), baseline_window + atr_period) : -atr_period]
            if len(hist_trs) >= 10:
                sorted_hist = sorted(hist_trs)
                n = len(sorted_hist)
                p25 = D(sorted_hist[int(0.25 * (n - 1))])
                p75 = D(sorted_hist[int(0.75 * (n - 1))])
                p95 = D(sorted_hist[int(0.95 * (n - 1))])
                if p95 > 0 and cur_atr > p95 * D("1.5"):
                    vol_regime = "SHOCK"
                elif cur_atr >= p75:
                    vol_regime = "HIGH_VOLATILITY"
                elif cur_atr <= p25:
                    vol_regime = "LOW_VOLATILITY"
                else:
                    vol_regime = "NORMAL_VOLATILITY"
            elif atr_pct is not None:
                if atr_pct >= D("2.5"):
                    vol_regime = "SHOCK"
                elif atr_pct >= D("1.2"):
                    vol_regime = "HIGH_VOLATILITY"
                elif atr_pct <= D("0.3"):
                    vol_regime = "LOW_VOLATILITY"
                else:
                    vol_regime = "NORMAL_VOLATILITY"

    return MarketRegimeSnapshot(
        efficiency_ratio=er,
        direction_regime=dir_regime,
        volatility_regime=vol_regime,
        atr_pct=atr_pct,
    )


__all__ = [
    "D",
    "ceil_ticks",
    "validate_history",
    "true_ranges",
    "decimal_mean",
    "median_volume",
    "efficiency_ratio",
    "MarketRegimeSnapshot",
    "classify_market_regime",
]
