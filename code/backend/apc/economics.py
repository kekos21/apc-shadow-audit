"""Exact tick-based friction economics and stop-loss feasibility interval (APC v1.2.4).

Pure standard-library calculations in ``Decimal`` and integer ``ticks`` (RULE 09, RULE 14,
RULE 15). These functions provide exact diagnostic observability without altering the
frozen ``BASELINE`` trading rules (RULE 05).
"""
from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
from typing import Optional

D = Decimal
BPS = D("10000")
PCT = D("100")

NO_FEASIBLE_STOP_INTERVAL = "NO_FEASIBLE_STOP_INTERVAL"


def _to_dec(value: Decimal | int | float | str) -> Decimal:
    if isinstance(value, Decimal):
        return value
    if isinstance(value, bool):
        raise ValueError("INVALID_DECIMAL_BOOL")
    if isinstance(value, int):
        return D(value)
    return D(str(value))


def ceil_int(value: Decimal) -> int:
    return int(value.to_integral_value(rounding=ROUND_CEILING))


def floor_int(value: Decimal) -> int:
    return int(value.to_integral_value(rounding=ROUND_FLOOR))


def ceil_bps_ticks(price_ticks: int, bps: Decimal | float | int | str) -> int:
    if isinstance(price_ticks, bool) or int(price_ticks) <= 0:
        raise ValueError("INVALID_PRICE")
    bps_dec = _to_dec(bps)
    if not bps_dec.is_finite() or bps_dec < 0:
        raise ValueError("INVALID_BPS")
    return ceil_int(D(int(price_ticks)) * bps_dec / BPS)


@dataclass(frozen=True, slots=True)
class FrictionMetrics:
    spread_ticks: int
    entry_slip_ticks: int
    stop_cost_ticks: int
    tp_cost_ticks: int
    total_friction_ticks: int
    min_stop_config_ticks: int
    min_stop_friction_ticks: int
    effective_min_stop_ticks: int
    effective_min_stop_pct: Decimal
    actual_stop_to_friction: Optional[Decimal]
    stop_cost_share_pct: Decimal


def calculate_friction_metrics(
    *,
    entry_ticks: int,
    bid_ticks: int,
    ask_ticks: int,
    entry_slip_ticks: int,
    structural_stop_ticks: int,
    min_stop_pct: Decimal | float | int | str,
    friction_ratio: Decimal | float | int | str,
    taker_fee_bps: Decimal | float | int | str,
    maker_fee_bps: Decimal | float | int | str,
    stop_slip_bps: Decimal | float | int | str,
    allow_zero_spread: bool = False,
) -> FrictionMetrics:
    """Compute exact tick-quantized effective minimum stop and friction shares."""
    if isinstance(entry_ticks, bool) or int(entry_ticks) <= 0:
        raise ValueError("INVALID_ENTRY")
    if isinstance(bid_ticks, bool) or isinstance(ask_ticks, bool):
        raise ValueError("INVALID_BOOK")
    if int(bid_ticks) <= 0 or (
        int(ask_ticks) < int(bid_ticks)
        if allow_zero_spread
        else int(ask_ticks) <= int(bid_ticks)
    ):
        raise ValueError("INVALID_BOOK")
    if isinstance(entry_slip_ticks, bool) or int(entry_slip_ticks) < 0:
        raise ValueError("INVALID_ENTRY_SLIP")
    if isinstance(structural_stop_ticks, bool) or int(structural_stop_ticks) <= 0:
        raise ValueError("INVALID_STOP_DISTANCE")

    min_stop_pct_dec = _to_dec(min_stop_pct)
    friction_ratio_dec = _to_dec(friction_ratio)
    taker_dec = _to_dec(taker_fee_bps)
    maker_dec = _to_dec(maker_fee_bps)
    stop_slip_dec = _to_dec(stop_slip_bps)

    for val in (
        min_stop_pct_dec,
        friction_ratio_dec,
        taker_dec,
        maker_dec,
        stop_slip_dec,
    ):
        if not val.is_finite() or val < 0:
            raise ValueError("INVALID_ECONOMICS_CONFIG")

    entry_t = int(entry_ticks)
    spread = int(ask_ticks) - int(bid_ticks)
    slip_t = int(entry_slip_ticks)
    stop_t = int(structural_stop_ticks)

    stop_cost = ceil_bps_ticks(entry_t, taker_dec * D("2") + stop_slip_dec)
    tp_cost = ceil_bps_ticks(entry_t, taker_dec + maker_dec)
    friction = spread + slip_t + stop_cost

    min_by_pct = ceil_int(D(entry_t) * min_stop_pct_dec / PCT)
    min_by_friction = ceil_int(D(friction) * friction_ratio_dec)
    effective_min = max(min_by_pct, min_by_friction)
    effective_min_pct = D(effective_min) / D(entry_t) * PCT
    net_risk = stop_t + stop_cost

    return FrictionMetrics(
        spread_ticks=spread,
        entry_slip_ticks=slip_t,
        stop_cost_ticks=stop_cost,
        tp_cost_ticks=tp_cost,
        total_friction_ticks=friction,
        min_stop_config_ticks=min_by_pct,
        min_stop_friction_ticks=min_by_friction,
        effective_min_stop_ticks=effective_min,
        effective_min_stop_pct=effective_min_pct,
        actual_stop_to_friction=(
            D(stop_t) / D(friction) if friction > 0 else None
        ),
        stop_cost_share_pct=(
            D(stop_cost) / D(net_risk) * PCT if net_risk > 0 else D("0")
        ),
    )


@dataclass(frozen=True, slots=True)
class StopFeasibility:
    min_stop_ticks: int
    max_stop_ticks: int
    max_stop_by_target_ticks: int
    feasible: bool
    feasible_width_ticks: int
    effective_max_stop_pct: Optional[Decimal] = None
    max_stop_by_target_pct: Optional[Decimal] = None
    diagnostic_code: Optional[str] = None


def _tp2_distance_ticks(
    stop_ticks: int,
    *,
    stop_cost_ticks: int,
    tp_cost_ticks: int,
    tp2_r_dec: Decimal,
) -> int:
    net_risk = D(int(stop_ticks) + int(stop_cost_ticks))
    return ceil_int(tp2_r_dec * net_risk) + int(tp_cost_ticks)


def calculate_stop_feasibility(
    *,
    effective_min_stop_ticks: int,
    configured_max_stop_ticks: int,
    max_reachable_tp_ticks: int,
    stop_cost_ticks: int,
    tp_cost_ticks: int,
    tp2_r: Decimal | float | int | str,
    entry_ticks: Optional[int] = None,
) -> StopFeasibility:
    """Verify compatibility between minimum friction/config SL and TP2 reachability.

    Explicitly checks boundary ``D_max`` and ``D_max + 1`` against the exact ceiling
    TP2 formula ``ceil(tp2_r * (D + cost_stop)) + cost_tp <= max_reachable_tp_ticks``
    so fractional ``tp2_r`` values never suffer from off-by-one tick drift.
    """
    tp2_r_dec = _to_dec(tp2_r)
    if not tp2_r_dec.is_finite() or tp2_r_dec <= 0:
        raise ValueError("INVALID_TP2_R")

    int_inputs = (
        effective_min_stop_ticks,
        configured_max_stop_ticks,
        max_reachable_tp_ticks,
        stop_cost_ticks,
        tp_cost_ticks,
    )
    if any(isinstance(v, bool) or int(v) < 0 for v in int_inputs):
        raise ValueError("INVALID_TICK_INPUT")
    if entry_ticks is not None and (isinstance(entry_ticks, bool) or int(entry_ticks) <= 0):
        raise ValueError("INVALID_ENTRY")

    eff_min = int(effective_min_stop_ticks)
    cfg_max = int(configured_max_stop_ticks)
    max_tp = int(max_reachable_tp_ticks)
    c_stop = int(stop_cost_ticks)
    c_tp = int(tp_cost_ticks)

    approx_max = floor_int((D(max_tp - c_tp) / tp2_r_dec) - D(c_stop))
    max_by_target = approx_max
    # Direct verification of D_max and D_max + 1 with the exact ceiling target formula.
    while (
        max_by_target + 1 >= 0
        and _tp2_distance_ticks(
            max_by_target + 1,
            stop_cost_ticks=c_stop,
            tp_cost_ticks=c_tp,
            tp2_r_dec=tp2_r_dec,
        )
        <= max_tp
    ):
        max_by_target += 1
    while (
        max_by_target >= 0
        and _tp2_distance_ticks(
            max_by_target,
            stop_cost_ticks=c_stop,
            tp_cost_ticks=c_tp,
            tp2_r_dec=tp2_r_dec,
        )
        > max_tp
    ):
        max_by_target -= 1

    max_effective = min(cfg_max, max_by_target)
    feasible = eff_min <= max_effective and max_effective >= 1

    eff_max_pct: Optional[Decimal] = None
    target_max_pct: Optional[Decimal] = None
    if entry_ticks is not None:
        entry_dec = D(int(entry_ticks))
        eff_max_pct = D(max(0, max_effective)) / entry_dec * PCT
        target_max_pct = D(max(0, max_by_target)) / entry_dec * PCT

    return StopFeasibility(
        min_stop_ticks=eff_min,
        max_stop_ticks=max_effective,
        max_stop_by_target_ticks=max_by_target,
        feasible=feasible,
        feasible_width_ticks=(max_effective - eff_min + 1) if feasible else 0,
        effective_max_stop_pct=eff_max_pct,
        max_stop_by_target_pct=target_max_pct,
        diagnostic_code=None if feasible else NO_FEASIBLE_STOP_INTERVAL,
    )


__all__ = [
    "BPS",
    "FrictionMetrics",
    "NO_FEASIBLE_STOP_INTERVAL",
    "PCT",
    "StopFeasibility",
    "calculate_friction_metrics",
    "calculate_stop_feasibility",
    "ceil_bps_ticks",
    "ceil_int",
    "floor_int",
]
