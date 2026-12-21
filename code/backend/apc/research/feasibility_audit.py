"""P0-5 Mathematical & Economic Feasibility Audit for VEB and LSR (v1.2.5.2).

Checks whether starting thresholds of VEB v1.0.0 and LSR v1.0.0 are jointly
satisfiable and economically feasible on closed historical/synthetic candles
WITHOUT automatically tuning or overfitting parameters.
"""

from __future__ import annotations

import statistics
from decimal import Decimal
from typing import Any, Mapping, Sequence

from .feature_store import D, ceil_ticks
from .lsr import LSRConfig, check_lsr_target_reachability, evaluate_lsr
from .types import ClosedCandle, ResearchSnapshot, SignalStatus
from .veb import VEBConfig, check_veb_stop_economics, evaluate_veb


def run_economic_feasibility_audit(
    candles_by_symbol: Mapping[str, Sequence[ClosedCandle]],
    *,
    reference_exchange: str = "binance",
    veb_config: VEBConfig = VEBConfig(),
    lsr_config: LSRConfig = LSRConfig(),
    taker_fee_bps: Decimal = D("5"),
    maker_fee_bps: Decimal = D("2"),
    stop_slippage_bps: Decimal = D("8"),
    min_stop_to_friction_ratio: Decimal = D("4.0"),
) -> dict[str, Any]:
    """Run rolling P0-5 geometry & economics check for VEB and LSR."""
    min_len = max(veb_config.minimum_history_candles, lsr_config.minimum_history_candles)
    total_candles_checked = 0
    unique_symbols = len(candles_by_symbol)
    symbol_minutes_total = 0

    veb_stats = {
        "primary_opportunities": 0,
        "structural_signals": 0,
        "feasible_stops": 0,
        "economically_impossible": 0,
        "sl_pcts": [],
        "target_pcts": [],
        "reject_counts": {},
    }
    lsr_stats = {
        "primary_opportunities": 0,
        "structural_signals": 0,
        "feasible_stops": 0,
        "economically_impossible": 0,
        "sl_pcts": [],
        "target_pcts": [],
        "reject_counts": {},
    }

    seq_id = 0
    for symbol, raw_candles in candles_by_symbol.items():
        candles = tuple(raw_candles)
        if len(candles) < min_len:
            continue
        symbol_minutes_total += max(0, len(candles) - min_len + 1)
        for end_idx in range(min_len, len(candles) + 1):
            window = candles[end_idx - min_len : end_idx]
            last = window[-1]
            seq_id += 1
            total_candles_checked += 1
            snap = ResearchSnapshot(
                symbol=symbol,
                reference_exchange=reference_exchange,
                decision_ts_ms=last.available_ts_ms + 50,
                decision_sequence_id=seq_id,
                candles=window,
            )

            # VEB check
            v_eval = evaluate_veb(snap, veb_config)
            v_checks = v_eval.checks_dict()
            if v_checks.get("compression") == "PASS":
                veb_stats["primary_opportunities"] += 1
            if v_eval.status == SignalStatus.STRUCTURAL_SIGNAL and v_eval.signal is not None:
                veb_stats["structural_signals"] += 1
                entry = last.close_ticks
                stop = v_eval.signal.reference_stop_ticks
                ok, reason, d_ticks, stop_cost = check_veb_stop_economics(
                    entry_ticks=entry,
                    stop_ticks=stop,
                    taker_fee_bps=taker_fee_bps,
                    stop_slippage_bps=stop_slippage_bps,
                    min_stop_to_friction_ratio=min_stop_to_friction_ratio,
                )
                sl_pct = float((D(d_ticks) / D(entry)) * D("100"))
                veb_stats["sl_pcts"].append(sl_pct)
                net_risk = d_ticks + stop_cost
                tp_cost = ceil_ticks(D(entry) * (taker_fee_bps + maker_fee_bps) / D("10000"))
                tp2_dist = ceil_ticks(veb_config.tp2_net_r * D(net_risk) + D(tp_cost))
                veb_stats["target_pcts"].append(float((D(tp2_dist) / D(entry)) * D("100")))
                if ok:
                    veb_stats["feasible_stops"] += 1
                else:
                    veb_stats["economically_impossible"] += 1
                    veb_stats["reject_counts"][reason or "ECON"] = (
                        veb_stats["reject_counts"].get(reason or "ECON", 0) + 1
                    )
            elif v_eval.reject_reason:
                veb_stats["reject_counts"][v_eval.reject_reason] = (
                    veb_stats["reject_counts"].get(v_eval.reject_reason, 0) + 1
                )

            # LSR check
            l_eval = evaluate_lsr(snap, lsr_config)
            l_checks = l_eval.checks_dict()
            if l_checks.get("sweep") == "PASS":
                lsr_stats["primary_opportunities"] += 1
            if l_eval.status == SignalStatus.STRUCTURAL_SIGNAL and l_eval.signal is not None:
                lsr_stats["structural_signals"] += 1
                entry = last.close_ticks
                stop = l_eval.signal.reference_stop_ticks
                ok_stop, reason_stop, d_ticks, stop_cost = check_veb_stop_economics(
                    entry_ticks=entry,
                    stop_ticks=stop,
                    taker_fee_bps=taker_fee_bps,
                    stop_slippage_bps=stop_slippage_bps,
                    min_stop_to_friction_ratio=min_stop_to_friction_ratio,
                )
                sl_pct = float((D(d_ticks) / D(entry)) * D("100"))
                lsr_stats["sl_pcts"].append(sl_pct)
                net_risk = d_ticks + stop_cost
                tp_cost = ceil_ticks(D(entry) * (taker_fee_bps + maker_fee_bps) / D("10000"))
                tp1_dist = ceil_ticks(lsr_config.tp1_net_r * D(net_risk) + D(tp_cost))
                tp2_dist = ceil_ticks(lsr_config.tp2_net_r * D(net_risk) + D(tp_cost))
                ok_reach, reason_reach, avail_ticks = check_lsr_target_reachability(
                    l_eval.signal,
                    entry_ticks=entry,
                    tp1_distance_ticks=tp1_dist,
                    tp2_distance_ticks=tp2_dist,
                )
                lsr_stats["target_pcts"].append(float((avail_ticks / D(entry)) * D("100")))
                if ok_stop and ok_reach:
                    lsr_stats["feasible_stops"] += 1
                else:
                    lsr_stats["economically_impossible"] += 1
                    rk = reason_reach if not ok_reach else (reason_stop or "ECON")
                    lsr_stats["reject_counts"][rk] = lsr_stats["reject_counts"].get(rk, 0) + 1
            elif l_eval.reject_reason:
                lsr_stats["reject_counts"][l_eval.reject_reason] = (
                    lsr_stats["reject_counts"].get(l_eval.reject_reason, 0) + 1
                )

    symbol_days = symbol_minutes_total / 1440.0 if symbol_minutes_total > 0 else 0.0

    def _pack(st: dict[str, Any]) -> dict[str, Any]:
        return {
            "candles_checked": total_candles_checked,
            "unique_symbols": unique_symbols,
            "primary_opportunities": st["primary_opportunities"],
            "structural_signals": st["structural_signals"],
            "median_structural_sl_pct": round(statistics.median(st["sl_pcts"]), 4)
            if st["sl_pcts"]
            else None,
            "median_available_target_pct": round(statistics.median(st["target_pcts"]), 4)
            if st["target_pcts"]
            else None,
            "feasible_stops": st["feasible_stops"],
            "economically_impossible": st["economically_impossible"],
            "signals_per_symbol_per_day": round(st["structural_signals"] / symbol_days, 4)
            if symbol_days > 0
            else None,
            "reject_counts": dict(st["reject_counts"]),
        }

    return {
        "mode": "SCENARIO_GEOMETRY_FEASIBILITY_ONLY",
        "disclaimer": "Geometry feasibility check on closed candles; not proof of executable profitability.",
        "VEB": _pack(veb_stats),
        "LSR": _pack(lsr_stats),
    }


__all__ = ["run_economic_feasibility_audit"]
