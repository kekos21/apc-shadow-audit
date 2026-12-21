"""LSR v1.0.0 — Liquidity Sweep Reversal structural signal engine (v1.2.5.2).

Pure mathematical signal kernel (RULE 21, RULE 25):
- Detects failed breakout (sweep of previous 20-bar high/low + reclaim back into
  range with rejection wick, reversal close, and sufficient reversion space to
  range midpoint).
- Never includes the sweep candle in ``previous_high``/``previous_low`` (#151).
- Double sweeps are explicitly rejected as ``LSR_DOUBLE_SWEEP_AMBIGUOUS`` (#156).
"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from decimal import Decimal
from hashlib import sha256
from typing import Optional

from .feature_store import (
    D,
    ceil_ticks,
    decimal_mean,
    median_volume,
    true_ranges,
    validate_history,
)
from .types import (
    Direction,
    ResearchSnapshot,
    SignalStatus,
    StrategyEvaluation,
    StrategyId,
    StructuralSignal,
)

LSR_STRATEGY_VERSION = "1.0.0"


@dataclass(frozen=True, slots=True)
class LSRConfig:
    minimum_history_candles: int = 80
    level_lookback: int = 20
    atr_period: int = 14
    volume_lookback: int = 30
    min_sweep_atr: Decimal = D("0.15")
    max_sweep_atr: Decimal = D("1.20")
    min_reclaim_atr: Decimal = D("0.10")
    min_rejection_wick_ratio: Decimal = D("0.40")
    min_reversal_clv: Decimal = D("0.65")
    min_rvol: Decimal = D("1.30")
    max_sweep_range_atr: Decimal = D("3.00")
    min_range_position_distance_atr: Decimal = D("0.50")
    stop_buffer_atr: Decimal = D("0.20")
    max_entry_deviation_pct: Decimal = D("0.20")
    entry_ttl_sec: int = 20
    max_holding_sec: int = 900
    tp1_net_r: Decimal = D("0.75")
    tp1_fraction: Decimal = D("0.60")
    tp2_net_r: Decimal = D("1.25")
    tp2_fraction: Decimal = D("0.40")
    risk_pct: Decimal = D("0.20")

    def config_hash(self) -> str:
        payload = {k: str(v) for k, v in asdict(self).items()}
        canonical = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        return sha256(canonical).hexdigest()[:16]

    @classmethod
    def for_timeframe(cls, timeframe: str = "1m") -> "LSRConfig":
        """Timeframe-scaled LSR profile (v1.2.5.11, P0-7); 1m defaults remain unchanged."""
        from dataclasses import replace

        from .types import default_entry_ttl_sec, default_max_entry_deviation_pct, normalize_timeframe

        tf = normalize_timeframe(timeframe, default="1m")
        if tf in ("5m", "15m"):
            return replace(
                cls(),
                max_entry_deviation_pct=default_max_entry_deviation_pct(tf),
                entry_ttl_sec=default_entry_ttl_sec(tf),
            )
        return cls()


def evaluate_lsr(
    snapshot: ResearchSnapshot,
    config: LSRConfig = LSRConfig(),
) -> StrategyEvaluation:
    """Evaluate LSR v1.0.0 structural setup on one shared causal ResearchSnapshot."""
    strategy = StrategyId.LSR
    cfg_hash = config.config_hash()
    checks: dict[str, str] = {}

    def reject(
        reason: str,
        *,
        status: SignalStatus = SignalStatus.STRUCTURAL_REJECTED,
    ) -> StrategyEvaluation:
        return StrategyEvaluation(
            strategy_id=strategy,
            status=status,
            reject_reason=reason,
            signal=None,
            independent_checks=tuple(sorted(checks.items())),
            config_hash=cfg_hash,
        )

    candles = snapshot.candles
    if not validate_history(candles, snapshot.decision_ts_ms, config.minimum_history_candles):
        checks["history"] = "FAIL"
        return reject("LSR_INVALID_HISTORY", status=SignalStatus.INSUFFICIENT_DATA)
    checks["history"] = "PASS"

    sweep = candles[-1]
    history = candles[:-1]  # Sweep candle strictly excluded from levels/ATR/volume (#151).

    tr = true_ranges(history)
    if len(tr) < config.atr_period:
        checks["atr"] = "FAIL"
        return reject("LSR_INVALID_HISTORY", status=SignalStatus.INSUFFICIENT_DATA)
    atr = decimal_mean(tr[-config.atr_period :])
    if atr <= 0:
        checks["atr"] = "FAIL"
        return reject("LSR_INVALID_ATR")
    checks["atr"] = "PASS"

    levels = history[-config.level_lookback :]
    previous_high = max(c.high_ticks for c in levels)
    previous_low = min(c.low_ticks for c in levels)
    range_mid = (D(previous_high) + D(previous_low)) / D("2")

    swept_high = sweep.high_ticks > previous_high
    swept_low = sweep.low_ticks < previous_low
    if swept_high and swept_low:
        checks["sweep"] = "FAIL"
        return reject("LSR_DOUBLE_SWEEP_AMBIGUOUS")
    if not swept_high and not swept_low:
        checks["sweep"] = "FAIL"
        return reject("LSR_NO_SWEEP")
    checks["sweep"] = "PASS"

    candle_size = sweep.high_ticks - sweep.low_ticks
    if candle_size <= 0:
        checks["candle_range"] = "FAIL"
        return reject("LSR_ZERO_RANGE_CANDLE")
    checks["candle_range"] = "PASS"

    excessive_ok = D(candle_size) <= config.max_sweep_range_atr * atr
    checks["sweep_range_atr"] = "PASS" if excessive_ok else "FAIL"

    volume_base = median_volume(history[-config.volume_lookback :])
    if volume_base <= 0:
        checks["volume_base"] = "FAIL"
        return reject("LSR_INVALID_VOLUME_BASE", status=SignalStatus.INSUFFICIENT_DATA)
    checks["volume_base"] = "PASS"

    rvol = sweep.volume / volume_base
    rvol_ok = rvol >= config.min_rvol
    checks["rvol"] = "PASS" if rvol_ok else "FAIL"

    stop_buffer = max(1, ceil_ticks(config.stop_buffer_atr * atr))

    if swept_high:
        direction = Direction.SHORT
        sweep_distance = sweep.high_ticks - previous_high
        reclaim_distance = previous_high - sweep.close_ticks
        wick = sweep.high_ticks - max(sweep.open_ticks, sweep.close_ticks)
        clv = D(sweep.high_ticks - sweep.close_ticks) / D(candle_size)
        directional_ok = sweep.close_ticks < sweep.open_ticks
        directional_reject = "LSR_NOT_BEARISH"
        reversion_space = D(sweep.close_ticks) - range_mid
        stop = sweep.high_ticks + stop_buffer
        level = previous_high
    else:
        direction = Direction.LONG
        sweep_distance = previous_low - sweep.low_ticks
        reclaim_distance = sweep.close_ticks - previous_low
        wick = min(sweep.open_ticks, sweep.close_ticks) - sweep.low_ticks
        clv = D(sweep.close_ticks - sweep.low_ticks) / D(candle_size)
        directional_ok = sweep.close_ticks > sweep.open_ticks
        directional_reject = "LSR_NOT_BULLISH"
        reversion_space = range_mid - D(sweep.close_ticks)
        stop = sweep.low_ticks - stop_buffer
        level = previous_low

    sweep_atr = D(sweep_distance) / atr
    reclaim_atr = D(reclaim_distance) / atr
    wick_ratio = D(wick) / D(candle_size)

    checks["directional_candle"] = "PASS" if directional_ok else "FAIL"
    sweep_dist_ok = config.min_sweep_atr <= sweep_atr <= config.max_sweep_atr
    reclaim_ok = reclaim_atr >= config.min_reclaim_atr
    wick_ok = wick_ratio >= config.min_rejection_wick_ratio
    clv_ok = clv >= config.min_reversal_clv
    reversion_ok = reversion_space >= config.min_range_position_distance_atr * atr
    stop_ok = stop > 0

    checks["sweep_distance"] = "PASS" if sweep_dist_ok else "FAIL"
    checks["reclaim"] = "PASS" if reclaim_ok else "FAIL"
    checks["wick_ratio"] = "PASS" if wick_ok else "FAIL"
    checks["clv"] = "PASS" if clv_ok else "FAIL"
    checks["reversion_space"] = "PASS" if reversion_ok else "FAIL"
    checks["stop"] = "PASS" if stop_ok else "FAIL"

    expires_ts_ms = sweep.close_ts_ms + int(config.entry_ttl_sec) * 1000
    ttl_ok = snapshot.decision_ts_ms < expires_ts_ms
    checks["ttl"] = "PASS" if ttl_ok else "FAIL"

    if not excessive_ok:
        return reject("LSR_EXCESSIVE_RANGE")
    if not rvol_ok:
        return reject("LSR_LOW_RVOL")
    if not directional_ok:
        return reject(directional_reject)
    if not sweep_dist_ok:
        return reject("LSR_SWEEP_DISTANCE")
    if not reclaim_ok:
        return reject("LSR_NO_RECLAIM")
    if not wick_ok:
        return reject("LSR_WEAK_REJECTION_WICK")
    if not clv_ok:
        return reject("LSR_WEAK_REVERSAL_CLOSE")
    if not reversion_ok:
        return reject("LSR_REVERSAL_ALREADY_EXTENDED")
    if not stop_ok:
        return reject("LSR_INVALID_STOP")
    if not ttl_ok:
        return reject("LSR_SIGNAL_EXPIRED")

    signal = StructuralSignal(
        strategy_id=strategy,
        strategy_version=LSR_STRATEGY_VERSION,
        symbol=snapshot.symbol,
        direction=direction,
        signal_candle_ts_ms=sweep.close_ts_ms,
        decision_ts_ms=snapshot.decision_ts_ms,
        expires_ts_ms=expires_ts_ms,
        reference_stop_ticks=stop,
        reference_level_ticks=level,
        config_hash=cfg_hash,
        features=(
            ("atr", str(atr)),
            ("sweep_rvol", str(rvol)),
            ("sweep_distance_atr", str(sweep_atr)),
            ("reclaim_distance_atr", str(reclaim_atr)),
            ("rejection_wick_ratio", str(wick_ratio)),
            ("reversal_clv", str(clv)),
            ("range_mid_ticks", str(range_mid)),
            ("previous_high", str(previous_high)),
            ("previous_low", str(previous_low)),
            ("reversion_space_atr", str(reversion_space / atr)),
            ("reversion_space_ticks", str(reversion_space)),
            ("signal_close_ticks", str(sweep.close_ticks)),
        ),
    )
    return StrategyEvaluation(
        strategy_id=strategy,
        status=SignalStatus.STRUCTURAL_SIGNAL,
        reject_reason=None,
        signal=signal,
        independent_checks=tuple(sorted(checks.items())),
        config_hash=cfg_hash,
    )


def check_lsr_target_reachability(
    signal: StructuralSignal,
    *,
    entry_ticks: int,
    tp1_distance_ticks: int,
    tp2_distance_ticks: int,
) -> tuple[bool, Optional[str], Decimal]:
    """Check LSR target geometry: TP1 must fit inside range midpoint, TP2 inside opposite range edge."""
    feats = signal.features_dict()
    range_mid = D(feats["range_mid_ticks"])
    entry_d = D(int(entry_ticks))
    if signal.direction == Direction.SHORT:
        available_to_mid = entry_d - range_mid
        opp_raw = feats.get("previous_low")
        available_to_edge = (entry_d - D(opp_raw)) if opp_raw is not None else available_to_mid
    else:
        available_to_mid = range_mid - entry_d
        opp_raw = feats.get("previous_high")
        available_to_edge = (D(opp_raw) - entry_d) if opp_raw is not None else available_to_mid

    if available_to_mid < D(int(tp1_distance_ticks)):
        return False, "LSR_INSUFFICIENT_REVERSION_SPACE", available_to_mid
    if available_to_edge < D(int(tp2_distance_ticks)):
        return False, "LSR_TP2_BEYOND_RANGE_EDGE", available_to_edge
    return True, None, available_to_edge


__all__ = [
    "LSR_STRATEGY_VERSION",
    "LSRConfig",
    "evaluate_lsr",
    "check_lsr_target_reachability",
]
