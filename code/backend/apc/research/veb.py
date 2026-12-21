"""VEB v1.0.0 — Volatility Expansion Breakout structural signal engine (v1.2.5.2).

Pure mathematical signal kernel (RULE 21, RULE 25):
- Never opens trades, touches exchanges, modifies balances, or reads APC filters.
- Uses strictly closed 1m candles (Decimal + integer ticks); never includes the
  breakout candle inside range, ATR, or volume baseline (#142-#144).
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

VEB_STRATEGY_VERSION = "1.0.0"


@dataclass(frozen=True, slots=True)
class VEBConfig:
    minimum_history_candles: int = 80
    range_lookback: int = 15
    atr_fast_period: int = 5
    atr_base_period: int = 30
    volume_lookback: int = 30
    max_compression_ratio: Decimal = D("0.80")
    min_range_width_pct: Decimal = D("0.35")
    max_range_width_pct: Decimal = D("2.50")
    max_range_width_atr: Decimal = D("5.0")
    min_breakout_rvol: Decimal = D("1.50")
    min_breakout_body_ratio: Decimal = D("0.55")
    min_breakout_body_atr: Decimal = D("0.70")
    max_breakout_body_atr: Decimal = D("2.80")
    min_breakout_clv: Decimal = D("0.75")
    breakout_buffer_atr: Decimal = D("0.10")
    max_breakout_extension_atr: Decimal = D("0.90")
    stop_atr_multiplier: Decimal = D("1.25")
    max_entry_deviation_pct: Decimal = D("0.20")
    entry_ttl_sec: int = 20
    max_holding_sec: int = 1200
    tp1_net_r: Decimal = D("0.90")
    tp1_fraction: Decimal = D("0.50")
    tp2_net_r: Decimal = D("1.80")
    tp2_fraction: Decimal = D("0.50")
    risk_pct: Decimal = D("0.20")

    def config_hash(self) -> str:
        payload = {k: str(v) for k, v in asdict(self).items()}
        canonical = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        return sha256(canonical).hexdigest()[:16]

    @classmethod
    def for_timeframe(cls, timeframe: str = "1m") -> "VEBConfig":
        """Timeframe-scaled VEB profile (v1.2.5.11, P0-7); 1m defaults remain unchanged."""
        from dataclasses import replace

        from .types import default_entry_ttl_sec, default_max_entry_deviation_pct, normalize_timeframe

        tf = normalize_timeframe(timeframe, default="1m")
        if tf == "15m":
            return replace(
                cls(),
                max_range_width_pct=D("6.50"),
                max_entry_deviation_pct=default_max_entry_deviation_pct(tf),
                entry_ttl_sec=default_entry_ttl_sec(tf),
            )
        if tf == "5m":
            return replace(
                cls(),
                max_range_width_pct=D("4.00"),
                max_entry_deviation_pct=default_max_entry_deviation_pct(tf),
                entry_ttl_sec=default_entry_ttl_sec(tf),
            )
        return cls()


def evaluate_veb(
    snapshot: ResearchSnapshot,
    config: VEBConfig = VEBConfig(),
) -> StrategyEvaluation:
    """Evaluate VEB v1.0.0 structural setup on one shared causal ResearchSnapshot."""
    strategy = StrategyId.VEB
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
        return reject("VEB_INVALID_HISTORY", status=SignalStatus.INSUFFICIENT_DATA)
    checks["history"] = "PASS"

    breakout = candles[-1]
    history = candles[:-1]  # Strictly excludes breakout candle (#142, #143, #144).

    tr = true_ranges(history)
    needed_tr = config.atr_fast_period + config.atr_base_period
    if len(tr) < needed_tr:
        checks["atr"] = "FAIL"
        return reject("VEB_INVALID_HISTORY", status=SignalStatus.INSUFFICIENT_DATA)

    fast_atr = decimal_mean(tr[-config.atr_fast_period :])
    base_atr = decimal_mean(tr[-needed_tr : -config.atr_fast_period])
    if fast_atr <= 0 or base_atr <= 0:
        checks["atr"] = "FAIL"
        return reject("VEB_INVALID_ATR")
    checks["atr"] = "PASS"

    compression = fast_atr / base_atr
    compression_ok = compression <= config.max_compression_ratio
    checks["compression"] = "PASS" if compression_ok else "FAIL"

    price_range = history[-config.range_lookback :]
    upper = max(c.high_ticks for c in price_range)
    lower = min(c.low_ticks for c in price_range)
    width = upper - lower
    midpoint = (D(upper) + D(lower)) / D("2")
    if midpoint <= 0 or width <= 0:
        checks["range_valid"] = "FAIL"
        return reject("VEB_INVALID_RANGE")
    checks["range_valid"] = "PASS"

    width_pct = (D(width) * D("100")) / midpoint
    range_width_ok = config.min_range_width_pct <= width_pct <= config.max_range_width_pct
    checks["range_width_pct"] = "PASS" if range_width_ok else "FAIL"

    range_atr_ok = D(width) <= config.max_range_width_atr * base_atr
    checks["range_width_atr"] = "PASS" if range_atr_ok else "FAIL"

    volume_base = median_volume(history[-config.volume_lookback :])
    if volume_base <= 0:
        checks["volume_base"] = "FAIL"
        return reject("VEB_INVALID_VOLUME_BASE", status=SignalStatus.INSUFFICIENT_DATA)
    checks["volume_base"] = "PASS"

    rvol = breakout.volume / volume_base
    rvol_ok = rvol >= config.min_breakout_rvol
    checks["rvol"] = "PASS" if rvol_ok else "FAIL"

    candle_size = breakout.high_ticks - breakout.low_ticks
    if candle_size <= 0:
        checks["candle_range"] = "FAIL"
        return reject("VEB_ZERO_RANGE_CANDLE")
    checks["candle_range"] = "PASS"

    body = abs(breakout.close_ticks - breakout.open_ticks)
    body_ratio = D(body) / D(candle_size)
    body_atr = D(body) / fast_atr
    body_ratio_ok = body_ratio >= config.min_breakout_body_ratio
    body_atr_ok = config.min_breakout_body_atr <= body_atr <= config.max_breakout_body_atr
    checks["body_ratio"] = "PASS" if body_ratio_ok else "FAIL"
    checks["body_atr"] = "PASS" if body_atr_ok else "FAIL"

    breakout_buffer = max(1, ceil_ticks(config.breakout_buffer_atr * fast_atr))
    stop_buffer = max(1, ceil_ticks(config.stop_atr_multiplier * fast_atr))

    direction: Optional[Direction] = None
    extension = 0
    clv = D("0")
    stop = 0
    level = 0
    if breakout.close_ticks >= upper + breakout_buffer and breakout.close_ticks > breakout.open_ticks:
        direction = Direction.LONG
        extension = breakout.close_ticks - upper
        clv = D(breakout.close_ticks - breakout.low_ticks) / D(candle_size)
        stop = upper - stop_buffer
        level = upper
    elif breakout.close_ticks <= lower - breakout_buffer and breakout.close_ticks < breakout.open_ticks:
        direction = Direction.SHORT
        extension = lower - breakout.close_ticks
        clv = D(breakout.high_ticks - breakout.close_ticks) / D(candle_size)
        stop = lower + stop_buffer
        level = lower

    checks["breakout"] = "PASS" if direction is not None else "FAIL"
    clv_ok = direction is not None and clv >= config.min_breakout_clv
    ext_ok = direction is not None and D(extension) <= config.max_breakout_extension_atr * fast_atr
    if direction is not None:
        checks["clv"] = "PASS" if clv_ok else "FAIL"
        checks["extension"] = "PASS" if ext_ok else "FAIL"
        checks["stop"] = "PASS" if stop > 0 else "FAIL"

    expires_ts_ms = breakout.close_ts_ms + int(config.entry_ttl_sec) * 1000
    ttl_ok = snapshot.decision_ts_ms < expires_ts_ms
    checks["ttl"] = "PASS" if ttl_ok else "FAIL"

    # Canonical rejection priority matching the approved reference implementation.
    if not compression_ok:
        return reject("VEB_NO_COMPRESSION")
    if not range_width_ok:
        return reject("VEB_RANGE_WIDTH")
    if not range_atr_ok:
        return reject("VEB_RANGE_TOO_WIDE_ATR")
    if not rvol_ok:
        return reject("VEB_LOW_RVOL")
    if not body_ratio_ok:
        return reject("VEB_WEAK_BODY_RATIO")
    if not body_atr_ok:
        return reject("VEB_BODY_ATR")
    if direction is None:
        return reject("VEB_NO_BREAKOUT")
    if not clv_ok:
        return reject("VEB_WEAK_CLOSE")
    if not ext_ok:
        return reject("VEB_OVEREXTENDED")
    if stop <= 0:
        return reject("VEB_INVALID_STOP")
    if not ttl_ok:
        return reject("VEB_SIGNAL_EXPIRED")

    signal = StructuralSignal(
        strategy_id=strategy,
        strategy_version=VEB_STRATEGY_VERSION,
        symbol=snapshot.symbol,
        direction=direction,
        signal_candle_ts_ms=breakout.close_ts_ms,
        decision_ts_ms=snapshot.decision_ts_ms,
        expires_ts_ms=expires_ts_ms,
        reference_stop_ticks=stop,
        reference_level_ticks=level,
        config_hash=cfg_hash,
        features=(
            ("compression_ratio", str(compression)),
            ("atr_fast", str(fast_atr)),
            ("atr_base", str(base_atr)),
            ("breakout_rvol", str(rvol)),
            ("range_width_pct", str(width_pct)),
            ("range_width_atr", str(D(width) / base_atr)),
            ("range_high_ticks", str(upper)),
            ("range_low_ticks", str(lower)),
            ("breakout_body_ratio", str(body_ratio)),
            ("breakout_body_atr", str(body_atr)),
            ("breakout_clv", str(clv)),
            ("breakout_extension_atr", str(D(extension) / fast_atr)),
            ("extension_ticks", str(extension)),
            ("signal_close_ticks", str(breakout.close_ticks)),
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


def check_veb_pre_entry_invalidation(
    signal: StructuralSignal,
    *,
    current_bid_ticks: int,
    current_ask_ticks: int,
) -> Optional[str]:
    """Reject if price already returned back inside the broken range before entry (#149)."""
    if signal.direction == Direction.LONG:
        if int(current_ask_ticks) <= int(signal.reference_level_ticks):
            return "BREAKOUT_INVALIDATED_BEFORE_ENTRY"
    else:
        if int(current_bid_ticks) >= int(signal.reference_level_ticks):
            return "BREAKOUT_INVALIDATED_BEFORE_ENTRY"
    return None


def check_veb_stop_economics(
    *,
    entry_ticks: int,
    stop_ticks: int,
    taker_fee_bps: Decimal = D("5"),
    stop_slippage_bps: Decimal = D("8"),
    min_stop_to_friction_ratio: Decimal = D("4.0"),
    spread_ticks: int = 0,
) -> tuple[bool, Optional[str], int, int]:
    """Verify VEB fixed structural stop passes friction economics without widening it (`RULE 25`)."""
    d_ticks = abs(int(entry_ticks) - int(stop_ticks))
    eff_spread = max(0, int(spread_ticks))
    stop_cost_ticks = max(
        1,
        ceil_ticks(
            D(int(entry_ticks)) * (taker_fee_bps + taker_fee_bps + stop_slippage_bps) / D("10000")
        )
        + eff_spread,
    )
    if d_ticks <= 0 or D(d_ticks) < D(stop_cost_ticks) * min_stop_to_friction_ratio:
        return False, "VEB_STOP_BELOW_FRICTION", d_ticks, stop_cost_ticks
    return True, None, d_ticks, stop_cost_ticks


__all__ = [
    "VEB_STRATEGY_VERSION",
    "VEBConfig",
    "evaluate_veb",
    "check_veb_pre_entry_invalidation",
    "check_veb_stop_economics",
]
