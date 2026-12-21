"""Core domain types and configuration contracts for Multi-Strategy Shadow Research (v1.2.5.1).

Strictly SHADOW ONLY (RULE 03, RULE 21-30): zero reachable real order paths.
All new strategies and shadow trading flags default to FALSE.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from decimal import Decimal
from enum import Enum
from typing import Any, Mapping, Optional


SUPPORTED_TIMEFRAMES = ("1m", "5m", "15m")
TIMEFRAME_TO_MS: dict[str, int] = {
    "1m": 60_000,
    "5m": 300_000,
    "15m": 900_000,
}
SUPPORTED_BAR_INTERVALS_MS: frozenset[int] = frozenset(TIMEFRAME_TO_MS.values())
DEFAULT_RESEARCH_TIMEFRAME = "15m"
MAX_HOLDING_CAP_SEC = 14_400  # 4h cap per v1.2.5.6 design decision


def normalize_timeframe(value: Optional[str], *, default: str = DEFAULT_RESEARCH_TIMEFRAME) -> str:
    raw = str(value or "").strip().lower()
    if raw in TIMEFRAME_TO_MS:
        return raw
    if default in TIMEFRAME_TO_MS:
        return default
    return DEFAULT_RESEARCH_TIMEFRAME


def timeframe_to_ms(value: str) -> int:
    raw = str(value or "").strip().lower()
    if raw not in TIMEFRAME_TO_MS:
        raise ValueError(f"Unsupported research timeframe: {value!r} (expected one of {SUPPORTED_TIMEFRAMES})")
    return TIMEFRAME_TO_MS[raw]


def scale_bars_seconds(bars: int, interval_ms: int, *, max_sec: int = MAX_HOLDING_CAP_SEC) -> int:
    """Scale bar-count duration proportionally to timeframe interval, capped at `max_sec`."""
    raw_sec = max(60, int(bars) * (int(interval_ms) // 1000))
    return min(raw_sec, int(max_sec))


def default_entry_ttl_sec(timeframe: str) -> int:
    """Adaptive post-close entry TTL: 20s (1m), 30s (5m), 45s (15m)."""
    tf = normalize_timeframe(timeframe, default="1m")
    if tf == "15m":
        return 45
    if tf == "5m":
        return 30
    return 20


def default_max_spread_pct(timeframe: str) -> Decimal:
    """Adaptive spread limit proportional to structural stop scale (v1.2.5.7)."""
    tf = normalize_timeframe(timeframe, default="1m")
    if tf == "15m":
        return Decimal("0.08")
    if tf == "5m":
        return Decimal("0.06")
    return Decimal("0.04")


def default_max_entry_deviation_pct(timeframe: str) -> Decimal:
    """Adaptive entry deviation cap scaled by candle timeframe (v1.2.5.11, P0-7)."""
    tf = normalize_timeframe(timeframe, default="1m")
    if tf == "15m":
        return Decimal("0.80")
    if tf == "5m":
        return Decimal("0.45")
    return Decimal("0.20")


def _env_bool(name: str, default: bool) -> bool:
    raw = str(os.getenv(name, "") or "").strip().lower()
    if not raw:
        return default
    return raw in ("1", "true", "yes", "on")


class StrategyId(str, Enum):
    APC = "APC"
    VEB = "VEB"
    LSR = "LSR"


class Direction(str, Enum):
    LONG = "LONG"
    SHORT = "SHORT"


class SignalStatus(str, Enum):
    NOT_ELIGIBLE = "NOT_ELIGIBLE"
    INSUFFICIENT_DATA = "INSUFFICIENT_DATA"
    STRUCTURAL_REJECTED = "STRUCTURAL_REJECTED"
    STRUCTURAL_SIGNAL = "STRUCTURAL_SIGNAL"
    EXECUTION_REJECTED = "EXECUTION_REJECTED"
    EXECUTABLE_SIGNAL = "EXECUTABLE_SIGNAL"


@dataclass(frozen=True, slots=True)
class ClosedCandle:
    """Normalized, causally closed candle (1m/5m/15m) in integer ticks and Decimal volume."""

    open_ts_ms: int
    close_ts_ms: int
    available_ts_ms: int
    open_ticks: int
    high_ticks: int
    low_ticks: int
    close_ticks: int
    volume: Decimal

    def __post_init__(self) -> None:
        if type(self.open_ts_ms) is not int or self.open_ts_ms < 0:
            raise ValueError("Invalid candle timestamp")
        if (
            type(self.close_ts_ms) is not int
            or (self.close_ts_ms - self.open_ts_ms) not in SUPPORTED_BAR_INTERVALS_MS
        ):
            raise ValueError("Expected a normalized 1m/5m/15m candle")
        if type(self.available_ts_ms) is not int or self.available_ts_ms < self.close_ts_ms:
            raise ValueError("Candle available before close")
        prices = (
            self.open_ticks,
            self.high_ticks,
            self.low_ticks,
            self.close_ticks,
        )
        if any(type(p) is not int or p <= 0 for p in prices):
            raise ValueError("Invalid candle price")
        if self.high_ticks < max(self.open_ticks, self.close_ticks, self.low_ticks):
            raise ValueError("Invalid candle high")
        if self.low_ticks > min(self.open_ticks, self.close_ticks, self.high_ticks):
            raise ValueError("Invalid candle low")
        if not isinstance(self.volume, Decimal) or not self.volume.is_finite() or self.volume < 0:
            raise ValueError("Invalid candle volume")


@dataclass(frozen=True, slots=True)
class ResearchSnapshot:
    """Immutable causal market snapshot shared across APC, VEB, and LSR (RULE 23)."""

    symbol: str
    reference_exchange: str
    decision_ts_ms: int
    decision_sequence_id: int
    candles: tuple[ClosedCandle, ...]
    tick_size: Optional[Decimal] = None
    context: Mapping[str, Any] = field(default_factory=dict)
    timeframe: str = "1m"


@dataclass(frozen=True, slots=True)
class StructuralSignal:
    strategy_id: StrategyId
    strategy_version: str
    symbol: str
    direction: Direction
    signal_candle_ts_ms: int
    decision_ts_ms: int
    expires_ts_ms: int
    reference_stop_ticks: int
    reference_level_ticks: int
    config_hash: str = ""
    features: tuple[tuple[str, str], ...] = ()

    def features_dict(self) -> dict[str, str]:
        return dict(self.features)


@dataclass(frozen=True, slots=True)
class StrategyEvaluation:
    strategy_id: StrategyId
    status: SignalStatus
    reject_reason: Optional[str] = None
    signal: Optional[StructuralSignal] = None
    independent_checks: tuple[tuple[str, str], ...] = ()
    config_hash: str = ""

    def checks_dict(self) -> dict[str, str]:
        return dict(self.independent_checks)


@dataclass(frozen=True, slots=True)
class MultiStrategyFeatureFlags:
    """Strict opt-in feature flags: all new strategies & trading default to FALSE."""

    opportunity_tracker_enabled: bool = False
    veb_enabled: bool = False
    lsr_enabled: bool = False
    veb_shadow_trading_enabled: bool = False
    lsr_shadow_trading_enabled: bool = False
    veb_timeframe: str = DEFAULT_RESEARCH_TIMEFRAME
    lsr_timeframe: str = DEFAULT_RESEARCH_TIMEFRAME
    trading_enabled: bool = False  # Informational guard; real orders are never reachable.

    @classmethod
    def from_env(cls) -> "MultiStrategyFeatureFlags":
        return cls(
            opportunity_tracker_enabled=_env_bool("APC_OPPORTUNITY_TRACKER_ENABLED", False),
            veb_enabled=_env_bool("APC_VEB_ENABLED", False),
            lsr_enabled=_env_bool("APC_LSR_ENABLED", False),
            veb_shadow_trading_enabled=_env_bool("APC_VEB_SHADOW_TRADING_ENABLED", False),
            lsr_shadow_trading_enabled=_env_bool("APC_LSR_SHADOW_TRADING_ENABLED", False),
            veb_timeframe=normalize_timeframe(os.getenv("APC_VEB_TIMEFRAME"), default=DEFAULT_RESEARCH_TIMEFRAME),
            lsr_timeframe=normalize_timeframe(os.getenv("APC_LSR_TIMEFRAME"), default=DEFAULT_RESEARCH_TIMEFRAME),
            trading_enabled=False,  # RULE 03 / RULE 30: strictly shadow only.
        )


__all__ = [
    "SUPPORTED_TIMEFRAMES",
    "TIMEFRAME_TO_MS",
    "SUPPORTED_BAR_INTERVALS_MS",
    "DEFAULT_RESEARCH_TIMEFRAME",
    "MAX_HOLDING_CAP_SEC",
    "normalize_timeframe",
    "timeframe_to_ms",
    "scale_bars_seconds",
    "default_entry_ttl_sec",
    "default_max_spread_pct",
    "StrategyId",
    "Direction",
    "SignalStatus",
    "ClosedCandle",
    "ResearchSnapshot",
    "StructuralSignal",
    "StrategyEvaluation",
    "MultiStrategyFeatureFlags",
]
