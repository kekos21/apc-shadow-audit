"""Independent Research Universe and Shared Closed-Candle Cache (v1.2.5.1).

RULE 22: VEB and LSR evaluate closed 1m candles across an independent Research
Universe (not gated on APC Radar events).
RULE 23: SharedCandleCache stores 100-120 closed 1m candles in memory per
(reference_exchange, symbol) so APC, VEB, and LSR never duplicate REST candle
requests and never dump 120-candle JSON per minute into SQLite.
"""

from __future__ import annotations

import threading
from collections import deque
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any, Callable, Mapping, Optional, Sequence

from .types import ClosedCandle, ResearchSnapshot, normalize_timeframe


_NON_CRYPTO_TRADFI_SYMBOLS: frozenset[str] = frozenset(
    {
        # Equities / ADR perps
        "AAPLUSDT", "AMDUSDT", "AMZNUSDT", "ARMUSDT", "ASMLUSDT", "AVGOUSDT",
        "BABAUSDT", "COINUSDT", "CRCLUSDT", "GOOGUSDT", "GOOGLUSDT", "HOODUSDT",
        "IBMUSDT", "INTCUSDT", "METAUSDT", "MSFTUSDT", "MSTRUSDT", "MUUSDT",
        "NFLXUSDT", "NVDAUSDT", "ORCLUSDT", "PLTRUSDT", "PYPLUSDT", "RIVNUSDT",
        "SHOPUSDT", "SKHYNIXUSDT", "SMCIUSDT", "SNDKUSDT", "SNXXUSDT", "SPCXUSDT",
        "TSLAUSDT", "TSMUSDT", "UBERUSDT",
        # Equity / sector ETFs & indices
        "DIAUSDT", "IWMUSDT", "NDXUSDT", "QQQUSDT", "SOXLUSDT", "SOXSUSDT",
        "SPXUSDT", "SPYUSDT", "SQQQUSDT", "TQQQUSDT", "VIXUSDT",
        # Commodities / FX / tokenized precious metals
        "BZUSDT", "CLUSDT", "COPPERUSDT", "DXYUSDT", "EURUSDT", "GBPUSDT",
        "JPYUSDT", "NGUSDT", "PAXGUSDT", "WTIUSDT", "XAGUSDT", "XAUUSDT",
        "XAUTUSDT", "XPDUSDT", "XPTUSDT",
    }
)


def is_synthetic_tradfi_symbol(symbol: str) -> bool:
    """Detect non-crypto TradFi/equity/ETF/commodity perp tickers (`P0-3`)."""
    s = str(symbol or "").strip().upper()
    if s.startswith("NC") and "2USDUSDT" in s:
        return True
    return s in _NON_CRYPTO_TRADFI_SYMBOLS


@dataclass(frozen=True, slots=True)
class UniverseInstrument:
    symbol: str
    reference_exchange: str
    tick_size: Decimal
    reference_volume_24h_usdt: Optional[Decimal]
    linear_usdt_perp: bool = True
    contract_spec_valid: bool = True
    market_data_available: bool = True


@dataclass(frozen=True, slots=True)
class UniverseExclusion:
    symbol: str
    reference_exchange: str
    reason: str
    reference_volume_24h_usdt: Optional[Decimal]
    threshold_usdt: Decimal


class ResearchUniverse:
    """Independent eligible instrument universe with explicit exclusion registry."""

    def __init__(
        self,
        *,
        min_reference_volume_24h_usdt: Decimal = Decimal("15000000"),
        supported_reference_exchanges: Sequence[str] = ("binance", "bybit"),
    ) -> None:
        self.min_reference_volume_24h_usdt = Decimal(str(min_reference_volume_24h_usdt))
        self.supported_reference_exchanges = frozenset(
            str(ex).strip().lower() for ex in supported_reference_exchanges if ex
        )
        self._lock = threading.RLock()
        self._eligible: dict[str, UniverseInstrument] = {}
        self._excluded: dict[str, UniverseExclusion] = {}

    def refresh(self, instruments: Sequence[UniverseInstrument]) -> dict[str, int]:
        eligible: dict[str, UniverseInstrument] = {}
        excluded: dict[str, UniverseExclusion] = {}
        for inst in instruments:
            sym = str(inst.symbol or "").strip().upper()
            ref = str(inst.reference_exchange or "").strip().lower()
            if not sym:
                continue
            reason: Optional[str] = None
            if not inst.linear_usdt_perp:
                reason = "NOT_LINEAR_USDT_PERP"
            elif is_synthetic_tradfi_symbol(sym):
                reason = "SYNTHETIC_TRADFI"
            elif not inst.contract_spec_valid or inst.tick_size <= 0:
                reason = "CONTRACT_SPEC_INVALID"
            elif ref not in self.supported_reference_exchanges:
                reason = "UNSUPPORTED_REFERENCE_EXCHANGE"
            elif not inst.market_data_available:
                reason = "MARKET_DATA_UNAVAILABLE"
            elif inst.reference_volume_24h_usdt is None:
                reason = "REFERENCE_LIQUIDITY_DATA_MISSING"
            elif inst.reference_volume_24h_usdt < self.min_reference_volume_24h_usdt:
                reason = "REFERENCE_LIQUIDITY_BELOW_THRESHOLD"

            if reason is not None:
                excluded[sym] = UniverseExclusion(
                    symbol=sym,
                    reference_exchange=ref,
                    reason=reason,
                    reference_volume_24h_usdt=inst.reference_volume_24h_usdt,
                    threshold_usdt=self.min_reference_volume_24h_usdt,
                )
            else:
                eligible[sym] = UniverseInstrument(
                    symbol=sym,
                    reference_exchange=ref,
                    tick_size=inst.tick_size,
                    reference_volume_24h_usdt=inst.reference_volume_24h_usdt,
                    linear_usdt_perp=True,
                    contract_spec_valid=True,
                    market_data_available=True,
                )
        with self._lock:
            self._eligible = eligible
            self._excluded = excluded
        return {"eligible": len(eligible), "excluded": len(excluded)}

    def eligible_symbols(self) -> tuple[str, ...]:
        with self._lock:
            return tuple(sorted(self._eligible.keys()))

    def get_instrument(self, symbol: str) -> Optional[UniverseInstrument]:
        with self._lock:
            return self._eligible.get(str(symbol or "").strip().upper())

    def excluded_registry(self) -> dict[str, UniverseExclusion]:
        with self._lock:
            return dict(self._excluded)


class SharedCandleCache:
    """In-memory ring buffer of 100-120 closed candles shared across strategies (#176).

    Keyed by ``(reference_exchange, symbol, timeframe)`` so strategies sharing
    the same timeframe (e.g. VEB & LSR both on ``15m``) reuse one REST fetch
    per closed bar, while distinct timeframes never collide.
    """

    def __init__(self, *, max_candles: int = 120) -> None:
        self._max_candles = max(80, int(max_candles))
        self._lock = threading.RLock()
        self._buffers: dict[tuple[str, str, str], deque[ClosedCandle]] = {}
        self._last_fetch_bar: dict[tuple[str, str, str], int] = {}
        self._fetch_count: int = 0
        self._cache_hits: int = 0

    def stats(self) -> dict[str, int]:
        with self._lock:
            return {
                "tracked_streams": len(self._buffers),
                "total_candles_in_memory": sum(len(b) for b in self._buffers.values()),
                "fetch_count": self._fetch_count,
                "cache_hits": self._cache_hits,
            }

    @staticmethod
    def _stream_key(reference_exchange: str, symbol: str, timeframe: str = "1m") -> tuple[str, str, str]:
        return (
            str(reference_exchange).strip().lower(),
            str(symbol).strip().upper(),
            normalize_timeframe(timeframe, default="1m"),
        )

    def put_candles(
        self,
        *,
        reference_exchange: str,
        symbol: str,
        candles: Sequence[ClosedCandle],
        timeframe: str = "1m",
    ) -> int:
        key = self._stream_key(reference_exchange, symbol, timeframe)
        with self._lock:
            buf = self._buffers.get(key)
            existing: dict[int, ClosedCandle] = (
                {c.open_ts_ms: c for c in buf} if buf is not None else {}
            )
            added = 0
            for c in candles:
                if c.open_ts_ms not in existing:
                    added += 1
                existing[c.open_ts_ms] = c
            ordered = sorted(existing.values(), key=lambda c: c.open_ts_ms)[-self._max_candles :]
            self._buffers[key] = deque(ordered, maxlen=self._max_candles)
            if ordered:
                self._last_fetch_bar[key] = ordered[-1].close_ts_ms
            return added

    def get_candles(
        self,
        *,
        reference_exchange: str,
        symbol: str,
        decision_ts_ms: int,
        timeframe: str = "1m",
    ) -> tuple[ClosedCandle, ...]:
        """Return only causally closed & available candles at or before ``decision_ts_ms``."""
        key = self._stream_key(reference_exchange, symbol, timeframe)
        d_ts = int(decision_ts_ms)
        with self._lock:
            buf = self._buffers.get(key)
            if not buf:
                return ()
            return tuple(
                c for c in buf if c.close_ts_ms <= d_ts and c.available_ts_ms <= d_ts
            )

    def fetch_once_for_minute(
        self,
        *,
        reference_exchange: str,
        symbol: str,
        expected_close_ts_ms: int,
        fetch_fn: Callable[[str, str], Sequence[ClosedCandle]],
        timeframe: str = "1m",
    ) -> tuple[ClosedCandle, ...]:
        """Deduplicated fetch: calls ``fetch_fn`` at most once per (exchange, symbol, timeframe, bar)."""
        key = self._stream_key(reference_exchange, symbol, timeframe)
        target_close = int(expected_close_ts_ms)
        with self._lock:
            if self._last_fetch_bar.get(key, -1) >= target_close and key in self._buffers:
                self._cache_hits += 1
                return tuple(
                    c for c in self._buffers[key] if c.close_ts_ms <= target_close
                )
        # Network I/O strictly outside lock (RULE 18).
        fetched = fetch_fn(key[0], key[1])
        with self._lock:
            self._fetch_count += 1
            if fetched:
                self.put_candles(
                    reference_exchange=key[0],
                    symbol=key[1],
                    candles=fetched,
                    timeframe=key[2],
                )
            buf = self._buffers.get(key)
            # Only advance _last_fetch_bar to the ACTUAL latest closed bar received;
            # never mask a stale exchange response for the rest of the 5m/15m window (v1.2.5.7 #1).
            if buf:
                self._last_fetch_bar[key] = max(
                    self._last_fetch_bar.get(key, -1),
                    buf[-1].close_ts_ms,
                )
            return tuple(c for c in buf if c.close_ts_ms <= target_close) if buf else ()

    def build_snapshot(
        self,
        *,
        reference_exchange: str,
        symbol: str,
        decision_ts_ms: int,
        decision_sequence_id: int,
        tick_size: Optional[Decimal] = None,
        context: Optional[Mapping[str, Any]] = None,
        timeframe: str = "1m",
    ) -> ResearchSnapshot:
        """Build one immutable causal ResearchSnapshot shared by strategies on `timeframe`."""
        tf = normalize_timeframe(timeframe, default="1m")
        candles = self.get_candles(
            reference_exchange=reference_exchange,
            symbol=symbol,
            decision_ts_ms=decision_ts_ms,
            timeframe=tf,
        )
        return ResearchSnapshot(
            symbol=str(symbol).strip().upper(),
            reference_exchange=str(reference_exchange).strip().lower(),
            decision_ts_ms=int(decision_ts_ms),
            decision_sequence_id=int(decision_sequence_id),
            candles=candles,
            tick_size=tick_size,
            context=dict(context or {}),
            timeframe=tf,
        )


__all__ = [
    "is_synthetic_tradfi_symbol",
    "UniverseInstrument",
    "UniverseExclusion",
    "ResearchUniverse",
    "SharedCandleCache",
]
