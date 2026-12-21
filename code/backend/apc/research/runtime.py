"""End-to-End Runtime Coordinator for OpportunityTracker & Multi-Strategy Shadow Research.

Connects:
1. Priority-1 (`RULE 29`) open shadow position protection for `VEB_NATIVE` and `LSR_NATIVE`
   alongside `APC_BASELINE`, emitting visually distinct 🟢 VEB / 🟠 LSR `RESEARCH ONLY` cards.
2. Independent `ResearchUniverse` refresh (`RULE 22`, >= $15M 24h reference volume) +
   `SharedCandleCache` (`RULE 23`, 100-120 closed 1m candles in memory, deduplicated per minute) +
   `MultiStrategyRouter` (`VEB v1.0.0`, `LSR v1.0.0`) + `ShadowBookManager` (`RULE 24`, `RULE 25`).
3. Shared `StrategyQuotaAllocator` (`P0-1`: `APC: 2 / VEB: 2 / LSR: 2 / dynamic: 2` when multi-strategy
   is active, or full capacity when only single-strategy research is active) + low-priority
   5s `OpportunityTracker.poll_active_streams` (`#127`).

Hard Invariant (`RULE 03`, `#133`, `#177`, `#180`):
- STRICT SHADOW ONLY — zero paths to real order placement (`trading_enabled` is hard-locked False).
- When `APC_OPPORTUNITY_TRACKER_ENABLED`, `APC_VEB_ENABLED`, and `APC_LSR_ENABLED` are False
  (default), performs ZERO evaluations, ZERO network requests, and ZERO SQLite writes.
"""

from __future__ import annotations

import json
import logging
import os
import sqlite3
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace as dataclass_replace
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR, ROUND_HALF_UP
from typing import Any, Callable, Mapping, Optional, Sequence

from backend import db
from backend.apc import market_data as market_data_mod
from backend.apc.barrier_tracker import (
    MarketStreamKey,
    TrajectoryKind,
    TrajectoryObservation,
)
from backend.apc.opportunity_tracker import OpportunityTracker, OpportunityTrackerConfig
from backend.apc.sampling import (
    SamplingCohort,
    StopModelVersion,
    build_causal_entry_anchor,
    build_impulse_hypothesis_id,
)

from .comparison import (
    format_lsr_open_card,
    format_research_close_card,
    format_veb_open_card,
)
from .feature_store import D
from .lsr import LSRConfig
from .shadow_book import (
    ExecutionQuoteInput,
    ShadowBookManager,
    ShadowBookPolicy,
    default_lsr_book_policy,
    default_veb_book_policy,
)
from .signal_router import MultiStrategyRouter, StrategyQuotaAllocator
from .types import (
    DEFAULT_RESEARCH_TIMEFRAME,
    ClosedCandle,
    MultiStrategyFeatureFlags,
    SignalStatus,
    StrategyId,
    StructuralSignal,
    default_entry_ttl_sec,
    normalize_timeframe,
    timeframe_to_ms,
)
from .universe import (
    ResearchUniverse,
    SharedCandleCache,
    UniverseInstrument,
    is_synthetic_tradfi_symbol,
)
from .veb import VEBConfig

logger = logging.getLogger(__name__)


def _px_to_ticks_round(px: Decimal, tick: Decimal) -> int:
    return int((px / tick).to_integral_value(rounding=ROUND_HALF_UP))


def _px_to_ticks_floor(px: Decimal, tick: Decimal) -> int:
    return int((px / tick).to_integral_value(rounding=ROUND_FLOOR))


def _px_to_ticks_ceil(px: Decimal, tick: Decimal) -> int:
    return int((px / tick).to_integral_value(rounding=ROUND_CEILING))


def _quote_received_ts_ms(obj: Any, fallback_ms: int) -> int:
    for attr in ("response_received_ts_ms", "received_ts_ms"):
        val = getattr(obj, attr, None)
        if val is not None:
            try:
                return int(val)
            except (TypeError, ValueError):
                pass
    return int(fallback_ms)


def _quote_exchange_ts_ms(obj: Any) -> Optional[int]:
    for attr in ("exchange_event_ts_ms", "exchange_ts_ms"):
        val = getattr(obj, attr, None)
        if val is not None:
            try:
                return int(val)
            except (TypeError, ValueError):
                pass
    row = getattr(obj, "row", None)
    if isinstance(row, dict):
        try:
            ev_ts, _src, _rel = market_data_mod._extract_quote_timestamp_meta(
                row, getattr(obj, "payload", None)
            )
            if ev_ts is not None:
                return int(ev_ts)
        except Exception:
            pass
    rel = getattr(obj, "ts_reliability", None)
    qts = getattr(obj, "quote_ts", None)
    if qts is not None and rel != getattr(market_data_mod, "TS_UNKNOWN", "TIMESTAMP_UNKNOWN"):
        try:
            iv = int(qts)
            if iv > 0:
                return iv * 1000 if iv < 10_000_000_000 else iv
        except (TypeError, ValueError):
            pass
    return None


def _align_bid_ask_to_tick(
    *,
    bid_ticks: Optional[int],
    ask_ticks: Optional[int],
    bid_raw: Optional[Decimal],
    ask_raw: Optional[Decimal],
    source_tick: Optional[Decimal],
    target_tick: Decimal,
) -> Optional[tuple[int, int]]:
    """Express bid/ask conservatively (floor bid, ceil ask) in target_tick units."""
    if target_tick <= 0:
        return None
    if bid_raw is not None and ask_raw is not None and bid_raw > 0 and ask_raw >= bid_raw:
        b = _px_to_ticks_floor(Decimal(str(bid_raw)), target_tick)
        a = _px_to_ticks_ceil(Decimal(str(ask_raw)), target_tick)
        if b > 0 and a >= b:
            return (b, a)
    if bid_ticks is not None and ask_ticks is not None and int(bid_ticks) > 0 and int(ask_ticks) >= int(bid_ticks):
        if source_tick is None or source_tick == target_tick:
            return (int(bid_ticks), int(ask_ticks))
        b = _px_to_ticks_floor(Decimal(int(bid_ticks)) * source_tick, target_tick)
        a = _px_to_ticks_ceil(Decimal(int(ask_ticks)) * source_tick, target_tick)
        if b > 0 and a >= b:
            return (b, a)
    return None


def build_quota_allocator_for_flags(
    flags: MultiStrategyFeatureFlags,
    *,
    max_active_trajectories: int = 8,
) -> StrategyQuotaAllocator:
    """Build fair `P0-1` quota allocator matching currently enabled strategies."""
    cap = max(1, int(max_active_trajectories))
    multi_on = bool(flags.veb_enabled or flags.lsr_enabled)
    if not multi_on:
        return StrategyQuotaAllocator(
            guaranteed_per_strategy={StrategyId.APC: cap},
            dynamic_reserve=0,
        )
    active_strats: list[StrategyId] = [StrategyId.APC]
    if flags.veb_enabled:
        active_strats.append(StrategyId.VEB)
    if flags.lsr_enabled:
        active_strats.append(StrategyId.LSR)
    per_strat = min(2, cap // max(1, len(active_strats)))
    guaranteed = {sid: per_strat for sid in active_strats}
    dyn = max(0, cap - sum(guaranteed.values()))
    return StrategyQuotaAllocator(
        guaranteed_per_strategy=guaranteed,
        dynamic_reserve=dyn,
    )


class ResearchRuntimeCoordinator:
    """Live runtime glue connecting OpportunityTracker + VEB/LSR Shadow Books into APC worker."""

    def __init__(
        self,
        *,
        provider: Any,
        runner_config: Any,
        flags: Optional[MultiStrategyFeatureFlags] = None,
        tracker_config: Optional[OpportunityTrackerConfig] = None,
        veb_config: Optional[VEBConfig] = None,
        lsr_config: Optional[LSRConfig] = None,
        veb_policy: Optional[ShadowBookPolicy] = None,
        lsr_policy: Optional[ShadowBookPolicy] = None,
        db_path: Optional[str] = None,
        build_commit: str = "UNKNOWN",
        run_id: Optional[str] = None,
        config_hash: str = "",
        on_notification: Optional[Callable[[str], Any]] = None,
        universe_refresh_sec: int = 300,
        max_universe_symbols: Optional[int] = None,
    ) -> None:
        self.provider = provider
        self.runner_config = runner_config
        self.flags = flags or MultiStrategyFeatureFlags.from_env()
        t_cfg = tracker_config or OpportunityTrackerConfig.from_env()
        if self.flags.opportunity_tracker_enabled and not t_cfg.enabled:
            t_cfg = OpportunityTrackerConfig(
                enabled=True,
                horizon_sec=t_cfg.horizon_sec,
                sample_interval_ms=t_cfg.sample_interval_ms,
                max_active_trajectories=t_cfg.max_active_trajectories,
                sampling_version=t_cfg.sampling_version,
                root_sample_probability=t_cfg.root_sample_probability,
                e0_sample_probability=t_cfg.e0_sample_probability,
                e1_sample_probability=t_cfg.e1_sample_probability,
                e2_sample_probability=t_cfg.e2_sample_probability,
                capacity_warning_pct=t_cfg.capacity_warning_pct,
                capacity_critical_pct=t_cfg.capacity_critical_pct,
                write_batch_size=t_cfg.write_batch_size,
                write_flush_interval_ms=t_cfg.write_flush_interval_ms,
                max_queue_size=t_cfg.max_queue_size,
            )
        self._db_path = db_path
        self._build_commit = str(build_commit or "UNKNOWN")
        self._run_id = str(run_id).strip() if run_id else uuid.uuid4().hex[:12]
        self._config_hash = str(config_hash or "")
        self._on_notification = on_notification
        self.universe_refresh_sec = max(30, int(universe_refresh_sec))
        if max_universe_symbols is not None:
            self.max_universe_symbols = max(1, int(max_universe_symbols))
        else:
            raw_max = str(os.getenv("APC_RESEARCH_UNIVERSE_MAX_SYMBOLS", "50") or "50").strip()
            try:
                self.max_universe_symbols = max(1, int(raw_max))
            except ValueError:
                self.max_universe_symbols = 50

        self.veb_timeframe = normalize_timeframe(
            getattr(self.flags, "veb_timeframe", DEFAULT_RESEARCH_TIMEFRAME),
            default=DEFAULT_RESEARCH_TIMEFRAME,
        )
        self.lsr_timeframe = normalize_timeframe(
            getattr(self.flags, "lsr_timeframe", DEFAULT_RESEARCH_TIMEFRAME),
            default=DEFAULT_RESEARCH_TIMEFRAME,
        )

        self.quota_allocator = build_quota_allocator_for_flags(
            self.flags,
            max_active_trajectories=t_cfg.max_active_trajectories,
        )
        self.opportunity_tracker = OpportunityTracker(
            config=t_cfg,
            db_path=db_path,
            run_id=self._run_id,
            config_hash=self._config_hash,
            build_commit=self._build_commit,
            quota_allocator=self.quota_allocator,
        )
        if self.opportunity_tracker.enabled:
            try:
                closed_orphans = self.opportunity_tracker.finalize_orphaned_trajectories()
                if closed_orphans:
                    logger.info(
                        "Closed %d orphaned ACTIVE trajectories on startup (TRUNCATED)",
                        closed_orphans,
                    )
            except Exception:
                logger.debug("Orphaned trajectory cleanup skipped", exc_info=True)
        min_vol = Decimal(str(getattr(runner_config, "min_vol_24h_usd", 15_000_000) or 15_000_000))
        ref_exs = tuple(getattr(runner_config, "reference_exchanges", ("binance", "bybit")) or ("binance", "bybit"))
        self.universe = ResearchUniverse(
            min_reference_volume_24h_usdt=min_vol,
            supported_reference_exchanges=ref_exs,
        )
        self.candle_cache = SharedCandleCache(max_candles=120)
        self.book_manager = ShadowBookManager(
            db_path=db_path,
            build_commit=self._build_commit,
            run_id=self._run_id,
        )
        resolved_veb_cfg = (
            veb_config if veb_config is not None else VEBConfig.for_timeframe(self.veb_timeframe)
        )
        resolved_lsr_cfg = (
            lsr_config if lsr_config is not None else LSRConfig.for_timeframe(self.lsr_timeframe)
        )
        self.router = MultiStrategyRouter(
            flags=self.flags,
            veb_config=resolved_veb_cfg,
            lsr_config=resolved_lsr_cfg,
            veb_policy=veb_policy or default_veb_book_policy(timeframe=self.veb_timeframe),
            lsr_policy=lsr_policy or default_lsr_book_policy(timeframe=self.lsr_timeframe),
            book_manager=self.book_manager,
            quota_allocator=self.quota_allocator,
            db_path=db_path,
        )

        self._lock = threading.RLock()
        self._last_universe_refresh_ms: Optional[int] = None
        self._last_stream_poll_ms: Optional[int] = None
        self._last_evaluated_bar: dict[tuple[str, str], int] = {}
        self._tick_cache: dict[str, Decimal] = {}

    def _emit_notification(self, text: str) -> None:
        if self._on_notification is None or not text:
            return
        try:
            self._on_notification(text)
        except Exception:
            logger.warning("Research notification callback failed", exc_info=True)

    @staticmethod
    def _extract_meta_spec(
        meta: Any,
    ) -> Optional[tuple[Decimal, Decimal, Decimal, Decimal, Decimal]]:
        """Extract (tick_size, qty_step, min_qty, min_notional, contract_multiplier) from ContractMeta."""
        if meta is None:
            return None
        src = meta if getattr(meta, "tick_size", None) is not None else getattr(meta, "lot", None)
        if src is None or getattr(src, "tick_size", None) is None:
            return None
        tick = Decimal(str(src.tick_size)).normalize()
        if tick <= 0:
            return None
        mult = Decimal(str(getattr(src, "contract_multiplier", None) or "1"))
        if mult <= 0:
            mult = D("1")
        q_step = Decimal(str(getattr(src, "qty_step", None) or "1"))
        min_q = Decimal(str(getattr(src, "min_qty", None) or "1"))
        min_not = Decimal(str(getattr(src, "min_notional", None) or "5"))
        return (
            tick,
            q_step if q_step > 0 else D("1"),
            min_q if min_q > 0 else D("1"),
            min_not if min_not > 0 else D("5"),
            mult,
        )

    def _resolve_research_execution_venues(self) -> tuple[str, ...]:
        """Resolve execution venue order for VEB/LSR research books (isolated from APC BASELINE)."""
        allowed = getattr(
            market_data_mod,
            "EXECUTION_CAPABLE_EXCHANGES",
            ("weex", "bingx", "bitunix", "binance", "bybit"),
        )
        raw = str(os.getenv("APC_RESEARCH_EXECUTION_VENUES", "") or "").strip()
        if raw:
            venues: list[str] = []
            for part in raw.split(","):
                v = part.strip().lower()
                if v and v in allowed and v not in venues:
                    venues.append(v)
            if venues:
                return tuple(venues)
        return tuple(
            getattr(self.runner_config, "preferred_exchanges", ("bingx", "bitunix", "weex"))
            or ("bingx", "bitunix", "weex")
        )

    def _resolve_symbol_meta_and_tick(
        self, symbol: str, now_sec: int
    ) -> tuple[Optional[Any], Optional[Decimal]]:
        sym = str(symbol or "").strip().upper()
        get_meta = getattr(self.provider, "get_contract_meta", None)
        pref = self._resolve_research_execution_venues()
        if callable(get_meta):
            for ex in pref:
                try:
                    try:
                        meta = get_meta(ex, sym, now_ts=now_sec)
                    except TypeError:
                        meta = get_meta(ex, sym)
                    spec = self._extract_meta_spec(meta)
                    if spec is not None:
                        with self._lock:
                            self._tick_cache[sym] = spec[0]
                        return meta, spec[0]
                except Exception:
                    continue
        with self._lock:
            cached_tick = self._tick_cache.get(sym)
        return None, cached_tick

    def _fetch_venue_quote(
        self,
        exchange: str,
        symbol: str,
        now_sec: int,
        *,
        meta: Optional[Any] = None,
        monitor_priority: bool = False,
    ) -> Optional[Any]:
        """Fetch venue Quote via provider.fetch_best_quote (or legacy fetch_quote in tests)."""
        fetch_best = getattr(self.provider, "fetch_best_quote", None)
        if callable(fetch_best):
            try:
                return fetch_best(
                    exchange,
                    symbol,
                    now_ts=now_sec,
                    monitor_priority=monitor_priority,
                )
            except TypeError:
                try:
                    return fetch_best(exchange, symbol, now_ts=now_sec)
                except TypeError:
                    return fetch_best(exchange, symbol)
        fetch_legacy = getattr(self.provider, "fetch_quote", None)
        if callable(fetch_legacy):
            try:
                if meta is not None:
                    return fetch_legacy(meta, now_ts=now_sec)
                return fetch_legacy(exchange, symbol, now_ts=now_sec)
            except TypeError:
                return fetch_legacy(meta) if meta is not None else fetch_legacy(exchange, symbol)
        return None

    def has_open_research_positions(self) -> bool:
        """Fast check for Priority-1 monitor loop: 0 cost when research shadow trading was never used."""
        try:
            return bool(self.book_manager.get_open_positions())
        except sqlite3.Error:
            return False

    def poll_open_research_positions(
        self, *, now_ts_ms: Optional[int] = None
    ) -> dict[str, int]:
        """Priority-1 (`RULE 29`) SL / TP1 -> BE / TP2 / TIMEOUT monitor for VEB_NATIVE & LSR_NATIVE."""
        eval_ms = int(now_ts_ms) if now_ts_ms is not None else int(time.time() * 1000)
        now_sec = eval_ms // 1000
        try:
            open_positions = self.book_manager.get_open_positions()
        except sqlite3.Error:
            return {"open_checked": 0, "closed": 0}
        if not open_positions:
            return {"open_checked": 0, "closed": 0}

        # Deduplicate quote polling per (execution_exchange, symbol) within the tick (#127, RULE 23).
        quote_cache: dict[tuple[str, str], tuple[Optional[Any], Optional[Decimal]]] = {}
        get_meta = getattr(self.provider, "get_contract_meta", None)

        checked = 0
        closed_count = 0
        for pos in open_positions:
            ex = str(pos.get("execution_exchange") or "").strip().lower()
            sym = str(pos.get("symbol") or "").strip().upper()
            tick = D(str(pos.get("tick_size") or "0"))
            if not ex or not sym or tick <= 0:
                continue
            q_key = (ex, sym)
            if q_key not in quote_cache:
                q_obj: Optional[Any] = None
                src_tick: Optional[Decimal] = None
                try:
                    meta = None
                    if callable(get_meta):
                        try:
                            meta = get_meta(ex, sym, now_ts=now_sec)
                        except TypeError:
                            meta = get_meta(ex, sym)
                    spec = self._extract_meta_spec(meta)
                    if spec is not None:
                        src_tick = spec[0]
                    q_obj = self._fetch_venue_quote(
                        ex, sym, now_sec, meta=meta, monitor_priority=True
                    )
                except Exception:
                    q_obj = None
                quote_cache[q_key] = (q_obj, src_tick)

            q_obj, src_tick = quote_cache.get(q_key, (None, None))
            if q_obj is None:
                continue
            ticks = _align_bid_ask_to_tick(
                bid_ticks=getattr(q_obj, "bid", None),
                ask_ticks=getattr(q_obj, "ask", None),
                bid_raw=getattr(q_obj, "bid_raw", None),
                ask_raw=getattr(q_obj, "ask_raw", None),
                source_tick=src_tick,
                target_tick=tick,
            )
            if ticks is None:
                continue
            checked += 1
            cooldown_sec = (
                self.router.veb_policy.cooldown_after_close_sec
                if pos.get("strategy_id") == "VEB"
                else self.router.lsr_policy.cooldown_after_close_sec
            )
            try:
                upd = self.book_manager.update_open_position(
                    pos["position_id"],
                    bid_ticks=ticks[0],
                    ask_ticks=ticks[1],
                    now_ts_ms=eval_ms,
                    cooldown_sec=cooldown_sec,
                )
            except Exception:
                logger.warning("Research position update failed for %s", pos.get("position_id"), exc_info=True)
                continue

            if upd.get("closed"):
                closed_count += 1
                try:
                    with db.connect(self._db_path) as conn:
                        closed_row = conn.execute(
                            "SELECT * FROM apc_research_positions WHERE position_id = ?",
                            (pos["position_id"],),
                        ).fetchone()
                    book = self.book_manager.get_book(pos["book_id"])
                    if closed_row is not None:
                        bal = float(book["equity_usd"]) if book is not None else 1000.0
                        card = format_research_close_card(dict(closed_row), balance_usd=bal)
                        self._emit_notification(card)
                except Exception:
                    logger.warning("Research close card delivery failed", exc_info=True)

        return {"open_checked": checked, "closed": closed_count}

    def refresh_universe_if_due(self, *, now_ts_ms: int) -> dict[str, int]:
        """Refresh independent ResearchUniverse from batch 24h market tickers (`RULE 22`)."""
        with self._lock:
            if (
                self._last_universe_refresh_ms is not None
                and (now_ts_ms - self._last_universe_refresh_ms) < self.universe_refresh_sec * 1000
                and self.universe.eligible_symbols()
            ):
                return {"eligible": len(self.universe.eligible_symbols()), "excluded": len(self.universe.excluded_registry())}

        fetch_tickers = getattr(self.provider, "fetch_batch_market_tickers", None)
        if not callable(fetch_tickers):
            return {"eligible": len(self.universe.eligible_symbols()), "excluded": len(self.universe.excluded_registry())}

        now_sec = now_ts_ms // 1000
        ref_exs = tuple(getattr(self.runner_config, "reference_exchanges", ("binance", "bybit")) or ("binance", "bybit"))
        primary_ref = str(ref_exs[0]).strip().lower() if ref_exs else "binance"
        try:
            rows = fetch_tickers(now_ts=now_sec)
        except TypeError:
            try:
                rows = fetch_tickers()
            except Exception:
                rows = []
        except Exception:
            rows = []

        if not isinstance(rows, (list, tuple)) or not rows:
            return {"eligible": len(self.universe.eligible_symbols()), "excluded": len(self.universe.excluded_registry())}

        sorted_rows = sorted(
            (r for r in rows if isinstance(r, dict) and r.get("symbol")),
            key=lambda r: float(r.get("vol_24h_usd") or 0.0),
            reverse=True,
        )
        min_vol = self.universe.min_reference_volume_24h_usdt
        instruments: list[UniverseInstrument] = []
        eligible_kept = 0
        for row in sorted_rows:
            sym = str(row.get("symbol") or "").strip().upper()
            if not sym:
                continue
            vol_raw = row.get("vol_24h_usd")
            vol_dec = Decimal(str(vol_raw)) if vol_raw is not None else None
            is_perp = sym.endswith("USDT")
            if (
                not is_perp
                or is_synthetic_tradfi_symbol(sym)
                or vol_dec is None
                or vol_dec < min_vol
            ):
                instruments.append(
                    UniverseInstrument(
                        symbol=sym,
                        reference_exchange=primary_ref,
                        tick_size=Decimal("0.0001"),
                        reference_volume_24h_usdt=vol_dec,
                        linear_usdt_perp=is_perp,
                        contract_spec_valid=True,
                        market_data_available=(vol_dec is not None),
                    )
                )
                continue

            if eligible_kept >= self.max_universe_symbols:
                continue
            _meta, tick = self._resolve_symbol_meta_and_tick(sym, now_sec)
            instruments.append(
                UniverseInstrument(
                    symbol=sym,
                    reference_exchange=primary_ref,
                    tick_size=tick if (tick is not None and tick > 0) else Decimal("0"),
                    reference_volume_24h_usdt=vol_dec,
                    linear_usdt_perp=True,
                    contract_spec_valid=(tick is not None and tick > 0),
                    market_data_available=True,
                )
            )
            if tick is not None and tick > 0:
                eligible_kept += 1

        counts = self.universe.refresh(instruments)
        with self._lock:
            self._last_universe_refresh_ms = now_ts_ms
        return counts

    def _fetch_closed_candles_for_cache(
        self,
        reference_exchange: str,
        symbol: str,
        tick_size: Decimal,
        now_sec: int,
        timeframe: str = "1m",
    ) -> list[ClosedCandle]:
        if tick_size <= 0:
            return []
        tf = normalize_timeframe(timeframe, default="1m")
        interval_ms = timeframe_to_ms(tf)
        fetch_multi = getattr(self.provider, "fetch_reference_raw_candles", None)
        fetch_1m = getattr(self.provider, "fetch_reference_raw_1m_candles", None)
        raw_rows: Any = ()
        if callable(fetch_multi):
            try:
                _src_ex, _ref_sym, raw_rows = fetch_multi(
                    symbol,
                    interval=tf,
                    limit=105,
                    now_ts=now_sec,
                    preferred_reference=reference_exchange,
                )
            except TypeError:
                try:
                    _src_ex, _ref_sym, raw_rows = fetch_multi(symbol, interval=tf, limit=105)
                except Exception:
                    return []
            except Exception:
                return []
        elif tf == "1m" and callable(fetch_1m):
            try:
                _src_ex, _ref_sym, raw_rows = fetch_1m(
                    symbol,
                    limit=105,
                    now_ts=now_sec,
                    preferred_reference=reference_exchange,
                )
            except TypeError:
                _src_ex, _ref_sym, raw_rows = fetch_1m(symbol, limit=105)
            except Exception:
                return []
        else:
            return []
        avail_ms = int(now_sec) * 1000
        out: list[ClosedCandle] = []
        for c in raw_rows or ():
            close_ms = int(c.ts) * 1000
            if close_ms > avail_ms:
                continue
            o_t = _px_to_ticks_round(Decimal(str(c.open)), tick_size)
            h_t = _px_to_ticks_round(Decimal(str(c.high)), tick_size)
            l_t = _px_to_ticks_round(Decimal(str(c.low)), tick_size)
            c_t = _px_to_ticks_round(Decimal(str(c.close)), tick_size)
            if o_t <= 0 or h_t <= 0 or l_t <= 0 or c_t <= 0:
                continue
            h_t = max(h_t, o_t, c_t)
            l_t = min(l_t, o_t, c_t)
            out.append(
                ClosedCandle(
                    open_ts_ms=close_ms - interval_ms,
                    close_ts_ms=close_ms,
                    available_ts_ms=avail_ms,
                    open_ticks=o_t,
                    high_ticks=h_t,
                    low_ticks=l_t,
                    close_ticks=c_t,
                    volume=Decimal(str(c.volume)),
                )
            )
        return out

    def _build_execution_quote_for_signal(
        self,
        strategy_id: StrategyId,
        signal: StructuralSignal,
        *,
        reference_exchange: str,
        signal_tick_size: Decimal,
        now_ms: int,
        btc_shock_active: bool,
    ) -> Optional[ExecutionQuoteInput]:
        """Select execution venue using identical freshness, spread, basis & lot rules (`RULE 25`)."""
        now_sec = now_ms // 1000
        pref = self._resolve_research_execution_venues()
        get_meta = getattr(self.provider, "get_contract_meta", None)
        fetch_sync = getattr(self.provider, "fetch_synchronized_quotes", None)
        max_exec_age = int(getattr(self.runner_config, "max_execution_quote_age_ms", 3000) or 3000)
        max_ref_age = int(getattr(self.runner_config, "max_reference_quote_age_ms", 3000) or 3000)
        max_skew = int(getattr(self.runner_config, "max_quote_skew_ms", 1500) or 1500)
        max_desync = Decimal(str(getattr(self.runner_config, "max_venue_desync_pct", "0.08") or "0.08"))

        fallback_candidate: Optional[ExecutionQuoteInput] = None
        for ex in pref:
            meta = None
            if callable(get_meta):
                try:
                    meta = get_meta(ex, signal.symbol, now_ts=now_sec)
                except TypeError:
                    try:
                        meta = get_meta(ex, signal.symbol)
                    except Exception:
                        meta = None
                except Exception:
                    meta = None
            spec = self._extract_meta_spec(meta)
            if spec is None:
                continue
            tick_dec, qty_step_dec, min_qty_dec, min_notional_dec, mult_dec = spec
            target_tick = signal_tick_size if signal_tick_size > 0 else tick_dec

            if callable(fetch_sync):
                try:
                    sync = fetch_sync(
                        ex,
                        signal.symbol,
                        meta,
                        reference_exchange=reference_exchange,
                        now_ms=now_ms,
                        max_ref_age_ms=max_ref_age,
                        max_exec_age_ms=max_exec_age,
                        max_skew_ms=max_skew,
                        basis_threshold_pct=max_desync,
                    )
                    eq = getattr(sync, "exec_quote", None)
                    if eq is not None:
                        aligned = _align_bid_ask_to_tick(
                            bid_ticks=getattr(eq, "bid_ticks", None),
                            ask_ticks=getattr(eq, "ask_ticks", None),
                            bid_raw=getattr(eq, "bid_raw", None),
                            ask_raw=getattr(eq, "ask_raw", None),
                            source_tick=tick_dec,
                            target_tick=target_tick,
                        )
                        if aligned is not None:
                            sync_scale = Decimal(str(getattr(sync, "price_scale", 1) or 1))
                            q_in = ExecutionQuoteInput(
                                execution_exchange=ex,
                                bid_ticks=aligned[0],
                                ask_ticks=aligned[1],
                                tick_size=target_tick,
                                quote_available_ts_ms=_quote_received_ts_ms(eq, now_ms),
                                max_quote_age_ms=max_exec_age,
                                price_scale=sync_scale if sync_scale > 0 else Decimal("1"),
                                abs_basis_pct=(
                                    Decimal(str(sync.abs_basis_pct))
                                    if getattr(sync, "abs_basis_pct", None) is not None
                                    else None
                                ),
                                qty_step=qty_step_dec if qty_step_dec > 0 else D("1"),
                                min_qty=min_qty_dec if min_qty_dec > 0 else D("1"),
                                min_notional_usd=min_notional_dec if min_notional_dec > 0 else D("5"),
                                contract_multiplier=mult_dec if mult_dec > 0 else D("1"),
                                btc_circuit_breaker_active=bool(btc_shock_active),
                            )
                            if getattr(sync, "status", "") == "OK":
                                return q_in
                            if fallback_candidate is None:
                                fallback_candidate = q_in
                            continue
                except Exception:
                    # Never silently bypass basis validation on fetch_sync failure (P1-3).
                    continue

            try:
                q = self._fetch_venue_quote(
                    ex, signal.symbol, now_sec, meta=meta, monitor_priority=False
                )
                if q is not None:
                    aligned = _align_bid_ask_to_tick(
                        bid_ticks=getattr(q, "bid", None),
                        ask_ticks=getattr(q, "ask", None),
                        bid_raw=getattr(q, "bid_raw", None),
                        ask_raw=getattr(q, "ask_raw", None),
                        source_tick=tick_dec,
                        target_tick=target_tick,
                    )
                    if aligned is not None:
                        return ExecutionQuoteInput(
                            execution_exchange=ex,
                            bid_ticks=aligned[0],
                            ask_ticks=aligned[1],
                            tick_size=target_tick,
                            quote_available_ts_ms=_quote_received_ts_ms(q, now_ms),
                            max_quote_age_ms=max_exec_age,
                            abs_basis_pct=None,
                            qty_step=qty_step_dec if qty_step_dec > 0 else D("1"),
                            min_qty=min_qty_dec if min_qty_dec > 0 else D("1"),
                            min_notional_usd=min_notional_dec if min_notional_dec > 0 else D("5"),
                            contract_multiplier=mult_dec if mult_dec > 0 else D("1"),
                            btc_circuit_breaker_active=bool(btc_shock_active),
                        )
            except Exception:
                continue

        return fallback_candidate

    def _track_research_signal_counterfactual(
        self,
        *,
        strategy_id: StrategyId,
        signal: StructuralSignal,
        signal_id: str,
        reference_exchange: str,
        tick_size: Decimal,
        execution_result: Mapping[str, Any],
        now_ms: int,
        interval_ms: int = 60_000,
    ) -> None:
        """Register VEB/LSR structural signal in OpportunityTracker under fair P0-1 quotas."""
        if not self.opportunity_tracker.enabled:
            return
        try:
            root_id = self.opportunity_tracker.register_root_opportunity(
                primary_event_id=signal_id,
                symbol=signal.symbol,
                direction=signal.direction.value,
                registered_market_ts_ms=signal.signal_candle_ts_ms,
                registered_available_ts_ms=now_ms,
                primary_trigger_source=f"research:{strategy_id.value}",
                reference_exchange=reference_exchange,
                baseline_outcome=(
                    "POSITION_OPENED" if execution_result.get("opened") else "REJECTED"
                ),
                baseline_reject_reason=execution_result.get("reject_reason"),
                baseline_stage_reached="STRUCTURAL_SIGNAL",
                metadata={"strategy_id": strategy_id.value, "signal_id": signal_id},
            )
            if not root_id:
                return
            imp_id = build_impulse_hypothesis_id(
                root_opportunity_id=root_id,
                impulse_open_ts=(signal.signal_candle_ts_ms - int(interval_ms)) // 1000,
                impulse_close_ts=signal.signal_candle_ts_ms // 1000,
                direction=signal.direction.value,
                reference_exchange=reference_exchange,
            )
            seq_id = self.opportunity_tracker.causal_store.reserve_decision_sequence_id(
                decision_ts_ms=now_ms,
                symbol=signal.symbol,
            )
            # Use causal signal close ticks (NEVER swept reference_level_ticks, P0-4).
            sig_close_raw = signal.features_dict().get("signal_close_ticks")
            entry_t = (
                int(execution_result["entry_ticks"])
                if execution_result.get("entry_ticks")
                else (int(sig_close_raw) if sig_close_raw is not None else None)
            )
            stop_t = execution_result.get("stop_ticks") or signal.reference_stop_ticks
            risk_usd = float(execution_result.get("actual_risk_usd") or 2.0)
            anchor = build_causal_entry_anchor(
                root_opportunity_id=root_id,
                impulse_hypothesis_id=imp_id,
                anchor_type="E2",
                direction=signal.direction.value,
                anchor_market_ts_ms=signal.signal_candle_ts_ms,
                anchor_available_ts_ms=min(now_ms, signal.decision_ts_ms),
                decision_ts_ms=now_ms,
                decision_sequence_id=seq_id,
                entry_eligible_ts_ms=now_ms,
                reference_price_ticks=int(entry_t) if entry_t else None,
                executable_quote_ticks=(
                    int(execution_result["entry_ticks"])
                    if execution_result.get("entry_ticks")
                    else None
                ),
                entry_quote_available_ts_ms=(
                    now_ms if execution_result.get("entry_ticks") else None
                ),
                initial_stop_ticks=int(stop_t) if stop_t else None,
                initial_risk_usd=risk_usd,
                reference_exchange=reference_exchange,
                execution_exchange=execution_result.get("execution_exchange"),
                tick_size=str(tick_size),
                config_hash=signal.config_hash,
                stop_model_version=f"{strategy_id.value}_STRUCTURAL_V1",
                build_commit=self._build_commit,
                run_id=self._run_id,
                metadata={"strategy_id": strategy_id.value, "signal_id": signal_id},
            )
            stream_key = MarketStreamKey(
                exchange=reference_exchange,
                symbol=signal.symbol,
                market_type="PERP",
                data_kind="BEST_QUOTE",
                stream_generation=1,
            )
            ref_entry_px = float(Decimal(int(entry_t)) * tick_size) if entry_t else None
            stop_px = float(Decimal(int(stop_t)) * tick_size) if stop_t else None
            sampled = self.opportunity_tracker.register_anchor_and_sample(
                anchor=anchor,
                cohort=SamplingCohort.E2_STRUCTURAL,
                symbol=signal.symbol,
                reference_entry_price=ref_entry_px,
                executable_entry_price=(
                    float(Decimal(int(execution_result["entry_ticks"])) * tick_size)
                    if execution_result.get("entry_ticks")
                    else None
                ),
                structural_stop_price=stop_px,
                trajectory_kind=TrajectoryKind.REFERENCE_TRAJECTORY,
                stream_key=stream_key,
                strategy_id=strategy_id.value,
            )
            tracked = bool(sampled and sampled.get("trajectory_id"))
            with db.connect(self._db_path) as conn:
                conn.execute(
                    """
                    UPDATE apc_research_signals
                    SET root_opportunity_id = ?, counterfactual_tracked = ?
                    WHERE signal_id = ?
                    """,
                    (root_id, 1 if tracked else 0, signal_id),
                )
        except Exception:
            logger.debug("Research counterfactual tracking skipped", exc_info=True)

    def step_research_strategies(
        self,
        *,
        now_ts_ms: Optional[int] = None,
        btc_shock_active: bool = False,
    ) -> dict[str, int]:
        """Priority-4 (`RULE 29`) closed-bar evaluation across independent ResearchUniverse.

        Groups enabled strategies by their configured timeframe (`1m`/`5m`/`15m`,
        default `15m`) so VEB & LSR on the same TF share one cached REST fetch per bar.
        """
        if not self.flags.veb_enabled and not self.flags.lsr_enabled:
            return {"symbols_evaluated": 0, "signals": 0, "opened": 0}

        eval_ms = int(now_ts_ms) if now_ts_ms is not None else int(time.time() * 1000)
        now_sec = eval_ms // 1000

        tf_groups: dict[str, list[StrategyId]] = {}
        if self.flags.veb_enabled:
            tf_groups.setdefault(self.veb_timeframe, []).append(StrategyId.VEB)
        if self.flags.lsr_enabled:
            tf_groups.setdefault(self.lsr_timeframe, []).append(StrategyId.LSR)

        self.refresh_universe_if_due(now_ts_ms=eval_ms)
        symbols = self.universe.eligible_symbols()
        if not symbols:
            return {"symbols_evaluated": 0, "signals": 0, "opened": 0}

        evaluated = 0
        signals_found = 0
        opened_count = 0

        for tf, strat_ids in tf_groups.items():
            interval_ms = timeframe_to_ms(tf)
            closed_bar_ms = (eval_ms // interval_ms) * interval_ms
            max_ttl_sec = max(
                (
                    int(self.router.veb_config.entry_ttl_sec)
                    if sid == StrategyId.VEB
                    else int(self.router.lsr_config.entry_ttl_sec)
                )
                for sid in strat_ids
            )
            max_ttl_ms = max_ttl_sec * 1000

            pending: list[tuple[str, Any]] = []
            for sym in symbols:
                bar_key = (sym, tf)
                with self._lock:
                    if self._last_evaluated_bar.get(bar_key, -1) >= closed_bar_ms:
                        continue
                    # Avoid re-evaluating expired bars after a restart (P1-1b).
                    if (
                        bar_key not in self._last_evaluated_bar
                        and (eval_ms - closed_bar_ms) >= max_ttl_ms
                    ):
                        self._last_evaluated_bar[bar_key] = closed_bar_ms
                        continue
                inst = self.universe.get_instrument(sym)
                if inst is None or inst.tick_size <= 0:
                    continue
                pending.append((sym, inst))
            if not pending:
                continue

            def _fetch_one(item: tuple[str, Any]) -> tuple[str, Any, tuple[ClosedCandle, ...]]:
                s, ins = item
                c_rows = self.candle_cache.fetch_once_for_minute(
                    reference_exchange=ins.reference_exchange,
                    symbol=s,
                    expected_close_ts_ms=closed_bar_ms,
                    timeframe=tf,
                    fetch_fn=lambda ref_ex, sym_arg, t=ins.tick_size, cur_tf=tf: self._fetch_closed_candles_for_cache(
                        ref_ex, sym_arg, t, now_sec, timeframe=cur_tf
                    ),
                )
                return (s, ins, c_rows)

            if len(pending) > 1:
                with ThreadPoolExecutor(max_workers=min(4, len(pending))) as pool:
                    fetched_items = list(pool.map(_fetch_one, pending))
            else:
                fetched_items = [_fetch_one(pending[0])]

            for sym, inst, candles in fetched_items:
                bar_key = (sym, tf)
                sym_eval_ms = int(now_ts_ms) if now_ts_ms is not None else int(time.time() * 1000)
                has_fresh_bar = bool(candles) and candles[-1].close_ts_ms >= closed_bar_ms
                if not has_fresh_bar:
                    # Exchange hasn't published the newly closed bar yet — retry next cycle
                    # until entry TTL expires, rather than skipping the entire 15m window (v1.2.5.7 #1).
                    if (sym_eval_ms - closed_bar_ms) >= max_ttl_ms:
                        with self._lock:
                            self._last_evaluated_bar[bar_key] = closed_bar_ms
                    continue

                with self._lock:
                    self._last_evaluated_bar[bar_key] = closed_bar_ms

                evaluated += 1
                seq_id = self.opportunity_tracker.causal_store.reserve_decision_sequence_id(
                    decision_ts_ms=sym_eval_ms,
                    symbol=sym,
                )
                snapshot = self.candle_cache.build_snapshot(
                    reference_exchange=inst.reference_exchange,
                    symbol=sym,
                    decision_ts_ms=sym_eval_ms,
                    decision_sequence_id=seq_id,
                    tick_size=inst.tick_size,
                    timeframe=tf,
                )
                routed = self.router.evaluate_snapshot(
                    snapshot,
                    quote_provider=lambda sid, sig, ref_ex=inst.reference_exchange, t=inst.tick_size, s_ms=sym_eval_ms: self._build_execution_quote_for_signal(
                        sid,
                        sig,
                        reference_exchange=ref_ex,
                        signal_tick_size=t,
                        now_ms=s_ms,
                        btc_shock_active=btc_shock_active,
                    ),
                    now_ts_ms=sym_eval_ms,
                    only_strategies=strat_ids,
                )

                for sid_enum in strat_ids:
                    res = routed.get(sid_enum.value)
                    if not isinstance(res, dict) or "evaluation" not in res:
                        continue
                    ev = res["evaluation"]
                    ex_res = res.get("execution")
                    if ev.status != SignalStatus.STRUCTURAL_SIGNAL or ev.signal is None or not isinstance(ex_res, dict):
                        continue
                    signals_found += 1
                    if ex_res.get("opened") and ex_res.get("position_id"):
                        opened_count += 1
                        try:
                            with db.connect(self._db_path) as conn:
                                pos_row = conn.execute(
                                    "SELECT * FROM apc_research_positions WHERE position_id = ?",
                                    (ex_res["position_id"],),
                                ).fetchone()
                            if pos_row is not None:
                                feats = ev.signal.features_dict()
                                card = (
                                    format_veb_open_card(dict(pos_row), feats)
                                    if sid_enum == StrategyId.VEB
                                    else format_lsr_open_card(dict(pos_row), feats)
                                )
                                self._emit_notification(card)
                        except Exception:
                            logger.warning("Research open card delivery failed", exc_info=True)

                    if ex_res.get("signal_id"):
                        self._track_research_signal_counterfactual(
                            strategy_id=sid_enum,
                            signal=ev.signal,
                            signal_id=str(ex_res["signal_id"]),
                            reference_exchange=inst.reference_exchange,
                            tick_size=inst.tick_size,
                            execution_result=ex_res,
                            now_ms=sym_eval_ms,
                            interval_ms=interval_ms,
                        )

        return {
            "symbols_evaluated": evaluated,
            "signals": signals_found,
            "opened": opened_count,
        }

    def _fetch_stream_observation(
        self, key: MarketStreamKey, now_ms: int
    ) -> Optional[TrajectoryObservation]:
        """Fetch one shared stream observation for all subscribed counterfactual trajectories (#127)."""
        now_sec = now_ms // 1000
        ex = str(key.exchange or "").strip().lower()
        sym = str(key.symbol or "").strip().upper()
        pref = self._resolve_research_execution_venues()
        get_meta = getattr(self.provider, "get_contract_meta", None)

        # Try reference quote first when stream key points to a reference feed.
        timed_ref = getattr(self.provider, "_timed_reference_quote", None)
        if ex in ("binance", "bybit") and callable(timed_ref):
            try:
                raw = timed_ref(ex, sym)
                if raw is not None and getattr(raw, "error", None) is None:
                    bid_raw = getattr(raw, "bid_raw", None)
                    ask_raw = getattr(raw, "ask_raw", None)
                    if (bid_raw is None or ask_raw is None) and isinstance(getattr(raw, "row", None), dict):
                        parsed = market_data_mod._extract_bid_ask_from_row(raw.row)
                        if parsed is not None:
                            bid_raw, ask_raw = parsed
                    if bid_raw is not None and ask_raw is not None and bid_raw > 0 and ask_raw >= bid_raw:
                        mid = float((Decimal(str(bid_raw)) + Decimal(str(ask_raw))) / Decimal("2"))
                        _m, tick = self._resolve_symbol_meta_and_tick(sym, now_sec)
                        bid_t = _px_to_ticks_floor(Decimal(str(bid_raw)), tick) if (tick and tick > 0) else None
                        ask_t = _px_to_ticks_ceil(Decimal(str(ask_raw)), tick) if (tick and tick > 0) else None
                        rx_ms = _quote_received_ts_ms(raw, now_ms)
                        return TrajectoryObservation(
                            sequence_number=0,
                            available_ts_ms=rx_ms,
                            received_ts_ms=rx_ms,
                            exchange_ts_ms=_quote_exchange_ts_ms(raw),
                            bid_ticks=bid_t,
                            ask_ticks=ask_t,
                            reference_mid=mid,
                            source=ex,
                            data_quality="OK",
                        )
            except Exception:
                pass

        # Fallback / execution venue quote
        allowed_exec = getattr(
            market_data_mod,
            "EXECUTION_CAPABLE_EXCHANGES",
            ("weex", "bingx", "bitunix", "binance", "bybit"),
        )
        venues_to_try = [ex] if ex in allowed_exec else list(pref)
        for v in venues_to_try:
            try:
                meta = None
                if callable(get_meta):
                    try:
                        meta = get_meta(v, sym, now_ts=now_sec)
                    except TypeError:
                        meta = get_meta(v, sym)
                q = self._fetch_venue_quote(v, sym, now_sec, meta=meta, monitor_priority=False)
                if q is not None and int(q.bid) > 0 and int(q.ask) >= int(q.bid):
                    spec = self._extract_meta_spec(meta)
                    tick = spec[0] if spec is not None else self._tick_cache.get(sym, Decimal("1"))
                    if getattr(q, "bid_raw", None) is not None and getattr(q, "ask_raw", None) is not None:
                        mid = float((Decimal(str(q.bid_raw)) + Decimal(str(q.ask_raw))) / Decimal("2"))
                    else:
                        mid = float(((Decimal(int(q.bid)) + Decimal(int(q.ask))) / Decimal("2")) * tick)
                    rx_ms = _quote_received_ts_ms(q, now_ms)
                    return TrajectoryObservation(
                        sequence_number=0,
                        available_ts_ms=rx_ms,
                        received_ts_ms=rx_ms,
                        exchange_ts_ms=_quote_exchange_ts_ms(q),
                        bid_ticks=int(q.bid),
                        ask_ticks=int(q.ask),
                        reference_mid=mid,
                        source=v,
                        data_quality="OK",
                    )
            except Exception:
                continue
        return None

    def step_opportunity_streams(
        self, *, now_ts_ms: Optional[int] = None
    ) -> dict[str, int]:
        """Priority-5 (`RULE 29`) 5s shared-stream trajectory polling & SQLite batch flush."""
        if not self.opportunity_tracker.enabled:
            return {"streams_polled": 0, "observations_recorded": 0, "completed": 0}
        eval_ms = int(now_ts_ms) if now_ts_ms is not None else int(time.time() * 1000)
        interval_ms = max(500, int(self.opportunity_tracker.config.sample_interval_ms))
        with self._lock:
            if (
                self._last_stream_poll_ms is not None
                and (eval_ms - self._last_stream_poll_ms) < interval_ms
            ):
                return {"streams_polled": 0, "observations_recorded": 0, "completed": 0}
            self._last_stream_poll_ms = eval_ms
        return self.opportunity_tracker.poll_active_streams(
            now_ms=eval_ms,
            fetch_fn=lambda key: self._fetch_stream_observation(key, eval_ms),
        )


__all__ = [
    "build_quota_allocator_for_flags",
    "ResearchRuntimeCoordinator",
]
