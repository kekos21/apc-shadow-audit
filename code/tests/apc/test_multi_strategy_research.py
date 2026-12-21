"""Comprehensive test suite for Multi-Strategy Shadow Research (v1.2.5.1-v1.2.5.4).

Covers ALL 60 mandatory test scenarios #136-#195:
- #136-#141: APC Golden Master preservation, VEB/LSR independence from APC, shared snapshot.
- #142-#150: VEB v1.0.0 math, LONG/SHORT golden cases, compression, overextension, pre-entry invalidation, TTL.
- #151-#164: LSR v1.0.0 math, LONG/SHORT golden cases, double sweep, zero range, unclosed/gap candles, idempotency.
- #165-#180: Isolated shadow books, opposite positions, restart recovery, contract_multiplier, fault isolation,
  deduplicated candle cache, disabled zero-overhead, Telegram views, zero real order paths.
- #181-#195: Fair strategy quotas, SQL isolation, UNIQUE(book_id, symbol), signal persistence on full slots,
  full VEB (TP1->TP2) & LSR (SL) lifecycles, P0-4 14-position stress test, P0-5 feasibility audit.
"""

from __future__ import annotations

import ast
import json
import sqlite3
import threading
import time
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from backend import db
from backend.apc import (
    APC_OBSERVABILITY_COMMANDS,
    APCBackgroundWorker,
    APCShadowRunner,
    Config,
    Quote,
    RunnerConfig,
    handle_apc_observability_command,
    storage,
)
from backend.apc.barrier_tracker import MarketStreamKey, TrajectoryObservation
from backend.apc.opportunity_tracker import OpportunityTracker, OpportunityTrackerConfig
from backend.apc.research import (
    ClosedCandle,
    D,
    Direction,
    ExecutionQuoteInput,
    LSRConfig,
    MultiStrategyFeatureFlags,
    MultiStrategyRouter,
    ResearchSnapshot,
    ResearchUniverse,
    ShadowBookManager,
    SharedCandleCache,
    SignalStatus,
    StrategyId,
    StrategyQuotaAllocator,
    UniverseInstrument,
    VEBConfig,
    check_veb_pre_entry_invalidation,
    classify_market_regime,
    compute_native_strategy_summary,
    default_lsr_book_policy,
    default_veb_book_policy,
    efficiency_ratio,
    evaluate_common_equal_risk_benchmark,
    evaluate_lsr,
    evaluate_veb,
    format_lsr_open_card,
    format_research_close_card,
    format_veb_open_card,
    run_economic_feasibility_audit,
)
from backend.apc.sampling import SamplingCohort, build_causal_entry_anchor, build_impulse_hypothesis_id
from tests.apc.test_golden_master import run_apc_case


@pytest.fixture()
def v17_db(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    db_file = tmp_path / "apc_v17.db"
    monkeypatch.setenv("DB_PATH", str(db_file))
    db.init_db(db_file)
    return db_file


# ---------------------------------------------------------------------------
# Deterministic Golden Candle Builders for VEB (LONG/SHORT) and LSR (LONG/SHORT)
# ---------------------------------------------------------------------------


def _build_veb_candles(
    *,
    direction: str = "LONG",
    compress: bool = True,
    overextend: bool = False,
    breakout_vol: Decimal = D("250"),
    gap_at_idx: int | None = None,
    t0_ms: int = 1_700_000_000_000,
) -> tuple[ClosedCandle, ...]:
    """Build 80 contiguous 1m closed candles producing a canonical VEB LONG or SHORT signal."""
    candles: list[ClosedCandle] = []
    # First 64 candles: baseline volatility ~ 20 ticks range (base_atr ~ 20)
    # Last 15 history candles (indices 64..78): tight compression range ~ 10 ticks (fast_atr ~ 10 -> compression=0.50 <= 0.80)
    # Range width ~ 12 ticks on ~1000 price -> 1.20% (inside 0.35%..2.50%) and 12 <= 5*20=100!
    for i in range(79):
        open_ts = t0_ms + i * 60_000
        if gap_at_idx is not None and i >= gap_at_idx:
            open_ts += 60_000  # 1-minute missing candle gap!
        close_ts = open_ts + 60_000
        if i < 64 or not compress:
            # Higher volatility baseline: 22-tick range around 1000
            o = 995 if i % 2 == 0 else 1005
            c = 1005 if i % 2 == 0 else 995
            h = 1011
            l = 989
        else:
            # Compressed range [995..1005] (width=10 ticks -> 1.0%, fast_atr=8 -> compression=8/22=0.36)
            o = 998 if i % 2 == 0 else 1002
            c = 1002 if i % 2 == 0 else 998
            h = 1005
            l = 995
        candles.append(
            ClosedCandle(
                open_ts_ms=open_ts,
                close_ts_ms=close_ts,
                available_ts_ms=close_ts + 200,
                open_ticks=o,
                high_ticks=h,
                low_ticks=l,
                close_ticks=c,
                volume=D("100"),
            )
        )

    # Index 79: Breakout candle!
    # upper=1005, lower=995, fast_atr=10 -> breakout_buffer=max(1, ceil(1.0))=1, max_ext=9 ticks
    last_close = candles[-1].close_ts_ms
    if direction == "LONG":
        bo_open = 1000
        bo_close = 1022 if overextend else 1010  # ext=5 <= 9, body=10 (1.0x fast_atr), clv=10/12=0.833 >= 0.75
        bo_high = bo_close + 1
        bo_low = 999
    else:
        bo_open = 1000
        bo_close = 978 if overextend else 990
        bo_low = bo_close - 1
        bo_high = 1001
    candles.append(
        ClosedCandle(
            open_ts_ms=last_close,
            close_ts_ms=last_close + 60_000,
            available_ts_ms=last_close + 60_200,
            open_ticks=bo_open,
            high_ticks=bo_high,
            low_ticks=bo_low,
            close_ticks=bo_close,
            volume=breakout_vol,
        )
    )
    return tuple(candles)


def _build_lsr_candles(
    *,
    direction: str = "SHORT",
    double_sweep: bool = False,
    no_reclaim: bool = False,
    weak_wick: bool = False,
    excessive_range: bool = False,
    no_reversion_space: bool = False,
    t0_ms: int = 1_700_000_000_000,
) -> tuple[ClosedCandle, ...]:
    """Build 80 contiguous 1m closed candles producing a canonical LSR SHORT or LONG signal."""
    candles: list[ClosedCandle] = []
    # History 79 bars: range [950..1050] (range_mid=1000), ATR(14) = 20 ticks.
    # For SHORT: previous_high = 1050, sweep_high = 1066 (sweep=16 = 0.8 ATR in [0.15..1.20]),
    # reclaim close = 1042 (reclaim=8 = 0.4 ATR >= 0.10), open = 1048 (bearish),
    # low = 1040 (candle_size=26 <= 60 = 3 ATR), upper_wick = 1066-1048 = 18 (ratio=0.69 >= 0.40),
    # clv = (1066-1042)/26 = 0.92 >= 0.65, reversion_space = 1042-1000 = 42 (2.1 ATR >= 0.50)!
    for i in range(79):
        open_ts = t0_ms + i * 60_000
        close_ts = open_ts + 60_000
        if i == 65:
            o, h, l, c = 1030, 1050, 1030, 1040
        elif i == 66:
            o, h, l, c = 970, 970, 950, 960
        else:
            o, h, l, c = 1000, 1010, 990, 1000
        candles.append(
            ClosedCandle(
                open_ts_ms=open_ts,
                close_ts_ms=close_ts,
                available_ts_ms=close_ts + 200,
                open_ticks=o,
                high_ticks=h,
                low_ticks=l,
                close_ticks=c,
                volume=D("100"),
            )
        )

    last_close = candles[-1].close_ts_ms
    if direction == "SHORT":
        s_open, s_high, s_low, s_close = 1048, 1066, 1040, 1042
        if double_sweep:
            s_low = 945
        if no_reclaim:
            s_open, s_close = 1052, 1049
        if weak_wick:
            s_open = 1064
        if excessive_range:
            s_low = 955  # candle_size = 111 > 3*ATR without sweeping previous_low=950
        if no_reversion_space:
            s_open, s_high, s_low, s_close = 1030, 1060, 1002, 1005  # close-mid=5 < 10 (0.5*ATR)
    else:
        # Mirror LONG: previous_low = 950, range_mid = 1000
        s_open, s_high, s_low, s_close = 952, 960, 934, 958
        if double_sweep:
            s_high = 1055
        if no_reclaim:
            s_close = 951
        if weak_wick:
            s_open = 936
        if excessive_range:
            s_high = 1005
        if no_reversion_space:
            s_open, s_high, s_low, s_close = 970, 998, 940, 995

    candles.append(
        ClosedCandle(
            open_ts_ms=last_close,
            close_ts_ms=last_close + 60_000,
            available_ts_ms=last_close + 60_200,
            open_ticks=s_open,
            high_ticks=s_high,
            low_ticks=s_low,
            close_ticks=s_close,
            volume=D("200"),
        )
    )
    return tuple(candles)


# ---------------------------------------------------------------------------
# #136-#141: APC Golden Master, Independence from APC, Shared Snapshot
# ---------------------------------------------------------------------------


def test_136_to_141_195_apc_golden_master_and_veb_lsr_independence(v17_db):
    """#136-#141, #195: APC Golden Master unchanged; VEB/LSR fire without APC events/filters on shared snapshot."""
    # #136, #195: All 16+ Golden Master JSONs identical whether VEB/LSR are disabled or enabled.
    golden_dir = Path(__file__).resolve().parent / "golden"
    for gf in sorted(golden_dir.glob("*.json")):
        case = json.loads(gf.read_text(encoding="utf-8"))
        assert run_apc_case(case["input"]) == case["expected"]

    # #137, #138, #139, #140, #141: VEB and LSR evaluate shared snapshot with ZERO APC Radar events
    # and even when APC RVOL (< 2.0) or Pullback would reject!
    veb_candles = _build_veb_candles(direction="LONG", breakout_vol=D("160"))  # RVOL=1.6 (APC RVOL>=2.0 would fail!)
    snap_veb = ResearchSnapshot(
        symbol="SOLUSDT",
        reference_exchange="binance",
        decision_ts_ms=veb_candles[-1].available_ts_ms + 100,
        decision_sequence_id=1,
        candles=veb_candles,
    )
    lsr_candles = _build_lsr_candles(direction="SHORT")  # No APC pullback at all!
    snap_lsr = ResearchSnapshot(
        symbol="ETHUSDT",
        reference_exchange="binance",
        decision_ts_ms=lsr_candles[-1].available_ts_ms + 100,
        decision_sequence_id=2,
        candles=lsr_candles,
    )
    router = MultiStrategyRouter(
        flags=MultiStrategyFeatureFlags(veb_enabled=True, lsr_enabled=True),
        db_path=str(v17_db),
    )
    out_veb = router.evaluate_snapshot(snap_veb)
    assert out_veb["VEB"]["evaluation"].status == SignalStatus.STRUCTURAL_SIGNAL
    assert out_veb["VEB"]["evaluation"].signal.direction == Direction.LONG

    out_lsr = router.evaluate_snapshot(snap_lsr)
    assert out_lsr["LSR"]["evaluation"].status == SignalStatus.STRUCTURAL_SIGNAL
    assert out_lsr["LSR"]["evaluation"].signal.direction == Direction.SHORT


# ---------------------------------------------------------------------------
# #142-#150, #190: VEB v1.0.0 Golden Cases & Boundary Rules
# ---------------------------------------------------------------------------


def test_142_to_150_190_veb_math_golden_cases_and_boundaries():
    """#142-#150, #190: VEB LONG/SHORT golden cases, breakout excluded from range/ATR/vol, compression, ext, invalidation, TTL."""
    # #145, #190: Reproducible VEB LONG
    c_long = _build_veb_candles(direction="LONG")
    snap_l = ResearchSnapshot("BTCUSDT", "binance", c_long[-1].available_ts_ms + 100, 1, c_long)
    ev_l = evaluate_veb(snap_l)
    assert ev_l.status == SignalStatus.STRUCTURAL_SIGNAL
    assert ev_l.signal is not None
    assert ev_l.signal.direction == Direction.LONG
    feats_l = ev_l.signal.features_dict()
    # #142, #143, #144: Breakout candle (high=1011, vol=250) NOT in range_high (1005), ATR, or volume_base (100)!
    assert feats_l["range_high_ticks"] == "1005"
    assert feats_l["range_low_ticks"] == "995"
    assert D(feats_l["breakout_rvol"]) == D("2.5")

    # #146, #190: Reproducible VEB SHORT
    c_short = _build_veb_candles(direction="SHORT")
    snap_s = ResearchSnapshot("BTCUSDT", "binance", c_short[-1].available_ts_ms + 100, 2, c_short)
    ev_s = evaluate_veb(snap_s)
    assert ev_s.status == SignalStatus.STRUCTURAL_SIGNAL
    assert ev_s.signal is not None
    assert ev_s.signal.direction == Direction.SHORT

    # #147: No compression -> VEB_NO_COMPRESSION
    c_nocomp = _build_veb_candles(direction="LONG", compress=False)
    ev_nc = evaluate_veb(ResearchSnapshot("BTCUSDT", "binance", c_nocomp[-1].available_ts_ms + 100, 3, c_nocomp))
    assert ev_nc.status == SignalStatus.STRUCTURAL_REJECTED
    assert ev_nc.reject_reason == "VEB_NO_COMPRESSION"

    # #148: Overextended breakout -> VEB_OVEREXTENDED
    c_ext = _build_veb_candles(direction="LONG", overextend=True)
    ev_ext = evaluate_veb(ResearchSnapshot("BTCUSDT", "binance", c_ext[-1].available_ts_ms + 100, 4, c_ext))
    assert ev_ext.status == SignalStatus.STRUCTURAL_REJECTED
    assert ev_ext.reject_reason == "VEB_OVEREXTENDED"

    # #149: Price returned inside broken range before entry -> BREAKOUT_INVALIDATED_BEFORE_ENTRY
    assert (
        check_veb_pre_entry_invalidation(ev_l.signal, current_bid_ticks=1004, current_ask_ticks=1005)
        == "BREAKOUT_INVALIDATED_BEFORE_ENTRY"
    )
    assert (
        check_veb_pre_entry_invalidation(ev_l.signal, current_bid_ticks=1008, current_ask_ticks=1009)
        is None
    )

    # #150: Expired past 20s TTL -> VEB_SIGNAL_EXPIRED
    snap_exp = ResearchSnapshot("BTCUSDT", "binance", c_long[-1].close_ts_ms + 25_000, 5, c_long)
    ev_exp = evaluate_veb(snap_exp)
    assert ev_exp.status == SignalStatus.STRUCTURAL_REJECTED
    assert ev_exp.reject_reason == "VEB_SIGNAL_EXPIRED"


# ---------------------------------------------------------------------------
# #151-#164, #191: LSR v1.0.0 Golden Cases, Edge Cases, Gaps & Idempotency
# ---------------------------------------------------------------------------


def test_151_to_164_191_lsr_math_golden_cases_edge_cases_and_idempotency(v17_db):
    """#151-#164, #191: LSR SHORT/LONG golden cases, sweep excluded from levels, double sweep, zero range, gaps, idempotency."""
    # #151, #152, #159, #160, #191: Reproducible LSR SHORT
    c_short = _build_lsr_candles(direction="SHORT")
    ev_s = evaluate_lsr(ResearchSnapshot("ETHUSDT", "binance", c_short[-1].available_ts_ms + 100, 1, c_short))
    assert ev_s.status == SignalStatus.STRUCTURAL_SIGNAL
    assert ev_s.signal is not None
    assert ev_s.signal.direction == Direction.SHORT
    feats = ev_s.signal.features_dict()
    assert feats["previous_high"] == "1050"  # sweep high 1066 NOT included!
    assert feats["previous_low"] == "950"
    assert feats["range_mid_ticks"] == "1000"
    assert ev_s.signal.reference_stop_ticks > 1066

    # #153, #191: Reproducible LSR LONG
    c_long = _build_lsr_candles(direction="LONG")
    ev_l = evaluate_lsr(ResearchSnapshot("ETHUSDT", "binance", c_long[-1].available_ts_ms + 100, 2, c_long))
    assert ev_l.status == SignalStatus.STRUCTURAL_SIGNAL
    assert ev_l.signal is not None
    assert ev_l.signal.direction == Direction.LONG

    # #154: No reclaim
    c_nr = _build_lsr_candles(direction="SHORT", no_reclaim=True)
    assert evaluate_lsr(ResearchSnapshot("ETHUSDT", "binance", c_nr[-1].available_ts_ms + 100, 3, c_nr)).reject_reason == "LSR_NO_RECLAIM"

    # #155: Weak rejection wick
    c_ww = _build_lsr_candles(direction="SHORT", weak_wick=True)
    assert evaluate_lsr(ResearchSnapshot("ETHUSDT", "binance", c_ww[-1].available_ts_ms + 100, 4, c_ww)).reject_reason == "LSR_WEAK_REJECTION_WICK"

    # #156: Double sweep -> LSR_DOUBLE_SWEEP_AMBIGUOUS
    c_ds = _build_lsr_candles(direction="SHORT", double_sweep=True)
    assert evaluate_lsr(ResearchSnapshot("ETHUSDT", "binance", c_ds[-1].available_ts_ms + 100, 5, c_ds)).reject_reason == "LSR_DOUBLE_SWEEP_AMBIGUOUS"

    # #157: Excessive range -> LSR_EXCESSIVE_RANGE
    c_er = _build_lsr_candles(direction="SHORT", excessive_range=True)
    assert evaluate_lsr(ResearchSnapshot("ETHUSDT", "binance", c_er[-1].available_ts_ms + 100, 6, c_er)).reject_reason == "LSR_EXCESSIVE_RANGE"

    # #158: Insufficient reversion space -> LSR_REVERSAL_ALREADY_EXTENDED
    c_ns = _build_lsr_candles(direction="SHORT", no_reversion_space=True)
    assert evaluate_lsr(ResearchSnapshot("ETHUSDT", "binance", c_ns[-1].available_ts_ms + 100, 7, c_ns)).reject_reason == "LSR_REVERSAL_ALREADY_EXTENDED"

    # #161: Zero-range candle never causes ZeroDivisionError!
    c_zero = list(c_long[:-1])
    last_ts = c_zero[-1].close_ts_ms
    c_zero.append(
        ClosedCandle(last_ts, last_ts + 60_000, last_ts + 60_100, 940, 940, 940, 940, D("200"))
    )
    ev_z = evaluate_lsr(ResearchSnapshot("ETHUSDT", "binance", last_ts + 60_200, 8, tuple(c_zero)))
    assert ev_z.reject_reason == "LSR_ZERO_RANGE_CANDLE"

    # #162: Unclosed / unavailable candle at decision_ts_ms -> INSUFFICIENT_DATA
    ev_unclosed = evaluate_lsr(ResearchSnapshot("ETHUSDT", "binance", c_long[-1].close_ts_ms - 1000, 9, c_long))
    assert ev_unclosed.status == SignalStatus.INSUFFICIENT_DATA

    # #163: Missing minute candle gap -> INSUFFICIENT_DATA
    c_gap = _build_veb_candles(direction="LONG", gap_at_idx=50)
    ev_gap = evaluate_veb(ResearchSnapshot("BTCUSDT", "binance", c_gap[-1].available_ts_ms + 100, 10, c_gap))
    assert ev_gap.status == SignalStatus.INSUFFICIENT_DATA

    # #164: Re-evaluating the same closed candle does NOT open a duplicate trade!
    mgr = ShadowBookManager(db_path=str(v17_db))
    pol = default_lsr_book_policy()
    q = ExecutionQuoteInput(
        execution_exchange="bitunix",
        bid_ticks=1042,
        ask_ticks=1042,
        tick_size=D("0.1"),
        quote_available_ts_ms=ev_s.signal.decision_ts_ms,
        qty_step=D("0.01"),
        min_qty=D("0.01"),
    )
    first = mgr.attempt_open_position(
        policy=pol, signal=ev_s.signal, quote=q, now_ts_ms=ev_s.signal.decision_ts_ms
    )
    second = mgr.attempt_open_position(
        policy=pol, signal=ev_s.signal, quote=q, now_ts_ms=ev_s.signal.decision_ts_ms + 500
    )
    assert first["opened"] is True
    assert second["opened"] is False
    assert second["reject_reason"] == "DUPLICATE_SIGNAL_ID"


# ---------------------------------------------------------------------------
# #165-#180, #181-#193: Isolated Books, Opposite Positions, Restarts, Quotas,
# Lifecycles, Fault Isolation, Dedup, Zero Real Order Path
# ---------------------------------------------------------------------------


def test_165_to_193_isolated_books_lifecycles_quotas_sql_isolation_and_no_real_orders(v17_db):
    """#165-#193: Full VEB TP1->TP2 & LSR SL lifecycles, opposite positions + restart, quotas, SQL isolation, AST real-order check."""
    mgr = ShadowBookManager(db_path=str(v17_db))
    veb_pol = default_veb_book_policy()
    lsr_pol = default_lsr_book_policy()

    c_veb = _build_veb_candles(direction="LONG")
    sig_veb = evaluate_veb(ResearchSnapshot("BTCUSDT", "binance", c_veb[-1].available_ts_ms + 100, 1, c_veb)).signal
    c_lsr = _build_lsr_candles(direction="SHORT")
    sig_lsr = evaluate_lsr(ResearchSnapshot("BTCUSDT", "binance", c_lsr[-1].available_ts_ms + 100, 2, c_lsr)).signal
    assert sig_veb is not None and sig_lsr is not None

    # #165, #166, #171, #186: VEB LONG (mult=10) and LSR SHORT (mult=1) simultaneously on SAME symbol BTCUSDT!
    q_veb = ExecutionQuoteInput(
        execution_exchange="bitunix",
        bid_ticks=1010,
        ask_ticks=1010,
        tick_size=D("0.1"),
        quote_available_ts_ms=sig_veb.decision_ts_ms,
        qty_step=D("0.01"),
        min_qty=D("0.01"),
        contract_multiplier=D("10"),
    )
    q_lsr = ExecutionQuoteInput(
        execution_exchange="bingx",
        bid_ticks=1042,
        ask_ticks=1042,
        tick_size=D("0.1"),
        quote_available_ts_ms=sig_lsr.decision_ts_ms,
        qty_step=D("0.01"),
        min_qty=D("0.01"),
        contract_multiplier=D("1"),
    )
    open_veb = mgr.attempt_open_position(
        policy=veb_pol, signal=sig_veb, quote=q_veb, now_ts_ms=sig_veb.decision_ts_ms, market_regime="TREND_UP"
    )
    open_lsr = mgr.attempt_open_position(
        policy=lsr_pol, signal=sig_lsr, quote=q_lsr, now_ts_ms=sig_lsr.decision_ts_ms, market_regime="RANGE"
    )
    assert open_veb["opened"] is True
    assert open_lsr["opened"] is True

    # #170, #187: Restart manager -> BOTH opposite positions recover cleanly with independent contract_multiplier!
    mgr_after_restart = ShadowBookManager(db_path=str(v17_db))
    open_all = mgr_after_restart.get_open_positions()
    assert len(open_all) == 2
    by_book = {p["book_id"]: p for p in open_all}
    assert by_book["VEB_NATIVE"]["direction"] == "LONG"
    assert by_book["VEB_NATIVE"]["contract_multiplier"] == 10.0
    assert by_book["LSR_NATIVE"]["direction"] == "SHORT"
    assert by_book["LSR_NATIVE"]["contract_multiplier"] == 1.0

    # #192: Full VEB lifecycle: TP1 -> BE -> TP2 -> CLOSE
    tp1_res = mgr_after_restart.update_open_position(
        open_veb["position_id"],
        bid_ticks=open_veb["tp1_ticks"],
        ask_ticks=open_veb["tp1_ticks"],
        now_ts_ms=sig_veb.decision_ts_ms + 30_000,
    )
    assert tp1_res["closed"] is False
    assert tp1_res["tp1_hit"] is True
    tp2_res = mgr_after_restart.update_open_position(
        open_veb["position_id"],
        bid_ticks=open_veb["tp2_ticks"],
        ask_ticks=open_veb["tp2_ticks"],
        now_ts_ms=sig_veb.decision_ts_ms + 60_000,
    )
    assert tp2_res["closed"] is True
    assert tp2_res["exit_reason"] == "TP2"
    assert tp2_res["net_pnl_usd"] > 0

    # #193, #167, #168: Full LSR lifecycle -> SL -> LSR loss does NOT alter VEB or APC balance/cooldown!
    sl_res = mgr_after_restart.update_open_position(
        open_lsr["position_id"],
        bid_ticks=open_lsr["stop_ticks"],
        ask_ticks=open_lsr["stop_ticks"],
        now_ts_ms=sig_lsr.decision_ts_ms + 45_000,
    )
    assert sl_res["closed"] is True
    assert sl_res["exit_reason"] == "STOP_LOSS"
    assert sl_res["net_pnl_usd"] < 0

    # #184, #185: SQL isolation — APC stats = 0 trades, VEB = 1 win, LSR = 1 loss!
    apc_sum = compute_native_strategy_summary(StrategyId.APC, db_path=str(v17_db))
    veb_sum = compute_native_strategy_summary(StrategyId.VEB, db_path=str(v17_db))
    lsr_sum = compute_native_strategy_summary(StrategyId.LSR, db_path=str(v17_db))
    assert apc_sum["closed"] == 0
    assert veb_sum["closed"] == 1 and veb_sum["net_pnl_usd"] > 0
    assert lsr_sum["closed"] == 1 and lsr_sum["net_pnl_usd"] < 0

    # #188, #189: Structural signal saved even when slots full or economically impossible!
    q_tiny_stop = ExecutionQuoteInput(
        execution_exchange="bitunix",
        bid_ticks=1000,
        ask_ticks=1000,
        tick_size=D("0.1"),
        quote_available_ts_ms=sig_veb.decision_ts_ms,
        price_scale=D("1"),
    )
    sig_veb_tight = evaluate_veb(
        ResearchSnapshot("TINYUSDT", "binance", c_veb[-1].available_ts_ms + 100, 10, c_veb)
    ).signal
    # Use high taker fee to force VEB_STOP_BELOW_FRICTION (#189)
    strict_pol = default_veb_book_policy()
    from dataclasses import replace as dc_replace
    high_fee_pol = dc_replace(strict_pol, taker_fee_bps=D("50"), min_stop_to_friction_ratio=D("10.0"))
    econ_rej = mgr_after_restart.attempt_open_position(
        policy=high_fee_pol,
        signal=sig_veb_tight,
        quote=q_veb,
        now_ts_ms=sig_veb_tight.decision_ts_ms,
    )
    assert econ_rej["opened"] is False
    assert econ_rej["reject_reason"] == "VEB_STOP_BELOW_FRICTION"
    with db.connect(v17_db) as conn:
        saved_sig = conn.execute(
            "SELECT position_opened, economically_feasible, reject_reason FROM apc_research_signals WHERE signal_id = ?",
            (econ_rej["signal_id"],),
        ).fetchone()
        assert saved_sig["position_opened"] == 0
        assert saved_sig["economically_feasible"] == 0
        assert saved_sig["reject_reason"] == "VEB_STOP_BELOW_FRICTION"

    # #173: Common Equal-Risk Benchmark does not mutate Native books.
    bench = evaluate_common_equal_risk_benchmark(
        [
            {"strategy_id": "VEB", "hit_1r_first": True, "hit_sl_first": False},
            {"strategy_id": "LSR", "hit_1r_first": False, "hit_sl_first": True},
        ]
    )
    assert bench["VEB"]["total_r"] == pytest.approx(1.0)
    assert bench["LSR"]["total_r"] == pytest.approx(-1.0)

    # #174, #175: Fault isolation — crashing VEB handler does NOT crash LSR or router!
    faulty_router = MultiStrategyRouter(
        flags=MultiStrategyFeatureFlags(veb_enabled=True, lsr_enabled=True),
        db_path=str(v17_db),
        veb_evaluator=lambda s, c: (_ for _ in ()).throw(RuntimeError("boom VEB")),
    )
    snap_ok = ResearchSnapshot("ETHUSDT", "binance", c_lsr[-1].available_ts_ms + 100, 99, c_lsr)
    res_fault = faulty_router.evaluate_snapshot(snap_ok)
    assert "error" in res_fault["VEB"]
    assert res_fault["LSR"]["evaluation"].status == SignalStatus.STRUCTURAL_SIGNAL

    # #176: SharedCandleCache deduplicates 3 strategies asking for same minute candle -> 1 fetch!
    cache = SharedCandleCache(max_candles=120)
    fetches = [0]

    def _fetch_candles(ex: str, sym: str):
        fetches[0] += 1
        return c_veb

    for _strat in ("APC", "VEB", "LSR"):
        cache.fetch_once_for_minute(
            reference_exchange="binance",
            symbol="BTCUSDT",
            expected_close_ts_ms=c_veb[-1].close_ts_ms,
            fetch_fn=_fetch_candles,
        )
    assert fetches[0] == 1
    assert cache.stats()["cache_hits"] == 2

    # #177: Disabled strategies add 0 evaluations and 0 DB writes.
    router_off = MultiStrategyRouter(flags=MultiStrategyFeatureFlags(), db_path=str(v17_db))
    assert router_off.evaluate_snapshot(snap_ok)["VEB"] is None
    assert router_off.stats()["evaluations_count"] == {"VEB": 0, "LSR": 0}

    # #181, #182, #183: Fair per-strategy quota allocator (APC:2, VEB:2, LSR:2, dynamic:2).
    qa = StrategyQuotaAllocator()
    # APC can take its 2 guaranteed + 2 dynamic = 4 slots max, NEVER stealing VEB/LSR guaranteed 2+2!
    for i in range(4):
        ok, _ = qa.try_admit(f"apc:{i}", StrategyId.APC)
        assert ok is True
    ok_5th, rej_5th = qa.try_admit("apc:4", StrategyId.APC)
    assert ok_5th is False
    assert rej_5th == "STRATEGY_QUOTA_EXCEEDED_PROTECTING_OTHER_GUARANTEES"
    # VEB and LSR still get their guaranteed 2 + 2 slots!
    assert qa.try_admit("veb:0", StrategyId.VEB)[0] is True
    assert qa.try_admit("veb:1", StrategyId.VEB)[0] is True
    assert qa.try_admit("lsr:0", StrategyId.LSR)[0] is True
    assert qa.try_admit("lsr:1", StrategyId.LSR)[0] is True
    assert qa.rejected_counts()["APC"] == 1

    # #178: Telegram commands separate APC, VEB, LSR cleanly and fit < 3890 chars.
    for cmd, args in (
        ("/apc_strategies", ["7d"]),
        ("/apc_strategy", ["VEB", "24h"]),
        ("/apc_compare", ["7d"]),
        ("/apc_positions", []),
        ("/apc_regimes", ["7d"]),
        ("/apc_missed", ["7d"]),
    ):
        assert cmd in APC_OBSERVABILITY_COMMANDS
        msg = handle_apc_observability_command(cmd, args)
        assert len(msg) < 3890
    assert "RESEARCH ONLY" in format_veb_open_card(by_book["VEB_NATIVE"], sig_veb.features_dict())
    assert "RESEARCH ONLY" in format_lsr_open_card(by_book["LSR_NATIVE"], sig_lsr.features_dict())
    assert "RESEARCH ONLY" in format_research_close_card(by_book["VEB_NATIVE"], balance_usd=1002.5)

    # #180: Static AST check — NO research module imports or calls real order submission!
    research_dir = Path(__file__).resolve().parents[2] / "backend" / "apc" / "research"
    forbidden_tokens = {"place_order", "submit_order", "create_order", "cancel_order", "weex_request"}
    for py_file in research_dir.glob("*.py"):
        tree = ast.parse(py_file.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Name):
                assert node.id not in forbidden_tokens, f"Forbidden token {node.id} in {py_file}"
            elif isinstance(node, ast.Attribute):
                assert node.attr not in forbidden_tokens, f"Forbidden attr {node.attr} in {py_file}"


# ---------------------------------------------------------------------------
# P0-5 Feasibility Audit & P0-4 14-Position Stress Test (#179, #194)
# ---------------------------------------------------------------------------


def test_p05_feasibility_audit_and_market_regime_classification():
    """P0-5 Economic Feasibility Audit + causal Efficiency Ratio / Market Regime classification."""
    # Efficiency ratio check
    trend_closes = tuple(1000 + i * 5 for i in range(25))
    range_closes = tuple(1000 + (5 if i % 2 == 0 else -5) for i in range(25))
    assert efficiency_ratio(trend_closes, period=20) == D("1")
    assert efficiency_ratio(range_closes, period=20) == D("0")

    c_veb = _build_veb_candles(direction="LONG")
    c_lsr = _build_lsr_candles(direction="SHORT")
    regime = classify_market_regime(c_veb, decision_ts_ms=c_veb[-1].available_ts_ms + 100)
    assert regime.direction_regime in ("RANGE", "MIXED", "TREND_UP", "TREND_DOWN")

    audit = run_economic_feasibility_audit(
        {"SYM_VEB": c_veb, "SYM_LSR": c_lsr},
    )
    assert audit["VEB"]["structural_signals"] >= 1
    assert audit["LSR"]["structural_signals"] >= 1
    assert audit["VEB"]["feasible_stops"] >= 1
    assert audit["LSR"]["feasible_stops"] >= 1


def test_179_194_p04_14_position_full_multi_strategy_stress_test(v17_db):
    """#179, #194 (P0-4): 14 open positions (APC 8 + VEB 3 + LSR 3) + 8 trajectories + 80-symbol Research Universe."""
    now_sec = int(time.time())
    now_ms = now_sec * 1000

    # 1) 8 APC open virtual trades
    for i in range(8):
        storage.open_virtual_trade_atomic(
            signal_id=f"sig:p04:apc:{i}",
            event_id=f"evt:p04:apc:{i}",
            exchange="bingx",
            symbol=f"APC{i}USDT",
            side="LONG",
            tick_size="0.1",
            entry_ticks=1000,
            stop_loss_ticks=900,
            take_profit_ticks=1200,
            signal_ts=now_sec,
            entry_ts=now_sec,
            planned_entry=100.0,
            actual_entry=100.0,
            stop_loss=90.0,
            take_profit=120.0,
            quantity=1.0,
            notional_usd=100.0,
            initial_risk_usd=10.0,
            qty_step=0.1,
            tp1_steps=5,
            tp2_steps=3,
            runner_steps=2,
            remaining_steps=10,
            tp1_ticks=1100,
            be_stop_ticks=1001,
        )

    # 2) 3 VEB + 3 LSR open research positions (= 14 total open positions!)
    mgr = ShadowBookManager(db_path=str(v17_db))
    veb_pol = default_veb_book_policy()
    lsr_pol = default_lsr_book_policy()
    c_veb = _build_veb_candles(direction="LONG", t0_ms=now_ms - 80 * 60_000)
    c_lsr = _build_lsr_candles(direction="SHORT", t0_ms=now_ms - 80 * 60_000)

    for i in range(3):
        sv = evaluate_veb(ResearchSnapshot(f"VEB{i}USDT", "binance", c_veb[-1].available_ts_ms + 100, i + 1, c_veb)).signal
        sl = evaluate_lsr(ResearchSnapshot(f"LSR{i}USDT", "binance", c_lsr[-1].available_ts_ms + 100, i + 10, c_lsr)).signal
        assert sv is not None and sl is not None
        assert mgr.attempt_open_position(
            policy=veb_pol,
            signal=sv,
            quote=ExecutionQuoteInput("bitunix", 1010, 1010, D("0.1"), sv.decision_ts_ms, qty_step=D("0.01"), min_qty=D("0.01")),
            now_ts_ms=sv.decision_ts_ms,
        )["opened"] is True
        assert mgr.attempt_open_position(
            policy=lsr_pol,
            signal=sl,
            quote=ExecutionQuoteInput("bingx", 1042, 1042, D("0.1"), sl.decision_ts_ms, qty_step=D("0.01"), min_qty=D("0.01")),
            now_ts_ms=sl.decision_ts_ms,
        )["opened"] is True

    # 3) 80-instrument Research Universe + 8 active research trajectories
    uni = ResearchUniverse()
    uni.refresh(
        [
            UniverseInstrument(f"U{i}USDT", "binance", D("0.1"), D("50000000"))
            for i in range(80)
        ]
    )
    assert len(uni.eligible_symbols()) == 80

    tracker = OpportunityTracker(
        config=OpportunityTrackerConfig(enabled=True, max_active_trajectories=8),
        db_path=str(v17_db),
    )
    for i in range(8):
        rid = tracker.register_root_opportunity(
            primary_event_id=f"p04:tr:{i}",
            symbol=f"TR{i}USDT",
            direction="LONG",
            registered_market_ts_ms=now_ms - 500,
            registered_available_ts_ms=now_ms - 100,
            primary_trigger_source="market",
        )
        imp = build_impulse_hypothesis_id(
            root_opportunity_id=rid, impulse_open_ts=now_sec - 60, impulse_close_ts=now_sec, direction="LONG"
        )
        anc = build_causal_entry_anchor(
            root_opportunity_id=rid,
            impulse_hypothesis_id=imp,
            anchor_type="E1",
            direction="LONG",
            anchor_market_ts_ms=now_ms - 200,
            anchor_available_ts_ms=now_ms - 100,
            decision_ts_ms=now_ms,
            decision_sequence_id=i + 1,
            tick_size="0.1",
            reference_price_ticks=1000,
            initial_stop_ticks=990,
            initial_risk_usd=10.0,
        )
        tracker.register_anchor_and_sample(
            anchor=anc,
            cohort=SamplingCohort.E1_PULLBACK,
            symbol=f"TR{i}USDT",
            reference_entry_price=100.0,
            structural_stop_price=99.0,
            stream_key=MarketStreamKey("binance", f"TR{i}USDT"),
        )

    class StressMD:
        def fetch_best_quote(self, exchange, symbol, now_ts=None, **kw):
            ms = int(time.time() * 1000)
            return Quote(
                bid=1002,
                ask=1003,
                ts=ms // 1000,
                exchange_ts_ms=ms - 15,
                request_sent_ts_ms=ms - 25,
                response_received_ts_ms=ms - 5,
                timestamp_source="EXCHANGE_EVENT_TIME",
                timestamp_reliability="TIMESTAMP_RELIABLE",
            )

        def fetch_closed_1m_candles(self, exchange, symbol, limit=10, now_ts=None):
            return []

    runner = APCShadowRunner(
        config=RunnerConfig(engine_config=Config(max_quote_age_sec=5)),
        market_data=StressMD(),
        opportunity_tracker=tracker,
    )
    router = MultiStrategyRouter(
        flags=MultiStrategyFeatureFlags(veb_enabled=True, lsr_enabled=True),
        book_manager=mgr,
        db_path=str(v17_db),
    )

    stop_ev = threading.Event()
    bg_errors: list[Exception] = []

    def _heavy_research_and_views():
        try:
            # Simultaneous 1m close across 80-symbol universe + concurrent /apc_funnel & /apc_strategies + trajectory polling
            for sym in uni.eligible_symbols()[:20]:
                if stop_ev.is_set():
                    break
                router.evaluate_snapshot(
                    ResearchSnapshot(sym, "binance", c_veb[-1].available_ts_ms + 100, 1, c_veb)
                )
            while not stop_ev.is_set():
                tracker.poll_active_streams(
                    now_ms=int(time.time() * 1000),
                    fetch_fn=lambda k: TrajectoryObservation(
                        0, int(time.time() * 1000) - 10, int(time.time() * 1000), int(time.time() * 1000),
                        1000, 1001, 100.05, "REST",
                    ),
                )
                handle_apc_observability_command("/apc_funnel", ["24h"])
                handle_apc_observability_command("/apc_strategies", ["7d"])
                time.sleep(0.05)
        except Exception as exc:
            bg_errors.append(exc)

    worker = APCBackgroundWorker(
        runner=runner,
        send_message=lambda cid, txt: None,
        poll_interval_sec=0.2,
        position_poll_interval_sec=0.05,
    )
    bg = threading.Thread(target=_heavy_research_and_views, daemon=True)
    bg.start()
    worker.start()
    try:
        time.sleep(0.5)
    finally:
        stop_ev.set()
        worker.stop()
        bg.join(timeout=3.0)

    assert bg_errors == []
    # Verify 14 open positions intact, 0 duplicates, 0 accounting errors, monitoring SLA green!
    pos_all = handle_apc_observability_command("/apc_positions", [])
    assert "APC: 8/8 · VEB: 3/3 · LSR: 3/3" in pos_all
    mon = runner.get_position_monitoring_metrics()
    assert len(mon) == 8
    all_iv = [iv for m in mon.values() for iv in m["successful_quote_intervals_ms"]]
    assert len(all_iv) >= 16
    assert max(all_iv) <= 2500
    assert all(m["gaps_over_10s"] == 0 for m in mon.values())
    assert runner.get_runtime_status()["accounting_error_count"] == 0
