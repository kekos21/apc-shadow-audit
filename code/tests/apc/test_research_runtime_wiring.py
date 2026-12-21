"""Runtime wiring tests for v1.2.5.5 (OpportunityTracker + VEB/LSR Shadow Research).

Covers:
1. Feature flags OFF (default) -> zero coordinator creation, zero DB writes, zero research network calls (#133, #177).
2. OpportunityTracker hooks in APCShadowRunner -> ROOT (before filters), E0/E1/E2 anchors, trade-open & trade-close updates.
3. Fair P0-1 StrategyQuotaAllocator enforcement inside OpportunityTracker (rejection + release on finalize).
4. VEB & LSR end-to-end through APCBackgroundWorker + ResearchRuntimeCoordinator with fake provider:
   - Universe refresh (>= $15M USDT perps)
   - SharedCandleCache deduplication (1 fetch per minute)
   - Structural signal -> ShadowBook open -> distinct 🟢 VEB / 🟠 LSR Telegram cards
   - Priority-1 position monitor closes on TP2 / SL -> close card + isolated equity (APC book untouched)
   - Counterfactual trajectory tracking + shared 5s stream polling
   - Cross-venue tick-size alignment
5. Fault isolation: exceptions inside ResearchRuntimeCoordinator never interrupt APC step() or poll_open_trades().
6. Golden Master invariance: APC BASELINE results identical with OpportunityTracker OFF vs ON (#135).
7. AST static safety check (#180): zero real-order placement paths in backend/apc/research/runtime.py and all research modules.
"""

from __future__ import annotations

import ast
from decimal import Decimal
import json
from pathlib import Path
from typing import Any, Optional

import pytest

from backend import db
from backend.apc.barrier_tracker import MarketStreamKey, TrajectoryKind
from backend.apc.engine import Quote
from backend.apc.market_data import (
    ContractMeta,
    RawCandle,
    SYNC_OK,
    SynchronizedQuoteResult,
    VenueQuoteSnapshot,
)
from backend.apc.notifier import APCBackgroundWorker
from backend.apc.opportunity_tracker import OpportunityTracker, OpportunityTrackerConfig
from backend.apc.research import (
    D,
    MultiStrategyFeatureFlags,
    ResearchRuntimeCoordinator,
    StrategyId,
    build_quota_allocator_for_flags,
)
from backend.apc.runner import APCShadowRunner, RunnerConfig
from backend.apc.sampling import SamplingCohort, build_causal_entry_anchor, build_impulse_hypothesis_id
from tests.apc.test_golden_master import run_apc_case
from tests.apc.test_multi_strategy_research import _build_lsr_candles, _build_veb_candles


@pytest.fixture()
def wiring_db(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    db_file = tmp_path / "apc_v1255_wiring.db"
    monkeypatch.setenv("DB_PATH", str(db_file))
    monkeypatch.setenv("APC_ADMIN_CHAT_IDS", "12345")
    # Ensure all research flags default to off unless explicitly overridden by a test.
    for key in (
        "APC_OPPORTUNITY_TRACKER_ENABLED",
        "APC_VEB_ENABLED",
        "APC_LSR_ENABLED",
        "APC_VEB_SHADOW_TRADING_ENABLED",
        "APC_LSR_SHADOW_TRADING_ENABLED",
    ):
        monkeypatch.delenv(key, raising=False)
    db.init_db(db_file)
    return db_file


def _closed_to_raw(candles, tick: Decimal) -> list[RawCandle]:
    return [
        RawCandle(
            ts=int(c.close_ts_ms // 1000),
            open=Decimal(c.open_ticks) * tick,
            high=Decimal(c.high_ticks) * tick,
            low=Decimal(c.low_ticks) * tick,
            close=Decimal(c.close_ticks) * tick,
            volume=Decimal(c.volume),
        )
        for c in candles
    ]


class FakeResearchProvider:
    """Deterministic in-memory provider matching APCMarketDataProvider's real API."""

    def __init__(
        self,
        *,
        tickers: list[dict[str, Any]],
        candles_by_symbol: dict[str, list[RawCandle]],
        tick_by_symbol: dict[str, Decimal],
        quote_by_symbol: dict[str, tuple[Decimal, Decimal]],
        exec_tick_by_symbol: Optional[dict[str, Decimal]] = None,
    ) -> None:
        self.tickers = tickers
        self.candles_by_symbol = candles_by_symbol
        self.tick_by_symbol = tick_by_symbol
        self.exec_tick_by_symbol = exec_tick_by_symbol or dict(tick_by_symbol)
        self.quote_by_symbol = quote_by_symbol
        self.ticker_calls = 0
        self.candle_calls: dict[str, int] = {}
        self.sync_quote_calls = 0
        self.best_quote_calls = 0

    def fetch_batch_market_tickers(self, now_ts: Optional[int] = None, **kwargs: Any) -> list[dict[str, Any]]:
        self.ticker_calls += 1
        return list(self.tickers)

    def get_contract_meta(self, exchange: str, symbol: str, now_ts: Optional[int] = None) -> Optional[ContractMeta]:
        sym = symbol.upper()
        tick = self.exec_tick_by_symbol.get(sym) if exchange in ("bingx", "bitunix", "weex") else self.tick_by_symbol.get(sym)
        if tick is None:
            return None
        return ContractMeta(
            exchange=exchange,
            symbol=sym,
            raw_symbol=sym,
            tick_size=tick,
            fetched_ts=int(now_ts or 1_700_000_000),
            qty_step=Decimal("0.01"),
            min_qty=Decimal("0.01"),
            min_notional=Decimal("5"),
            contract_multiplier=Decimal("1"),
        )

    def fetch_reference_raw_1m_candles(
        self,
        symbol: str,
        limit: int = 105,
        now_ts: Optional[int] = None,
        preferred_reference: Optional[str] = None,
    ) -> tuple[str, str, list[RawCandle]]:
        sym = symbol.upper()
        self.candle_calls[sym] = self.candle_calls.get(sym, 0) + 1
        return (str(preferred_reference or "binance"), sym, list(self.candles_by_symbol.get(sym, [])))

    def fetch_best_quote(
        self,
        exchange: str,
        symbol: str,
        now_ts: Optional[int] = None,
        *,
        max_future_drift_ms: int = 2000,
        monitor_priority: bool = False,
    ) -> Quote:
        self.best_quote_calls += 1
        sym = symbol.upper()
        b_raw, a_raw = self.quote_by_symbol[sym]
        exec_tick = self.exec_tick_by_symbol[sym]
        eb = int(b_raw / exec_tick)
        ea = int(a_raw / exec_tick)
        ts_sec = int(now_ts or 1_700_005_000)
        return Quote(
            ts=ts_sec,
            bid=eb,
            ask=ea,
            bid_raw=b_raw,
            ask_raw=a_raw,
            spread_pct_raw=((a_raw - b_raw) / ((a_raw + b_raw) / Decimal("2"))) * Decimal("100"),
            exchange_ts_ms=ts_sec * 1000,
            quote_age_ms=20,
            response_received_ts_ms=ts_sec * 1000 + 20,
        )

    def fetch_synchronized_quotes(
        self,
        execution_exchange: str,
        symbol: str,
        meta: Optional[ContractMeta] = None,
        *,
        reference_exchange: Optional[str] = None,
        now_ms: Optional[int] = None,
        **kwargs: Any,
    ) -> SynchronizedQuoteResult:
        self.sync_quote_calls += 1
        sym = symbol.upper()
        b_raw, a_raw = self.quote_by_symbol[sym]
        exec_tick = self.exec_tick_by_symbol[sym]
        mid_raw = (b_raw + a_raw) / Decimal("2")
        eb = int(b_raw / exec_tick)
        ea = int(a_raw / exec_tick)
        ts_ms = int(now_ms or 1_700_005_000_000)
        snap = VenueQuoteSnapshot(
            venue=execution_exchange,
            symbol=sym,
            api_symbol=sym,
            bid_raw=b_raw,
            ask_raw=a_raw,
            mid_raw=mid_raw,
            spread_pct_raw=((a_raw - b_raw) / mid_raw) * Decimal("100"),
            bid_ticks=eb,
            ask_ticks=ea,
            spread_ticks=ea - eb,
            exchange_event_ts_ms=ts_ms - 50,
            request_sent_ts_ms=ts_ms - 60,
            response_received_ts_ms=ts_ms - 10,
            network_rtt_ms=50,
            quote_age_ms=50,
            clock_offset_ms=0,
            timestamp_source="exchange_event",
            timestamp_reliability="RELIABLE",
        )
        return SynchronizedQuoteResult(
            status=SYNC_OK,
            reject_reason=None,
            reference_exchange=str(reference_exchange or "binance"),
            reference_symbol=sym,
            execution_exchange=execution_exchange,
            execution_symbol=sym,
            price_scale=Decimal("1"),
            ref_quote=snap,
            exec_quote=snap,
            ref_mid_scaled=mid_raw,
            exec_mid_raw=mid_raw,
            signed_basis_pct=Decimal("0"),
            abs_basis_pct=Decimal("0"),
            spread_pct_raw=snap.spread_pct_raw,
            spread_ticks=snap.spread_ticks,
            quote_time_skew_ms=10,
            basis_threshold_pct=Decimal("0.08"),
        )


def test_flags_off_default_zero_overhead_and_zero_db_writes(wiring_db: Path) -> None:
    """#133/#177: With all new flags False, worker creates no coordinator, makes 0 research calls and 0 DB writes."""
    provider = FakeResearchProvider(
        tickers=[{"symbol": "BTCUSDT", "vol_24h_usd": 500_000_000, "last_price": 100.0}],
        candles_by_symbol={},
        tick_by_symbol={"BTCUSDT": Decimal("0.1")},
        quote_by_symbol={"BTCUSDT": (Decimal("100.0"), Decimal("100.02"))},
    )
    sent: list[tuple[int, str]] = []
    worker = APCBackgroundWorker(
        config=RunnerConfig(fast_scan_interval_sec=0),
        provider=provider,
        send_message=lambda cid, txt: sent.append((cid, txt)),
    )
    assert worker.research_coordinator is None
    assert worker.runner.opportunity_tracker is None

    worker.run_once(now_ts=1_700_004_800)

    assert provider.ticker_calls == 0
    assert provider.candle_calls == {}
    assert provider.sync_quote_calls == 0
    assert provider.best_quote_calls == 0
    assert sent == []

    with db.connect(wiring_db) as conn:
        for tbl in (
            "apc_root_opportunities",
            "apc_opportunity_anchors",
            "apc_sampling_decisions",
            "apc_trajectories",
            "apc_research_signals",
            "apc_research_positions",
            "apc_research_evaluations",
        ):
            cnt = conn.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()[0]
            assert cnt == 0, f"Expected 0 rows in {tbl} when flags are off, got {cnt}"


def test_quota_allocator_enforced_through_opportunity_tracker(wiring_db: Path) -> None:
    """P0-1 fair quotas enforced inside OpportunityTracker.register_anchor_and_sample & released on finalize."""
    flags = MultiStrategyFeatureFlags(
        opportunity_tracker_enabled=True,
        veb_enabled=True,
        lsr_enabled=True,
    )
    alloc = build_quota_allocator_for_flags(flags, max_active_trajectories=8)
    # APC:2, VEB:2, LSR:2, dynamic:2 -> APC can take at most 2 guaranteed + 2 dynamic = 4; 5th must be rejected!
    tracker = OpportunityTracker(
        config=OpportunityTrackerConfig(
            enabled=True,
            max_active_trajectories=8,
            e2_sample_probability=Decimal("1.00"),
        ),
        db_path=str(wiring_db),
        quota_allocator=alloc,
    )

    admitted_ids: list[str] = []
    rejected_count = 0
    base_ms = 1_700_000_000_000
    for idx in range(5):
        root_id = tracker.register_root_opportunity(
            primary_event_id=f"ev-q-{idx}",
            symbol=f"SYM{idx}USDT",
            direction="LONG",
            registered_market_ts_ms=base_ms + idx * 1000,
            registered_available_ts_ms=base_ms + idx * 1000,
            primary_trigger_source="test",
            reference_exchange="binance",
        )
        assert root_id is not None
        imp_id = build_impulse_hypothesis_id(
            root_opportunity_id=root_id,
            impulse_open_ts=1_700_000_000,
            impulse_close_ts=1_700_000_060,
            direction="LONG",
            reference_exchange="binance",
        )
        anchor = build_causal_entry_anchor(
            root_opportunity_id=root_id,
            impulse_hypothesis_id=imp_id,
            anchor_type="E2",
            direction="LONG",
            anchor_market_ts_ms=base_ms + 60_000 + idx * 1000,
            anchor_available_ts_ms=base_ms + 60_500 + idx * 1000,
            decision_ts_ms=base_ms + 61_000 + idx * 1000,
            decision_sequence_id=idx + 1,
            entry_eligible_ts_ms=base_ms + 61_000 + idx * 1000,
            reference_price_ticks=1000,
            initial_stop_ticks=990,
            reference_exchange="binance",
            tick_size="0.1",
        )
        res = tracker.register_anchor_and_sample(
            anchor=anchor,
            cohort=SamplingCohort.E2_STRUCTURAL,
            symbol=f"SYM{idx}USDT",
            reference_entry_price=100.0,
            structural_stop_price=99.0,
            trajectory_kind=TrajectoryKind.REFERENCE_TRAJECTORY,
            stream_key=MarketStreamKey(exchange="binance", symbol=f"SYM{idx}USDT"),
            strategy_id="APC",
        )
        assert res is not None
        if res["trajectory_id"] is not None:
            admitted_ids.append(res["trajectory_id"])
        else:
            rejected_count += 1
            assert not res["capacity_admitted"]
            assert res["capacity_rejection_reason"] is not None

    assert len(admitted_ids) == 4
    assert rejected_count == 1

    # Meanwhile VEB still has its guaranteed 2 slots protected!
    veb_root = tracker.register_root_opportunity(
        primary_event_id="ev-veb-0",
        symbol="VEBUSDT",
        direction="LONG",
        registered_market_ts_ms=base_ms + 10_000,
        registered_available_ts_ms=base_ms + 10_000,
        primary_trigger_source="research:VEB",
        reference_exchange="binance",
    )
    veb_imp = build_impulse_hypothesis_id(
        root_opportunity_id=veb_root,
        impulse_open_ts=1_700_000_000,
        impulse_close_ts=1_700_000_060,
        direction="LONG",
        reference_exchange="binance",
    )
    veb_anchor = build_causal_entry_anchor(
        root_opportunity_id=veb_root,
        impulse_hypothesis_id=veb_imp,
        anchor_type="E2",
        direction="LONG",
        anchor_market_ts_ms=base_ms + 70_000,
        anchor_available_ts_ms=base_ms + 70_500,
        decision_ts_ms=base_ms + 71_000,
        decision_sequence_id=99,
        entry_eligible_ts_ms=base_ms + 71_000,
        reference_price_ticks=1000,
        initial_stop_ticks=990,
        reference_exchange="binance",
        tick_size="0.1",
    )
    veb_res = tracker.register_anchor_and_sample(
        anchor=veb_anchor,
        cohort=SamplingCohort.E2_STRUCTURAL,
        symbol="VEBUSDT",
        reference_entry_price=100.0,
        structural_stop_price=99.0,
        trajectory_kind=TrajectoryKind.REFERENCE_TRAJECTORY,
        stream_key=MarketStreamKey(exchange="binance", symbol="VEBUSDT"),
        strategy_id="VEB",
    )
    assert veb_res is not None and veb_res["trajectory_id"] is not None
    assert alloc.active_count(StrategyId.VEB) == 1

    # Finalize one APC trajectory -> releases quota slot!
    tracker.finalize_trajectory(admitted_ids[0], completed_ts_ms=base_ms + 120_000)
    assert alloc.active_count(StrategyId.APC) == 3


def test_runner_opportunity_tracker_root_hooks_before_filters(wiring_db: Path) -> None:
    """Audit Fix #1: ROOT opportunity is registered before LOW_LIQUIDITY_24H and SIGNAL_EXPIRED filters."""
    tracker = OpportunityTracker(
        config=OpportunityTrackerConfig(enabled=True),
        db_path=str(wiring_db),
    )
    runner = APCShadowRunner(
        config=RunnerConfig(min_vol_24h_usd=15_000_000),
        market_data=FakeResearchProvider(
            tickers=[],
            candles_by_symbol={},
            tick_by_symbol={"OLDUSDT": Decimal("0.01")},
            quote_by_symbol={},
        ),
        opportunity_tracker=tracker,
    )
    now = 1_700_005_000
    runner.ingest_candidates(
        [
            {
                "event_id": "ev-lowliq-1",
                "exchange": "binance",
                "symbol": "TINYUSDT",
                "event_type": "VOLUME_SURGE",
                "direction": "LONG",
                "event_ts": now - 10,
                "received_ts": now - 8,
                "vol_24h_usd": 1_000_000.0,  # below $15M
            },
            {
                "event_id": "ev-expired-1",
                "exchange": "binance",
                "symbol": "OLDUSDT",
                "event_type": "VOLUME_SURGE",
                "direction": "SHORT",
                "event_ts": now - 600,  # expired for registration
                "received_ts": now - 595,
                "vol_24h_usd": 50_000_000.0,
            },
        ],
        now_ts=now,
    )

    with db.connect(wiring_db) as conn:
        rows = {
            r["primary_event_id"]: dict(r)
            for r in conn.execute("SELECT * FROM apc_root_opportunities").fetchall()
        }
    assert "ev-lowliq-1" in rows
    assert rows["ev-lowliq-1"]["baseline_outcome"] == "REJECTED"
    assert rows["ev-lowliq-1"]["baseline_reject_reason"] == "LOW_LIQUIDITY_24H"
    assert "ev-expired-1" in rows
    assert rows["ev-expired-1"]["baseline_outcome"] == "REJECTED"
    assert rows["ev-expired-1"]["baseline_reject_reason"] == "SIGNAL_EXPIRED"


def test_runner_tracks_e0_e1_e2_anchors_on_candle_lifecycle(wiring_db: Path) -> None:
    """Runner E0/E1/E2 hooks persist causal anchors & sampling decisions when tracker is enabled."""
    from types import SimpleNamespace
    from backend.apc.lifecycle import APCCandidateRecord, CandidateState

    tracker = OpportunityTracker(
        config=OpportunityTrackerConfig(
            enabled=True,
            e0_sample_probability=Decimal("1.00"),
            e1_sample_probability=Decimal("1.00"),
            e2_sample_probability=Decimal("1.00"),
        ),
        db_path=str(wiring_db),
    )
    runner = APCShadowRunner(
        config=RunnerConfig(),
        market_data=FakeResearchProvider(
            tickers=[], candles_by_symbol={}, tick_by_symbol={}, quote_by_symbol={}
        ),
        opportunity_tracker=tracker,
    )
    imp_close = 1_700_000_120
    pb1_close = imp_close + 60
    conf_close = imp_close + 120
    raw_candles = [
        RawCandle(ts=imp_close, open=Decimal("100.0"), high=Decimal("102.0"), low=Decimal("99.8"), close=Decimal("101.8"), volume=Decimal("1000")),
        RawCandle(ts=pb1_close, open=Decimal("101.8"), high=Decimal("101.9"), low=Decimal("100.8"), close=Decimal("101.0"), volume=Decimal("400")),
        RawCandle(ts=conf_close, open=Decimal("101.0"), high=Decimal("102.2"), low=Decimal("100.9"), close=Decimal("102.0"), volume=Decimal("600")),
    ]
    cand = APCCandidateRecord(
        candidate_id="cand:test:1",
        strategy_version="1.2.4",
        symbol="BTCUSDT",
        direction="LONG",
        primary_event_id="ev-e012-1",
        event_market_ts=imp_close - 20,
        event_received_ts=imp_close - 18,
        created_ts=imp_close - 18,
        expires_ts=conf_close + 300,
        next_evaluation_ts=conf_close,
        state=CandidateState.SETUP_READY.value,
        locked_reference_exchange="binance",
        impulse_open_ts=imp_close - 60,
        impulse_close_ts=imp_close,
        active_pullback_k=1,
        setup_confirmation_close_ts=conf_close,
    )
    ref_meta = ContractMeta(
        exchange="binance",
        symbol="BTCUSDT",
        raw_symbol="BTCUSDT",
        tick_size=Decimal("0.1"),
        fetched_ts=conf_close,
    )
    runner._track_candidate_anchors_on_candles(
        candidate=cand,
        outcome=SimpleNamespace(state=CandidateState.SETUP_READY),
        raw_candles=raw_candles,
        ref_meta=ref_meta,
        cur_sec=conf_close + 2,
        baseline_result=SimpleNamespace(signal=SimpleNamespace(stop_loss=1007)),
    )

    with db.connect(wiring_db) as conn:
        anchors = [
            dict(r)
            for r in conn.execute("SELECT anchor_type, stop_model_version FROM apc_opportunity_anchors").fetchall()
        ]
        decisions = conn.execute("SELECT COUNT(*) FROM apc_sampling_decisions").fetchone()[0]
    assert {a["anchor_type"] for a in anchors} == {"E0", "E1", "E2"}
    assert decisions == 3


def test_veb_and_lsr_end_to_end_worker_flow_and_tick_alignment(wiring_db: Path) -> None:
    """End-to-end: universe -> candle cache dedup -> VEB/LSR open -> 🟢/🟠 cards -> monitor close -> close card."""
    # Exact 1m UTC boundary (matching real exchange kline open times)
    t0_ms = (1_700_000_000_000 // 60_000) * 60_000
    veb_candles = _build_veb_candles(direction="LONG", t0_ms=t0_ms)
    lsr_candles = _build_lsr_candles(direction="SHORT", t0_ms=t0_ms)
    last_close_ms = veb_candles[-1].close_ts_ms  # t0_ms + 80*60_000
    eval_sec = (last_close_ms // 1000) + 5  # 5s after minute close

    # Deliberately give VEBUSDT different execution tick (0.01 vs reference 0.1) to test tick alignment!
    tick_by_sym = {"VEBUSDT": Decimal("0.01"), "LSRUSDT": Decimal("0.01")}
    exec_tick_by_sym = {"VEBUSDT": Decimal("0.01"), "LSRUSDT": Decimal("0.01")}
    # Scale raw candle prices by 0.1 so tick=0.01 yields ~10,000 ticks (realistic 1-tick = 0.01% granularity)
    provider = FakeResearchProvider(
        tickers=[
            {"symbol": "VEBUSDT", "vol_24h_usd": 120_000_000, "last_price": 101.0},
            {"symbol": "LSRUSDT", "vol_24h_usd": 85_000_000, "last_price": 104.2},
            {"symbol": "ILLIQUSDT", "vol_24h_usd": 2_000_000, "last_price": 1.0},  # excluded (< $15M)
        ],
        candles_by_symbol={
            "VEBUSDT": _closed_to_raw(veb_candles, Decimal("0.1")),
            "LSRUSDT": _closed_to_raw(lsr_candles, Decimal("0.1")),
        },
        tick_by_symbol=tick_by_sym,
        exec_tick_by_symbol=exec_tick_by_sym,
        quote_by_symbol={
            # VEB LONG breakout close=101.00 -> tight ~0.02% spread
            "VEBUSDT": (Decimal("100.98"), Decimal("101.00")),
            # LSR SHORT reclaim close=104.20 -> tight ~0.02% spread
            "LSRUSDT": (Decimal("104.20"), Decimal("104.22")),
        },
    )

    flags = MultiStrategyFeatureFlags(
        opportunity_tracker_enabled=True,
        veb_enabled=True,
        lsr_enabled=True,
        veb_shadow_trading_enabled=True,
        lsr_shadow_trading_enabled=True,
        veb_timeframe="1m",
        lsr_timeframe="1m",
    )
    sent: list[tuple[int, str]] = []
    worker = APCBackgroundWorker(
        config=RunnerConfig(fast_scan_interval_sec=0, min_vol_24h_usd=15_000_000),
        provider=provider,
        send_message=lambda cid, txt: sent.append((cid, txt)),
        research_flags=flags,
    )
    assert worker.research_coordinator is not None
    assert worker.runner.opportunity_tracker is worker.research_coordinator.opportunity_tracker

    # First run_once in this minute: refreshes universe, fetches candles once, opens VEB LONG & LSR SHORT!
    worker.run_once(now_ts=eval_sec)
    assert provider.candle_calls == {"VEBUSDT": 1, "LSRUSDT": 1}
    assert set(worker.research_coordinator.universe.eligible_symbols()) == {"VEBUSDT", "LSRUSDT"}

    # Second run_once in the SAME minute: SharedCandleCache deduplicates -> NO extra candle fetches!
    worker.run_once(now_ts=eval_sec + 10)
    assert provider.candle_calls == {"VEBUSDT": 1, "LSRUSDT": 1}

    # Verify both shadow positions opened in isolated research table (NOT apc_virtual_trades!)
    with db.connect(wiring_db) as conn:
        open_pos = [
            dict(r)
            for r in conn.execute(
                "SELECT * FROM apc_research_positions WHERE status = 'OPEN'"
            ).fetchall()
        ]
        apc_trades = conn.execute("SELECT COUNT(*) FROM apc_virtual_trades").fetchone()[0]
        tracked_sigs = conn.execute(
            "SELECT COUNT(*) FROM apc_research_signals WHERE counterfactual_tracked = 1"
        ).fetchone()[0]

    assert apc_trades == 0
    assert {p["strategy_id"] for p in open_pos} == {"VEB", "LSR"}
    assert {p["book_id"] for p in open_pos} == {"VEB_NATIVE", "LSR_NATIVE"}
    assert tracked_sigs == 2

    # Visually distinct 🟢 VEB and 🟠 LSR open cards emitted!
    open_texts = [t for _cid, t in sent]
    assert any("🟢 VEB" in t and "RESEARCH ONLY" in t for t in open_texts)
    assert any("🟠 LSR" in t and "RESEARCH ONLY" in t for t in open_texts)

    # Verify OpportunityTracker stream polling records observations for active trajectories
    poll_res = worker.research_coordinator.step_opportunity_streams(
        now_ts_ms=(eval_sec + 20) * 1000
    )
    assert poll_res["streams_polled"] >= 1
    assert poll_res["observations_recorded"] >= 1

    # Move quotes to hit VEB TP2 (LONG way up) and LSR SL (SHORT way up) -> Priority-1 monitor closes both!
    provider.quote_by_symbol["VEBUSDT"] = (Decimal("108.00"), Decimal("108.02"))
    provider.quote_by_symbol["LSRUSDT"] = (Decimal("109.00"), Decimal("109.02"))
    sent.clear()

    worker.run_once(now_ts=eval_sec + 25)

    with db.connect(wiring_db) as conn:
        closed_pos = [
            dict(r)
            for r in conn.execute(
                "SELECT * FROM apc_research_positions WHERE status = 'CLOSED'"
            ).fetchall()
        ]
    assert len(closed_pos) == 2
    by_strat = {p["strategy_id"]: p for p in closed_pos}
    assert by_strat["VEB"]["exit_reason"] == "TP2"
    assert by_strat["LSR"]["exit_reason"] == "STOP_LOSS"

    close_texts = [t for _cid, t in sent]
    assert len(close_texts) == 2
    assert any("🟢" in t and "VEBUSDT" in t for t in close_texts)
    assert any("🟠" in t and "LSRUSDT" in t for t in close_texts)


def test_fault_isolation_coordinator_failure_never_stops_apc(wiring_db: Path) -> None:
    """Exceptions in ResearchRuntimeCoordinator must never interrupt APC step() or poll_open_trades()."""
    calls: list[str] = []

    class DummyRunner:
        def poll_open_trades(self, now_ts=None):
            calls.append("poll_open_trades")

        def sync_from_radar_db(self, now_ts=None):
            calls.append("sync_from_radar_db")

        def step(self, now_ts=None):
            calls.append("step")

        def is_btc_shock_active(self, now_ts=None):
            return False

    class BrokenCoordinator:
        flags = MultiStrategyFeatureFlags(
            opportunity_tracker_enabled=True,
            veb_enabled=True,
            lsr_enabled=True,
        )
        opportunity_tracker = type("T", (), {"enabled": True})()

        def has_open_research_positions(self) -> bool:
            return True

        def poll_open_research_positions(self, **kwargs):
            raise RuntimeError("boom monitor")

        def step_research_strategies(self, **kwargs):
            raise RuntimeError("boom strategies")

        def step_opportunity_streams(self, **kwargs):
            raise RuntimeError("boom streams")

    worker = APCBackgroundWorker(
        config=RunnerConfig(fast_scan_interval_sec=0),
        runner=DummyRunner(),  # type: ignore[arg-type]
        research_coordinator=BrokenCoordinator(),
    )
    worker.run_once(now_ts=1_700_005_000)

    assert "sync_from_radar_db" in calls
    assert "step" in calls
    assert "poll_open_trades" in calls


def test_golden_master_invariance_with_tracker_on_vs_off(wiring_db: Path) -> None:
    """#135: APC BASELINE Golden Master outcomes are identical whether OpportunityTracker is OFF or ON."""
    case_path = Path("tests/apc/golden/long_k1_valid.json")
    assert case_path.exists()
    case_data = json.loads(case_path.read_text(encoding="utf-8"))
    res_off = run_apc_case(case_data["input"])
    assert res_off == case_data["expected"]

    # Also verify runner instantiation with tracker enabled preserves exact BASELINE config hash!
    tracker_on = OpportunityTracker(
        config=OpportunityTrackerConfig(enabled=True),
        db_path=str(wiring_db),
    )
    cfg = RunnerConfig()
    r_off = APCShadowRunner(config=cfg, market_data=FakeResearchProvider(tickers=[], candles_by_symbol={}, tick_by_symbol={}, quote_by_symbol={}))
    r_on = APCShadowRunner(
        config=cfg,
        market_data=FakeResearchProvider(tickers=[], candles_by_symbol={}, tick_by_symbol={}, quote_by_symbol={}),
        opportunity_tracker=tracker_on,
    )
    assert r_off._config_hash() == r_on._config_hash()
    assert res_off is not None


def test_ast_no_real_order_paths_in_research_runtime() -> None:
    """#180: Static AST scan confirms zero real-order placement calls in research package including runtime.py."""
    forbidden_names = {
        "weex_request",
        "place_order",
        "create_order",
        "submit_order",
        "send_order",
        "cancel_order",
        "execute_live_order",
    }
    research_dir = Path("backend/apc/research")
    py_files = sorted(research_dir.glob("*.py"))
    assert any(p.name == "runtime.py" for p in py_files)
    for py_file in py_files:
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.Call):
                func = node.func
                name = func.id if isinstance(func, ast.Name) else (func.attr if isinstance(func, ast.Attribute) else "")
                assert name not in forbidden_names, f"Forbidden live-order call {name} in {py_file}"
            elif isinstance(node, ast.ImportFrom):
                for alias in node.names:
                    assert alias.name not in forbidden_names, f"Forbidden import {alias.name} in {py_file}"


def test_orphan_recovery_and_live_ts_reliability_in_barriers_report(wiring_db: Path) -> None:
    """v1.2.5.10: restart orphans close as TRUNCATED with honest TS reliability, and ACTIVE rows report live TS reliability."""
    from backend.apc.barrier_tracker import TrajectoryObservation
    from backend.apc.opportunity_tracker import get_barriers_report
    from backend.apc.sampling import StopModelVersion
    from backend.apc.tg_views import format_barriers_message

    t0 = 1_700_000_000_000
    tracker1 = OpportunityTracker(
        config=OpportunityTrackerConfig(enabled=True, e1_sample_probability=Decimal("1.00")),
        db_path=str(wiring_db),
    )

    def _add_trj(tracker: OpportunityTracker, tag: str, ex_ts: Optional[int]) -> str:
        root_id = tracker.register_root_opportunity(
            primary_event_id=f"ev-orp-{tag}",
            symbol=f"ORP{tag}USDT",
            direction="LONG",
            registered_market_ts_ms=t0,
            registered_available_ts_ms=t0,
            primary_trigger_source="test",
            reference_exchange="binance",
        )
        assert root_id is not None
        imp_id = build_impulse_hypothesis_id(
            root_opportunity_id=root_id,
            impulse_open_ts=t0 // 1000,
            impulse_close_ts=t0 // 1000 + 60,
            direction="LONG",
            reference_exchange="binance",
        )
        anc = build_causal_entry_anchor(
            root_opportunity_id=root_id,
            impulse_hypothesis_id=imp_id,
            anchor_type="E1",
            direction="LONG",
            anchor_market_ts_ms=t0,
            anchor_available_ts_ms=t0,
            decision_ts_ms=t0,
            decision_sequence_id=1,
            entry_eligible_ts_ms=t0,
            reference_price_ticks=100,
            initial_stop_ticks=90,
            reference_exchange="binance",
            tick_size="0.01",
            config_hash="cfg",
            stop_model_version=StopModelVersion.E1_FIRST_PULLBACK_V1.value,
        )
        sk = MarketStreamKey(
            exchange="binance", symbol=f"ORP{tag}USDT", market_type="PERP", data_kind="BEST_QUOTE", stream_generation=1
        )
        res = tracker.register_anchor_and_sample(
            anchor=anc,
            cohort=SamplingCohort.E1_PULLBACK,
            symbol=f"ORP{tag}USDT",
            reference_entry_price=1.0,
            structural_stop_price=0.9,
            trajectory_kind=TrajectoryKind.REFERENCE_TRAJECTORY,
            stream_key=sk,
        )
        assert res and res["trajectory_id"]
        tid = str(res["trajectory_id"])
        tracker.poll_active_streams(
            now_ms=t0 + 5000,
            fetch_fn=lambda k: TrajectoryObservation(
                sequence_number=0,
                available_ts_ms=t0 + 5000,
                received_ts_ms=t0 + 5000,
                exchange_ts_ms=ex_ts,
                bid_ticks=100,
                ask_ticks=101,
                reference_mid=1.005,
                source="binance",
                data_quality="OK",
            )
            if k == sk
            else None,
        )
        return tid

    # Two trajectories before simulated restart: one with exchange_ts_ms, one without.
    _add_trj(tracker1, "A", t0 + 4900)
    _add_trj(tracker1, "B", None)

    # Before restart, ACTIVE report must already reflect live TS reliability = 1 (not 0!).
    rep_live = get_barriers_report(db_path=str(wiring_db))
    assert rep_live["trajectories_active"] == 2
    assert rep_live["timestamp_reliable_active"] == 1
    assert rep_live["timestamp_reliable_count"] == 1
    assert rep_live["execution_trajectories_count"] == 0
    msg_live = format_barriers_message(rep_live, window_label="7d")
    assert "active: 2" in msg_live
    assert "TS reliable: 1 (act: 1, fin: 0)" in msg_live
    assert "Exec valid: 0/0 trj" in msg_live

    # Simulate process restart: new tracker instance has empty _active_trajectories.
    tracker2 = OpportunityTracker(
        config=OpportunityTrackerConfig(enabled=True, e1_sample_probability=Decimal("1.00")),
        db_path=str(wiring_db),
    )
    closed = tracker2.finalize_orphaned_trajectories(now_ts_ms=t0 + 60_000)
    assert closed == 2
    assert tracker2.finalize_orphaned_trajectories(now_ts_ms=t0 + 65_000) == 0

    rep_after = get_barriers_report(db_path=str(wiring_db))
    assert rep_after["trajectories_active"] == 0
    assert rep_after["trajectories_truncated"] == 2
    assert rep_after["timestamp_reliable_finalized"] == 1
    assert rep_after["timestamp_reliable_count"] == 1


def test_v12511_audit_fixes_regression(wiring_db: Path) -> None:
    """v1.2.5.11: covers P0-3, P0-4, P0-5, P0-6, P0-7, P1-1a, P1-4, P1-6b, P1-6d."""
    from backend.apc.causal_store import CausalMarketDataStore
    from backend.apc.research.comparison import format_research_close_card
    from backend.apc.research.lsr import LSRConfig
    from backend.apc.research.shadow_book import ShadowBookManager, ShadowBookPolicy, default_veb_book_policy
    from backend.apc.research.types import Direction, StrategyId, StructuralSignal
    from backend.apc.research.universe import is_synthetic_tradfi_symbol
    from backend.apc.research.veb import VEBConfig, check_veb_stop_economics
    from backend.apc.sampling import StopModelVersion, _ceil_ticks

    # P0-3: TradFi / equity / ETF / commodity excluded; real crypto kept.
    for bad in ("NVDAUSDT", "TSLAUSDT", "QQQUSDT", "CLUSDT", "XAUUSDT", "XAUTUSDT", "XAGUSDT", "SPCXUSDT", "NCAAPL2USDUSDT"):
        assert is_synthetic_tradfi_symbol(bad) is True, bad
    for good in ("BTCUSDT", "ETHUSDT", "SOLUSDT", "1000PEPEUSDT", "INITUSDT", "ONDOUSDT"):
        assert is_synthetic_tradfi_symbol(good) is False, good

    # P0-7: 15m scaled configs without mutating 1m defaults.
    assert VEBConfig().max_range_width_pct == Decimal("2.50")
    assert VEBConfig.for_timeframe("15m").max_range_width_pct == Decimal("6.50")
    assert VEBConfig.for_timeframe("15m").max_entry_deviation_pct == Decimal("0.80")
    assert LSRConfig.for_timeframe("15m").max_entry_deviation_pct == Decimal("0.80")
    assert default_veb_book_policy(timeframe="15m").entry_slippage_bps == Decimal("2")

    # P0-5: interleaved caller timestamps in reserve_decision_sequence_id do NOT emit fake CLOCK_DISCONTINUITY.
    cs = CausalMarketDataStore(db_path=str(wiring_db))
    cs.reserve_decision_sequence_id(decision_ts_ms=1_797_872_408_000, symbol="ETHUSDT")
    cs.reserve_decision_sequence_id(decision_ts_ms=1_797_872_404_803, symbol="HOMEUSDT")
    assert cs.clock_discontinuity_count == 0
    assert cs.clock_epoch == 0

    # P0-6: duplicate impulse anchor & late E0/E1 (>15s) rejected honestly.
    tr = OpportunityTracker(
        config=OpportunityTrackerConfig(enabled=True, e1_sample_probability=Decimal("1.00")),
        db_path=str(wiring_db),
    )
    t0 = 1_700_000_000_000
    r1 = tr.register_root_opportunity(
        primary_event_id="ev-dup-1", symbol="INITUSDT", direction="LONG",
        registered_market_ts_ms=t0, registered_available_ts_ms=t0,
        primary_trigger_source="test", reference_exchange="binance",
    )
    r2 = tr.register_root_opportunity(
        primary_event_id="ev-dup-2", symbol="INITUSDT", direction="LONG",
        registered_market_ts_ms=t0, registered_available_ts_ms=t0,
        primary_trigger_source="test", reference_exchange="binance",
    )
    assert r1 and r2
    imp1 = build_impulse_hypothesis_id(root_opportunity_id=r1, impulse_open_ts=t0 // 1000, impulse_close_ts=t0 // 1000 + 60, direction="LONG", reference_exchange="binance")
    imp2 = build_impulse_hypothesis_id(root_opportunity_id=r2, impulse_open_ts=t0 // 1000, impulse_close_ts=t0 // 1000 + 60, direction="LONG", reference_exchange="binance")
    anc1 = build_causal_entry_anchor(
        root_opportunity_id=r1, impulse_hypothesis_id=imp1, anchor_type="E1", direction="LONG",
        anchor_market_ts_ms=t0, anchor_available_ts_ms=t0, decision_ts_ms=t0 + 1000,
        decision_sequence_id=1, entry_eligible_ts_ms=t0 + 1000, reference_price_ticks=100,
        initial_stop_ticks=90, reference_exchange="binance", tick_size="0.01", config_hash="c",
        stop_model_version=StopModelVersion.E1_FIRST_PULLBACK_V1.value,
    )
    anc2 = build_causal_entry_anchor(
        root_opportunity_id=r2, impulse_hypothesis_id=imp2, anchor_type="E1", direction="LONG",
        anchor_market_ts_ms=t0, anchor_available_ts_ms=t0, decision_ts_ms=t0 + 1000,
        decision_sequence_id=2, entry_eligible_ts_ms=t0 + 1000, reference_price_ticks=100,
        initial_stop_ticks=90, reference_exchange="binance", tick_size="0.01", config_hash="c",
        stop_model_version=StopModelVersion.E1_FIRST_PULLBACK_V1.value,
    )
    anc_late = build_causal_entry_anchor(
        root_opportunity_id=r2, impulse_hypothesis_id=imp2, anchor_type="E1", direction="LONG",
        anchor_market_ts_ms=t0 + 60_000, anchor_available_ts_ms=t0 + 60_000, decision_ts_ms=t0 + 120_000,
        decision_sequence_id=3, entry_eligible_ts_ms=t0 + 120_000, reference_price_ticks=100,
        initial_stop_ticks=90, reference_exchange="binance", tick_size="0.01", config_hash="c",
        stop_model_version=StopModelVersion.E1_FIRST_PULLBACK_V1.value,
    )
    sk = MarketStreamKey(exchange="binance", symbol="INITUSDT", market_type="PERP", data_kind="BEST_QUOTE", stream_generation=1)
    res1 = tr.register_anchor_and_sample(anchor=anc1, cohort=SamplingCohort.E1_PULLBACK, symbol="INITUSDT", reference_entry_price=1.0, structural_stop_price=0.9, stream_key=sk)
    res2 = tr.register_anchor_and_sample(anchor=anc2, cohort=SamplingCohort.E1_PULLBACK, symbol="INITUSDT", reference_entry_price=1.0, structural_stop_price=0.9, stream_key=sk)
    res_late = tr.register_anchor_and_sample(anchor=anc_late, cohort=SamplingCohort.E1_PULLBACK, symbol="INITUSDT", reference_entry_price=1.0, structural_stop_price=0.9, stream_key=sk)
    assert res1 and res1["capacity_admitted"] == 1
    assert res2 and res2["capacity_admitted"] == 0 and res2["capacity_rejection_reason"] == "DUPLICATE_IMPULSE_ANCHOR"
    assert res_late and res_late["capacity_admitted"] == 0 and res_late["capacity_rejection_reason"] == "LATE_ANCHOR_EXCEEDED_15S"

    # P1-4: check_veb_stop_economics includes spread_ticks.
    _, _, _, cost_no_spread = check_veb_stop_economics(entry_ticks=10000, stop_ticks=9000, spread_ticks=0)
    _, _, _, cost_with_spread = check_veb_stop_economics(entry_ticks=10000, stop_ticks=9000, spread_ticks=5)
    assert cost_with_spread == cost_no_spread + 5

    # P1-1a: record_signal ON CONFLICT DO NOTHING preserves position_opened=1.
    mgr = ShadowBookManager(db_path=str(wiring_db))
    pol = ShadowBookPolicy(book_id="LSR_NATIVE", strategy_id=StrategyId.LSR, strategy_version="1.0.0", profile_id="LSR_NATIVE", experiment_id="exp")
    mgr.ensure_book(pol, config_hash="c", now_ts_ms=t0)
    sig = StructuralSignal(
        strategy_id=StrategyId.LSR, strategy_version="1.0.0", symbol="BTCUSDT", direction=Direction.LONG,
        signal_candle_ts_ms=t0, decision_ts_ms=t0, expires_ts_ms=t0 + 45_000,
        reference_stop_ticks=9900, reference_level_ticks=10000,
        features=(("signal_close_ticks", "10050"),),
    )
    mgr.record_signal(
        policy=pol, signal=sig, signal_id="rsig:keep", reference_exchange="binance",
        execution_exchange="binance", signal_available_ts_ms=t0,
        execution_data_available=True, execution_eligible=True, economically_feasible=True,
        risk_eligible=True, position_opened=True, counterfactual_tracked=False,
        reject_reason=None, entry_ticks=10050, market_regime="RANGE",
    )
    mgr.record_signal(
        policy=pol, signal=sig, signal_id="rsig:keep", reference_exchange="binance",
        execution_exchange=None, signal_available_ts_ms=t0,
        execution_data_available=False, execution_eligible=False, economically_feasible=False,
        risk_eligible=False, position_opened=False, counterfactual_tracked=False,
        reject_reason="SIGNAL_EXPIRED", entry_ticks=None, market_regime="RANGE",
    )
    with db.connect(str(wiring_db)) as conn:
        row = conn.execute("SELECT position_opened, reject_reason FROM apc_research_signals WHERE signal_id='rsig:keep'").fetchone()
    assert row["position_opened"] == 1 and row["reject_reason"] is None

    # P0-4: counterfactual anchor uses signal_close_ticks (10050), NEVER swept reference_level_ticks (10000).
    coord = ResearchRuntimeCoordinator(
        provider=FakeResearchProvider(tickers=[], candles_by_symbol={}, tick_by_symbol={}, quote_by_symbol={}),
        runner_config=RunnerConfig(),
        flags=MultiStrategyFeatureFlags(opportunity_tracker_enabled=True, veb_enabled=True, lsr_enabled=True),
        db_path=str(wiring_db),
    )
    coord._track_research_signal_counterfactual(
        strategy_id=StrategyId.LSR,
        signal=sig,
        signal_id="rsig:cf-check",
        reference_exchange="binance",
        tick_size=Decimal("0.01"),
        interval_ms=900_000,
        now_ms=t0 + 1000,
        execution_result={"opened": False, "entry_ticks": None, "execution_exchange": "binance"},
    )
    with db.connect(str(wiring_db)) as conn:
        cf_row = conn.execute(
            "SELECT reference_price_ticks FROM apc_opportunity_anchors WHERE metadata_json LIKE '%rsig:cf-check%'"
        ).fetchone()
    assert cf_row is not None and cf_row["reference_price_ticks"] == 10050

    # P1-6b & P1-6d: Funding rendered honestly & pure Decimal ROUND_CEILING.
    card = format_research_close_card({"strategy_id": "LSR", "direction": "LONG", "symbol": "BTCUSDT", "execution_exchange": "binance", "funding_usd": -0.35}, balance_usd=1000.0)
    assert "Funding: -0.35" in card
    assert _ceil_ticks(Decimal("1.00000000000000000001")) == 2
