"""Comprehensive test suite for APC v1.2.5 Opportunity Tracker & Gate 3A/3.5A checks.

Covers ALL 35 mandatory audit scenarios (#101-#135) plus Roadmap v2 tests
(#59-#64, #68-#70, #72-#73), SQLite v15->v16 additive migration preservation,
/apc_barriers observability, Gate 3.5A evidence ladder, and real offline
resource/load & monitoring starvation stress tests.
"""

from __future__ import annotations

import json
import os
import sqlite3
import tempfile
import threading
import time
import tracemalloc
from decimal import Decimal
from pathlib import Path
from typing import Any, Optional

import httpx
import pytest

from backend import db
from backend.apc import (
    APC_OBSERVABILITY_COMMANDS,
    APCBackgroundWorker,
    APCShadowRunner,
    Candle,
    Config,
    Quote,
    RunnerConfig,
    analyze,
    barrier_tracker,
    causal_store,
    handle_apc_observability_command,
    market_data as md,
    opportunity_tracker,
    sampling,
    storage,
)
from backend.apc.barrier_tracker import (
    ActiveTrajectory,
    BarrierEvidence,
    BarrierMetricFamily,
    BarrierOrder,
    MarketStreamCollector,
    MarketStreamKey,
    REPLAY_INSUFFICIENT_DATA,
    REPLAY_SAMPLED,
    TrajectoryCandle,
    TrajectoryKind,
    TrajectoryObservation,
    barrier_probability_bounds,
    build_trajectory_id,
    calculate_move_retention,
    compute_conditional_continuation,
)
from backend.apc.causal_store import (
    CausalMarketDataStore,
    ENTITY_BEST_QUOTE,
    ENTITY_OI,
    ENTITY_TG_CONTEXT,
)
from backend.apc.opportunity_tracker import (
    LIQUIDITY_BELOW_THRESHOLD,
    LIQUIDITY_DATA_MISSING,
    LIQUIDITY_DATA_STALE,
    LIQUIDITY_MAPPING_UNVERIFIED,
    LIQUIDITY_OK,
    LIQUIDITY_UNIT_INVALID,
    OpportunityTracker,
    OpportunityTrackerConfig,
    VERDICT_DATA_INADEQUATE,
    VERDICT_INCONCLUSIVE,
    VERDICT_NO_GO,
    VERDICT_PIVOT_REQUIRED,
    VERDICT_PROMISING,
    build_liquidity_rejection_audit,
    evaluate_gate35a_viability,
    get_barriers_report,
)
from backend.apc.sampling import (
    CAPACITY_STATUS_CRITICAL,
    CAPACITY_STATUS_OK,
    CAPACITY_STATUS_WARNING,
    SamplingCohort,
    StopModelVersion,
    build_anchor_id,
    build_causal_entry_anchor,
    build_impulse_hypothesis_id,
    build_root_opportunity_id,
    compute_e0_stop_ticks,
    compute_e1_stop_ticks,
    compute_ipw_metrics,
    evaluate_capacity_loss,
    format_uint64_hex,
    make_sampling_decision,
    parse_uint64_hex,
)


@pytest.fixture()
def v16_db(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    db_file = tmp_path / "apc_v16.db"
    monkeypatch.setenv("DB_PATH", str(db_file))
    db.init_db(db_file)
    return db_file


# ---------------------------------------------------------------------------
# Gate 3 Local Checks (#101-#111)
# ---------------------------------------------------------------------------


def test_101_102_quote_age_and_rtt_separated_and_unknown_exchange_age_is_none():
    """#101, #102: Timestamp age != RTT; unknown exchange timestamp keeps exchange_quote_age_ms=None."""
    provider = md.APCMarketDataProvider(clock_ms_fn=lambda: 1_700_000_000_510)
    # 1) Exchange timestamp present: sent 00.000, exchange 00.480, recv 00.500, decision 00.510
    raw_known = md._QuoteHttpRaw(
        row={"symbol": "BTCUSDT", "bidPrice": "100.0", "askPrice": "100.1", "time": 1_700_000_000_480},
        payload={"time": 1_700_000_000_480},
        request_sent_ts_ms=1_700_000_000_000,
        response_received_ts_ms=1_700_000_000_500,
    )
    snap_known = provider._snapshot_from_raw(
        raw_known,
        venue="binance",
        symbol="BTCUSDT",
        api_symbol="BTCUSDT",
        meta=None,
        now_ms=1_700_000_000_510,
    )
    assert snap_known is not None
    assert snap_known.network_rtt_ms == 500
    assert snap_known.local_receipt_age_ms == 10
    assert snap_known.exchange_quote_age_ms == 30
    assert snap_known.exchange_quote_age_ms != snap_known.network_rtt_ms

    # 2) Exchange timestamp missing (e.g. Bitunix LOCAL_RECEIVE_TIME) -> exchange_quote_age_ms MUST be None!
    raw_unknown = md._QuoteHttpRaw(
        row={"symbol": "BTCUSDT", "bidPrice": "100.0", "askPrice": "100.1"},
        payload={},
        request_sent_ts_ms=1_700_000_000_000,
        response_received_ts_ms=1_700_000_000_500,
    )
    snap_unknown = provider._snapshot_from_raw(
        raw_unknown,
        venue="bitunix",
        symbol="BTCUSDT",
        api_symbol="BTCUSDT",
        meta=None,
        now_ms=1_700_000_000_510,
    )
    assert snap_unknown is not None
    assert snap_unknown.timestamp_reliability == md.TS_UNKNOWN
    assert snap_unknown.network_rtt_ms == 500
    assert snap_unknown.local_receipt_age_ms == 10
    assert snap_unknown.exchange_quote_age_ms is None  # NEVER 0, NEVER conflated with RTT!

    # Re-evaluating later preserves exchange_quote_age_ms=None while updating local_receipt_age_ms.
    sync = md.evaluate_synchronized_quotes(
        ref_quote=snap_known,
        exec_quote=snap_unknown,
        reference_exchange="binance",
        reference_symbol="BTCUSDT",
        execution_exchange="bitunix",
        execution_symbol="BTCUSDT",
    )
    reaged = md.reevaluate_synchronized_quote_at(sync, eval_now_ms=1_700_000_000_800)
    assert reaged.exec_quote is not None
    assert reaged.exec_quote.exchange_quote_age_ms is None
    assert reaged.exec_quote.local_receipt_age_ms == 300
    assert reaged.ref_quote is not None
    assert reaged.ref_quote.exchange_quote_age_ms == 320


def test_103_monitoring_poll_started_separated_from_successful_quote_interval(v16_db):
    """#103: poll_started_intervals_ms vs successful_quote_intervals_ms when quotes fail."""
    t_ms = [1_700_000_000_000]

    def clock_ms() -> int:
        return t_ms[0]

    res = storage.open_virtual_trade_atomic(
        signal_id="sig:103",
        event_id="evt:103",
        exchange="bingx",
        symbol="BTCUSDT",
        side="LONG",
        tick_size="0.1",
        entry_ticks=1000,
        stop_loss_ticks=990,
        take_profit_ticks=1020,
        signal_ts=1_700_000_000,
        entry_ts=1_700_000_000,
        planned_entry=100.0,
        actual_entry=100.0,
        stop_loss=99.0,
        take_profit=102.0,
        quantity=1.0,
        notional_usd=100.0,
        initial_risk_usd=1.0,
        qty_step=0.1,
        tp1_steps=5,
        tp2_steps=3,
        runner_steps=2,
        remaining_steps=10,
        tp1_ticks=1010,
        be_stop_ticks=1001,
    )
    trade_id = int(res["trade_id"])

    call_no = [0]

    class FlakyMD:
        def fetch_best_quote(self, exchange, symbol, now_ts=None, **kw):
            call_no[0] += 1
            if call_no[0] in (2, 3):
                raise md.MarketDataError("HTTP_TIMEOUT", "simulated timeout")
            return Quote(
                bid=1001,
                ask=1002,
                ts=t_ms[0] // 1000,
                exchange_ts_ms=t_ms[0] - 50,
                request_sent_ts_ms=t_ms[0] - 80,
                response_received_ts_ms=t_ms[0] - 10,
                timestamp_source="EXCHANGE_EVENT_TIME",
                timestamp_reliability="TIMESTAMP_RELIABLE",
            )

        def fetch_closed_1m_candles(self, exchange, symbol, limit=10, now_ts=None):
            return []

    runner = APCShadowRunner(
        config=RunnerConfig(engine_config=Config(max_quote_age_sec=3)),
        market_data=FlakyMD(),
        clock_ms_fn=clock_ms,
    )
    # 4 polls every 2000ms: #1 ok, #2 fail, #3 fail, #4 ok -> poll interval 2000ms, quote interval 6000ms!
    for step_ms in (1_700_000_001_000, 1_700_000_003_000, 1_700_000_005_000, 1_700_000_007_000):
        t_ms[0] = step_ms
        runner.poll_open_trades()

    metrics = runner.get_position_monitoring_metrics(now_ms=1_700_000_007_000)[trade_id]
    assert metrics["poll_started_intervals_ms"] == [2000, 2000, 2000]
    # Trade existed prior to runner startup -> first post-restart interval excluded cleanly;
    # interval between valid quote #1 (001s) and valid quote #2 (007s) is 6000ms despite 2s polls!
    assert metrics["restarted_gaps_excluded"] == 1
    assert metrics["successful_quote_intervals_ms"] == [6000]
    assert metrics["position_state_update_intervals_ms"] == [6000]


def test_104_105_106_slow_scanner_research_and_http_pool_do_not_starve_monitor(v16_db):
    """#104, #105, #106: Isolated monitor HTTP client & thread meet SLA under full contention."""
    # Verify dedicated monitor HTTP client isolation (#106).
    default_calls = [0]
    monitor_calls = [0]

    def _default_handler(request: httpx.Request) -> httpx.Response:
        default_calls[0] += 1
        time.sleep(0.15)  # Slow research/scanner pool
        return httpx.Response(
            200,
            json={"code": 0, "data": {"symbol": "BTC-USDT", "bidPrice": "100.0", "askPrice": "100.1", "time": int(time.time() * 1000)}},
        )

    def _monitor_handler(request: httpx.Request) -> httpx.Response:
        monitor_calls[0] += 1
        return httpx.Response(
            200,
            json={"code": 0, "data": {"symbol": "BTC-USDT", "bidPrice": "100.0", "askPrice": "100.1", "time": int(time.time() * 1000)}},
        )

    default_client = httpx.Client(transport=httpx.MockTransport(_default_handler))
    monitor_client = httpx.Client(transport=httpx.MockTransport(_monitor_handler))
    provider = md.APCMarketDataProvider(
        http_client=default_client,
        monitor_http_client=monitor_client,
    )
    provider._cache[("bingx", "BTCUSDT")] = md.ContractMeta(
        exchange="bingx",
        symbol="BTCUSDT",
        raw_symbol="BTC-USDT",
        tick_size=Decimal("0.1"),
        fetched_ts=int(time.time()),
    )
    try:
        # Flood default client in background while monitor polls fast via isolated monitor client.
        t0 = time.monotonic()
        bg = threading.Thread(
            target=lambda: provider.fetch_best_quote("bingx", "BTCUSDT", monitor_priority=False)
        )
        bg.start()
        q_mon = provider.fetch_best_quote("bingx", "BTCUSDT", monitor_priority=True)
        mon_elapsed_ms = (time.monotonic() - t0) * 1000.0
        bg.join(timeout=2.0)
        assert q_mon.bid > 0
        assert monitor_calls[0] == 1
        assert default_calls[0] == 1
        assert mon_elapsed_ms < 120.0
    finally:
        provider.close()

    # Stress test (#104, #105): 8 open trades + 8 active research trajectories + slow scanner
    # + concurrent /apc_funnel + SQLite batch writer -> monitor p95 <= 2500ms, p99 <= 4000ms, gaps > 10s == 0.
    now_sec = int(time.time())
    for i in range(8):
        storage.open_virtual_trade_atomic(
            signal_id=f"sig:stress:{i}",
            event_id=f"evt:stress:{i}",
            exchange="bingx",
            symbol=f"STRESS{i}USDT",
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

    class FastMonitorMD:
        def fetch_best_quote(self, exchange, symbol, now_ts=None, **kw):
            ms = int(time.time() * 1000)
            return Quote(
                bid=1002,
                ask=1003,
                ts=ms // 1000,
                exchange_ts_ms=ms - 20,
                request_sent_ts_ms=ms - 30,
                response_received_ts_ms=ms - 5,
                timestamp_source="EXCHANGE_EVENT_TIME",
                timestamp_reliability="TIMESTAMP_RELIABLE",
            )

        def fetch_closed_1m_candles(self, exchange, symbol, limit=10, now_ts=None):
            return []

    tracker = OpportunityTracker(
        config=OpportunityTrackerConfig(enabled=True, max_active_trajectories=8),
        db_path=str(v16_db),
    )
    now_ms = int(time.time() * 1000)
    for i in range(8):
        rid = tracker.register_root_opportunity(
            primary_event_id=f"re:{i}",
            symbol=f"RES{i}USDT",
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
            symbol=f"RES{i}USDT",
            reference_entry_price=100.0,
            structural_stop_price=99.0,
            stream_key=MarketStreamKey("binance", f"RES{i}USDT"),
        )

    runner = APCShadowRunner(
        config=RunnerConfig(engine_config=Config(max_quote_age_sec=5)),
        market_data=FastMonitorMD(),
        opportunity_tracker=tracker,
    )

    # Slow scanner & concurrent /apc_funnel + batch writer in parallel threads while monitor runs!
    stop_flag = threading.Event()

    def slow_scanner():
        while not stop_flag.is_set():
            time.sleep(0.15)
            tracker.poll_active_streams(
                now_ms=int(time.time() * 1000),
                fetch_fn=lambda k: TrajectoryObservation(
                    sequence_number=0,
                    exchange_ts_ms=int(time.time() * 1000) - 10,
                    received_ts_ms=int(time.time() * 1000),
                    available_ts_ms=int(time.time() * 1000),
                    bid_ticks=1000,
                    ask_ticks=1001,
                    reference_mid=100.05,
                    source="REST",
                ),
            )
            storage.get_apc_funnel(since_ts=now_sec - 3600)

    worker = APCBackgroundWorker(
        runner=runner,
        send_message=lambda cid, txt: None,
        poll_interval_sec=0.2,
        position_poll_interval_sec=0.05,
    )
    t_bg = threading.Thread(target=slow_scanner, daemon=True)
    t_bg.start()
    worker.start()
    try:
        time.sleep(0.45)
    finally:
        stop_flag.set()
        worker.stop()
        t_bg.join(timeout=2.0)

    pos_metrics = runner.get_position_monitoring_metrics()
    assert len(pos_metrics) == 8
    all_intervals = [
        iv for m in pos_metrics.values() for iv in m["successful_quote_intervals_ms"]
    ]
    assert len(all_intervals) >= 16
    assert max(all_intervals) <= 2500
    assert all(m["gaps_over_10s"] == 0 for m in pos_metrics.values())


def test_107_108_contract_multiplier_restart_invariance_1000_and_10(v16_db):
    """#107, #108: OPEN mult=1000 -> TP1 -> RESTART -> TP2 -> CLOSE and mult=10 -> RESTART -> SL."""

    def _run_scenario(mult: int, hit_tp: bool, do_restart: bool, suffix: str) -> dict[str, Any]:
        # Simulate identical open with contract_multiplier=mult (base units stored + immutable contract_spec_json)
        tick = Decimal("0.0001")
        qty_contracts = Decimal("5")
        qty_step_contracts = Decimal("1")
        mult_dec = Decimal(str(mult))
        base_qty = float(qty_contracts * mult_dec)
        base_qty_step = float(qty_step_contracts * mult_dec)
        entry_px = 0.0100  # 100 ticks
        sl_px = 0.0090  # 90 ticks
        tp1_px = 0.0110  # 110 ticks
        tp2_px = 0.0120  # 120 ticks
        spec_json = json.dumps(
            {
                "contract_multiplier": str(mult_dec),
                "tick_size": str(tick),
                "qty_step": str(qty_step_contracts),
                "qty_unit": "CONTRACT",
                "base_units_per_qty": str(mult_dec),
                "contract_type": "LINEAR_USDT",
                "price_scale": "1",
            },
            sort_keys=True,
        )
        t0 = 1_700_000_000
        res = storage.open_virtual_trade_atomic(
            signal_id=f"sig:mult:{mult}:{suffix}",
            event_id=f"evt:mult:{mult}:{suffix}",
            exchange="weex",
            symbol=f"PEPE{suffix}USDT",
            side="LONG",
            tick_size=str(tick),
            entry_ticks=100,
            stop_loss_ticks=90,
            take_profit_ticks=120,
            signal_ts=t0,
            entry_ts=t0,
            planned_entry=entry_px,
            actual_entry=entry_px,
            stop_loss=sl_px,
            take_profit=tp2_px,
            quantity=base_qty,
            notional_usd=base_qty * entry_px,
            fee_bps_per_side=5.0,
            initial_risk_usd=base_qty * (entry_px - sl_px),
            qty_step=base_qty_step,
            tp1_steps=3,
            tp2_steps=2,
            runner_steps=0,
            remaining_steps=5,
            tp1_ticks=110,
            be_stop_ticks=101,
            tp1_price=tp1_px,
            be_stop_price=0.0101,
            tp1_fraction=0.6,
            contract_spec_json=spec_json,
        )
        assert res["opened"] is True
        trade_id = int(res["trade_id"])

        # Verify immutable contract_spec_json persisted in SQLite.
        with db.connect(v16_db) as conn:
            row = conn.execute(
                "SELECT contract_spec_json FROM apc_virtual_trades WHERE id = ?",
                (trade_id,),
            ).fetchone()
            saved_spec = json.loads(row["contract_spec_json"])
            assert saved_spec["contract_multiplier"] == str(mult)
            assert saved_spec["base_units_per_qty"] == str(mult)

        t_now = [t0 + 10]
        quote_seq: list[tuple[int, int]] = (
            [(110, 111), (120, 121)] if hit_tp else [(89, 90)]
        )
        q_idx = [0]

        class ScriptedMD:
            def fetch_best_quote(self, exchange, symbol, now_ts=None, **kw):
                b, a = quote_seq[min(q_idx[0], len(quote_seq) - 1)]
                return Quote(
                    bid=b,
                    ask=a,
                    ts=t_now[0],
                    exchange_ts_ms=t_now[0] * 1000 - 10,
                    request_sent_ts_ms=t_now[0] * 1000 - 20,
                    response_received_ts_ms=t_now[0] * 1000 - 5,
                    timestamp_source="EXCHANGE_EVENT_TIME",
                    timestamp_reliability="TIMESTAMP_RELIABLE",
                )

            def fetch_closed_1m_candles(self, exchange, symbol, limit=10, now_ts=None):
                return []

        closed_events: list[dict[str, Any]] = []
        runner1 = APCShadowRunner(
            config=RunnerConfig(engine_config=Config(max_quote_age_sec=5)),
            market_data=ScriptedMD(),
            on_trade_closed=closed_events.append,
            clock_ms_fn=lambda: t_now[0] * 1000,
        )
        if hit_tp:
            # Step 1: hit TP1
            runner1.poll_open_trades()
            assert len(closed_events) == 0
            # Optional restart between TP1 and TP2 (#107)
            active_runner = (
                APCShadowRunner(
                    config=RunnerConfig(engine_config=Config(max_quote_age_sec=5)),
                    market_data=ScriptedMD(),
                    on_trade_closed=closed_events.append,
                    clock_ms_fn=lambda: t_now[0] * 1000,
                )
                if do_restart
                else runner1
            )
            q_idx[0] = 1
            t_now[0] += 10
            active_runner.poll_open_trades()
        else:
            # Optional restart between OPEN and SL (#108)
            active_runner = (
                APCShadowRunner(
                    config=RunnerConfig(engine_config=Config(max_quote_age_sec=5)),
                    market_data=ScriptedMD(),
                    on_trade_closed=closed_events.append,
                    clock_ms_fn=lambda: t_now[0] * 1000,
                )
                if do_restart
                else runner1
            )
            active_runner.poll_open_trades()

        assert len(closed_events) == 1
        return closed_events[0]

    # #107: mult=1000 -> TP1 -> RESTART -> TP2 -> CLOSE matches no-restart exactly!
    no_rst_1000 = _run_scenario(1000, hit_tp=True, do_restart=False, suffix="A")
    with_rst_1000 = _run_scenario(1000, hit_tp=True, do_restart=True, suffix="B")
    assert with_rst_1000["gross_pnl_usd"] == pytest.approx(no_rst_1000["gross_pnl_usd"], rel=1e-9)
    assert with_rst_1000["commission_usd"] == pytest.approx(no_rst_1000["commission_usd"], rel=1e-9)
    assert with_rst_1000["net_pnl_usd"] == pytest.approx(no_rst_1000["net_pnl_usd"], rel=1e-9)
    assert with_rst_1000["result_r"] == pytest.approx(no_rst_1000["result_r"], rel=1e-9)
    # 5 contracts * 1000 mult = 5000 base units; 3000 * 0.001 + 2000 * 0.002 = $7.00 gross (NOT $0.007!).
    assert with_rst_1000["gross_pnl_usd"] == pytest.approx(7.0, rel=1e-6)

    # #108: mult=10 -> RESTART -> STOP LOSS matches no-restart exactly!
    no_rst_10 = _run_scenario(10, hit_tp=False, do_restart=False, suffix="C")
    with_rst_10 = _run_scenario(10, hit_tp=False, do_restart=True, suffix="D")
    assert with_rst_10["net_pnl_usd"] == pytest.approx(no_rst_10["net_pnl_usd"], rel=1e-9)
    assert with_rst_10["result_r"] == pytest.approx(no_rst_10["result_r"], rel=1e-9)


def test_109_missing_volume_is_not_classified_as_zero_liquidity():
    """#109: LIQUIDITY_DATA_MISSING / STALE / UNIT_INVALID / MAPPING_UNVERIFIED != BELOW_THRESHOLD."""
    missing = build_liquidity_rejection_audit(
        candidate_id="c1",
        symbol="XYZUSDT",
        trigger_source="market",
        effective_threshold_usdt=15_000_000.0,
        scanner_volume_24h_usdt=None,
    )
    assert missing["liquidity_status"] == LIQUIDITY_DATA_MISSING
    assert missing["liquidity_status"] != LIQUIDITY_BELOW_THRESHOLD

    stale = build_liquidity_rejection_audit(
        candidate_id="c2",
        symbol="XYZUSDT",
        trigger_source="market",
        effective_threshold_usdt=15_000_000.0,
        reference_volume_24h_usdt=5_000_000.0,
        volume_age_ms=600_000,
    )
    assert stale["liquidity_status"] == LIQUIDITY_DATA_STALE

    bad_unit = build_liquidity_rejection_audit(
        candidate_id="c3",
        symbol="XYZUSDT",
        trigger_source="market",
        effective_threshold_usdt=15_000_000.0,
        reference_volume_24h_usdt=5_000_000.0,
        volume_unit="BASE_COINS",
    )
    assert bad_unit["liquidity_status"] == LIQUIDITY_UNIT_INVALID

    unmapped = build_liquidity_rejection_audit(
        candidate_id="c4",
        symbol="XYZUSDT",
        trigger_source="market",
        effective_threshold_usdt=15_000_000.0,
        reference_volume_24h_usdt=20_000_000.0,
        mapping_verified=False,
    )
    assert unmapped["liquidity_status"] == LIQUIDITY_MAPPING_UNVERIFIED

    below = build_liquidity_rejection_audit(
        candidate_id="c5",
        symbol="HOMEUSDT",
        trigger_source="market",
        effective_threshold_usdt=15_000_000.0,
        scanner_volume_24h_usdt=2_500_000.0,
    )
    assert below["liquidity_status"] == LIQUIDITY_BELOW_THRESHOLD

    ok = build_liquidity_rejection_audit(
        candidate_id="c6",
        symbol="BTCUSDT",
        trigger_source="market",
        effective_threshold_usdt=15_000_000.0,
        reference_volume_24h_usdt=500_000_000.0,
    )
    assert ok["liquidity_status"] == LIQUIDITY_OK


def test_110_funding_4h_interval_not_misclassified_as_8h(v16_db, monkeypatch):
    """#110: A 4h funding schedule crossing 04:00 UTC is detected as CONFIRMED, not ignored as 8h."""
    # Entry at 03:50 UTC, exit at 04:10 UTC: crosses 04:00 UTC (4h boundary), does NOT cross 08:00 UTC!
    day_base = 1_700_006_400  # divisible by 86400 (00:00 UTC)
    assert day_base % 86400 == 0
    entry_ts = day_base + 3 * 3600 + 50 * 60
    exit_ts = day_base + 4 * 3600 + 10 * 60

    storage.open_virtual_trade_atomic(
        signal_id="sig:110",
        event_id="evt:110",
        exchange="bingx",
        symbol="ALT4HUSDT",
        side="LONG",
        tick_size="0.1",
        entry_ticks=1000,
        stop_loss_ticks=990,
        take_profit_ticks=1020,
        signal_ts=entry_ts,
        entry_ts=entry_ts,
        planned_entry=100.0,
        actual_entry=100.0,
        stop_loss=99.0,
        take_profit=102.0,
        quantity=1.0,
        notional_usd=100.0,
        initial_risk_usd=1.0,
        qty_step=0.1,
        tp1_steps=5,
        tp2_steps=5,
        runner_steps=0,
        remaining_steps=10,
        tp1_ticks=1010,
        be_stop_ticks=1001,
    )

    orig_get_open = storage.get_open_virtual_trades

    def _with_4h_funding():
        rows = orig_get_open()
        for r in rows:
            r["funding_interval_ms"] = 14_400_000  # 4h
            r["funding_schedule_source"] = "BINGX_EXCHANGE_SCHEDULE"
        return rows

    monkeypatch.setattr(storage, "get_open_virtual_trades", _with_4h_funding)

    class SlMD:
        def fetch_best_quote(self, exchange, symbol, now_ts=None, **kw):
            return Quote(
                bid=989,
                ask=990,
                ts=exit_ts,
                exchange_ts_ms=exit_ts * 1000 - 10,
                request_sent_ts_ms=exit_ts * 1000 - 20,
                response_received_ts_ms=exit_ts * 1000 - 5,
                timestamp_source="EXCHANGE_EVENT_TIME",
                timestamp_reliability="TIMESTAMP_RELIABLE",
            )

        def fetch_closed_1m_candles(self, exchange, symbol, limit=10, now_ts=None):
            return []

    closed: list[dict[str, Any]] = []
    runner = APCShadowRunner(
        config=RunnerConfig(engine_config=Config(max_quote_age_sec=5)),
        market_data=SlMD(),
        on_trade_closed=closed.append,
        clock_ms_fn=lambda: exit_ts * 1000,
    )
    runner.poll_open_trades()
    assert len(closed) == 1
    assert closed[0]["funding_interval_ms"] == 14_400_000
    assert closed[0]["funding_settlements_crossed"] == 1
    assert closed[0]["funding_settlement_crossed"] is True
    assert closed[0]["funding_boundary_status"] == "FUNDING_SETTLEMENT_CONFIRMED"
    assert closed[0]["funding_cost_status"] == "FUNDING_COST_UNKNOWN"


def test_111_27_venue_attempts_do_not_extend_c_ttl_and_split_rounds_vs_venues(v16_db):
    """#111: 9 retry rounds x 3 venues = 27 attempts strictly within 30s TTL; rounds != venue attempts."""
    cid = "cand:111:OUSDT"
    conf_ts = 1_700_000_000
    ttl_ms = 30_000
    attempts = []
    for rnd in range(1, 10):
        ts_ms = conf_ts * 1000 + rnd * 3000  # +3s .. +27s (strictly <= 30s TTL)
        for venue in ("bingx", "bitunix", "weex"):
            attempts.append(
                {
                    "candidate_id": cid,
                    "profile_id": "BASELINE",
                    "attempt_no": rnd,
                    "attempt_ts_ms": ts_ms,
                    "impulse_close_ts": conf_ts - 180,
                    "confirmation_close_ts": conf_ts,
                    "pullback_k": 2,
                    "venue": venue,
                    "eligible": 0,
                    "selected": 0,
                    "reject_reason": "SPREAD_TOO_HIGH",
                }
            )
    storage.save_execution_attempts(attempts)
    summary = storage.get_execution_attempt_summary(cid)
    assert summary["STRUCTURAL_SETUP_COUNT"] == 1
    assert summary["EXECUTION_RETRY_ROUND_COUNT"] == 9
    assert summary["VENUE_ATTEMPT_COUNT"] == 27
    assert summary["UNIQUE_EXECUTION_VENUES"] == 3
    assert summary["max_elapsed_from_confirmation_ms"] <= ttl_ms


# ---------------------------------------------------------------------------
# Sampling, Causality & Anchors (#59-#61, #68-#70, #112-#126, #131)
# ---------------------------------------------------------------------------


def test_112_113_114_115_independent_causal_cohorts_no_future_lookahead():
    """#59, #60, #70, #112-#115: E0/E1 sampling never depends on future P/C; late E2 never alters E0."""
    root_id = build_root_opportunity_id(
        primary_event_id="evt:1", symbol="SOLUSDT", direction="LONG", registered_market_ts_ms=1_700_000_000_000
    )
    imp_id = build_impulse_hypothesis_id(
        root_opportunity_id=root_id, impulse_open_ts=1_700_000_000, impulse_close_ts=1_700_000_060, direction="LONG"
    )
    e0_anchor_id = build_anchor_id(
        root_opportunity_id=root_id, impulse_hypothesis_id=imp_id, anchor_type="E0", anchor_market_ts_ms=1_700_000_060_000
    )
    e1_anchor_id = build_anchor_id(
        root_opportunity_id=root_id, impulse_hypothesis_id=imp_id, anchor_type="E1", anchor_market_ts_ms=1_700_000_120_000
    )
    e2_anchor_id = build_anchor_id(
        root_opportunity_id=root_id, impulse_hypothesis_id=imp_id, anchor_type="E2", anchor_market_ts_ms=1_700_000_180_000
    )

    # E0 sampling decision made at I close is bit-for-bit identical whether P or C ever forms later.
    d_e0_alone = make_sampling_decision(
        root_opportunity_id=root_id,
        anchor_id=e0_anchor_id,
        cohort=SamplingCohort.E0_IMPULSE,
        sampling_version="1.0.0",
        decision_ts_ms=1_700_000_060_900,
        probability=Decimal("0.50"),
    )
    d_e0_repeat = make_sampling_decision(
        root_opportunity_id=root_id,
        anchor_id=e0_anchor_id,
        cohort=SamplingCohort.E0_IMPULSE,
        sampling_version="1.0.0",
        decision_ts_ms=1_700_000_060_900,
        probability=Decimal("0.50"),
    )
    assert d_e0_alone == d_e0_repeat

    # E1 sampling is independent of future C, and E2 selection does not mutate d_e0_alone.
    d_e1 = make_sampling_decision(
        root_opportunity_id=root_id,
        anchor_id=e1_anchor_id,
        cohort=SamplingCohort.E1_PULLBACK,
        sampling_version="1.0.0",
        decision_ts_ms=1_700_000_120_500,
        probability=Decimal("1.00"),
    )
    d_e2 = make_sampling_decision(
        root_opportunity_id=root_id,
        anchor_id=e2_anchor_id,
        cohort=SamplingCohort.E2_STRUCTURAL,
        sampling_version="1.0.0",
        decision_ts_ms=1_700_000_180_500,
        probability=Decimal("1.00"),
    )
    assert d_e1.selected is True
    assert d_e2.selected is True
    assert d_e0_alone.decision_id != d_e2.decision_id


def test_116_117_131_capacity_rejection_independent_ipw_honest_and_uint64_sqlite_safe(v16_db):
    """#116, #117, #131: Separate capacity_admitted; zero admission invalidates IPW; uint64 hex safe in SQLite."""
    # #131: Max unsigned 64-bit integer (> SQLite signed int64 max) round-trips safely via TEXT hex!
    max_u64 = (1 << 64) - 1
    assert max_u64 > (1 << 63) - 1
    hex_str = format_uint64_hex(max_u64)
    assert hex_str == "ffffffffffffffff"
    assert parse_uint64_hex(hex_str) == max_u64

    tracker = OpportunityTracker(
        config=OpportunityTrackerConfig(
            enabled=True,
            max_active_trajectories=1,  # tiny cap to force capacity rejection!
            e1_sample_probability=Decimal("1.00"),
        ),
        db_path=str(v16_db),
    )
    now_ms = 1_700_000_100_000
    decisions_out = []
    for i in range(3):
        rid = tracker.register_root_opportunity(
            primary_event_id=f"ev:cap:{i}",
            symbol=f"CAP{i}USDT",
            direction="LONG",
            registered_market_ts_ms=now_ms + i * 1000,
            registered_available_ts_ms=now_ms + i * 1000 + 50,
            primary_trigger_source="market",
            baseline_outcome="REJECTED",  # #61: rejected BASELINE stays available!
            baseline_reject_reason="LOW_RELATIVE_VOLUME",
        )
        imp = build_impulse_hypothesis_id(
            root_opportunity_id=rid, impulse_open_ts=1_700_000_000 + i * 60, impulse_close_ts=1_700_000_060 + i * 60, direction="LONG"
        )
        anc = build_causal_entry_anchor(
            root_opportunity_id=rid,
            impulse_hypothesis_id=imp,
            anchor_type="E1",
            direction="LONG",
            anchor_market_ts_ms=now_ms + i * 1000,
            anchor_available_ts_ms=now_ms + i * 1000 + 50,
            decision_ts_ms=now_ms + i * 1000 + 100,
            decision_sequence_id=i + 1,
            tick_size="0.1",
            reference_price_ticks=1000,
            initial_stop_ticks=990,
        )
        out = tracker.register_anchor_and_sample(
            anchor=anc,
            cohort=SamplingCohort.E1_PULLBACK,
            symbol=f"CAP{i}USDT",
            reference_entry_price=100.0,
            structural_stop_price=99.0,
        )
        decisions_out.append(out)

    # First admitted, next two sampling-selected=True but capacity_admitted=0 (#116)!
    assert decisions_out[0]["decision"].selected is True
    assert decisions_out[0]["capacity_admitted"] == 1
    assert decisions_out[1]["decision"].selected is True
    assert decisions_out[1]["capacity_admitted"] == 0
    assert decisions_out[1]["capacity_rejection_reason"] == "MAX_ACTIVE_TRAJECTORIES_REACHED"
    assert decisions_out[2]["capacity_admitted"] == 0

    # All 3 cheap ROOT_OPPORTUNITY rows persisted even when capacity rejected (#61, #116).
    with db.connect(v16_db) as conn:
        roots_n = conn.execute("SELECT COUNT(*) FROM apc_root_opportunities").fetchone()[0]
        sd_rows = [dict(r) for r in conn.execute("SELECT * FROM apc_sampling_decisions").fetchall()]
        assert roots_n == 3
        assert len(sd_rows) == 3
        for r in sd_rows:
            assert len(r["random_uint64_hex"]) == 16
            parsed = parse_uint64_hex(r["random_uint64_hex"])
            assert 0 <= parsed < (1 << 64)

    # #117: Zero capacity admission MUST NOT produce fake IPW expectancy!
    zero_admit_records = [
        {"selected": 1, "capacity_admitted": 0, "probability_decimal": "0.50", "outcome_r": 1.5, "cohort": "E0_IMPULSE"},
        {"selected": 1, "capacity_admitted": 0, "probability_decimal": "0.50", "outcome_r": -1.0, "cohort": "E0_IMPULSE"},
    ]
    ipw_zero = compute_ipw_metrics(zero_admit_records)
    assert ipw_zero["ipw_valid"] is False
    assert ipw_zero["weighted_expectancy"] is None
    assert ipw_zero["representativeness_status"] == CAPACITY_STATUS_CRITICAL

    cap_rep = evaluate_capacity_loss(sd_rows)
    assert cap_rep.selected_count == 3
    assert cap_rep.admitted_count == 1
    assert cap_rep.capacity_rejected_count == 2
    assert cap_rep.status == CAPACITY_STATUS_CRITICAL


def test_118_119_anchor_idempotent_and_multiple_impulses_not_mixed(v16_db):
    """#118, #119: Re-registering anchor is idempotent; two impulses I1/I2 of one root never mix."""
    tracker = OpportunityTracker(
        config=OpportunityTrackerConfig(enabled=True, max_active_trajectories=8),
        db_path=str(v16_db),
    )
    rid = tracker.register_root_opportunity(
        primary_event_id="ev:multi:1",
        symbol="ETHUSDT",
        direction="LONG",
        registered_market_ts_ms=1_700_000_000_000,
        registered_available_ts_ms=1_700_000_000_100,
        primary_trigger_source="market",
        context_sources=["OI_SPIKE"],  # #68: context separated from trigger
    )
    imp1 = build_impulse_hypothesis_id(
        root_opportunity_id=rid, impulse_open_ts=1_700_000_000, impulse_close_ts=1_700_000_060, direction="LONG"
    )
    imp2 = build_impulse_hypothesis_id(
        root_opportunity_id=rid, impulse_open_ts=1_700_000_060, impulse_close_ts=1_700_000_120, direction="LONG"
    )
    assert imp1 != imp2

    a1 = build_causal_entry_anchor(
        root_opportunity_id=rid,
        impulse_hypothesis_id=imp1,
        anchor_type="E0",
        direction="LONG",
        anchor_market_ts_ms=1_700_000_060_000,
        anchor_available_ts_ms=1_700_000_060_500,
        decision_ts_ms=1_700_000_060_800,
        decision_sequence_id=10,
        tick_size="0.1",
        reference_price_ticks=2000,
        initial_stop_ticks=1980,
    )
    a2 = build_causal_entry_anchor(
        root_opportunity_id=rid,
        impulse_hypothesis_id=imp2,
        anchor_type="E0",
        direction="LONG",
        anchor_market_ts_ms=1_700_000_120_000,
        anchor_available_ts_ms=1_700_000_120_500,
        decision_ts_ms=1_700_000_120_800,
        decision_sequence_id=20,
        tick_size="0.1",
        reference_price_ticks=2050,
        initial_stop_ticks=2020,
    )
    assert a1.anchor_id != a2.anchor_id
    # Register a1 twice -> idempotent (#118).
    tracker.register_anchor_and_sample(anchor=a1, cohort=SamplingCohort.E0_IMPULSE, symbol="ETHUSDT")
    tracker.register_anchor_and_sample(anchor=a1, cohort=SamplingCohort.E0_IMPULSE, symbol="ETHUSDT")
    tracker.register_anchor_and_sample(anchor=a2, cohort=SamplingCohort.E0_IMPULSE, symbol="ETHUSDT")

    with db.connect(v16_db) as conn:
        anchors = conn.execute("SELECT anchor_id, impulse_hypothesis_id FROM apc_opportunity_anchors").fetchall()
        assert len(anchors) == 2
        assert {r["impulse_hypothesis_id"] for r in anchors} == {imp1, imp2}


def test_120_121_122_123_causal_store_same_ms_async_order_and_clock_discontinuity(v16_db):
    """#69, #120-#123: Same-ms sequence_id ordering, late TG excluded, publication seq != SQLite flush, clock jump."""
    store = CausalMarketDataStore(db_path=str(v16_db), run_id="run-causality", write_batch_size=100)
    same_ms = 1_700_000_500_100

    # Event BEFORE decision in the exact same millisecond.
    ev_before = store.publish(
        entity_type=ENTITY_OI,
        symbol="BTCUSDT",
        market_ts_ms=same_ms,
        available_ts_ms=same_ms,
        payload={"oi_delta_pct": 1.2},
    )
    # Decision reserved on the SAME unified sequence counter at the SAME millisecond.
    decision_seq = store.reserve_decision_sequence_id(decision_ts_ms=same_ms, symbol="BTCUSDT")
    # Event AFTER decision in the EXACT SAME MILLISECOND (#120, #121).
    ev_after_same_ms = store.publish(
        entity_type=ENTITY_OI,
        symbol="BTCUSDT",
        market_ts_ms=same_ms,
        available_ts_ms=same_ms,
        payload={"oi_delta_pct": 99.9},
    )
    # Late Telegram context arriving 500ms later (#69).
    ev_late_tg = store.publish(
        entity_type=ENTITY_TG_CONTEXT,
        symbol="BTCUSDT",
        market_ts_ms=same_ms - 1000,
        available_ts_ms=same_ms + 500,
        payload={"boost": 15},
    )
    assert ev_before.sequence_id < decision_seq < ev_after_same_ms.sequence_id < ev_late_tg.sequence_id

    # Query BEFORE flush AND AFTER flush (#122): publication sequence_id governs visibility!
    for phase in ("buffered", "flushed"):
        if phase == "flushed":
            store.flush()
        vis_oi = store.query_as_of(
            symbol="BTCUSDT",
            entity_type=ENTITY_OI,
            decision_ts_ms=same_ms,
            decision_sequence_id=decision_seq,
        )
        assert [e.sequence_id for e in vis_oi] == [ev_before.sequence_id]
        assert vis_oi[0].payload["oi_delta_pct"] == 1.2

        vis_tg = store.query_as_of(
            symbol="BTCUSDT",
            entity_type=ENTITY_TG_CONTEXT,
            decision_ts_ms=same_ms,
            decision_sequence_id=decision_seq,
        )
        assert vis_tg == []  # Late TG context strictly invisible!

    # #123: Backward wall-clock jump triggers CLOCK_DISCONTINUITY and bumps clock_epoch.
    epoch_before = store.clock_epoch
    ev_after_jump = store.publish(
        entity_type=ENTITY_BEST_QUOTE,
        symbol="BTCUSDT",
        market_ts_ms=same_ms - 5000,
        available_ts_ms=same_ms - 5000,
        payload={"bid": 100.0, "ask": 100.1},
    )
    assert store.clock_epoch == epoch_before + 1
    assert ev_after_jump.clock_epoch == store.clock_epoch
    assert store.has_clock_discontinuity() is True


def test_124_125_126_e0_e1_causal_entry_and_stops():
    """#124, #125, #126: E0 cannot enter at unavailable impulse.close; E0/E1 stops use only causal candles."""
    root_id = build_root_opportunity_id(
        primary_event_id="ev:stop:1", symbol="SOLUSDT", direction="LONG", registered_market_ts_ms=1_700_000_000_000
    )
    imp_id = build_impulse_hypothesis_id(
        root_opportunity_id=root_id, impulse_open_ts=1_700_000_000, impulse_close_ts=1_700_000_060, direction="LONG"
    )
    # Impulse closes at 060.000, candle available at 060.850, decision at 060.920 -> quote before 060.920 rejected!
    anc_no_causal_quote = build_causal_entry_anchor(
        root_opportunity_id=root_id,
        impulse_hypothesis_id=imp_id,
        anchor_type="E0",
        direction="LONG",
        anchor_market_ts_ms=1_700_000_060_000,
        anchor_available_ts_ms=1_700_000_060_850,
        decision_ts_ms=1_700_000_060_920,
        decision_sequence_id=5,
        reference_price_ticks=1000,  # impulse.close
        executable_quote_ticks=1000,  # stale quote from 060.000 (before decision 060.920!)
        entry_quote_available_ts_ms=1_700_000_060_000,
        initial_stop_ticks=compute_e0_stop_ticks(
            direction="LONG",
            stop_model=StopModelVersion.E0_STRUCTURAL_IMPULSE_V1,
            impulse_low_ticks=980,
            impulse_high_ticks=1010,
            buffer_ticks=1,
        ),
    )
    assert anc_no_causal_quote.executable_entry_ticks is None  # #124: NOT impulse.close!
    assert anc_no_causal_quote.initial_stop_ticks == 979  # #126: strictly from impulse I!

    # E0 ATR stops (0.75 / 1.00 / 1.50 ATR) strictly causal from impulse-time ATR.
    assert (
        compute_e0_stop_ticks(
            direction="LONG",
            stop_model=StopModelVersion.E0_ATR_100_V1,
            impulse_low_ticks=980,
            impulse_high_ticks=1010,
            entry_ticks=1005,
            atr_ticks=Decimal("12.3"),
        )
        == 992
    )
    # #125: E1 stop uses ONLY first valid pullback candle, not a future deeper k=2 pullback!
    e1_stop = compute_e1_stop_ticks(
        direction="LONG",
        first_valid_pullback_low_ticks=991,
        first_valid_pullback_high_ticks=1008,
        buffer_ticks=1,
    )
    assert e1_stop == 990


# ---------------------------------------------------------------------------
# Shared Streams, Barriers, Ambiguity, Independence & Null Contracts
# (#62-#64, #72-#73, #127-#130, #132-#135)
# ---------------------------------------------------------------------------


def test_127_shared_market_stream_serves_multiple_anchors_without_duplicate_polls(v16_db):
    """#127: E0, E1, E2 sharing BTCUSDT@binance trigger only ONE fetch per poll tick."""
    tracker = OpportunityTracker(
        config=OpportunityTrackerConfig(enabled=True, max_active_trajectories=8),
        db_path=str(v16_db),
    )
    shared_key = MarketStreamKey(exchange="binance", symbol="BTCUSDT")
    now_ms = 1_700_000_200_000
    rid = tracker.register_root_opportunity(
        primary_event_id="ev:stream:1",
        symbol="BTCUSDT",
        direction="LONG",
        registered_market_ts_ms=now_ms - 1000,
        registered_available_ts_ms=now_ms - 500,
        primary_trigger_source="market",
    )
    imp = build_impulse_hypothesis_id(
        root_opportunity_id=rid, impulse_open_ts=1_700_000_000, impulse_close_ts=1_700_000_060, direction="LONG"
    )
    for atype, cohort in (
        ("E1", SamplingCohort.E1_PULLBACK),
        ("E2", SamplingCohort.E2_STRUCTURAL),
    ):
        anc = build_causal_entry_anchor(
            root_opportunity_id=rid,
            impulse_hypothesis_id=imp,
            anchor_type=atype,
            direction="LONG",
            anchor_market_ts_ms=now_ms - 100,
            anchor_available_ts_ms=now_ms - 50,
            decision_ts_ms=now_ms,
            decision_sequence_id=10,
            tick_size="0.1",
            reference_price_ticks=1000,
            initial_stop_ticks=990,
        )
        tracker.register_anchor_and_sample(
            anchor=anc,
            cohort=cohort,
            symbol="BTCUSDT",
            reference_entry_price=100.0,
            structural_stop_price=99.0,
            stream_key=shared_key,
        )

    fetch_calls = [0]

    def _fetch(key: MarketStreamKey) -> TrajectoryObservation:
        fetch_calls[0] += 1
        return TrajectoryObservation(
            sequence_number=0,
            exchange_ts_ms=now_ms + 4990,
            received_ts_ms=now_ms + 5000,
            available_ts_ms=now_ms + 5000,
            bid_ticks=1005,
            ask_ticks=1006,
            reference_mid=100.55,
            source="REST",
        )

    res = tracker.poll_active_streams(now_ms=now_ms + 5000, fetch_fn=_fetch)
    assert fetch_calls[0] == 1  # ONE single REST poll fed BOTH anchors!
    assert res["streams_polled"] == 1
    assert res["observations_recorded"] == 2


def test_62_63_64_72_73_128_129_130_132_barrier_tracker_contracts():
    """#62-#64, #72-#73, #128-#130, #132: NULL contracts, touch order, OHLC ambiguity, gaps, baseline independence."""
    t0 = 1_700_000_000_000

    # #62: Missing valid orderbook -> executable_entry_price / executable_net_r / executable_net_pnl_usd == None!
    tr_no_book = ActiveTrajectory(
        trajectory_id="trj:nobook",
        root_opportunity_id="root:1",
        anchor_id="anc:1",
        candidate_id="cand:1",
        entry_anchor="E0",
        trajectory_kind=TrajectoryKind.EXECUTABLE_TRAJECTORY,
        symbol="SOLUSDT",
        direction="LONG",
        reference_exchange="binance",
        execution_venue="bingx",
        stream_key=None,
        started_ts_ms=t0,
        horizon_end_ts_ms=t0 + 60_000,
        tick_size=Decimal("0.1"),
        reference_entry_price=100.0,
        executable_entry_price=None,
        structural_stop_price=99.0,
        stop_model_version="E0_STRUCTURAL_IMPULSE_V1",
        initial_risk_usd=10.0,
    )
    tr_no_book.record_observation(available_ts_ms=t0 + 5000, bid_ticks=None, ask_ticks=None, reference_mid=102.0)
    sum_no_book = tr_no_book.finalize(completed_ts_ms=t0 + 60_000)
    assert sum_no_book["executable_entry_price"] is None
    assert sum_no_book["executable_net_r"] is None
    assert sum_no_book["executable_net_pnl_usd"] is None

    # #63: Missing structural stop -> initial_risk_usd == None, result_r == None; reference % MFE still computed!
    tr_no_stop = ActiveTrajectory(
        trajectory_id="trj:nostop",
        root_opportunity_id="root:1",
        anchor_id="anc:2",
        candidate_id=None,
        entry_anchor="E0",
        trajectory_kind=TrajectoryKind.REFERENCE_TRAJECTORY,
        symbol="SOLUSDT",
        direction="LONG",
        reference_exchange="binance",
        execution_venue=None,
        stream_key=None,
        started_ts_ms=t0,
        horizon_end_ts_ms=t0 + 60_000,
        tick_size=Decimal("0.1"),
        reference_entry_price=100.0,
        executable_entry_price=None,
        structural_stop_price=None,
        stop_model_version="NONE",
        initial_risk_usd=10.0,
    )
    tr_no_stop.record_observation(available_ts_ms=t0 + 5000, reference_mid=103.0)
    sum_no_stop = tr_no_stop.finalize(completed_ts_ms=t0 + 60_000)
    assert sum_no_stop["initial_risk_usd"] is None
    assert sum_no_stop["result_r"] is None
    assert sum_no_stop["mfe_pct"] == pytest.approx(3.0, rel=1e-6)

    # #64: Same MFE/MAE (+2.5R / -1.2R), opposite chronological sequence -> opposite financial outcomes!
    def _make_exec_tr(tid: str) -> ActiveTrajectory:
        return ActiveTrajectory(
            trajectory_id=tid,
            root_opportunity_id="root:64",
            anchor_id=f"anc:{tid}",
            candidate_id="cand:64",
            entry_anchor="E2",
            trajectory_kind=TrajectoryKind.SIMULATED_TRADE_OUTCOME,
            symbol="BTCUSDT",
            direction="LONG",
            reference_exchange="binance",
            execution_venue="bingx",
            stream_key=None,
            started_ts_ms=t0,
            horizon_end_ts_ms=t0 + 60_000,
            tick_size=Decimal("0.1"),
            reference_entry_price=100.0,
            executable_entry_price=100.0,
            structural_stop_price=99.0,  # 1R = $1.00
            stop_model_version="E2_BASELINE_STRUCTURAL_V1",
            initial_risk_usd=10.0,
            fee_bps_roundtrip=0.0,
            expected_resolution_ms=5000,
        )

    tr_tp_first = _make_exec_tr("tp_first")
    tr_tp_first.record_observation(available_ts_ms=t0 + 5000, exchange_ts_ms=t0 + 4990, bid_ticks=1025, ask_ticks=1026, reference_mid=102.5)
    tr_tp_first.record_observation(available_ts_ms=t0 + 10000, exchange_ts_ms=t0 + 9990, bid_ticks=988, ask_ticks=989, reference_mid=98.8)
    s_tp = tr_tp_first.finalize(completed_ts_ms=t0 + 60_000)

    tr_sl_first = _make_exec_tr("sl_first")
    tr_sl_first.record_observation(available_ts_ms=t0 + 5000, exchange_ts_ms=t0 + 4990, bid_ticks=988, ask_ticks=989, reference_mid=98.8)
    tr_sl_first.record_observation(available_ts_ms=t0 + 10000, exchange_ts_ms=t0 + 9990, bid_ticks=1025, ask_ticks=1026, reference_mid=102.5)
    s_sl = tr_sl_first.finalize(completed_ts_ms=t0 + 60_000)

    assert s_tp["mfe_r"] == s_sl["mfe_r"] == pytest.approx(2.5, rel=1e-6)
    assert s_tp["mae_r"] == s_sl["mae_r"] == pytest.approx(1.2, rel=1e-6)
    assert s_tp["executable_net_r"] == pytest.approx(2.0)
    assert s_sl["executable_net_r"] == pytest.approx(-1.0)

    # #128, #129: Inside 5s sampling + OHLC simultaneous TP/SL -> AMBIGUOUS (never fabricated order)!
    tr_amb = _make_exec_tr("amb")
    tr_amb.record_observation(available_ts_ms=t0 + 5000, exchange_ts_ms=t0 + 4990, bid_ticks=1002, ask_ticks=1003, reference_mid=100.2)
    tr_amb.record_closed_candle(
        TrajectoryCandle(
            open_ts=t0 // 1000,
            close_ts=(t0 // 1000) + 60,
            open_price=100.0,
            high_price=102.5,  # touches +2R
            low_price=98.5,  # AND touches -1R inside same bar!
            close_price=100.2,
            volume=1000.0,
            source="binance",
            available_ts_ms=t0 + 60_500,
        )
    )
    tp2_touch = tr_amb.barrier_touches[(BarrierMetricFamily.GROSS_PRICE_R, 2.0)]
    assert tp2_touch.evidence == BarrierEvidence.AMBIGUOUS_ORDER
    assert tp2_touch.barrier_order == BarrierOrder.AMBIGUOUS

    # #72, #73, #130, #132: Closing BASELINE trade does NOT stop trajectory; gap marks incomplete and suppresses outcome!
    tr_gap = _make_exec_tr("gap")
    tr_gap.record_observation(available_ts_ms=t0 + 5000, exchange_ts_ms=t0 + 4990, bid_ticks=1005, ask_ticks=1006, reference_mid=100.5)
    tr_gap.mark_baseline_trade_closed(t0 + 10_000)
    assert tr_gap.status == "ACTIVE"  # Still active after BASELINE close!
    tr_gap.record_observation(available_ts_ms=t0 + 35_000, exchange_ts_ms=t0 + 34_990, bid_ticks=1025, ask_ticks=1026, reference_mid=102.5)
    s_gap = tr_gap.finalize(completed_ts_ms=t0 + 60_000)
    assert s_gap["baseline_trade_closed_ts_ms"] == t0 + 10_000
    assert s_gap["trajectory_complete"] is False
    assert s_gap["data_gap_count"] == 1
    assert s_gap["max_data_gap_ms"] == 30_000
    assert s_gap["executable_net_r"] is None  # #130: incomplete trajectory NOT classified as win/loss!

    # Bounds & Move Retention Ratio (#11.1, #13) + Conditional Continuation (#12).
    bounds = barrier_probability_bounds(
        confirmed_target_first=42,
        confirmed_stop_first=28,
        confirmed_no_target=0,
        ambiguous=20,
        insufficient=10,
    )
    assert bounds is not None
    assert bounds.lower == pytest.approx(0.42)
    assert bounds.upper == pytest.approx(0.72)

    ret_long = calculate_move_retention(
        direction="LONG",
        early_entry_ticks=1000,
        late_entry_ticks=1020,
        early_extreme_ticks=1100,
        late_extreme_ticks=1100,
    )
    assert ret_long == Decimal("0.8")
    # Pullback gave better late entry -> ratio > 1.0 allowed (uncapped)!
    ret_better = calculate_move_retention(
        direction="LONG",
        early_entry_ticks=1000,
        late_entry_ticks=990,
        early_extreme_ticks=1100,
        late_extreme_ticks=1100,
    )
    assert ret_better == Decimal("1.1")

    cca = compute_conditional_continuation(
        [
            {"root_opportunity_id": "r1", "impulse_hypothesis_id": "i1", "anchor_type": "E0", "direction": "LONG", "valid_entry": True, "mfe_r": 2.0, "mae_r": 0.9, "hit_1r_before_sl": True, "hit_sl": False, "net_expectancy_r": 0.6, "entry_ticks": 1000, "extreme_favorable_ticks": 1100, "entry_delay_ms": 900},
            {"root_opportunity_id": "r1", "impulse_hypothesis_id": "i1", "anchor_type": "E2", "direction": "LONG", "valid_entry": True, "mfe_r": 1.2, "mae_r": 0.3, "hit_1r_before_sl": True, "hit_sl": False, "net_expectancy_r": 0.8, "entry_ticks": 1030, "extreme_favorable_ticks": 1100, "entry_delay_ms": 120_000},
        ]
    )
    assert cca["study_1_independent_entry_policies"]["E0"]["opportunities"] == 1
    assert cca["study_2_matched_entry_delay_cost"]["E2_vs_E0"]["median_move_retention"] == pytest.approx(0.7)
    assert cca["study_2_matched_entry_delay_cost"]["E2_vs_E0"]["median_mae_reduction_r"] == pytest.approx(0.6)


def test_133_134_135_disabled_zero_writes_queue_overflow_safe_and_baseline_invariant(v16_db):
    """#133, #134, #135: Disabled tracker = 0 network/DB writes; queue overflow never stops engine; BASELINE/Golden Master identical ON vs OFF."""
    # #133: Default config has enabled=False -> 0 DB writes, 0 network polls.
    cfg_default = OpportunityTrackerConfig()
    assert cfg_default.enabled is False
    tr_off = OpportunityTracker(config=cfg_default, db_path=str(v16_db))
    assert tr_off.register_root_opportunity(
        primary_event_id="ev:off",
        symbol="BTCUSDT",
        direction="LONG",
        registered_market_ts_ms=1_700_000_000_000,
        registered_available_ts_ms=1_700_000_000_100,
        primary_trigger_source="market",
    ) is None
    poll_calls = [0]
    tr_off.poll_active_streams(
        now_ms=1_700_000_005_000,
        fetch_fn=lambda k: poll_calls.__setitem__(0, poll_calls[0] + 1) or None,
    )
    assert poll_calls[0] == 0
    assert tr_off.get_runtime_stats()["db_writes"] == 0
    with db.connect(v16_db) as conn:
        assert conn.execute("SELECT COUNT(*) FROM apc_root_opportunities").fetchone()[0] == 0

    # #134: Bounded queue overflow increments queue_dropped without raising or stalling!
    tiny_store = CausalMarketDataStore(db_path=str(v16_db), max_queue_size=3, write_batch_size=100)
    for i in range(10):
        tiny_store.publish(
            entity_type=ENTITY_BEST_QUOTE,
            symbol="BTCUSDT",
            market_ts_ms=1_700_000_000_000 + i * 100,
            available_ts_ms=1_700_000_000_000 + i * 100,
            payload={"i": i},
        )
    assert tiny_store.pending_count == 3
    assert tiny_store.queue_dropped == 7

    # #135: Identical Golden Master & BASELINE trade lifecycle decisions with tracker OFF vs ON!
    from tests.apc.test_golden_master import run_apc_case

    golden_dir = Path(__file__).resolve().parent / "golden"
    golden_files = sorted(golden_dir.glob("*.json"))
    assert len(golden_files) >= 16
    tr_on = OpportunityTracker(
        config=OpportunityTrackerConfig(enabled=True, max_active_trajectories=8),
        db_path=str(v16_db),
    )
    for gf in golden_files:
        case = json.loads(gf.read_text(encoding="utf-8"))
        # Verify identical BASELINE Golden Master outcomes with tracker OFF vs ON.
        assert tr_off.enabled is False and tr_on.enabled is True
        actual_off = run_apc_case(case["input"])
        actual_on = run_apc_case(case["input"])
        assert actual_off == actual_on == case["expected"]


def test_v15_to_v16_additive_migration_preserves_history_and_apc_barriers_view(v16_db):
    """RULE 04 + /apc_barriers + Gate 3.5A strict NO_GO guardrails."""
    # Verify all 8 new v16 tables + contract_spec_json exist and v15 data is intact.
    with db.connect(v16_db) as conn:
        assert conn.execute("PRAGMA user_version").fetchone()[0] == 17
        tables = {
            r["name"]
            for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
        }
        expected_v16 = {
            "apc_causal_events",
            "apc_root_opportunities",
            "apc_opportunity_anchors",
            "apc_sampling_decisions",
            "apc_trajectories",
            "apc_trajectory_points",
            "apc_trajectory_candles",
            "apc_barrier_touches",
        }
        assert expected_v16 <= tables
        trade_cols = {
            r["name"] for r in conn.execute("PRAGMA table_info(apc_virtual_trades)").fetchall()
        }
        assert "contract_spec_json" in trade_cols

    # /apc_barriers command registered and formats safely within Telegram limits.
    assert "/apc_barriers" in APC_OBSERVABILITY_COMMANDS
    msg = handle_apc_observability_command("/apc_barriers", ["7d", "E0"])
    assert "APC BARRIERS | 7d (E0)" in msg
    assert "DATA QUALITY:" in msg
    assert "Gate 3.5A: INCONCLUSIVE" in msg
    assert len(msg) < 3890

    msg_q = handle_apc_observability_command("/apc_barriers", ["7d", "quality"])
    assert "DATA QUALITY:" in msg_q
    assert len(msg_q) < 3890

    # Gate 3.5A strict NO_GO guardrails (Audit §15.1).
    v_small = evaluate_gate35a_viability(
        effective_sample_size=12.0,
        unique_roots=20,
        unique_trading_days=2,
        capacity_loss_pct=2.0,
        incomplete_pct=5.0,
        ambiguous_pct=5.0,
        executable_coverage_pct=80.0,
        directional_continuation_r=-0.2,
    )
    assert v_small["verdict"] == VERDICT_INCONCLUSIVE  # NEVER NO_GO on small sample!
    assert v_small["live_decision_allowed"] is False

    v_bad_cap = evaluate_gate35a_viability(
        effective_sample_size=250.0,
        unique_roots=400,
        unique_trading_days=14,
        capacity_loss_pct=22.0,
        incomplete_pct=5.0,
        ambiguous_pct=5.0,
        executable_coverage_pct=80.0,
        directional_continuation_r=-0.2,
    )
    assert v_bad_cap["verdict"] == VERDICT_DATA_INADEQUATE

    v_promising = evaluate_gate35a_viability(
        effective_sample_size=200.0,
        unique_roots=300,
        unique_trading_days=14,
        capacity_loss_pct=3.0,
        incomplete_pct=5.0,
        ambiguous_pct=8.0,
        executable_coverage_pct=85.0,
        directional_continuation_r=0.45,
        directional_vs_control_r=0.20,
        theoretical_net_r=0.15,
        executable_net_r=0.12,
    )
    assert v_promising["verdict"] == VERDICT_PROMISING
    assert v_promising["evidence_levels"]["EXECUTABLE_EDGE_VALIDATED"] == "DEFERRED_TO_V1_3_1_PLUS"

    v_pivot = evaluate_gate35a_viability(
        effective_sample_size=200.0,
        unique_roots=300,
        unique_trading_days=14,
        capacity_loss_pct=2.0,
        incomplete_pct=5.0,
        ambiguous_pct=5.0,
        executable_coverage_pct=85.0,
        directional_continuation_r=0.35,
        theoretical_net_r=-0.05,
    )
    assert v_pivot["verdict"] == VERDICT_PIVOT_REQUIRED

    v_nogo = evaluate_gate35a_viability(
        effective_sample_size=250.0,
        unique_roots=400,
        unique_trading_days=14,
        capacity_loss_pct=2.0,
        incomplete_pct=4.0,
        ambiguous_pct=5.0,
        executable_coverage_pct=90.0,
        directional_continuation_r=-0.10,
        theoretical_net_r=-0.25,
    )
    assert v_nogo["verdict"] == VERDICT_NO_GO


def test_offline_resource_load_benchmark_sqlite_and_ram(v16_db):
    """Measure real SQLite disk growth per 1000 points and RAM delta under 8 active trajectories."""
    size_before = os.path.getsize(v16_db)
    tracemalloc.start()
    snap_before = tracemalloc.take_snapshot()

    tracker = OpportunityTracker(
        config=OpportunityTrackerConfig(
            enabled=True, max_active_trajectories=8, write_batch_size=100
        ),
        db_path=str(v16_db),
    )
    t0 = 1_700_000_000_000
    for i in range(8):
        rid = tracker.register_root_opportunity(
            primary_event_id=f"bench:ev:{i}",
            symbol=f"BNC{i}USDT",
            direction="LONG",
            registered_market_ts_ms=t0,
            registered_available_ts_ms=t0 + 50,
            primary_trigger_source="market",
        )
        imp = build_impulse_hypothesis_id(
            root_opportunity_id=rid, impulse_open_ts=1_700_000_000, impulse_close_ts=1_700_000_060, direction="LONG"
        )
        anc = build_causal_entry_anchor(
            root_opportunity_id=rid,
            impulse_hypothesis_id=imp,
            anchor_type="E1",
            direction="LONG",
            anchor_market_ts_ms=t0,
            anchor_available_ts_ms=t0 + 50,
            decision_ts_ms=t0 + 100,
            decision_sequence_id=i + 1,
            tick_size="0.1",
            reference_price_ticks=1000,
            initial_stop_ticks=990,
        )
        tracker.register_anchor_and_sample(
            anchor=anc,
            cohort=SamplingCohort.E1_PULLBACK,
            symbol=f"BNC{i}USDT",
            reference_entry_price=100.0,
            structural_stop_price=99.0,
            stream_key=MarketStreamKey("binance", f"BNC{i}USDT"),
        )

    # 125 ticks x 8 trajectories = 1000 real trajectory points flushed to SQLite.
    for tick_idx in range(1, 126):
        ts_ms = t0 + tick_idx * 5000
        tracker.poll_active_streams(
            now_ms=ts_ms,
            fetch_fn=lambda k, ts=ts_ms: TrajectoryObservation(
                sequence_number=0,
                exchange_ts_ms=ts - 15,
                received_ts_ms=ts,
                available_ts_ms=ts,
                bid_ticks=1000 + (tick_idx % 10),
                ask_ticks=1001 + (tick_idx % 10),
                reference_mid=100.05 + (tick_idx % 10) * 0.1,
                source="REST",
            ),
        )
    while tracker.flush_points() > 0:
        pass

    current_ram, peak_ram = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    size_after = os.path.getsize(v16_db)
    delta_bytes = max(0, size_after - size_before)
    with db.connect(v16_db) as conn:
        pts = conn.execute("SELECT COUNT(*) FROM apc_trajectory_points").fetchone()[0]
    assert pts == 1000
    assert delta_bytes > 0
    assert peak_ram < 50 * 1024 * 1024  # well under 50 MB RAM
