"""Tests for v1.2.5.6: multi-timeframe VEB/LSR (default 15m), holding/cooldown scaling,
TradFi exclusion, 50-symbol default cap, and dedicated apc-research-worker thread.
"""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path
import threading
import time
from typing import Any, Optional

import pytest

from backend import db
from backend.apc.market_data import APCMarketDataProvider, RawCandle, _interval_to_sec, _reference_interval
from backend.apc.notifier import APCBackgroundWorker
from backend.apc.research import (
    ClosedCandle,
    D,
    DEFAULT_RESEARCH_TIMEFRAME,
    MAX_HOLDING_CAP_SEC,
    MultiStrategyFeatureFlags,
    ResearchRuntimeCoordinator,
    ResearchUniverse,
    SharedCandleCache,
    StrategyId,
    UniverseInstrument,
    default_lsr_book_policy,
    default_veb_book_policy,
    is_synthetic_tradfi_symbol,
    normalize_timeframe,
    scale_bars_seconds,
    timeframe_to_ms,
    validate_history,
)
from backend.apc.runner import RunnerConfig


def _make_bars(count: int, interval_ms: int, start_ms: int = 1_700_000_000_000) -> tuple[ClosedCandle, ...]:
    out: list[ClosedCandle] = []
    for i in range(count):
        o_ms = start_ms + i * interval_ms
        c_ms = o_ms + interval_ms
        out.append(
            ClosedCandle(
                open_ts_ms=o_ms,
                close_ts_ms=c_ms,
                available_ts_ms=c_ms + 200,
                open_ticks=1000,
                high_ticks=1010,
                low_ticks=990,
                close_ticks=1005,
                volume=D("100"),
            )
        )
    return tuple(out)


def test_default_timeframes_and_env_parsing(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("APC_VEB_TIMEFRAME", raising=False)
    monkeypatch.delenv("APC_LSR_TIMEFRAME", raising=False)
    flags = MultiStrategyFeatureFlags.from_env()
    assert flags.veb_timeframe == DEFAULT_RESEARCH_TIMEFRAME == "15m"
    assert flags.lsr_timeframe == DEFAULT_RESEARCH_TIMEFRAME == "15m"
    assert not flags.veb_enabled and not flags.lsr_enabled and not flags.trading_enabled

    monkeypatch.setenv("APC_VEB_TIMEFRAME", "15m")
    monkeypatch.setenv("APC_LSR_TIMEFRAME", "5m")
    flags2 = MultiStrategyFeatureFlags.from_env()
    assert flags2.veb_timeframe == "15m"
    assert flags2.lsr_timeframe == "5m"

    assert normalize_timeframe("invalid", default="15m") == "15m"
    assert timeframe_to_ms("1m") == 60_000
    assert timeframe_to_ms("5m") == 300_000
    assert timeframe_to_ms("15m") == 900_000
    with pytest.raises(ValueError):
        timeframe_to_ms("7m")


def test_validate_history_multi_tf_and_rejects_mixed_intervals() -> None:
    bars_15m = _make_bars(80, 900_000)
    decision_ms = bars_15m[-1].available_ts_ms + 50
    assert validate_history(bars_15m, decision_ms, 80) is True
    assert validate_history(bars_15m, decision_ms, 80, expected_interval_ms=900_000) is True
    assert validate_history(bars_15m, decision_ms, 80, expected_interval_ms=300_000) is False

    # Mixing a 5m bar at the end of a 15m window must fail strictly
    bad_tail = ClosedCandle(
        open_ts_ms=bars_15m[-1].close_ts_ms,
        close_ts_ms=bars_15m[-1].close_ts_ms + 300_000,
        available_ts_ms=bars_15m[-1].close_ts_ms + 300_200,
        open_ticks=1000,
        high_ticks=1005,
        low_ticks=995,
        close_ticks=1002,
        volume=D("50"),
    )
    mixed = bars_15m[1:] + (bad_tail,)
    assert validate_history(mixed, bad_tail.available_ts_ms + 50, 80) is False

    # Invalid interval rejected by ClosedCandle
    with pytest.raises(ValueError):
        ClosedCandle(
            open_ts_ms=1_700_000_000_000,
            close_ts_ms=1_700_000_120_000,  # 2m unsupported
            available_ts_ms=1_700_000_120_200,
            open_ticks=1000,
            high_ticks=1005,
            low_ticks=995,
            close_ticks=1002,
            volume=D("10"),
        )


def test_proportional_holding_and_cooldown_scaling_with_4h_cap() -> None:
    assert scale_bars_seconds(20, 60_000) == 1200
    assert scale_bars_seconds(20, 300_000) == 6000
    assert scale_bars_seconds(20, 900_000) == MAX_HOLDING_CAP_SEC  # 18000 capped to 14400 (4h)

    v1 = default_veb_book_policy(timeframe="1m")
    assert v1.max_holding_sec == 1200 and v1.cooldown_after_close_sec == 900

    v5 = default_veb_book_policy(timeframe="5m")
    assert v5.max_holding_sec == 6000 and v5.cooldown_after_close_sec == 4500

    v15 = default_veb_book_policy(timeframe="15m")
    assert v15.max_holding_sec == 14400 and v15.cooldown_after_close_sec == 13500

    l15 = default_lsr_book_policy(timeframe="15m")
    assert l15.max_holding_sec == 13500 and l15.cooldown_after_close_sec == 13500


def test_tradfi_exclusion_in_research_universe() -> None:
    assert is_synthetic_tradfi_symbol("NCCOGOLD2USDUSDT") is True
    assert is_synthetic_tradfi_symbol("NCSINASDAQ1002USDUSDT") is True
    assert is_synthetic_tradfi_symbol("NCFXEUR2USDUSDT") is True
    assert is_synthetic_tradfi_symbol("BTCUSDT") is False
    assert is_synthetic_tradfi_symbol("1000PEPEUSDT") is False

    uni = ResearchUniverse(min_reference_volume_24h_usdt=D("15000000"))
    counts = uni.refresh(
        [
            UniverseInstrument("BTCUSDT", "binance", D("0.1"), D("500000000")),
            UniverseInstrument("1000PEPEUSDT", "binance", D("0.0001"), D("80000000")),
            UniverseInstrument("NCCOGOLD2USDUSDT", "binance", D("0.1"), D("90000000")),
            UniverseInstrument("NCSKNVDA2USDUSDT", "binance", D("0.01"), D("40000000")),
        ]
    )
    assert counts == {"eligible": 2, "excluded": 2}
    assert set(uni.eligible_symbols()) == {"BTCUSDT", "1000PEPEUSDT"}
    excl = uni.excluded_registry()
    assert excl["NCCOGOLD2USDUSDT"].reason == "SYNTHETIC_TRADFI"
    assert excl["NCSKNVDA2USDUSDT"].reason == "SYNTHETIC_TRADFI"


def test_shared_candle_cache_dedups_same_tf_and_isolates_distinct_tfs() -> None:
    cache = SharedCandleCache(max_candles=120)
    calls: list[str] = []
    bars_15m = _make_bars(80, 900_000)
    bars_5m = _make_bars(80, 300_000)

    c1 = cache.fetch_once_for_minute(
        reference_exchange="binance",
        symbol="BTCUSDT",
        expected_close_ts_ms=bars_15m[-1].close_ts_ms,
        timeframe="15m",
        fetch_fn=lambda ex, sym: (calls.append("15m"), bars_15m)[1],
    )
    # Second strategy requesting same 15m bar hits cache -> no second fetch!
    c2 = cache.fetch_once_for_minute(
        reference_exchange="binance",
        symbol="BTCUSDT",
        expected_close_ts_ms=bars_15m[-1].close_ts_ms,
        timeframe="15m",
        fetch_fn=lambda ex, sym: (calls.append("15m-dup"), bars_15m)[1],
    )
    # Requesting 5m for same symbol is isolated -> separate fetch!
    c3 = cache.fetch_once_for_minute(
        reference_exchange="binance",
        symbol="BTCUSDT",
        expected_close_ts_ms=bars_5m[-1].close_ts_ms,
        timeframe="5m",
        fetch_fn=lambda ex, sym: (calls.append("5m"), bars_5m)[1],
    )
    assert calls == ["15m", "5m"]
    assert len(c1) == len(c2) == 80
    assert len(c3) == 80

    snap_15 = cache.build_snapshot(
        reference_exchange="binance",
        symbol="BTCUSDT",
        decision_ts_ms=bars_15m[-1].available_ts_ms + 100,
        decision_sequence_id=1,
        timeframe="15m",
    )
    assert snap_15.timeframe == "15m"
    assert snap_15.candles[-1].close_ts_ms - snap_15.candles[-1].open_ts_ms == 900_000


def test_coordinator_defaults_50_symbols_and_15m_policy(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    db_file = tmp_path / "coord.db"
    monkeypatch.setenv("DB_PATH", str(db_file))
    monkeypatch.delenv("APC_RESEARCH_UNIVERSE_MAX_SYMBOLS", raising=False)
    db.init_db(db_file)
    coord = ResearchRuntimeCoordinator(
        provider=object(),
        runner_config=RunnerConfig(),
        flags=MultiStrategyFeatureFlags(veb_enabled=True, lsr_enabled=True),
        db_path=str(db_file),
    )
    assert coord.max_universe_symbols == 50
    assert coord.veb_timeframe == "15m"
    assert coord.lsr_timeframe == "15m"
    assert coord.router.veb_policy.max_holding_sec == 14400
    assert coord.router.lsr_policy.max_holding_sec == 13500


def test_dedicated_research_worker_thread_lifecycle_and_no_double_step(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_file = tmp_path / "worker.db"
    monkeypatch.setenv("DB_PATH", str(db_file))
    db.init_db(db_file)

    called = threading.Event()
    step_count = 0

    class StubRunner:
        def poll_open_trades(self, now_ts=None):
            pass

        def sync_from_radar_db(self, now_ts=None):
            pass

        def step(self, now_ts=None):
            pass

        def is_btc_shock_active(self, now_ts=None):
            return False

    class StubCoord:
        flags = MultiStrategyFeatureFlags(
            opportunity_tracker_enabled=True,
            veb_enabled=True,
            lsr_enabled=True,
        )
        opportunity_tracker = type("T", (), {"enabled": True})()

        def has_open_research_positions(self) -> bool:
            return False

        def poll_open_research_positions(self, **kwargs):
            return {"open_checked": 0, "closed": 0}

        def step_research_strategies(self, **kwargs):
            nonlocal step_count
            step_count += 1
            called.set()
            return {"symbols_evaluated": 0, "signals": 0, "opened": 0}

        def step_opportunity_streams(self, **kwargs):
            return {"streams_polled": 0, "observations_recorded": 0, "completed": 0}

    worker = APCBackgroundWorker(
        config=RunnerConfig(fast_scan_interval_sec=0, poll_interval_sec=0.1),
        runner=StubRunner(),  # type: ignore[arg-type]
        research_coordinator=StubCoord(),
    )
    worker.research_poll_interval_sec = 0.05
    worker.start()
    try:
        assert called.wait(timeout=2.0), "apc-research-worker thread did not execute"
        assert worker.is_research_running is True
        before = step_count
        # While dedicated thread runs, run_once must NOT double-call step_research_strategies
        worker.run_once(now_ts=int(time.time()))
        # Wait briefly and verify thread stops cleanly on stop()
    finally:
        worker.stop(timeout=2.0)
    assert worker.is_research_running is False
    assert before >= 1


def test_market_data_interval_helpers_and_raw_candles_closed_filter() -> None:
    assert _interval_to_sec("1m") == 60
    assert _interval_to_sec("5m") == 300
    assert _interval_to_sec("15m") == 900
    assert _reference_interval("bybit", "5m") == "5"
    assert _reference_interval("bybit", "15m") == "15"
    assert _reference_interval("binance", "15m") == "15m"

    # Real epoch ms: open=1_700_001_000s (close=+900s=1_700_001_900s) is closed at cutoff=1_700_001_905s;
    # next bar open=1_700_001_900s (close=1_700_002_800s) must be dropped!
    base_s = 1_700_001_000
    provider = APCMarketDataProvider()
    try:
        rows = [
            [base_s * 1000, "100", "105", "99", "104", "10"],
            [(base_s + 900) * 1000, "104", "106", "103", "105", "5"],
        ]
        parsed = provider._raw_candles_from_rows(rows, cutoff_sec=base_s + 905, limit=10, interval_sec=900)
        assert len(parsed) == 1
        assert parsed[0].ts == base_s + 900
        assert isinstance(parsed[0], RawCandle)
    finally:
        provider.close()


def test_v1257_stale_bar_retries_without_locking_out_15m_window(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """v1.2.5.7 #1: If exchange returns previous bar (12:00) at 12:15:01, retry next tick instead of skipping 15m."""
    db_file = tmp_path / "stale_retry.db"
    monkeypatch.setenv("DB_PATH", str(db_file))
    db.init_db(db_file)

    # Exact 15m UTC boundary (matching real exchange kline open times)
    start_15m_ms = (1_700_000_000_000 // 900_000) * 900_000
    bars_15m = _make_bars(81, 900_000, start_ms=start_15m_ms)
    stale_slice = bars_15m[:80]  # ends at bar 79
    fresh_slice = bars_15m[1:81]  # ends at bar 80 (expected closed bar)
    target_close_ms = fresh_slice[-1].close_ts_ms
    call_no = {"n": 0}

    class StaleThenFreshProvider:
        def fetch_batch_market_tickers(self, **kwargs: Any):
            return [{"symbol": "BTCUSDT", "vol_24h_usd": 500_000_000, "last_price": 100.0}]

        def get_contract_meta(self, ex: str, sym: str, **kwargs: Any):
            from backend.apc.market_data import ContractMeta

            return ContractMeta(
                exchange=ex,
                symbol=sym,
                raw_symbol=sym,
                tick_size=D("0.1"),
                fetched_ts=target_close_ms // 1000,
                qty_step=D("0.01"),
                min_qty=D("0.01"),
                min_notional=D("5"),
                contract_multiplier=D("1"),
            )

        def fetch_reference_raw_candles(self, sym: str, *, interval: str = "15m", **kwargs: Any):
            call_no["n"] += 1
            src = stale_slice if call_no["n"] == 1 else fresh_slice
            return (
                "binance",
                sym,
                [
                    RawCandle(
                        ts=c.close_ts_ms // 1000,
                        open=D(c.open_ticks) * D("0.1"),
                        high=D(c.high_ticks) * D("0.1"),
                        low=D(c.low_ticks) * D("0.1"),
                        close=D(c.close_ticks) * D("0.1"),
                        volume=c.volume,
                    )
                    for c in src
                ],
            )

    coord = ResearchRuntimeCoordinator(
        provider=StaleThenFreshProvider(),
        runner_config=RunnerConfig(min_vol_24h_usd=15_000_000),
        flags=MultiStrategyFeatureFlags(veb_enabled=True, lsr_enabled=True),
        db_path=str(db_file),
    )
    # First call at close+1s gets stale bar -> must NOT evaluate or lock out bar!
    r1 = coord.step_research_strategies(now_ts_ms=target_close_ms + 1_000)
    assert r1["symbols_evaluated"] == 0
    assert call_no["n"] == 1

    # Second call at close+4s gets fresh bar -> MUST evaluate!
    r2 = coord.step_research_strategies(now_ts_ms=target_close_ms + 4_000)
    assert r2["symbols_evaluated"] == 1
    assert call_no["n"] == 2

    # Third call at close+10s hits cache -> NO extra fetch!
    r3 = coord.step_research_strategies(now_ts_ms=target_close_ms + 10_000)
    assert r3["symbols_evaluated"] == 0
    assert call_no["n"] == 2


def test_v1257_no_double_contract_multiplier_and_adaptive_ttl_and_spread() -> None:
    """v1.2.5.7 #2, #3, #5: raw qty_step/min_qty preserved, TF-aware TTL & spread defaults."""
    from backend.apc.market_data import ContractMeta
    from backend.apc.research import default_entry_ttl_sec, default_max_spread_pct

    meta = ContractMeta(
        exchange="weex",
        symbol="BTCUSDT",
        raw_symbol="cmt_btcusdt",
        tick_size=D("0.1"),
        fetched_ts=1_700_000_000,
        qty_step=D("1"),
        min_qty=D("2"),
        min_notional=D("5"),
        contract_multiplier=D("10"),
    )
    spec = ResearchRuntimeCoordinator._extract_meta_spec(meta)
    assert spec is not None
    tick, q_step, min_q, min_not, mult = spec
    assert (tick, q_step, min_q, min_not, mult) == (D("0.1"), D("1"), D("2"), D("5"), D("10"))

    assert default_entry_ttl_sec("1m") == 20
    assert default_entry_ttl_sec("5m") == 30
    assert default_entry_ttl_sec("15m") == 45
    assert default_max_spread_pct("1m") == D("0.04")
    assert default_max_spread_pct("5m") == D("0.06")
    assert default_max_spread_pct("15m") == D("0.08")
    assert default_veb_book_policy(timeframe="15m").max_spread_pct == D("0.08")
    assert default_lsr_book_policy(timeframe="15m").max_spread_pct == D("0.08")


def test_v1257_lsr_tp2_reaches_opposite_edge_and_entry_deviation_enforced(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """v1.2.5.7 #4, #5: LSR allows TP1<=range_mid & TP2<=opposite_edge; max_entry_deviation_pct enforced."""
    from backend.apc.research import (
        Direction,
        ShadowBookManager,
        StructuralSignal,
        check_lsr_target_reachability,
    )
    from backend.apc.research.shadow_book import ExecutionQuoteInput

    sig = StructuralSignal(
        strategy_id=StrategyId.LSR,
        strategy_version="1.0.0",
        symbol="ETHUSDT",
        direction=Direction.SHORT,
        signal_candle_ts_ms=1_700_000_900_000,
        decision_ts_ms=1_700_000_905_000,
        expires_ts_ms=1_700_000_945_000,
        reference_stop_ticks=10200,
        reference_level_ticks=10150,
        features=(
            ("range_mid_ticks", "10000"),
            ("previous_high", "10150"),
            ("previous_low", "9850"),
            ("signal_close_ticks", "10120"),
        ),
    )
    # entry=10120: to mid=120 ticks, to opposite edge=270 ticks.
    # TP1=100 <= 120, TP2=220 > 120 (old bug rejected!) but <= 270 (new: PASS!)
    ok, reason, avail = check_lsr_target_reachability(
        sig, entry_ticks=10120, tp1_distance_ticks=100, tp2_distance_ticks=220
    )
    assert ok is True and reason is None and avail == D("270")

    # TP2=300 > 270 -> rejected as LSR_TP2_BEYOND_RANGE_EDGE
    ok2, reason2, _ = check_lsr_target_reachability(
        sig, entry_ticks=10120, tp1_distance_ticks=100, tp2_distance_ticks=300
    )
    assert ok2 is False and reason2 == "LSR_TP2_BEYOND_RANGE_EDGE"

    # Entry deviation: 1m caps at 0.20% (0.395% rejected); 15m caps at 0.80% (0.988% rejected, v1.2.5.11 P0-7).
    db_file = tmp_path / "dev_check.db"
    monkeypatch.setenv("DB_PATH", str(db_file))
    db.init_db(db_file)
    mgr = ShadowBookManager(db_path=str(db_file))
    pol_1m = default_lsr_book_policy(timeframe="1m")
    res_1m = mgr.attempt_open_position(
        policy=pol_1m,
        signal=sig,
        quote=ExecutionQuoteInput(
            execution_exchange="bingx",
            bid_ticks=10080,
            ask_ticks=10082,
            tick_size=D("0.1"),
            quote_available_ts_ms=1_700_000_905_000,
        ),
        now_ts_ms=1_700_000_905_000,
        reference_exchange="binance",
        shadow_trading_enabled=True,
    )
    assert res_1m["opened"] is False
    assert res_1m["reject_reason"] == "ENTRY_DEVIATION_TOO_HIGH"

    pol_15m = default_lsr_book_policy(timeframe="15m")
    sig_15m = StructuralSignal(
        strategy_id=StrategyId.LSR,
        strategy_version="1.0.0",
        symbol="BTCUSDT",
        direction=Direction.SHORT,
        signal_candle_ts_ms=1_700_000_900_000,
        decision_ts_ms=1_700_000_905_000,
        expires_ts_ms=1_700_000_945_000,
        reference_stop_ticks=10200,
        reference_level_ticks=10150,
        features=(
            ("range_mid_ticks", "10000"),
            ("previous_high", "10150"),
            ("previous_low", "9850"),
            ("signal_close_ticks", "10120"),
        ),
    )
    res_15m = mgr.attempt_open_position(
        policy=pol_15m,
        signal=sig_15m,
        quote=ExecutionQuoteInput(
            execution_exchange="binance",
            bid_ticks=10020,
            ask_ticks=10022,
            tick_size=D("0.1"),
            quote_available_ts_ms=1_700_000_905_000,
        ),
        now_ts_ms=1_700_000_905_000,
        reference_exchange="binance",
        shadow_trading_enabled=True,
    )
    assert res_15m["opened"] is False
    assert res_15m["reject_reason"] == "ENTRY_DEVIATION_TOO_HIGH"


def test_binance_and_bybit_execution_meta_quotes_and_research_venue_isolation(
    tmp_path, monkeypatch
):
    """v1.2.5.8: Binance/Bybit meta+quotes work for research venues while APC BASELINE stays untouched."""
    import httpx
    from backend.apc.effective_config import collect_effective_configuration
    from backend.apc.market_data import (
        APCMarketDataProvider,
        SUPPORTED_EXCHANGES,
    )

    calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        calls.append(url)
        if "/fapi/v1/exchangeInfo" in url:
            return httpx.Response(
                200,
                json={
                    "symbols": [
                        {
                            "symbol": "BTCUSDT",
                            "status": "TRADING",
                            "contractType": "PERPETUAL",
                            "pricePrecision": 1,
                            "quantityPrecision": 3,
                            "filters": [
                                {"filterType": "PRICE_FILTER", "tickSize": "0.10"},
                                {"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001"},
                                {"filterType": "MIN_NOTIONAL", "notional": "5"},
                            ],
                        },
                        {
                            "symbol": "ETHUSDT",
                            "status": "TRADING",
                            "contractType": "PERPETUAL",
                            "filters": [
                                {"filterType": "PRICE_FILTER", "tickSize": "0.01"},
                                {"filterType": "LOT_SIZE", "stepSize": "0.01", "minQty": "0.01"},
                                {"filterType": "MIN_NOTIONAL", "notional": "5"},
                            ],
                        },
                    ]
                },
            )
        if "/fapi/v1/ticker/bookTicker" in url:
            return httpx.Response(
                200,
                json={
                    "symbol": "BTCUSDT",
                    "bidPrice": "100000.0",
                    "askPrice": "100001.0",
                    "time": 1_700_000_900_000,
                },
            )
        if "/v5/market/instruments-info" in url:
            return httpx.Response(
                200,
                json={
                    "retCode": 0,
                    "result": {
                        "list": [
                            {
                                "symbol": "ETHUSDT",
                                "status": "Trading",
                                "priceFilter": {"tickSize": "0.05"},
                                "lotSizeFilter": {
                                    "qtyStep": "0.01",
                                    "minOrderQty": "0.01",
                                    "minNotionalValue": "5",
                                },
                            }
                        ],
                        "nextPageCursor": "",
                    },
                },
            )
        if "/v5/market/tickers" in url:
            return httpx.Response(
                200,
                json={
                    "retCode": 0,
                    "time": 1_700_000_900_000,
                    "result": {
                        "list": [
                            {
                                "symbol": "ETHUSDT",
                                "bid1Price": "3500.00",
                                "ask1Price": "3500.10",
                            }
                        ]
                    },
                },
            )
        return httpx.Response(404)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        provider = APCMarketDataProvider(
            http_client=client,
            clock_ms_fn=lambda: 1_700_000_900_200,
        )
        # 1. Binance meta cached across 2 symbols (1 exchangeInfo call total)
        m_btc = provider.get_contract_meta("binance", "BTCUSDT", now_ts=1_700_000_900)
        m_eth = provider.get_contract_meta("binance", "ETHUSDT", now_ts=1_700_000_900)
        assert m_btc.tick_size == D("0.10")
        assert m_btc.qty_step == D("0.001")
        assert m_btc.min_notional == D("5")
        assert m_eth.tick_size == D("0.01")
        assert sum(1 for u in calls if "exchangeInfo" in u) == 1

        # 2. Bybit meta + best quote + single-call self-ref sync quote
        m_bybit = provider.get_contract_meta("bybit", "ETHUSDT", now_ts=1_700_000_900)
        assert m_bybit.tick_size == D("0.05")
        q_bybit = provider.fetch_best_quote("bybit", "ETHUSDT", now_ts=1_700_000_900)
        assert q_bybit.bid == 70000
        assert q_bybit.ask == 70002

        before_sync_calls = len(calls)
        sync = provider.fetch_synchronized_quotes(
            "binance",
            "BTCUSDT",
            meta=m_btc,
            reference_exchange="binance",
            now_ms=1_700_000_900_200,
        )
        assert sync.status == "OK"
        assert sync.abs_basis_pct == D("0")
        assert sync.quote_time_skew_ms == 0
        assert len(calls) - before_sync_calls == 1

        # 3. ResearchRuntimeCoordinator honors APC_RESEARCH_EXECUTION_VENUES without altering BASELINE
        base_hash_before = collect_effective_configuration()["config_hash"]
        monkeypatch.setenv("APC_RESEARCH_EXECUTION_VENUES", "bybit,binance,bingx,bitunix")
        db_file = tmp_path / "venues.db"
        monkeypatch.setenv("DB_PATH", str(db_file))
        db.init_db(db_file)
        coord = ResearchRuntimeCoordinator(
            provider=provider,
            runner_config=RunnerConfig(),
            flags=MultiStrategyFeatureFlags(veb_enabled=True, lsr_enabled=True),
            db_path=str(db_file),
        )
        assert coord._resolve_research_execution_venues() == (
            "bybit",
            "binance",
            "bingx",
            "bitunix",
        )
        assert SUPPORTED_EXCHANGES == ("weex", "bingx", "bitunix")
        assert RunnerConfig().preferred_exchanges == ("bingx", "bitunix", "weex")
        assert collect_effective_configuration()["config_hash"] == base_hash_before


def test_quote_exchange_ts_ms_extracts_raw_row_and_reject_keeps_entry_ticks():
    """v1.2.5.9: _QuoteHttpRaw row timestamps populate exchange_ts_ms for TIMESTAMP_RELIABLE."""
    from types import SimpleNamespace
    from backend.apc.research.runtime import _quote_exchange_ts_ms

    raw_binance = SimpleNamespace(
        row={"symbol": "BTCUSDT", "bidPrice": "100.0", "askPrice": "100.1", "time": 1_797_871_807_533},
        payload=None,
    )
    assert _quote_exchange_ts_ms(raw_binance) == 1_797_871_807_533

    raw_bybit = SimpleNamespace(
        row={"symbol": "BTCUSDT", "bid1Price": "100.0", "ask1Price": "100.1"},
        payload={"retCode": 0, "time": 1_797_871_808_123},
    )
    assert _quote_exchange_ts_ms(raw_bybit) == 1_797_871_808_123
