"""Gate 3A regression & reproduction tests: entry/monitoring time integrity,
gap observability, build identity, near-miss completeness, and cohort funnel.

STRICT SHADOW ONLY: fake clocks, temp SQLite, zero network, zero sleep.
"""
from __future__ import annotations

import json
import sys
from decimal import Decimal
from pathlib import Path

import httpx
import pytest

from backend import db
from backend.apc import (
    APCShadowRunner,
    APCMarketDataProvider,
    Candle,
    Config,
    ContractMeta,
    MarketDataError,
    Quote,
    REJECT_STALE_EXECUTION_QUOTE,
    REJECT_STALE_REFERENCE_QUOTE,
    RunnerConfig,
    SYNC_OK,
    SynchronizedQuoteResult,
    TS_RELIABLE,
    TS_SOURCE_EXCHANGE_EVENT,
    TS_SOURCE_LOCAL_RECEIVE,
    TS_UNKNOWN,
    VenueQuoteSnapshot,
    market_data as md,
    storage,
)
from backend.apc.diagnostics import (
    CHECK_FAIL,
    CHECK_INSUFFICIENT_DATA,
    CHECK_NOT_EVALUATED,
    CHECK_PASS,
    NEARMISS_DATA_INCOMPLETE,
    NEARMISS_PARTIAL,
    NEARMISS_TRUE,
    classify_nearmiss_tier,
)
from backend.apc.lifecycle import APCCandidateRecord

TESTS_ROOT = str(Path(__file__).resolve().parents[1])
if TESTS_ROOT not in sys.path:
    sys.path.insert(0, TESTS_ROOT)

import test_apc_runner as tr  # noqa: E402


class FakeClock:
    """Deterministic UTC + monotonic clock (no wall-clock leakage, no sleep)."""

    def __init__(self, start_ms: int = 1_700_000_000_000) -> None:
        self.now_ms = int(start_ms)
        self.mono_sec = 1000.0

    def ms(self) -> int:
        return int(self.now_ms)

    def sec(self) -> float:
        return self.now_ms / 1000.0

    def mono(self) -> float:
        return float(self.mono_sec)

    def set_ms(self, new_ms: int) -> None:
        delta = max(0, int(new_ms) - self.now_ms)
        self.now_ms = int(new_ms)
        self.mono_sec += delta / 1000.0

    def advance_ms(self, delta_ms: int) -> None:
        delta = int(delta_ms)
        self.now_ms += delta
        self.mono_sec += max(0, delta) / 1000.0


@pytest.fixture
def isolated_db(tmp_path, monkeypatch):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "gate3a.db"))
    db.init_db()
    return tmp_path / "gate3a.db"


def _short_reference_candles(confirmation_ts: int = 1440) -> list[Candle]:
    shift = confirmation_ts - 1440
    history = [
        Candle(60 + 60 * i + shift, 10000, 10025, 9975, 10000, 1000)
        for i in range(21)
    ]
    return history + [
        Candle(1320 + shift, 10000, 10010, 9820, 9850, 3000),
        Candle(1380 + shift, 9855, 9920, 9852, 9880, 1200),
        Candle(1440 + shift, 9880, 9885, 9830, 9840, 1800),
    ]


def _make_sync_result(
    venue: str,
    symbol: str,
    meta: ContractMeta,
    *,
    bid_ticks: int,
    ask_ticks: int,
    event_ts_ms: int,
    received_ts_ms: int,
    eval_now_ms: int,
    ref_mid: Decimal | None = None,
) -> SynchronizedQuoteResult:
    tick = meta.tick_size
    bid_raw = Decimal(bid_ticks) * tick
    ask_raw = Decimal(ask_ticks) * tick
    mid_raw = (bid_raw + ask_raw) / Decimal("2")
    spread_raw = ((ask_raw - bid_raw) / mid_raw) * Decimal("100")
    age_ms = max(0, int(eval_now_ms) - int(event_ts_ms))
    exec_snap = VenueQuoteSnapshot(
        venue=venue,
        symbol=symbol,
        api_symbol=meta.raw_symbol,
        bid_raw=bid_raw,
        ask_raw=ask_raw,
        mid_raw=mid_raw,
        spread_pct_raw=spread_raw,
        bid_ticks=bid_ticks,
        ask_ticks=ask_ticks,
        spread_ticks=ask_ticks - bid_ticks,
        exchange_event_ts_ms=event_ts_ms,
        request_sent_ts_ms=event_ts_ms,
        response_received_ts_ms=received_ts_ms,
        network_rtt_ms=max(0, received_ts_ms - event_ts_ms),
        quote_age_ms=age_ms,
        clock_offset_ms=age_ms,
        timestamp_source=TS_SOURCE_EXCHANGE_EVENT,
        timestamp_reliability=TS_RELIABLE,
    )
    r_mid = ref_mid if ref_mid is not None else mid_raw
    ref_snap = VenueQuoteSnapshot(
        venue="binance",
        symbol=symbol,
        api_symbol=symbol,
        bid_raw=r_mid - tick / Decimal("2"),
        ask_raw=r_mid + tick / Decimal("2"),
        mid_raw=r_mid,
        spread_pct_raw=spread_raw,
        bid_ticks=None,
        ask_ticks=None,
        spread_ticks=None,
        exchange_event_ts_ms=event_ts_ms,
        request_sent_ts_ms=event_ts_ms,
        response_received_ts_ms=received_ts_ms,
        network_rtt_ms=max(0, received_ts_ms - event_ts_ms),
        quote_age_ms=age_ms,
        clock_offset_ms=age_ms,
        timestamp_source=TS_SOURCE_EXCHANGE_EVENT,
        timestamp_reliability=TS_RELIABLE,
    )
    return md.evaluate_synchronized_quotes(
        ref_quote=ref_snap,
        exec_quote=exec_snap,
        reference_exchange="binance",
        reference_symbol=symbol,
        execution_exchange=venue,
        execution_symbol=symbol,
        price_scale=Decimal("1"),
        max_ref_age_ms=2000,
        max_exec_age_ms=1500,
        max_skew_ms=1000,
        basis_threshold_pct=Decimal("0.08"),
    )


# ====================================================================
# 1. Старение котировки за время I/O (single & multi-venue)
# ====================================================================


def test_1a_io_aging_explicit_and_implicit_clock():
    """Both now_ms=T and now_ms=None must reflect 4010 ms age after 4000 ms I/O."""
    T = 1_700_000_000_000
    meta = ContractMeta("weex", "BTCUSDT", "BTCUSDT", Decimal("0.01"), T // 1000)
    row = {"symbol": "BTCUSDT", "bidPrice": "100.00", "askPrice": "100.02", "T": T - 10}
    raw = md._QuoteHttpRaw(row, row, T, T + 4000)

    with APCMarketDataProvider(clock_ms_fn=lambda: T + 4000) as provider:
        provider._timed_reference_quote = lambda *a, **kw: raw
        provider._multi_venue_venue_task = lambda *a, **kw: (meta, raw, None)
        provider._timed_execution_quote = lambda *a, **kw: raw

        for explicit_clock in (T, None):
            multi_res = provider.fetch_multi_venue_synchronized_quotes(
                "BTCUSDT",
                venues=("weex",),
                reference_exchange="binance",
                reference_symbol="BTCUSDT",
                now_ms=explicit_clock,
                max_ref_age_ms=2000,
                max_exec_age_ms=1500,
            )["weex"]
            assert multi_res.status != SYNC_OK
            assert multi_res.exec_quote is not None
            assert multi_res.ref_quote is not None
            assert multi_res.exec_quote.quote_age_ms == 4010
            assert multi_res.ref_quote.quote_age_ms == 4010

            single_res = provider.fetch_synchronized_quotes(
                "weex",
                "BTCUSDT",
                meta,
                reference_exchange="binance",
                reference_symbol="BTCUSDT",
                now_ms=explicit_clock,
                max_ref_age_ms=2000,
                max_exec_age_ms=1500,
            )
            assert single_res.status != SYNC_OK
            assert single_res.exec_quote is not None
            assert single_res.exec_quote.quote_age_ms == 4010
            assert single_res.ref_quote is not None
            assert single_res.ref_quote.quote_age_ms == 4010


@pytest.mark.parametrize("venues_order", [("bingx", "weex"), ("weex", "bingx")])
@pytest.mark.parametrize("pass_explicit_now", [False, True])
def test_1b_multi_venue_fast_ref_fast_a_slow_b_common_eval_time(
    venues_order, pass_explicit_now
):
    """Fast venue A must be aged at the common post-wait evaluation time after slow venue B."""
    import threading

    T = 1_700_000_000_000
    clock = FakeClock(T)
    ref_done = threading.Event()
    meta_a = ContractMeta("bingx", "BTCUSDT", "BTC-USDT", Decimal("0.01"), T // 1000)
    meta_b = ContractMeta("weex", "BTCUSDT", "BTCUSDT", Decimal("0.01"), T // 1000)

    ref_row = {"symbol": "BTCUSDT", "bidPrice": "100.00", "askPrice": "100.02", "T": T - 10}
    a_row = {"symbol": "BTC-USDT", "bidPrice": "100.00", "askPrice": "100.02", "time": T}
    b_row = {"symbol": "BTCUSDT", "bidPrice": "100.00", "askPrice": "100.02", "time": T + 1980}

    ref_raw = md._QuoteHttpRaw(ref_row, ref_row, T, T + 10)
    a_raw = md._QuoteHttpRaw(a_row, a_row, T, T + 20)
    b_raw = md._QuoteHttpRaw(b_row, b_row, T, T + 2000)

    def ref_task(*a, **kw):
        clock.set_ms(T + 10)
        ref_done.set()
        return ref_raw

    def venue_task(ex, compact, init_now_ms):
        if ex == "bingx":
            return meta_a, a_raw, None
        # Ensure slow venue B finishes strictly AFTER fast reference returned.
        ref_done.wait(timeout=2.0)
        # Brief yield so caller reaches post-ref code on unmodified build
        # without any sleep: wait on a second handoff or advance clock here.
        clock.set_ms(T + 2000)
        return meta_b, b_raw, None

    # Use a deterministic clock wrapper that releases B only after the
    # provider reads clock_ms the first time post-ref (reproducing exact race
    # with zero sleep).
    gate_b = threading.Event()
    clock_reads = [0]

    def guarded_clock() -> int:
        clock_reads[0] += 1
        val = clock.ms()
        if ref_done.is_set():
            gate_b.set()
        return val

    def deterministic_venue_task(ex, compact, init_now_ms):
        if ex == "bingx":
            return meta_a, a_raw, None
        ref_done.wait(timeout=2.0)
        if not pass_explicit_now:
            # Wait up to 50ms for pre-fix code to read clock after ref_future,
            # or proceed immediately in fixed code where all futures are awaited first.
            gate_b.wait(timeout=0.05)
        clock.set_ms(T + 2000)
        return meta_b, b_raw, None

    with APCMarketDataProvider(clock_ms_fn=guarded_clock) as provider:
        provider._timed_reference_quote = ref_task
        provider._multi_venue_venue_task = deterministic_venue_task
        out = provider.fetch_multi_venue_synchronized_quotes(
            "BTCUSDT",
            venues=venues_order,
            reference_exchange="binance",
            reference_symbol="BTCUSDT",
            now_ms=(T if pass_explicit_now else None),
            max_ref_age_ms=2500,
            max_exec_age_ms=1500,
            max_skew_ms=2500,
        )

    # Common evaluation time after waiting for slow B is T+2000:
    # Fast A (event at T) has age 2000 ms > 1500 -> STALE_EXECUTION_QUOTE!
    assert out["bingx"].exec_quote is not None
    assert out["bingx"].exec_quote.quote_age_ms == 2000
    assert out["bingx"].status == REJECT_STALE_EXECUTION_QUOTE

    # Reference (event at T-10) has age 2010 ms on BOTH results (same common time).
    assert out["bingx"].ref_quote is not None
    assert out["weex"].ref_quote is not None
    assert out["bingx"].ref_quote.quote_age_ms == 2010
    assert out["weex"].ref_quote.quote_age_ms == 2010

    # Slow B (event at T+1980) has age 20 ms <= 1500 -> OK (skew=1990 <= 2500).
    assert out["weex"].exec_quote is not None
    assert out["weex"].exec_quote.quote_age_ms == 20
    assert out["weex"].status == SYNC_OK


def test_1c_missing_exchange_ts_uses_conservative_request_interval_not_step_start():
    """Missing exchange timestamp must stay LOCAL_RECEIVE/UNKNOWN with conservative age."""
    T = 1_700_000_000_000
    meta = ContractMeta("bitunix", "BTCUSDT", "BTCUSDT", Decimal("0.01"), T // 1000)
    ref_row = {"symbol": "BTCUSDT", "bidPrice": "100.00", "askPrice": "100.02", "T": T + 1800}
    exec_row = {"symbol": "BTCUSDT", "bid": "100.00", "ask": "100.02"}  # no timestamp

    ref_raw = md._QuoteHttpRaw(ref_row, ref_row, T + 1790, T + 1810)
    exec_raw = md._QuoteHttpRaw(exec_row, exec_row, T, T + 1810)

    with APCMarketDataProvider(clock_ms_fn=lambda: T + 1810) as provider:
        provider._timed_reference_quote = lambda *a, **kw: ref_raw
        provider._multi_venue_venue_task = lambda *a, **kw: (meta, exec_raw, None)
        res = provider.fetch_multi_venue_synchronized_quotes(
            "BTCUSDT",
            venues=("bitunix",),
            reference_exchange="binance",
            reference_symbol="BTCUSDT",
            now_ms=T,
            max_ref_age_ms=2000,
            max_exec_age_ms=1500,
            max_skew_ms=2000,
        )["bitunix"]

    assert res.exec_quote is not None
    assert res.exec_quote.exchange_event_ts_ms is None
    assert res.exec_quote.timestamp_source == TS_SOURCE_LOCAL_RECEIVE
    assert res.exec_quote.timestamp_reliability == TS_UNKNOWN
    # Conservative age from request_sent (T) to eval_now (T+1810) = 1810 > 1500
    assert res.exec_quote.quote_age_ms == 1810
    assert res.status == REJECT_STALE_EXECUTION_QUOTE


# ====================================================================
# 2. TTL после сети, границы -1 / 0 / +1 ms, перевыбор после протухания
# ====================================================================


def test_2a_ttl_expired_during_network_io_blocks_trade_and_frees_slot(isolated_db):
    """C=1440, TTL=30s, step starts 1469, quote returns 1473 -> NO trade, SIGNAL_EXPIRED."""
    clock = FakeClock(1_320_000)
    provider = tr.FakeMarketData()
    runner = APCShadowRunner(
        RunnerConfig(engine_config=Config(entry_ttl_sec=30)),
        market_data=provider,
        clock_ms_fn=clock.ms,
    )
    provider.add_pair("bingx", "SOLUSDT", "0.01")
    provider.set_candles("bingx", "SOLUSDT", tr.reference_candles(1440))
    provider.set_quote("bingx", "SOLUSDT", Quote(1473, 10160, 10162))
    runner.ingest_candidates([tr.candidate("SOLUSDT", 1320, "late-ttl")], now_ts=1320)

    orig_fetch = provider.fetch_best_quote

    def delayed_fetch(*args, **kwargs):
        clock.set_ms(1_473_000)
        return orig_fetch(*args, **kwargs)

    provider.fetch_best_quote = delayed_fetch
    clock.set_ms(1_469_000)
    notes = runner.step()

    assert storage.get_open_virtual_trades() == []
    assert [n["kind"] for n in notes] == ["evaluation_rejected"]
    cand = storage.get_candidate("cand:1.2.4:late-ttl")
    assert cand is not None
    assert cand.state == "SIGNAL_EXPIRED"
    assert cand.final_reject_reason == "SIGNAL_EXPIRED"
    assert notes[0]["reason"] == "SIGNAL_EXPIRED"

    with db.connect() as conn:
        ev = conn.execute(
            "SELECT status, rejection_reason, eval_ts FROM apc_evaluations WHERE candidate_id = ?",
            ("cand:1.2.4:late-ttl",),
        ).fetchone()
    assert ev is not None
    assert ev["status"] == "REJECTED"
    assert ev["rejection_reason"] == "SIGNAL_EXPIRED"
    assert int(ev["eval_ts"]) >= 1473

    # Slot and daily budget remain untouched.
    assert runner._daily_trades_count == 0


def test_2b_fresh_quote_before_deadline_opens_with_actual_decision_time(isolated_db):
    """Control: C=1440, TTL=30s, start=1465, response=1468 -> opens with entry_ts=1468."""
    clock = FakeClock(1_320_000)
    provider = tr.FakeMarketData()
    runner = APCShadowRunner(
        RunnerConfig(engine_config=Config(entry_ttl_sec=30)),
        market_data=provider,
        clock_ms_fn=clock.ms,
    )
    provider.add_pair("bingx", "SOLUSDT", "0.01")
    provider.set_candles("bingx", "SOLUSDT", tr.reference_candles(1440))
    provider.set_quote("bingx", "SOLUSDT", Quote(1468, 10160, 10162))
    runner.ingest_candidates([tr.candidate("SOLUSDT", 1320, "ok-before-ttl")], now_ts=1320)

    orig_fetch = provider.fetch_best_quote

    def delayed_fetch(*args, **kwargs):
        clock.set_ms(1_468_000)
        return orig_fetch(*args, **kwargs)

    provider.fetch_best_quote = delayed_fetch
    clock.set_ms(1_465_000)
    notes = runner.step()

    assert [n["kind"] for n in notes] == ["signal_opened"]
    trades = storage.get_open_virtual_trades()
    assert len(trades) == 1
    assert int(trades[0]["entry_ts"]) == 1468
    assert notes[0].get("accepted_entry_ms") == 1_468_000
    assert notes[0]["accepted_entry_ms"] <= (1440 + 30) * 1000


@pytest.mark.parametrize(
    ("finish_ms", "should_open"),
    [
        (1_469_999, True),   # deadline - 1 ms
        (1_470_000, True),   # deadline + 0 ms (inclusive: cur_ms > deadline_ms expires)
        (1_470_001, False),  # deadline + 1 ms -> SIGNAL_EXPIRED
    ],
)
def test_2c_ttl_deadline_boundary_minus1_0_plus1_ms(isolated_db, finish_ms, should_open):
    """Verify exact -1 / 0 / +1 ms behavior around (C + entry_ttl_sec) * 1000."""
    clock = FakeClock(1_320_000)
    provider = tr.FakeMarketData()
    runner = APCShadowRunner(
        RunnerConfig(engine_config=Config(entry_ttl_sec=30)),
        market_data=provider,
        clock_ms_fn=clock.ms,
    )
    provider.add_pair("bingx", "SOLUSDT", "0.01")
    provider.set_candles("bingx", "SOLUSDT", tr.reference_candles(1440))
    provider.set_quote(
        "bingx",
        "SOLUSDT",
        Quote(finish_ms // 1000, 10160, 10162, exchange_ts_ms=finish_ms - 50),
    )
    eid = f"ttl-{finish_ms}"
    runner.ingest_candidates([tr.candidate("SOLUSDT", 1320, eid)], now_ts=1320)

    orig_fetch = provider.fetch_best_quote

    def delayed_fetch(*args, **kwargs):
        clock.set_ms(finish_ms)
        return orig_fetch(*args, **kwargs)

    provider.fetch_best_quote = delayed_fetch
    clock.set_ms(1_469_000)
    notes = runner.step()

    trades = storage.get_open_virtual_trades()
    if should_open:
        assert len(trades) == 1
        assert notes[0]["kind"] == "signal_opened"
        assert notes[0]["accepted_entry_ms"] == finish_ms
    else:
        assert trades == []
        cand = storage.get_candidate(f"cand:1.2.4:{eid}")
        assert cand is not None
        assert cand.state == "SIGNAL_EXPIRED"
        assert cand.final_reject_reason == "SIGNAL_EXPIRED"


def test_2d_ttl_expiry_and_stale_quote_reasons_distinguishable(isolated_db):
    """Before deadline with stale quote -> STALE_EXECUTION_QUOTE (retry/reject), not SIGNAL_EXPIRED."""
    clock = FakeClock(1_320_000)
    provider = tr.FakeMarketData()
    runner = APCShadowRunner(
        RunnerConfig(
            engine_config=Config(entry_ttl_sec=30),
            execution_retry_enabled=False,
        ),
        market_data=provider,
        clock_ms_fn=clock.ms,
    )
    provider.add_pair("bingx", "SOLUSDT", "0.01")
    provider.set_candles("bingx", "SOLUSDT", tr.reference_candles(1440))
    # Quote from 1460s when clock finishes at 1465s (age 5000ms > 1500ms), BEFORE 1470s TTL.
    provider.set_quote(
        "bingx",
        "SOLUSDT",
        Quote(1460, 10160, 10162, exchange_ts_ms=1_460_000),
    )
    runner.ingest_candidates([tr.candidate("SOLUSDT", 1320, "stale-before-ttl")], now_ts=1320)

    clock.set_ms(1_465_000)
    notes = runner.step()
    assert storage.get_open_virtual_trades() == []
    assert notes and notes[0]["kind"] == "evaluation_rejected"
    assert notes[0]["reason"] == REJECT_STALE_EXECUTION_QUOTE
    cand = storage.get_candidate("cand:1.2.4:stale-before-ttl")
    assert cand is not None
    assert cand.state == "REJECTED"


def test_2e_winner_stales_during_htf_reselects_valid_or_retries(isolated_db):
    """If winner A stales during HTF/context check, reselect still-valid B (never open stale A)."""
    clock = FakeClock(1_320_000)
    provider = tr.FakeMarketData()
    cfg = RunnerConfig(
        engine_config=Config(entry_ttl_sec=30),
        preferred_exchanges=("bingx", "weex"),
        htf_wall_tp1_ratio=0.85,
    )
    runner = APCShadowRunner(cfg, market_data=provider, clock_ms_fn=clock.ms)
    for venue in ("bingx", "weex"):
        provider.add_pair(venue, "SOLUSDT", "0.01")
        provider.set_candles(venue, "SOLUSDT", tr.reference_candles(1440))

    meta_a = provider.get_contract_meta("bingx", "SOLUSDT")
    meta_b = provider.get_contract_meta("weex", "SOLUSDT")

    # Fetch returns bingx quote from 1440.0s (age 1000ms at 1441s -> initially OK)
    # and weex quote from 1441.5s (fresh). During HTF check, clock advances +1000ms
    # to 1442.0s: bingx becomes 2000ms > 1500ms (STALE), weex is 500ms <= 1500ms (VALID)!
    def multi_quotes(*args, **kwargs):
        return {
            "bingx": _make_sync_result(
                "bingx", "SOLUSDT", meta_a,
                bid_ticks=10160, ask_ticks=10162,
                event_ts_ms=1_440_000, received_ts_ms=1_441_000, eval_now_ms=1_441_000,
            ),
            "weex": _make_sync_result(
                "weex", "SOLUSDT", meta_b,
                bid_ticks=10160, ask_ticks=10162,
                event_ts_ms=1_441_500, received_ts_ms=1_441_500, eval_now_ms=1_441_500,
            ),
        }

    provider.fetch_multi_venue_synchronized_quotes = multi_quotes

    orig_htf = runner._htf_wall_rejection_reason

    def slow_htf(*args, **kwargs):
        clock.set_ms(1_442_000)
        return None

    runner._htf_wall_rejection_reason = slow_htf
    runner.ingest_candidates([tr.candidate("SOLUSDT", 1320, "htf-stale-reselect")], now_ts=1320)
    clock.set_ms(1_441_000)
    notes = runner.step()
    assert [n["kind"] for n in notes] == ["signal_opened"]
    trades = storage.get_open_virtual_trades()
    assert len(trades) == 1
    assert trades[0]["exchange"] == "weex"  # Reselected still-valid B, NOT stale A!
    assert int(trades[0]["entry_ts"]) == 1442


# ====================================================================
# 3. Архивная котировка в сопровождении (LONG, SHORT, TP1/TP2/BE/Trail/TIMEOUT)
# ====================================================================


def test_3a_archived_before_entry_quote_does_not_close_long_or_mutate_mfe_mae(isolated_db):
    """LONG entry=1441, SL=10075, poll=1451, quote ts=1341 bid=10075 -> stays open, MFE/MAE untouched."""
    provider = tr.FakeMarketData()
    runner = APCShadowRunner(RunnerConfig(engine_config=Config()), market_data=provider)
    entry = tr._open_position(runner, provider, "SOLUSDT", 1320, "probe-long")
    before = storage.get_open_virtual_trades()[0]
    assert int(before["entry_ts"]) == entry
    sl = int(before["stop_loss_ticks"])

    provider.set_quote("bingx", "SOLUSDT", Quote(entry - 100, sl, sl + 2))
    notes = runner.poll_open_trades(now_ts=entry + 10)

    assert notes == []
    open_trades = storage.get_open_virtual_trades()
    assert len(open_trades) == 1
    after = open_trades[0]
    assert float(after["mae_pct"] or 0.0) == pytest.approx(float(before["mae_pct"] or 0.0))
    assert float(after["mfe_pct"] or 0.0) == pytest.approx(float(before["mfe_pct"] or 0.0))


def test_3b_mirror_short_and_tp1_be_tp2_trailing_timeout_and_out_of_order(isolated_db):
    """Protect SHORT, TP1, BE, TP2, trailing, TIMEOUT against stale/before_entry/before_armed/out_of_order."""
    clock = FakeClock(1_320_000)
    provider = tr.FakeMarketData()
    runner = APCShadowRunner(
        RunnerConfig(engine_config=Config(entry_ttl_sec=30), trade_timeout_sec=1200),
        market_data=provider,
        clock_ms_fn=clock.ms,
        monotonic_fn=clock.mono,
    )
    provider.add_pair("bingx", "SOLUSDT", "0.01")
    provider.set_candles("bingx", "SOLUSDT", _short_reference_candles(1440))
    provider.set_quote("bingx", "SOLUSDT", Quote(1441, 9838, 9840, exchange_ts_ms=1_441_000))
    runner.ingest_candidates(
        [tr.candidate("SOLUSDT", 1320, "probe-short", direction="DOWN")],
        now_ts=1320,
    )
    clock.set_ms(1_441_000)
    opened = runner.step()
    assert opened and opened[0]["kind"] == "signal_opened"
    trade = storage.get_open_virtual_trades()[0]
    assert trade["side"] == "SHORT"
    entry_ts = int(trade["entry_ts"])
    sl = int(trade["stop_loss_ticks"])
    tp1 = int(trade["tp1_ticks"])
    be_trigger = int(trade["be_trigger"])

    # 1) Archived before_entry quote hitting SHORT SL -> must NOT close or mutate MFE/MAE.
    provider.set_quote("bingx", "SOLUSDT", Quote(entry_ts - 50, sl, sl + 2))
    clock.set_ms((entry_ts + 5) * 1000)
    assert runner.poll_open_trades() == []
    t1 = storage.get_open_virtual_trades()[0]
    assert float(t1["mae_pct"] or 0.0) == 0.0

    # 2) Stale quote hitting SHORT TP1 & BE -> must NOT fill TP1 or move stop.
    provider.set_quote("bingx", "SOLUSDT", Quote(entry_ts + 1, tp1 - 10, tp1 - 8))
    clock.set_ms((entry_ts + 20) * 1000)  # age = 19s -> stale!
    assert runner.poll_open_trades() == []
    t2 = storage.get_open_virtual_trades()[0]
    assert not bool(t2["tp1_hit"])
    assert int(t2["current_sl"]) == sl

    # 3) Fresh valid quote hits TP1 at entry_ts + 25 -> fills TP1, arms Stage1 SL at entry_ts + 25.
    provider.set_quote("bingx", "SOLUSDT", Quote(entry_ts + 25, tp1 - 2, tp1))
    clock.set_ms((entry_ts + 25) * 1000)
    tp1_notes = runner.poll_open_trades()
    assert any(n["kind"] == "trade_tp1" for n in tp1_notes)
    t3 = storage.get_open_virtual_trades()[0]
    assert bool(t3["tp1_hit"])
    stage1_sl = int(t3["current_sl"])
    sl_armed_ts = int(t3["sl_armed_ts"])
    assert sl_armed_ts == entry_ts + 25

    # 4) Quote with ts < sl_armed_ts (and out_of_order) hitting stage1_sl -> must NOT stop out!
    provider.set_quote("bingx", "SOLUSDT", Quote(sl_armed_ts - 1, stage1_sl, stage1_sl + 2))
    clock.set_ms((sl_armed_ts + 1) * 1000)
    assert runner.poll_open_trades() == []
    assert len(storage.get_open_virtual_trades()) == 1

    # 5) Stale quote hitting BE trigger -> must NOT move SL to BE.
    provider.set_quote("bingx", "SOLUSDT", Quote(sl_armed_ts + 1, be_trigger - 5, be_trigger - 3))
    clock.set_ms((sl_armed_ts + 30) * 1000)
    assert runner.poll_open_trades() == []
    t5 = storage.get_open_virtual_trades()[0]
    assert int(t5["current_sl"]) == stage1_sl

    # 6) Timeout reached (entry_ts + 1200) with STALE quote -> must NOT fabricate timeout fill!
    provider.set_quote("bingx", "SOLUSDT", Quote(entry_ts + 1100, 9800, 9802))
    clock.set_ms((entry_ts + 1205) * 1000)
    assert runner.poll_open_trades() == []
    assert len(storage.get_open_virtual_trades()) == 1

    # 7) First fresh quote after timeout -> closes TIMEOUT at actual valid quote & time.
    provider.set_quote("bingx", "SOLUSDT", Quote(entry_ts + 1210, 9810, 9812))
    clock.set_ms((entry_ts + 1210) * 1000)
    closed = [n for n in runner.poll_open_trades() if n["kind"] == "trade_closed"]
    assert len(closed) == 1
    assert closed[0]["exit_reason"] == "TIMEOUT"
    assert int(closed[0]["closed_ts"]) == entry_ts + 1210


def test_3c_fresh_stop_after_gap_and_valid_closed_candle_vs_pre_entry_candle(isolated_db):
    """Fresh stop closes after gap; valid post-entry candle closes; pre-entry candle ignored."""
    provider = tr.FakeMarketData()
    runner = APCShadowRunner(RunnerConfig(engine_config=Config()), market_data=provider)
    entry = tr._open_position(runner, provider, "SOLUSDT", 1320, "gap-then-stop")
    trade = storage.get_open_virtual_trades()[0]
    sl = int(trade["stop_loss_ticks"])

    # Pre-entry candle touching SL (open = entry - 10 < entry) + stale quote -> must NOT close!
    pre_entry_candle = Candle(entry + 50, 10160, 10170, sl - 10, 10160, 500.0)
    provider.set_candles("bingx", "SOLUSDT", [pre_entry_candle])
    provider.set_quote("bingx", "SOLUSDT", Quote(entry - 50, 10160, 10162))
    assert runner.poll_open_trades(now_ts=entry + 60) == []
    assert len(storage.get_open_virtual_trades()) == 1

    # Valid closed candle strictly AFTER entry (open = entry + 60 >= entry, close = entry + 120 <= now)
    # wicks through SL while live quote is fresh and recovered -> High/Low audit MUST close!
    valid_candle = Candle(entry + 120, 10160, 10165, sl - 5, 10160, 500.0)
    provider.set_candles("bingx", "SOLUSDT", [valid_candle])
    provider.set_quote("bingx", "SOLUSDT", Quote(entry + 125, 10160, 10162))
    closed = [
        n for n in runner.poll_open_trades(now_ts=entry + 125) if n["kind"] == "trade_closed"
    ]
    assert len(closed) == 1
    assert closed[0]["exit_reason"] == "STOP_LOSS"


def test_3d_fetch_best_quote_never_fakes_future_or_missing_ts_as_verified_fresh():
    """Future timestamp beyond drift is rejected/unreliable; missing ts is LOCAL_RECEIVE/UNKNOWN."""
    now_sec = 1_700_000_180
    clock = FakeClock(now_sec * 1000)

    def bingx_future_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/openApi/swap/v2/quote/contracts":
            return httpx.Response(
                200, json={"code": 0, "data": [{"symbol": "BTC-USDT", "pricePrecision": 2}]}
            )
        if request.url.path == "/openApi/swap/v2/quote/ticker":
            clock.advance_ms(50)
            return httpx.Response(
                200,
                json={
                    "code": 0,
                    "data": {
                        "symbol": "BTC-USDT",
                        "bidPrice": "100.00",
                        "askPrice": "100.02",
                        "timestamp": (now_sec + 800) * 1000,
                    },
                },
            )
        return httpx.Response(404)

    with httpx.Client(transport=httpx.MockTransport(bingx_future_handler)) as client:
        provider = APCMarketDataProvider(http_client=client, clock_ms_fn=clock.ms)
        with pytest.raises(MarketDataError) as exc_info:
            provider.fetch_best_quote("bingx", "BTCUSDT", now_ts=now_sec)
        assert exc_info.value.code == "INVALID_QUOTE_TIMESTAMP"

    def bitunix_missing_ts_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/v1/futures/market/trading_pairs":
            return httpx.Response(
                200, json={"code": 0, "data": [{"symbol": "BTCUSDT", "quotePrecision": 2}]}
            )
        if request.url.path == "/api/v1/futures/market/tickers":
            clock.advance_ms(3000)
            return httpx.Response(
                200,
                json={
                    "code": 0,
                    "data": [{"symbol": "BTCUSDT", "bid": "100.00", "ask": "100.02"}],
                },
            )
        return httpx.Response(404)

    clock.set_ms(now_sec * 1000)
    with httpx.Client(transport=httpx.MockTransport(bitunix_missing_ts_handler)) as client:
        provider = APCMarketDataProvider(http_client=client, clock_ms_fn=clock.ms)
        q = provider.fetch_best_quote("bitunix", "BTCUSDT")
    assert q.exchange_ts_ms is None
    assert q.timestamp_source == TS_SOURCE_LOCAL_RECEIVE
    assert q.timestamp_reliability == TS_UNKNOWN
    assert q.quote_age_ms is not None and q.quote_age_ms >= 3000


# ====================================================================
# 4. Очередь, переход суток UTC, retry, пауза, рестарт, без дублей
# ====================================================================


def test_4a_second_candidate_sees_updated_clock_after_slow_first(isolated_db):
    """If candidate 1 takes 5s of I/O, candidate 2 in the same step must see T+5s."""
    clock = FakeClock(1_320_000)
    provider = tr.FakeMarketData()
    runner = APCShadowRunner(
        RunnerConfig(
            engine_config=Config(entry_ttl_sec=30),
            max_open_positions=2,
            max_candidates_per_step=5,
        ),
        market_data=provider,
        clock_ms_fn=clock.ms,
    )
    for sym in ("SOLUSDT", "ETHUSDT"):
        provider.add_pair("bingx", sym, "0.01")
        provider.set_candles("bingx", sym, tr.reference_candles(1440))
    provider.set_quote("bingx", "SOLUSDT", Quote(1468, 10160, 10162))
    provider.set_quote("bingx", "ETHUSDT", Quote(1473, 10160, 10162))

    runner.ingest_candidates(
        [
            tr.candidate("SOLUSDT", 1320, "cand-1"),
            tr.candidate("ETHUSDT", 1320, "cand-2"),
        ],
        now_ts=1320,
    )

    orig_fetch = provider.fetch_best_quote

    def slow_first(exchange, symbol, now_ts=None):
        if symbol == "SOLUSDT":
            clock.advance_ms(5000)  # 1468 -> 1473 (past 1470 TTL for cand-2!)
            return Quote(1468, 10160, 10162, exchange_ts_ms=1_468_000)
        return orig_fetch(exchange, symbol, now_ts=now_ts)

    provider.fetch_best_quote = slow_first
    clock.set_ms(1_468_000)
    runner.step()

    # Candidate 2 MUST see 1473s > 1470s TTL and be SIGNAL_EXPIRED (NOT opened at 1468!).
    cand2 = storage.get_candidate("cand:1.2.4:cand-2")
    assert cand2 is not None
    assert cand2.state == "SIGNAL_EXPIRED"
    open_syms = [t["symbol"] for t in storage.get_open_virtual_trades()]
    assert "ETHUSDT" not in open_syms


def test_4b_midnight_utc_rollover_applies_decision_day_risk_limit(isolated_db):
    """Step starts 23:59:58 UTC (day D limit full), decision completes 00:00:02 UTC (day D+1)."""
    day_d_end = 86_400 * 20_000  # exact UTC midnight (divisible by 60)
    c_close = day_d_end - 60     # 23:59:00 UTC; TTL 70s -> expires 00:00:10 UTC
    impulse_ts = c_close - 120
    clock = FakeClock((impulse_ts - 60) * 1000)

    provider = tr.FakeMarketData()
    runner = APCShadowRunner(
        RunnerConfig(
            engine_config=Config(entry_ttl_sec=70),
            max_trades_per_day=1,
            max_open_positions=2,
        ),
        market_data=provider,
        clock_ms_fn=clock.ms,
    )
    provider.add_pair("bingx", "SOLUSDT", "0.01")
    provider.add_pair("bingx", "ETHUSDT", "0.01")
    provider.set_candles("bingx", "SOLUSDT", tr.reference_candles(c_close - 60))
    provider.set_candles("bingx", "ETHUSDT", tr.reference_candles(c_close))

    # Consume day D's single trade slot with SOLUSDT at 23:58:01 UTC.
    provider.set_quote(
        "bingx", "SOLUSDT", Quote(c_close - 59, 10160, 10162, exchange_ts_ms=(c_close - 59) * 1000)
    )
    runner.ingest_candidates([tr.candidate("SOLUSDT", impulse_ts - 60, "day-d-1")], now_ts=impulse_ts - 60)
    clock.set_ms((c_close - 59) * 1000)
    assert runner.step()[0]["kind"] == "signal_opened"

    # Now ETHUSDT starts step at 23:59:58 UTC (day D full), but I/O completes at 00:00:02 UTC (day D+1)!
    provider.set_quote(
        "bingx", "ETHUSDT", Quote(day_d_end + 2, 10160, 10162, exchange_ts_ms=(day_d_end + 2) * 1000)
    )
    runner.ingest_candidates([tr.candidate("ETHUSDT", impulse_ts, "day-d1-1")], now_ts=impulse_ts)
    orig_fetch = provider.fetch_best_quote

    def cross_midnight(exchange, symbol, now_ts=None):
        if symbol == "ETHUSDT":
            clock.set_ms((day_d_end + 2) * 1000)
        return orig_fetch(exchange, symbol, now_ts=now_ts)

    provider.fetch_best_quote = cross_midnight
    clock.set_ms((day_d_end - 2) * 1000)
    notes = runner.step()

    assert [n["kind"] for n in notes] == ["signal_opened"]
    eth_trades = [t for t in storage.get_open_virtual_trades() if t["symbol"] == "ETHUSDT"]
    assert len(eth_trades) == 1
    assert int(eth_trades[0]["entry_ts"]) == day_d_end + 2
    assert runner._daily_trades_count == 1  # Exactly 1 trade counted on day D+1 (no double spend)


def test_4c_pause_restart_retry_boundary_and_no_duplicate_trade(isolated_db):
    """Pause blocks entry; restart recovers without duplicates; retry never extends TTL."""
    clock = FakeClock(1_320_000)
    provider = tr.FakeMarketData()
    cfg = RunnerConfig(engine_config=Config(entry_ttl_sec=30))
    runner = APCShadowRunner(cfg, market_data=provider, clock_ms_fn=clock.ms)
    provider.add_pair("bingx", "SOLUSDT", "0.01")
    provider.set_candles("bingx", "SOLUSDT", tr.reference_candles(1440))
    # First attempt: stale quote triggers retry inside window without extending expires_ts.
    provider.set_quote("bingx", "SOLUSDT", Quote(1430, 10160, 10162, exchange_ts_ms=1_430_000))
    runner.ingest_candidates([tr.candidate("SOLUSDT", 1320, "retry-restart")], now_ts=1320)
    orig_cand = storage.get_candidate("cand:1.2.4:retry-restart")
    assert orig_cand is not None
    orig_expires = int(orig_cand.expires_ts)

    clock.set_ms(1_441_000)
    assert runner.step() == []
    c_retry = storage.get_candidate("cand:1.2.4:retry-restart")
    assert c_retry is not None
    assert c_retry.state == "EXECUTION_PENDING"
    assert int(c_retry.expires_ts) == orig_expires  # TTL NOT extended!

    # Simulate restart with fresh runner on same SQLite DB; pause blocks entry.
    storage.set_apc_paused(True)
    runner2 = APCShadowRunner(cfg, market_data=provider, clock_ms_fn=clock.ms)
    provider.set_quote("bingx", "SOLUSDT", Quote(1443, 10160, 10162, exchange_ts_ms=1_443_000))
    clock.set_ms(1_443_000)
    paused_notes = runner2.step()
    assert storage.get_open_virtual_trades() == []
    assert paused_notes and paused_notes[0]["reason"] == "APC_PAUSED"

    # Unpause and open fresh candidate; re-running step / restart never duplicates trade.
    storage.set_apc_paused(False)
    runner2.ingest_candidates([tr.candidate("SOLUSDT", 1320, "no-dup")], now_ts=1320)
    provider.set_quote("bingx", "SOLUSDT", Quote(1445, 10160, 10162, exchange_ts_ms=1_445_000))
    clock.set_ms(1_445_000)
    assert runner2.step()[0]["kind"] == "signal_opened"
    runner3 = APCShadowRunner(cfg, market_data=provider, clock_ms_fn=clock.ms)
    clock.set_ms(1_446_000)
    runner3.step()
    assert len(storage.get_open_virtual_trades()) == 1


# ====================================================================
# 5. Наблюдаемость сопровождения: интервалы, эпизоды разрывов, агрегатор
# ====================================================================


def test_5a_monitoring_gap_scenarios_and_multi_position_isolation(isolated_db):
    """Verify 15s silent gap, error@2s+recover@15s, errors@2/4/6s+recover@15s, open tail, isolation."""
    clock = FakeClock(1_320_000)
    provider = tr.FakeMarketData()
    runner = APCShadowRunner(
        RunnerConfig(
            engine_config=Config(entry_ttl_sec=30),
            max_open_positions=4,
            max_trades_per_day=10,
        ),
        market_data=provider,
        clock_ms_fn=clock.ms,
        monotonic_fn=clock.mono,
    )
    for sym in ("SOLUSDT", "ETHUSDT", "XRPUSDT"):
        provider.add_pair("bingx", sym, "0.01")
        provider.set_candles("bingx", sym, tr.reference_candles(1440))
        provider.set_quote("bingx", sym, Quote(1441, 10160, 10162, exchange_ts_ms=1_441_000))

    runner.ingest_candidates(
        [
            tr.candidate("SOLUSDT", 1320, "pos-silent"),
            tr.candidate("ETHUSDT", 1320, "pos-one-err"),
            tr.candidate("XRPUSDT", 1320, "pos-multi-err"),
        ],
        now_ts=1320,
    )
    clock.set_ms(1_441_000)
    assert len(runner.step()) == 3
    trades = {t["symbol"]: t for t in storage.get_open_virtual_trades()}
    t_sol = int(trades["SOLUSDT"]["id"])
    t_eth = int(trades["ETHUSDT"]["id"])
    t_xrp = int(trades["XRPUSDT"]["id"])

    # Poll 1 at t = +1s: all three valid.
    clock.set_ms(1_442_000)
    for sym in ("SOLUSDT", "ETHUSDT", "XRPUSDT"):
        provider.set_quote("bingx", sym, Quote(1442, 10160, 10162, exchange_ts_ms=1_442_000))
    runner.poll_open_trades()

    # Scenario B (ETH): error at +2s (1444), recovery at +15s (1457).
    # Scenario C (XRP): errors at +2s (1444), +4s (1446), +6s (1448), recovery at +15s (1457).
    # Scenario A (SOL): stays valid at 1444/1446/1448? No — test silent 15s gap on SOL separately!
    # Keep SOL failing? No, for silent 15s gap on SOL, test no errors between 1442 and 1457 on a separate runner,
    # AND here verify SOL polled every 2s does NOT mask ETH/XRP's 15s gaps!
    for offset in (2, 4, 6):
        ts = 1442 + offset
        clock.set_ms(ts * 1000)
        provider.set_quote("bingx", "SOLUSDT", Quote(ts, 10160, 10162, exchange_ts_ms=ts * 1000))
        if offset == 2:
            provider.set_quote("bingx", "ETHUSDT", MarketDataError("EXCHANGE_HTTP_ERROR", "err"))
        else:
            # ETH returns stale quote during outage or skipped? Let's keep error only at +2s and no poll until +15s?
            # Actually at +4s/+6s let ETH return stale quote OR simulate poll_open_trades for ETH only at +2s and +15s:
            provider.set_quote("bingx", "ETHUSDT", Quote(1442, 10160, 10162, exchange_ts_ms=1_442_000))
        provider.set_quote("bingx", "XRPUSDT", MarketDataError("EXCHANGE_HTTP_ERROR", "err"))
        runner.poll_open_trades()

    # Recovery at 1442 + 15 = 1457 for all three (also 9s gap for SOL from 1448 -> 1457).
    clock.set_ms(1_457_000)
    for sym in ("SOLUSDT", "ETHUSDT", "XRPUSDT"):
        provider.set_quote("bingx", sym, Quote(1457, 10160, 10162, exchange_ts_ms=1_457_000))
    runner.poll_open_trades()

    metrics = runner.get_position_monitoring_metrics(now_ms=1_457_000)
    # ETH: full 15000 ms gap visible (NOT 2000 ms!), 1 episode!
    assert metrics[t_eth]["max_valid_interval_ms"] == 15_000
    assert metrics[t_eth]["max_gap_ms"] == 15_000
    assert metrics[t_eth]["episode_count"] == 1
    # XRP: 3 errors in ONE episode, full 15000 ms gap visible!
    assert metrics[t_xrp]["error_count"] == 3
    assert metrics[t_xrp]["episode_count"] == 1
    assert metrics[t_xrp]["max_gap_ms"] == 15_000
    assert metrics[t_xrp]["max_valid_interval_ms"] == 15_000
    # SOL: fast polls did NOT mask ETH/XRP; SOL's own max valid interval is 9000 ms.
    assert metrics[t_sol]["max_valid_interval_ms"] == 9_000
    assert metrics[t_sol]["gaps_over_10s"] == 0
    assert metrics[t_eth]["gaps_over_10s"] >= 1
    assert metrics[t_xrp]["gaps_over_10s"] >= 1

    # Open tail at +14s (1471s) without any new valid snapshot:
    tail_metrics = runner.get_position_monitoring_metrics(now_ms=1_471_000)
    assert tail_metrics[t_sol]["open_tail_ms"] == 14_000

    # Silent 15s gap between two valid snapshots (zero errors) must ALSO be visible:
    clock.set_ms(1_472_000)
    for sym in ("SOLUSDT", "ETHUSDT", "XRPUSDT"):
        provider.set_quote("bingx", sym, Quote(1472, 10160, 10162, exchange_ts_ms=1_472_000))
    runner.poll_open_trades()
    silent_metrics = runner.get_position_monitoring_metrics(now_ms=1_472_000)
    assert silent_metrics[t_sol]["error_count"] == 0
    assert silent_metrics[t_sol]["max_valid_interval_ms"] == 15_000
    assert silent_metrics[t_sol]["gaps_over_10s"] >= 1

    # SQLite max_data_gap_sec on ETH/XRP also reflects full 15s recovery duration (not 2s!).
    db_trades = {int(t["id"]): t for t in storage.get_open_virtual_trades()}
    assert int(db_trades[t_eth]["max_data_gap_sec"]) >= 15
    assert int(db_trades[t_xrp]["max_data_gap_sec"]) >= 15


def test_5b_monitoring_aggregator_exact_percentiles_and_sla_verdict():
    """Aggregator must compute exact pooled percentiles (never average), RTT, step latency, SLA verdict."""
    from backend.apc.diagnostics import aggregate_monitoring_journal

    # Empty positions -> MARKET_VALIDATION_NOT_OBSERVED (never PASS!).
    empty = aggregate_monitoring_journal([])
    assert empty["status"] == "MARKET_VALIDATION_NOT_OBSERVED"

    events = [
        {"event_type": "position_poll", "trade_id": 1, "exchange": "bingx", "ts_ms": 1000, "quote_status": "VALID", "valid_interval_ms": 1000, "rtt_ms": 120},
        {"event_type": "position_poll", "trade_id": 1, "exchange": "bingx", "ts_ms": 2000, "quote_status": "VALID", "valid_interval_ms": 1000, "rtt_ms": 140},
        {"event_type": "position_poll", "trade_id": 2, "exchange": "weex", "ts_ms": 16000, "quote_status": "VALID", "valid_interval_ms": 15000, "gap_ms": 15000, "rtt_ms": 450},
        {"event_type": "step_latency", "ts_ms": 2500, "step_latency_ms": 800},
    ]
    report = aggregate_monitoring_journal(events)
    assert report["status"] == "FAIL"
    assert report["observed_positions"] == 2
    assert report["interval_ms"]["n"] == 3
    assert report["interval_ms"]["max"] == 15000
    assert report["interval_ms"]["over_10s_count"] == 1
    assert report["by_position"][1]["max"] == 1000
    assert report["by_position"][2]["max"] == 15000
    assert report["by_exchange"]["bingx"]["max"] == 1000
    assert report["by_exchange"]["weex"]["max"] == 15000
    assert report["rtt_ms"]["n"] == 3
    assert report["step_latency_ms"]["n"] == 1
    assert report["sla_breaches"]

    # Closed position must NOT trigger false open_tail_ms breach later in the window.
    closed_events = [
        {"event_type": "position_poll", "trade_id": 10, "exchange": "bingx", "ts_ms": 10_000, "quote_status": "VALID", "valid_interval_ms": 1500, "rtt_ms": 100},
        {"event_type": "trade_exit_audit", "trade_id": 10, "exchange": "bingx", "ts_ms": 10_000, "exit_reason": "STOP_LOSS"},
    ]
    closed_report = aggregate_monitoring_journal(closed_events, window_end_ms=300_000)
    assert closed_report["status"] == "PASS"
    assert closed_report["by_position"][10]["open_tail_ms"] == 0
    assert closed_report["sla_breaches"] == []


def test_5c_restart_does_not_fabricate_zero_ms_interval(isolated_db):
    """After process restart, first poll anchors monitoring without recording a fake 0 ms interval."""
    clock = FakeClock(1_320_000)
    provider = tr.FakeMarketData()
    cfg = RunnerConfig(engine_config=Config(entry_ttl_sec=30))
    runner1 = APCShadowRunner(cfg, market_data=provider, clock_ms_fn=clock.ms, monotonic_fn=clock.mono)
    provider.add_pair("bingx", "SOLUSDT", "0.01")
    provider.set_candles("bingx", "SOLUSDT", tr.reference_candles(1440))
    provider.set_quote("bingx", "SOLUSDT", Quote(1441, 10160, 10162, exchange_ts_ms=1_441_000))
    runner1.ingest_candidates([tr.candidate("SOLUSDT", 1320, "restart-mon")], now_ts=1320)
    clock.set_ms(1_441_000)
    assert runner1.step()[0]["kind"] == "signal_opened"
    trade_id = int(storage.get_open_virtual_trades()[0]["id"])

    # Simulate restart at t=1450s -> first poll must NOT emit a 0ms interval.
    clock.set_ms(1_450_000)
    runner2 = APCShadowRunner(cfg, market_data=provider, clock_ms_fn=clock.ms, monotonic_fn=clock.mono)
    provider.set_quote("bingx", "SOLUSDT", Quote(1450, 10160, 10162, exchange_ts_ms=1_450_000))
    runner2.poll_open_trades()
    m1 = runner2.get_position_monitoring_metrics(now_ms=1_450_000)[trade_id]
    assert m1["restarted_gaps_excluded"] == 1
    assert m1["valid_intervals_ms"] == []

    # Second poll at t=1452s records real 2000ms interval.
    clock.set_ms(1_452_000)
    provider.set_quote("bingx", "SOLUSDT", Quote(1452, 10160, 10162, exchange_ts_ms=1_452_000))
    runner2.poll_open_trades()
    m2 = runner2.get_position_monitoring_metrics(now_ms=1_452_000)[trade_id]
    assert m2["valid_intervals_ms"] == [2000]


# ====================================================================
# 6. Блок C: build_commit, classify_nearmiss_tier, когортная воронка
# ====================================================================


def test_6a_build_commit_propagated_and_unknown_explicit(isolated_db, monkeypatch):
    """New trades & evaluations must populate build_commit from trusted metadata or explicit UNKNOWN."""
    monkeypatch.setenv("APC_BUILD_COMMIT", "67b4a6a")
    provider = tr.FakeMarketData()
    runner = APCShadowRunner(RunnerConfig(engine_config=Config()), market_data=provider)
    tr._open_position(runner, provider, "SOLUSDT", 1320, "build-known")
    trade = storage.get_open_virtual_trades()[0]
    assert trade["build_commit"] == "67b4a6a"
    with db.connect() as conn:
        ev = conn.execute(
            "SELECT build_commit FROM apc_evaluations ORDER BY id DESC LIMIT 1"
        ).fetchone()
    assert ev is not None and ev["build_commit"] == "67b4a6a"
    status = runner.get_runtime_status(now_ts=1445)
    assert status["build_commit"] == "67b4a6a"
    assert status["build_verified"] is True
    assert status.get("run_id")
    assert status.get("config_hash")
    assert status.get("run_started_ts_utc")

    # Unset build metadata -> explicit "UNKNOWN" and build_verified == False.
    monkeypatch.delenv("APC_BUILD_COMMIT", raising=False)
    monkeypatch.delenv("BUILD_COMMIT", raising=False)
    monkeypatch.delenv("GIT_COMMIT", raising=False)
    runner_unknown = APCShadowRunner(RunnerConfig(engine_config=Config()), market_data=provider)
    status_u = runner_unknown.get_runtime_status(now_ts=1446)
    assert status_u["build_commit"] == "UNKNOWN"
    assert status_u["build_verified"] is False


def test_6b_classify_nearmiss_tier_missing_mandatory_keys_not_full_model():
    """Single rvol=FAIL with missing mandatory keys must NOT be TRUE_NEAR_MISS / FULL_MODEL."""
    sparse = classify_nearmiss_tier({"items": {"rvol": {"status": CHECK_FAIL}}})
    assert sparse["nearmiss_tier"] != NEARMISS_TRUE
    assert sparse["nearmiss_scope"] != "FULL_MODEL"
    assert sparse["nearmiss_tier"] == NEARMISS_PARTIAL
    assert len(sparse["unverified_checks"]) > 0


def test_6c_funnel_cohort_by_created_ts_separates_carryover_and_window_boundaries(isolated_db):
    """Cohort [start, end) by created_ts must separate carry-over candidates and unfinished ones."""
    start_ts = 10_000
    end_ts = 20_000
    version = storage.APC_STRATEGY_VERSION

    def _cand(cid: str, created_ts: int, state: str, flags: dict, updated_ts: int | None = None):
        return APCCandidateRecord(
            candidate_id=cid,
            strategy_version=version,
            symbol="SOLUSDT",
            direction="LONG",
            primary_event_id=f"evt-{cid}",
            event_market_ts=created_ts - 10,
            event_received_ts=created_ts,
            created_ts=created_ts,
            expires_ts=created_ts + 420,
            next_evaluation_ts=created_ts + 60,
            state=state,
            stage_flags_json=json.dumps(flags),
            updated_ts=int(updated_ts if updated_ts is not None else created_ts),
        )

    # Carry-over candidate: created BEFORE start_ts, opened INSIDE [start, end).
    storage.upsert_candidate(
        _cand(
            "carry-1",
            start_ts - 100,
            "SIGNAL",
            {"impulse_close_seen": True, "trade_opened": True},
            updated_ts=start_ts + 50,
        )
    )
    storage.open_virtual_trade_atomic(
        signal_id="carry-1:signal",
        event_id="evt-carry-1",
        exchange="bingx",
        symbol="SOLUSDT",
        side="LONG",
        tick_size="0.01",
        entry_ticks=10000,
        stop_loss_ticks=9900,
        take_profit_ticks=10200,
        signal_ts=start_ts + 40,
        entry_ts=start_ts + 50,
        planned_entry=100.0,
        actual_entry=100.0,
        stop_loss=99.0,
        take_profit=102.0,
        quantity=1.0,
        notional_usd=100.0,
        fee_bps_per_side=5.0,
        candidate_id="carry-1",
        strategy_version=version,
    )
    # Boundary start_ts (included) -> active/unfinished
    storage.upsert_candidate(
        _cand("in-active", start_ts, "WAIT_PULLBACK", {"impulse_close_seen": True})
    )
    # Inside cohort -> rejected
    storage.upsert_candidate(
        _cand("in-rej", start_ts + 500, "REJECTED", {"impulse_close_seen": True, "atr_pass": True})
    )
    # Boundary end_ts (excluded from [start, end))
    storage.upsert_candidate(
        _cand("out-end", end_ts, "REJECTED", {"impulse_close_seen": True})
    )

    cohort = storage.get_apc_funnel_cohort(start_ts=start_ts, end_ts=end_ts)
    assert cohort["window_start_ts"] == start_ts
    assert cohort["window_end_ts"] == end_ts
    assert cohort["cohort_candidates"] == 2
    assert cohort["unfinished_candidates"] == 1
    assert cohort["carryover_candidates_active_in_window"] >= 1
    assert cohort["opened_trades_from_cohort"] == 0
    # Must NOT produce misleading cross-cohort conversion ratio > 100%.
    assert cohort["cohort_conversion_rate"] == 0.0


# ====================================================================
# 7. Нагрузочный сценарий без сети (0 / 1 / 2 позиции, зависший источник,
#    поток кандидатов, разрыв и восстановление, задержка уведомлений)
# ====================================================================


def test_7_synthetic_load_0_1_2_positions_hung_source_outage_and_sla(isolated_db):
    """Offline load scenario covering 0, 1, and 2 open positions + hung source + outage/recovery."""
    import time as _time
    from backend.apc.diagnostics import aggregate_monitoring_journal

    clock = FakeClock(1_320_000)
    provider = tr.FakeMarketData()
    notify_delays_ms: list[int] = []

    def slow_notify(payload: dict) -> None:
        # Simulate synthetic notification delivery latency (300ms) without sleep.
        clock.advance_ms(300)
        notify_delays_ms.append(300)

    cfg = RunnerConfig(
        engine_config=Config(entry_ttl_sec=30),
        max_open_positions=4,
        max_trades_per_day=20,
        preferred_exchanges=("bingx", "weex"),
        position_poll_sla_sec=1.5,
    )
    runner = APCShadowRunner(
        cfg,
        market_data=provider,
        on_signal_opened=slow_notify,
        clock_ms_fn=clock.ms,
        monotonic_fn=clock.mono,
        build_commit="67b4a6a",
    )

    real_t0 = _time.perf_counter()

    # Phase 0: 0 open positions -> aggregator MUST report MARKET_VALIDATION_NOT_OBSERVED (never PASS).
    clock.set_ms(1_350_000)
    runner.step()
    report_0 = aggregate_monitoring_journal(runner.get_monitoring_events())
    assert report_0["status"] == "MARKET_VALIDATION_NOT_OBSERVED"
    assert report_0["observed_positions"] == 0

    # Setup 2 openable symbols (fast bingx + slow/hung weex) + 4 extra candidates in stream.
    for sym in ("SOLUSDT", "ETHUSDT", "XRPUSDT", "ADAUSDT", "DOGEUSDT", "AVAXUSDT"):
        provider.add_pair("bingx", sym, "0.01")
        provider.add_pair("weex", sym, "0.01")
        provider.set_candles("bingx", sym, tr.reference_candles(1440))
        provider.set_candles("weex", sym, tr.reference_candles(1440))
        provider.set_quote("bingx", sym, Quote(1441, 10160, 10162, exchange_ts_ms=1_441_000))
        # WEEX acts as a hung/failed venue for entries while BingX is fast.
        provider.set_quote("weex", sym, MarketDataError("EXCHANGE_HTTP_ERROR", "timeout"))

    # Phase 1: 1 open position (SOLUSDT) monitored on steady 2000ms cadence (meets SLA!).
    runner.ingest_candidates([tr.candidate("SOLUSDT", 1320, "load-pos1")], now_ts=1320)
    clock.set_ms(1_441_000)
    opened1 = runner.step()
    assert len(opened1) == 1 and opened1[0]["kind"] == "signal_opened"
    assert len(storage.get_open_virtual_trades()) == 1

    for step_i in range(1, 6):
        ts_ms = 1_441_000 + step_i * 2000
        clock.set_ms(ts_ms)
        provider.set_quote("bingx", "SOLUSDT", Quote(ts_ms // 1000, 10165, 10167, exchange_ts_ms=ts_ms - 50))
        runner.poll_open_trades()

    report_1 = aggregate_monitoring_journal(runner.get_monitoring_events())
    assert report_1["observed_positions"] == 1
    assert report_1["status"] == "PASS"
    assert report_1["interval_ms"]["p95"] <= 2500.0
    assert report_1["interval_ms"]["p99"] <= 4000.0
    assert report_1["interval_ms"]["over_10s_count"] == 0

    # Phase 2: 2 open positions (+ETHUSDT) + candidate stream + outage & 12s recovery on ETH -> SLA FAIL caught!
    runner.ingest_candidates(
        [
            tr.candidate("ETHUSDT", 1320, "load-pos2"),
            tr.candidate("XRPUSDT", 1320, "load-stream1"),
            tr.candidate("ADAUSDT", 1320, "load-stream2"),
        ],
        now_ts=1320,
    )
    clock.set_ms(1_452_000)
    provider.set_quote("bingx", "ETHUSDT", Quote(1452, 10160, 10162, exchange_ts_ms=1_451_950))
    provider.set_quote("bingx", "XRPUSDT", Quote(1452, 10160, 10162, exchange_ts_ms=1_451_950))
    provider.set_quote("bingx", "ADAUSDT", Quote(1452, 10160, 10162, exchange_ts_ms=1_451_950))
    runner.step()
    assert len(storage.get_open_virtual_trades()) >= 2

    # Steady valid poll for all open trades at 1454s
    clock.set_ms(1_454_000)
    for t in storage.get_open_virtual_trades():
        provider.set_quote("bingx", t["symbol"], Quote(1454, 10165, 10167, exchange_ts_ms=1_453_950))
    runner.poll_open_trades()

    # Outage on ETHUSDT while SOLUSDT stays healthy (1456s, 1458s, 1460s), recover at 1466s (12s gap!).
    for sec in (1456, 1458, 1460):
        clock.set_ms(sec * 1000)
        for t in storage.get_open_virtual_trades():
            if t["symbol"] == "ETHUSDT":
                provider.set_quote("bingx", "ETHUSDT", MarketDataError("EXCHANGE_HTTP_ERROR", "outage"))
            else:
                provider.set_quote("bingx", t["symbol"], Quote(sec, 10165, 10167, exchange_ts_ms=sec * 1000 - 40))
        runner.poll_open_trades()

    clock.set_ms(1_466_000)
    for t in storage.get_open_virtual_trades():
        provider.set_quote("bingx", t["symbol"], Quote(1466, 10165, 10167, exchange_ts_ms=1_465_950))
    runner.poll_open_trades()

    real_elapsed_ms = (_time.perf_counter() - real_t0) * 1000.0
    report_2 = aggregate_monitoring_journal(runner.get_monitoring_events())
    assert report_2["observed_positions"] >= 2
    assert report_2["status"] == "FAIL"
    assert report_2["interval_ms"]["over_10s_count"] >= 1
    assert report_2["bottleneck"] is not None
    assert notify_delays_ms  # Notification delay exercised without breaking invariants
    assert real_elapsed_ms < 10_000.0  # Real wall-clock execution fast and deterministic


# ====================================================================
# 8. Аудит доработки: изоляция мониторинга, TG SLA/когорта,
#    ambiguous_bar_exit, funding crossing, contract_multiplier
# ====================================================================


def test_8a_dedicated_monitor_thread_polls_while_step_blocked(isolated_db, monkeypatch):
    """Hung step() must NOT block open-position monitoring in APCBackgroundWorker."""
    import threading
    from backend.apc.notifier import APCBackgroundWorker

    monkeypatch.setenv("APC_ADMIN_CHAT_IDS", "9001")
    clock = FakeClock(1_320_000)
    provider = tr.FakeMarketData()
    cfg = RunnerConfig(engine_config=Config(entry_ttl_sec=30))
    sent: list[tuple[int, str]] = []

    runner = APCShadowRunner(
        cfg,
        market_data=provider,
        clock_ms_fn=clock.ms,
        monotonic_fn=clock.mono,
        build_commit="67b4a6a",
    )
    provider.add_pair("bingx", "SOLUSDT", "0.01")
    provider.set_candles("bingx", "SOLUSDT", tr.reference_candles(1440))
    provider.set_quote("bingx", "SOLUSDT", Quote(1441, 10160, 10162, exchange_ts_ms=1_441_000))
    runner.ingest_candidates([tr.candidate("SOLUSDT", 1320, "iso-mon")], now_ts=1320)
    clock.set_ms(1_441_000)
    assert runner.step()[0]["kind"] == "signal_opened"
    trade = storage.get_open_virtual_trades()[0]
    sl = int(trade["stop_loss_ticks"])

    step_entered = threading.Event()
    release_step = threading.Event()
    polls_while_blocked = threading.Event()
    poll_counter = [0]

    orig_step = runner.step
    orig_poll = runner.poll_open_trades

    def hung_step(*args, **kwargs):
        step_entered.set()
        release_step.wait(timeout=3.0)
        return orig_step(*args, **kwargs)

    def counting_poll(*args, **kwargs):
        if step_entered.is_set() and not release_step.is_set():
            poll_counter[0] += 1
            clock.advance_ms(500)
            now_s = clock.ms() // 1000
            if poll_counter[0] >= 3:
                # Trigger stop loss while step() is STILL blocked!
                provider.set_quote(
                    "bingx", "SOLUSDT", Quote(now_s, sl, sl + 2, exchange_ts_ms=clock.ms())
                )
            else:
                provider.set_quote(
                    "bingx", "SOLUSDT", Quote(now_s, 10165, 10167, exchange_ts_ms=clock.ms())
                )
        res = orig_poll(*args, **kwargs)
        if poll_counter[0] >= 3 and not storage.get_open_virtual_trades():
            polls_while_blocked.set()
        return res

    runner.step = hung_step
    runner.poll_open_trades = counting_poll

    worker = APCBackgroundWorker(
        config=cfg,
        provider=provider,
        runner=runner,
        send_message=lambda cid, text: sent.append((cid, text)),
        poll_interval_sec=0.05,
        position_poll_interval_sec=0.015,
    )
    worker.start()
    try:
        assert step_entered.wait(timeout=2.0)
        assert polls_while_blocked.wait(timeout=2.0), (
            f"Dedicated monitor thread failed to poll/close while step() was blocked (polls={poll_counter[0]})"
        )
        assert poll_counter[0] >= 3
        assert storage.get_open_virtual_trades() == []
    finally:
        release_step.set()
        worker.stop(timeout=3.0)

    assert not worker.is_running
    assert not worker.is_monitor_running
    closed_trades = storage.get_recent_closed_trades(limit=5)
    assert len(closed_trades) == 1
    assert closed_trades[0]["exit_reason"] == "STOP_LOSS"


def test_8b_tg_views_health_funnel_cohort_and_funding_4dp(isolated_db):
    """Telegram views show build_commit, run_id, SLA Gate 3A, cohort funnel and 4dp funding."""
    from backend.apc import tg_views

    # 1) funding in _PCT4_CHECK_KEYS -> formatted to 4 decimals.
    assert "funding" in tg_views._PCT4_CHECK_KEYS
    assert tg_views._fmt_check_val("funding", 0.0125) == "0.0125%"

    # 2) /apc_health renders build_commit, run_id, and MARKET_VALIDATION_NOT_OBSERVED / PASS.
    health = {"sqlite_ok": True, "active_candidates": 0}
    rt_empty = {
        "build_commit": "67b4a6a",
        "build_verified": True,
        "run_id": "abc123def456",
        "run_started_ts_utc": "2026-12-21T06:28:30Z",
        "monitoring_sla": {
            "status": "MARKET_VALIDATION_NOT_OBSERVED",
            "observed_positions": 0,
            "interval_ms": {"n": 0, "p50": None, "p95": None, "p99": None, "max": None, "over_10s_count": 0},
            "coverage": None,
        },
    }
    txt_empty = tg_views.format_health_message(health, rt_empty, worker_enabled=True)
    assert "Сборка: 67b4a6a ✅ · run=abc123def456" in txt_empty
    assert "MARKET_VALIDATION_NOT_OBSERVED" in txt_empty

    rt_pass = {
        **rt_empty,
        "monitoring_sla": {
            "status": "PASS",
            "observed_positions": 2,
            "coverage": 0.985,
            "interval_ms": {"n": 40, "p50": 1950.0, "p95": 2100.0, "p99": 2300.0, "max": 2400.0, "over_10s_count": 0},
            "bottleneck": None,
        },
    }
    txt_pass = tg_views.format_health_message(health, rt_pass, worker_enabled=True)
    assert "Статус: ✅ PASS · позиций: 2 · N=40 · cov=98.5%" in txt_pass
    assert "1950ms / 2100ms / 2300ms / 2400ms · >10s: 0" in txt_pass

    # 3) /apc_funnel displays cohort block cleanly.
    txt_funnel = tg_views.format_funnel_message(
        {"registered_candidates": 5, "raw_stage_flag_violations": 0},
        cohort={
            "cohort_candidates": 5,
            "unfinished_candidates": 1,
            "opened_trades_from_cohort": 1,
            "cohort_conversion_rate": 0.2,
            "carryover_candidates_active_in_window": 2,
            "window_opened_trades_from_carryover": 1,
        },
    )
    assert "Когорта окна (created_ts ∈ период):" in txt_funnel
    assert "открыто из когорты: 1 (conv=20.00%)" in txt_funnel
    assert "Переходящие из прошлых окон: 2" in txt_funnel


def test_8c_ambiguous_bar_exit_and_funding_settlement_crossing_flags(isolated_db):
    """Flag intrabar SL+TP ambiguity and 8h UTC funding settlement crossings honestly."""
    # Open right before 08:00 UTC (28800s) so closing after 08:00 UTC crosses 1 settlement!
    c_close = 28_680  # 07:58:00 UTC (multiple of 60)
    impulse_ts = c_close - 120
    clock = FakeClock(impulse_ts * 1000)
    provider = tr.FakeMarketData()
    runner = APCShadowRunner(
        RunnerConfig(engine_config=Config(entry_ttl_sec=30)),
        market_data=provider,
        clock_ms_fn=clock.ms,
        monotonic_fn=clock.mono,
    )
    provider.add_pair("bingx", "SOLUSDT", "0.01")
    provider.set_candles("bingx", "SOLUSDT", tr.reference_candles(c_close))
    provider.set_quote(
        "bingx", "SOLUSDT", Quote(c_close + 1, 10160, 10162, exchange_ts_ms=(c_close + 1) * 1000)
    )
    runner.ingest_candidates([tr.candidate("SOLUSDT", impulse_ts, "ambig-fund")], now_ts=impulse_ts)
    clock.set_ms((c_close + 1) * 1000)
    assert runner.step()[0]["kind"] == "signal_opened"
    trade = storage.get_open_virtual_trades()[0]
    sl = int(trade["stop_loss_ticks"])
    tp1 = int(trade["tp1_ticks"])

    # Closed candle [08:00:00..08:01:00] touches BOTH SL and TP1 -> conservative STOP_LOSS + ambiguous_bar_exit=True!
    ambig_candle = Candle(28_860, 10160, tp1 + 5, sl - 5, 10160, 1000.0)
    provider.set_candles("bingx", "SOLUSDT", [ambig_candle])
    clock.set_ms(28_865_000)  # 08:01:05 UTC (crossed 08:00:00 UTC!)
    provider.set_quote("bingx", "SOLUSDT", Quote(28_865, 10160, 10162, exchange_ts_ms=28_865_000))
    closed = [n for n in runner.poll_open_trades() if n["kind"] == "trade_closed"]
    assert len(closed) == 1
    p = closed[0]
    assert p["exit_reason"] == "STOP_LOSS"
    assert p["ambiguous_bar_exit"] is True
    assert "TP1" in p["ambiguous_bar_targets"]
    assert p["funding_settlement_crossed"] is True
    assert p["funding_settlements_crossed"] == 1
    assert p["funding_accounting_status"] == "UNKNOWN_NOT_APPLIED"
    assert p["signed_funding_usd"] is None

    # Audit event also emitted.
    audit_events = [e for e in runner.get_monitoring_events() if e.get("event_type") == "trade_exit_audit"]
    assert len(audit_events) == 1
    assert audit_events[0]["ambiguous_bar_exit"] is True
    assert audit_events[0]["funding_accounting_status"] == "UNKNOWN_NOT_APPLIED"

    # Non-crossing trade (08:05..08:07 UTC) -> NONE_CROSSED & signed_funding_usd == 0.0.
    c_close2 = 29_100  # 08:05:00 UTC
    provider.add_pair("bingx", "ETHUSDT", "0.01")
    provider.set_candles("bingx", "ETHUSDT", tr.reference_candles(c_close2))
    provider.set_quote("bingx", "ETHUSDT", Quote(c_close2 + 1, 10160, 10162, exchange_ts_ms=(c_close2 + 1) * 1000))
    runner.ingest_candidates([tr.candidate("ETHUSDT", c_close2 - 120, "no-fund-cross")], now_ts=c_close2 - 120)
    clock.set_ms((c_close2 + 1) * 1000)
    assert runner.step()[0]["kind"] == "signal_opened"
    trade2 = storage.get_open_virtual_trades()[0]
    sl2 = int(trade2["stop_loss_ticks"])
    clock.set_ms((c_close2 + 20) * 1000)
    provider.set_quote("bingx", "ETHUSDT", Quote(c_close2 + 20, sl2, sl2 + 2, exchange_ts_ms=(c_close2 + 20) * 1000))
    closed2 = [n for n in runner.poll_open_trades() if n["kind"] == "trade_closed"]
    assert len(closed2) == 1
    assert closed2[0]["ambiguous_bar_exit"] is False
    assert closed2[0]["funding_settlement_crossed"] is False
    assert closed2[0]["funding_accounting_status"] == "NONE_CROSSED"
    assert closed2[0]["signed_funding_usd"] == 0.0


def test_8d_contract_multiplier_scales_sizing_notional_commission_and_pnl(isolated_db, tmp_path, monkeypatch):
    """contract_multiplier propagates through LotSpec -> build_trade_plan -> notional -> PnL -> R."""
    meta_10 = ContractMeta(
        exchange="weex",
        symbol="DOGEUSDT",
        raw_symbol="DOGEUSDT",
        tick_size=Decimal("0.01"),
        fetched_ts=100,
        qty_step=Decimal("0.0001"),
        min_qty=Decimal("0.0001"),
        contract_multiplier=Decimal("10"),
    )
    spec_10 = meta_10.to_lot_spec()
    assert spec_10.contract_multiplier == pytest.approx(10.0)

    def _run_trade(mult_str: str, db_name: str):
        monkeypatch.setenv("DB_PATH", str(tmp_path / db_name))
        db.init_db()
        provider = tr.FakeMarketData()
        provider.add_pair("bingx", "SOLUSDT", "0.01", qty_step="0.0001", min_qty="0.0001", contract_multiplier=mult_str)
        provider.set_candles("bingx", "SOLUSDT", tr.reference_candles(1440))
        provider.set_quote("bingx", "SOLUSDT", Quote(1441, 10160, 10162, exchange_ts_ms=1_441_000))
        runner = APCShadowRunner(RunnerConfig(engine_config=Config(entry_ttl_sec=30)), market_data=provider)
        runner.ingest_candidates([tr.candidate("SOLUSDT", 1320, f"m-{mult_str}")], now_ts=1320)
        opened = runner.step(now_ts=1441)[0]
        trade = storage.get_open_virtual_trades()[0]
        sl = int(trade["stop_loss_ticks"])
        provider.set_quote("bingx", "SOLUSDT", Quote(1450, sl, sl + 2, exchange_ts_ms=1_450_000))
        closed = [n for n in runner.poll_open_trades(now_ts=1450) if n["kind"] == "trade_closed"][0]
        status = runner.get_runtime_status(now_ts=1450)
        assert status["accounting_halt"] is False
        assert status["accounting_error_count"] == 0
        return opened, trade, closed

    o1, t1, c1 = _run_trade("1", "mult1.db")
    o10, t10, c10 = _run_trade("10", "mult10.db")

    # Contracts qty is 1/10, while base exposure, notional, risk, commission, PnL and R match!
    assert o10["contract_multiplier"] == pytest.approx(10.0)
    assert o10["contracts_qty"] == pytest.approx(o1["contracts_qty"] / 10.0, rel=1e-3)
    assert t10["notional_usd"] == pytest.approx(t1["notional_usd"], rel=1e-3)
    assert t10["initial_risk_usd"] == pytest.approx(t1["initial_risk_usd"], rel=1e-3)
    assert c10["gross_pnl_usd"] == pytest.approx(c1["gross_pnl_usd"], rel=1e-3)
    assert c10["commission_usd"] == pytest.approx(c1["commission_usd"], rel=1e-3)
    assert c10["net_pnl_usd"] == pytest.approx(c1["net_pnl_usd"], rel=1e-3)
    assert c10["result_r"] == pytest.approx(c1["result_r"], rel=1e-3)

    # Invalid contract_multiplier <= 0 produces zero steps safely.
    from backend.apc.engine import build_trade_plan

    bad_plan = build_trade_plan(
        grade="B",
        equity_usd=1000.0,
        entry_ticks=10000,
        stop_ticks=100,
        cost_stop_ticks=10,
        tick_size=0.01,
        qty_step=0.0001,
        min_qty=0.0001,
        contract_multiplier=0.0,
    )
    assert bad_plan.total_steps == 0
    assert bad_plan.actual_risk_usd == 0.0


