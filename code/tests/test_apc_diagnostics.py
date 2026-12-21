from __future__ import annotations

from decimal import Decimal

import pytest

from backend.apc import (
    CHECK_FAIL,
    CHECK_GROUPS,
    CHECK_INSUFFICIENT_DATA,
    CHECK_NOT_EVALUATED,
    CHECK_PASS,
    Config,
    ContractMeta,
    RawCandle,
    SYNC_OK,
    TS_RELIABLE,
    TS_SOURCE_EXCHANGE_EVENT,
    SynchronizedQuoteResult,
    VenueQuoteSnapshot,
    build_diagnostic_report,
    merge_stage_flags,
    update_candidate_stage_flags,
)


def _raw_history_and_reference(confirmation_ts: int = 1440) -> list[RawCandle]:
    shift = confirmation_ts - 1440
    history = [
        (60 + 60 * i + shift, 10000, 10025, 9975, 10000, 1000)
        for i in range(21)
    ]
    rows = history + [
        (1320 + shift, 10000, 10180, 9990, 10150, 3000),
        (1380 + shift, 10145, 10148, 10080, 10120, 1200),
        (1440 + shift, 10120, 10170, 10115, 10160, 1800),
    ]
    return [
        RawCandle(
            ts=ts,
            open=Decimal(str(o)) * Decimal("0.01"),
            high=Decimal(str(h)) * Decimal("0.01"),
            low=Decimal(str(l)) * Decimal("0.01"),
            close=Decimal(str(c)) * Decimal("0.01"),
            volume=float(v),
        )
        for ts, o, h, l, c, v in rows
    ]


def _sync_result_for(meta: ContractMeta, *, abs_basis: str = "0.14") -> SynchronizedQuoteResult:
    exec_quote = VenueQuoteSnapshot(
        venue=meta.exchange,
        symbol=meta.symbol,
        api_symbol=meta.raw_symbol,
        bid_raw=Decimal("101.58"),
        ask_raw=Decimal("101.64"),
        mid_raw=Decimal("101.61"),
        spread_pct_raw=Decimal("0.059"),
        bid_ticks=10158,
        ask_ticks=10164,
        spread_ticks=6,
        exchange_event_ts_ms=1441000,
        request_sent_ts_ms=1441000,
        response_received_ts_ms=1441000,
        network_rtt_ms=5,
        quote_age_ms=10,
        clock_offset_ms=0,
        timestamp_source=TS_SOURCE_EXCHANGE_EVENT,
        timestamp_reliability=TS_RELIABLE,
    )
    return SynchronizedQuoteResult(
        status=SYNC_OK,
        reject_reason=None,
        reference_exchange="binance",
        reference_symbol=meta.symbol,
        execution_exchange=meta.exchange,
        execution_symbol=meta.symbol,
        price_scale=Decimal("1"),
        ref_quote=None,
        exec_quote=exec_quote,
        ref_mid_scaled=Decimal("101.61"),
        exec_mid_raw=Decimal("101.61"),
        signed_basis_pct=Decimal(abs_basis),
        abs_basis_pct=Decimal(abs_basis),
        spread_pct_raw=Decimal("0.059"),
        spread_ticks=6,
        quote_time_skew_ms=68,
        basis_threshold_pct=Decimal("0.08"),
    )


def test_jellyjelly_parallel_impulse_failures_and_no_false_fail():
    history = [
        RawCandle(
            ts=60 + 60 * i,
            open=Decimal("100.00"),
            high=Decimal("100.25"),
            low=Decimal("99.75"),
            close=Decimal("100.00"),
            volume=1000.0,
        )
        for i in range(21)
    ]
    impulse = RawCandle(
        ts=1320,
        open=Decimal("100.000"),
        high=Decimal("100.600"),
        low=Decimal("99.800"),
        close=Decimal("100.565"),
        volume=1570.0,
    )
    report = build_diagnostic_report(
        {
            "symbol": "JELLYJELLYUSDT",
            "direction": "LONG",
            "decision_sec": 1321,
            "impulse_close_ts": 1320,
            "config": Config(),
            "event": {"event_market_ts": 1310, "direction": "LONG"},
            "candles": history + [impulse],
            "context": {},
            "portfolio": {"risk_ok": True},
        }
    )
    assert set(report["groups"]) == set(CHECK_GROUPS)
    assert report["groups"]["IMPULSE"] == CHECK_FAIL
    assert report["items"]["rvol"]["status"] == CHECK_FAIL
    assert report["items"]["rvol"]["value"] == pytest.approx(1.57, abs=0.01)
    assert report["items"]["rvol"]["reason"] == "LOW_RELATIVE_VOLUME"
    assert report["items"]["impulse_atr"]["status"] == CHECK_FAIL
    assert report["items"]["impulse_atr"]["value"] == pytest.approx(1.13, abs=0.01)
    assert report["items"]["impulse_atr"]["reason"] == "IMPULSE_OUT_OF_RANGE"
    assert "LOW_RELATIVE_VOLUME" in report["all_reject_reasons"]
    assert "IMPULSE_OUT_OF_RANGE" in report["all_reject_reasons"]
    assert report["groups"]["PULLBACK"] == CHECK_NOT_EVALUATED
    assert report["groups"]["CONFIRMATION"] == CHECK_NOT_EVALUATED
    assert report["groups"]["ECONOMICS"] == CHECK_NOT_EVALUATED
    assert report["failed_checks_count"] == 2


def test_structural_setup_parallel_execution_and_economics_failures_fill_metrics():
    meta = ContractMeta("bingx", "SOLUSDT", "SOL-USDT", Decimal("0.01"), 0)
    report = build_diagnostic_report(
        {
            "symbol": "SOLUSDT",
            "direction": "LONG",
            "decision_sec": 1441,
            "impulse_close_ts": 1320,
            "pullback_k": 1,
            "config": Config(max_spread_pct=0.10, min_stop_to_friction_ratio=4.0),
            "runner_config": {"max_venue_desync_pct": 0.08},
            "event": {"event_market_ts": 1300, "direction": "LONG"},
            "candles": _raw_history_and_reference(),
            "sync_quote": _sync_result_for(meta, abs_basis="0.14"),
            "exec_meta": meta,
            "context": {
                "vol_24h_usd": 42_000_000.0,
                "funding_rate_pct": 0.01,
                "btc_change_5m": 0.08,
                "oi_change_pct": 1.2,
                "btc_shock_active": False,
            },
            "portfolio": {"risk_ok": True},
        }
    )
    assert report["groups"]["IMPULSE"] == CHECK_PASS
    assert report["groups"]["PULLBACK"] == CHECK_PASS
    assert report["groups"]["CONFIRMATION"] == CHECK_PASS
    assert report["groups"]["EXECUTION"] == CHECK_FAIL
    assert report["groups"]["ECONOMICS"] == CHECK_FAIL
    assert report["structural_setup"] is True
    assert report["stage_flags"]["structural_setup"] is True
    assert report["stage_flags"]["executable_signal"] is False
    reasons = report["all_reject_reasons"]
    assert "VENUE_PRICE_DESYNC" in reasons
    assert "STOP_DOMINATED_BY_FRICTION" in reasons
    assert report["items"]["basis"]["status"] == CHECK_FAIL
    assert report["items"]["friction"]["status"] == CHECK_FAIL
    numeric_fields = (
        "structural_stop_pct",
        "effective_min_stop_pct",
        "friction_pct",
        "stop_to_friction_ratio",
        "net_risk_pct",
        "tp1_distance_pct",
        "tp2_distance_pct",
        "tp1_atr_multiple",
        "tp2_atr_multiple",
    )
    for field in numeric_fields:
        assert report[field] is not None, field
        assert isinstance(report[field], float), field
    assert report["stop_to_friction_ratio"] < 4.0
    assert report["effective_min_stop_pct"] >= 0.45


def test_not_enough_candles_is_insufficient_data_not_fail():
    candles = [
        RawCandle(
            ts=60 * i,
            open=Decimal("100"),
            high=Decimal("101"),
            low=Decimal("99"),
            close=Decimal("100"),
            volume=1000.0,
        )
        for i in range(1, 11)
    ]
    report = build_diagnostic_report(
        {
            "symbol": "SOLUSDT",
            "direction": "LONG",
            "decision_sec": 700,
            "config": Config(),
            "event": {"event_market_ts": 690},
            "candles": candles,
            "context": {},
            "portfolio": {"risk_ok": True},
        }
    )
    assert report["groups"]["DATA"] == CHECK_INSUFFICIENT_DATA
    assert report["items"]["candles_data"]["status"] == CHECK_INSUFFICIENT_DATA
    assert report["items"]["candles_data"]["reason"] == "NOT_ENOUGH_CANDLES"
    assert report["groups"]["IMPULSE"] != CHECK_FAIL
    assert report["data_coverage"]["candles"] is False


def test_missing_optional_funding_does_not_block_context_and_reflects_coverage():
    meta = ContractMeta("bingx", "SOLUSDT", "SOL-USDT", Decimal("0.01"), 0)
    report = build_diagnostic_report(
        {
            "symbol": "SOLUSDT",
            "direction": "LONG",
            "decision_sec": 1441,
            "impulse_close_ts": 1320,
            "pullback_k": 1,
            "config": Config(),
            "event": {"event_market_ts": 1300},
            "candles": _raw_history_and_reference(),
            "sync_quote": _sync_result_for(meta, abs_basis="0.01"),
            "exec_meta": meta,
            "context": {
                "vol_24h_usd": 42_000_000.0,
                "funding_rate_pct": None,
                "btc_change_5m": 0.08,
                "oi_change_pct": 1.2,
                "btc_shock_active": False,
            },
            "portfolio": {"risk_ok": True},
        }
    )
    assert report["items"]["funding"]["status"] == CHECK_INSUFFICIENT_DATA
    assert report["groups"]["CONTEXT"] == CHECK_PASS
    assert report["data_coverage"]["funding"] is False
    assert report["data_coverage"]["candles"] is True
    assert report["data_coverage"]["execution_quote"] is True
    assert isinstance(report["data_coverage"]["score_coverage"], float)


def test_diagnostics_ignore_future_candles():
    candles = _raw_history_and_reference()
    report = build_diagnostic_report(
        {
            "symbol": "SOLUSDT",
            "direction": "LONG",
            "decision_sec": 1381,
            "impulse_close_ts": 1320,
            "pullback_k": 1,
            "config": Config(),
            "event": {"event_market_ts": 1300},
            "candles": candles,
            "context": {},
            "portfolio": {"risk_ok": True},
        }
    )
    # Candle C at 1440 is in the future at decision 1381 and must not count.
    assert report["items"]["candles_data"]["value"] == 23
    assert report["groups"]["PULLBACK"] == CHECK_PASS
    assert report["groups"]["CONFIRMATION"] == CHECK_NOT_EVALUATED
    assert report["confirmation_age_sec"] is None


def test_execution_http_error_is_insufficient_data_and_excluded_from_fail():
    meta = ContractMeta("bingx", "SOLUSDT", "SOL-USDT", Decimal("0.01"), 0)
    sync = SynchronizedQuoteResult(
        status="EXCHANGE_HTTP_ERROR",
        reject_reason="EXCHANGE_HTTP_ERROR",
        reference_exchange="binance",
        reference_symbol="SOLUSDT",
        execution_exchange="bingx",
        execution_symbol="SOLUSDT",
        price_scale=Decimal("1"),
        ref_quote=None,
        exec_quote=None,
        ref_mid_scaled=None,
        exec_mid_raw=None,
        signed_basis_pct=None,
        abs_basis_pct=None,
        spread_pct_raw=None,
        spread_ticks=None,
        quote_time_skew_ms=None,
        basis_threshold_pct=Decimal("0.08"),
    )
    report = build_diagnostic_report(
        {
            "symbol": "SOLUSDT",
            "direction": "LONG",
            "decision_sec": 1441,
            "impulse_close_ts": 1320,
            "pullback_k": 1,
            "config": Config(),
            "event": {"event_market_ts": 1300},
            "candles": _raw_history_and_reference(),
            "sync_quote": sync,
            "exec_meta": meta,
            "context": {},
            "portfolio": {"risk_ok": True},
        }
    )
    assert report["groups"]["EXECUTION"] == CHECK_INSUFFICIENT_DATA
    assert report["failed_checks_count"] == 0
    assert report["groups"]["CONFIRMATION"] == CHECK_PASS


def test_stage_flags_prefix_and_monotone_merge():
    merged = merge_stage_flags({"atr_pass": True}, {"atr_pass": False, "rvol_pass": True})
    assert merged["atr_pass"] is True
    assert merged["rvol_pass"] is True

    prefix = (
        "impulse_close_seen",
        "atr_pass",
        "rvol_pass",
        "impulse_atr_pass",
        "body_ratio_pass",
        "breakout_pass",
        "pullback_pass",
        "confirmation_pass",
        "structural_setup",
    )
    raw = {key: True for key in prefix}
    # Missing breakout breaks the ladder on this hypothesis.
    raw["breakout_pass"] = False
    updated = update_candidate_stage_flags({}, raw)
    assert updated["body_ratio_pass"] is True
    assert updated["breakout_pass"] is False
    assert updated["structural_setup"] is False
    assert all(
        not updated[key]
        for key in ("confirmation_pass", "structural_setup", "spread_pass")
    )
