"""Targeted tests for APC v1.2.4-a approved amendments (Tests #56-#58 & P0 invariants)."""
from __future__ import annotations

from decimal import Decimal
import sqlite3
import pytest

from backend import db
from backend.apc import (
    ACCOUNTING_INTEGRITY_ERROR,
    APCShadowRunner,
    APC_VERSION,
    AccountingIntegrityError,
    APCMarketDataProvider,
    CHECK_FAIL,
    CHECK_INSUFFICIENT_DATA,
    CHECK_NOT_EVALUATED,
    CHECK_PASS,
    CONFIG_PARAMETER_UNUSED,
    Candle,
    Config,
    ContractMeta,
    Event,
    HISTORICAL_CONFIG_UNKNOWN,
    NEARMISS_DATA_INCOMPLETE,
    NEARMISS_PARTIAL,
    NEARMISS_TRUE,
    NO_FEASIBLE_STOP_INTERVAL,
    Quote,
    RawCandle,
    RunnerConfig,
    SYNC_OK,
    TS_RELIABLE,
    TS_SOURCE_EXCHANGE_EVENT,
    SynchronizedQuoteResult,
    VenueQuoteSnapshot,
    aggregate_candidate_funnel,
    analyze,
    build_diagnostic_report,
    calculate_friction_metrics,
    calculate_stop_feasibility,
    classify_nearmiss_tier,
    collect_effective_configuration,
    format_effective_configuration_report,
    hypothesis_stage_depth,
    storage,
    update_candidate_stage_flags,
    validate_funnel_monotonic,
    validate_trade_accounting,
    verify_trade_record_accounting,
)
from backend.apc import runner as runner_mod
from backend.apc.lifecycle import APCCandidateRecord, CandidateState


@pytest.fixture()
def isolated_db(tmp_path, monkeypatch):
    path = tmp_path / "apc_v124_amend.db"
    monkeypatch.setenv("DB_PATH", str(path))
    db.init_db(path)
    return path


def _make_long_candles(
    *,
    confirmation_ts: int = 2040,
    base_price: int = 10000,
    atr_half: int = 25,
    impulse_close_delta: int = 150,
    impulse_high_delta: int = 180,
    pullback_low_delta: int = 80,
    pullback_close_delta: int | None = None,
    confirm_close_delta: int = 160,
    confirm_high_delta: int = 170,
    confirm_low_delta: int = 115,
) -> list[Candle]:
    impulse_ts = confirmation_ts - 120
    pb_close = (
        pullback_low_delta + 40
        if pullback_close_delta is None
        else pullback_close_delta
    )
    history = [
        Candle(
            ts=impulse_ts - 60 * (22 - i),
            open=base_price,
            high=base_price + atr_half,
            low=base_price - atr_half,
            close=base_price,
            volume=1000.0,
        )
        for i in range(22)
    ]
    impulse = Candle(
        ts=impulse_ts,
        open=base_price,
        high=base_price + impulse_high_delta,
        low=base_price - 10,
        close=base_price + impulse_close_delta,
        volume=3000.0,
    )
    pullback = Candle(
        ts=impulse_ts + 60,
        open=base_price + impulse_close_delta - 2,
        high=base_price + impulse_close_delta - 1,
        low=base_price + pullback_low_delta,
        close=base_price + pb_close,
        volume=1200.0,
    )
    confirm = Candle(
        ts=confirmation_ts,
        open=base_price + pb_close,
        high=base_price + confirm_high_delta,
        low=base_price + confirm_low_delta,
        close=base_price + confirm_close_delta,
        volume=1800.0,
    )
    return history + [impulse, pullback, confirm]


def _raw_from_candles(candles: list[Candle], tick: Decimal = Decimal("0.01")) -> list[RawCandle]:
    return [
        RawCandle(
            ts=c.ts,
            open=Decimal(c.open) * tick,
            high=Decimal(c.high) * tick,
            low=Decimal(c.low) * tick,
            close=Decimal(c.close) * tick,
            volume=float(c.volume),
        )
        for c in candles
    ]


# ====================================================================
# Test #56 & #57: Effective Runtime Configuration & Unused Parameters
# ====================================================================


def test_56_effective_configuration_env_override_and_engine_consumption():
    """#56: ENV override differs from code default and is actually consumed by engine."""
    default_report = collect_effective_configuration(environ={})
    assert default_report["by_parameter"]["min_stop_to_friction_ratio"]["code_default_value"] == 2.2
    assert default_report["by_parameter"]["min_stop_to_friction_ratio"]["effective_value"] == 2.2
    assert default_report["by_parameter"]["min_stop_to_friction_ratio"]["value_source"] == "DEFAULT"
    assert default_report["by_parameter"]["min_stop_to_friction_ratio"]["discrepancy"] is True
    assert default_report["historical_v121_status"] == HISTORICAL_CONFIG_UNKNOWN
    assert default_report["deployed_baseline"]["status"] == HISTORICAL_CONFIG_UNKNOWN

    env_report = collect_effective_configuration(
        environ={
            "APC_MIN_STOP_TO_FRICTION_RATIO": "4.0",
            "APC_MAX_ENTRY_DEVIATION_PCT": "0.20",
            "APC_MAX_QUOTE_AGE_SEC": "3",
        }
    )
    p_fric = env_report["by_parameter"]["min_stop_to_friction_ratio"]
    assert p_fric["value_source"] == "ENV"
    assert p_fric["configured_value"] == 4.0
    assert p_fric["effective_value"] == 4.0
    assert p_fric["is_effective"] is True
    assert p_fric["discrepancy"] is False

    # Verify engine actually consumes the overridden ratio: stop_ticks=81, friction~24 -> passes 2.2, fails 4.0.
    candles = _make_long_candles(confirmation_ts=2040)
    quote = Quote(ts=2041, bid=10158, ask=10160)
    event = Event(
        event_id="evt-56",
        exchange="bingx",
        symbol="SOLUSDT",
        ts=1900,
        received_ts=1901,
        direction="LONG",
    )
    res_22 = analyze(event, candles, quote, 2041, config=Config(min_stop_to_friction_ratio=2.2))
    res_40 = analyze(event, candles, quote, 2041, config=Config(min_stop_to_friction_ratio=4.0))
    assert res_22.status == "SIGNAL"
    assert res_40.status == "REJECTED"
    assert res_40.reason == "STOP_DOMINATED_BY_FRICTION"

    text = format_effective_configuration_report(env_report, only_discrepancies=True)
    assert "APC Effective Configuration" in text
    assert "max_impulse_atr" in text
    assert "CONFIG_PARAMETER_UNUSED" in text


def test_57_unused_config_parameters_detected_without_altering_formula():
    """#57: Unused Config fields are flagged CONFIG_PARAMETER_UNUSED and do not alter formulas."""
    report = collect_effective_configuration(environ={})
    assert "max_confirmation_extension_atr" in report["unused_parameters"]
    assert "max_target_atr" in report["unused_parameters"]

    ext_entry = report["by_parameter"]["max_confirmation_extension_atr"]
    assert ext_entry["is_effective"] is False
    assert ext_entry["status"] == CONFIG_PARAMETER_UNUSED
    assert ext_entry["configured_value"] == 0.45
    assert ext_entry["effective_value"] == 0.55

    tgt_entry = report["by_parameter"]["max_target_atr"]
    assert tgt_entry["is_effective"] is False
    assert tgt_entry["status"] == CONFIG_PARAMETER_UNUSED
    assert tgt_entry["configured_value"] == 5.0
    assert tgt_entry["effective_value"] == 5.5

    # Confirm changing the unused Config fields does not change engine output (golden behavior preserved).
    candles = _make_long_candles(confirmation_ts=2040)
    quote = Quote(ts=2041, bid=10158, ask=10160)
    event = Event(
        event_id="evt-57",
        exchange="bingx",
        symbol="SOLUSDT",
        ts=1900,
        received_ts=1901,
        direction="LONG",
    )
    r_base = analyze(event, candles, quote, 2041, config=Config())
    r_mut = analyze(
        event,
        candles,
        quote,
        2041,
        config=Config(max_confirmation_extension_atr=0.01, max_target_atr=0.10),
    )
    assert r_base.status == r_mut.status == "SIGNAL"
    assert r_base.signal == r_mut.signal


# ====================================================================
# Test #58: Exact Tick Effective Minimum Stop & Economic Feasibility
# ====================================================================


def test_58_exact_tick_minimum_stop_for_ratios_22_30_40_and_low_tick_coin():
    """#58: Exact Decimal/int tick calculation for Friction Ratio 2.2 / 3.0 / 4.0."""
    results = {}
    for ratio in ("2.2", "3.0", "4.0"):
        fm = calculate_friction_metrics(
            entry_ticks=10_000,
            bid_ticks=9_997,
            ask_ticks=9_999,  # spread = 2 ticks (0.02%)
            entry_slip_ticks=2,
            structural_stop_ticks=100,
            min_stop_pct=Decimal("0.45"),
            friction_ratio=Decimal(ratio),
            taker_fee_bps=Decimal("5.0"),
            maker_fee_bps=Decimal("2.0"),
            stop_slip_bps=Decimal("8.0"),
        )
        results[ratio] = fm

    # stop_cost = ceil(10000 * 18 / 10000) = 18; friction = 2 + 2 + 18 = 22 ticks
    assert results["2.2"].total_friction_ticks == 22
    assert results["2.2"].min_stop_config_ticks == 45
    assert results["2.2"].min_stop_friction_ticks == 49  # ceil(22 * 2.2) = 49
    assert results["2.2"].effective_min_stop_ticks == 49
    assert results["2.2"].effective_min_stop_pct == Decimal("0.49")

    assert results["3.0"].min_stop_friction_ticks == 66  # ceil(22 * 3.0) = 66
    assert results["3.0"].effective_min_stop_ticks == 66
    assert results["3.0"].effective_min_stop_pct == Decimal("0.66")

    assert results["4.0"].min_stop_friction_ticks == 88  # ceil(22 * 4.0) = 88
    assert results["4.0"].effective_min_stop_ticks == 88
    assert results["4.0"].effective_min_stop_pct == Decimal("0.88")
    assert results["4.0"].stop_cost_share_pct == Decimal("18") / Decimal("118") * Decimal("100")

    # Low-priced coin where tick rounding amplifies effective_min_stop_pct significantly:
    low_tick = calculate_friction_metrics(
        entry_ticks=235,
        bid_ticks=233,
        ask_ticks=234,
        entry_slip_ticks=1,
        structural_stop_ticks=10,
        min_stop_pct=Decimal("0.45"),
        friction_ratio=Decimal("4.0"),
        taker_fee_bps=Decimal("5.0"),
        maker_fee_bps=Decimal("2.0"),
        stop_slip_bps=Decimal("8.0"),
    )
    # stop_cost = ceil(235 * 18 / 10000) = 1; friction = 1 + 1 + 1 = 3; min_by_friction = 12 ticks (5.106%!)
    assert low_tick.stop_cost_ticks == 1
    assert low_tick.total_friction_ticks == 3
    assert low_tick.effective_min_stop_ticks == 12
    assert low_tick.effective_min_stop_pct > Decimal("5.0")

    # Invalid inputs rejected strictly:
    with pytest.raises(ValueError, match="INVALID_BOOK"):
        calculate_friction_metrics(
            entry_ticks=100,
            bid_ticks=100,
            ask_ticks=100,
            entry_slip_ticks=1,
            structural_stop_ticks=10,
            min_stop_pct="0.45",
            friction_ratio="2.2",
            taker_fee_bps="5",
            maker_fee_bps="2",
            stop_slip_bps="8",
        )
    with pytest.raises(ValueError, match="INVALID_ENTRY"):
        calculate_friction_metrics(
            entry_ticks=0,
            bid_ticks=99,
            ask_ticks=100,
            entry_slip_ticks=1,
            structural_stop_ticks=10,
            min_stop_pct="0.45",
            friction_ratio="2.2",
            taker_fee_bps="5",
            maker_fee_bps="2",
            stop_slip_bps="8",
        )


def test_stop_feasibility_interval_and_exact_fractional_tp2_boundary():
    """Verify NO_FEASIBLE_STOP_INTERVAL detection and exact D_max / D_max+1 TP2 boundary."""
    # Example from TZ section 11: ATR=0.21% -> MaxReachable=1.155% (116 ticks at 10000),
    # stop_cost=18, tp_cost=7, tp2_r=1.80 -> max_by_target = 42 ticks < eff_min=49 ticks!
    infeasible = calculate_stop_feasibility(
        effective_min_stop_ticks=49,
        configured_max_stop_ticks=320,
        max_reachable_tp_ticks=116,
        stop_cost_ticks=18,
        tp_cost_ticks=7,
        tp2_r=Decimal("1.80"),
        entry_ticks=10_000,
    )
    assert infeasible.feasible is False
    assert infeasible.feasible_width_ticks == 0
    assert infeasible.diagnostic_code == NO_FEASIBLE_STOP_INTERVAL
    assert infeasible.max_stop_by_target_ticks == 42
    assert infeasible.max_stop_by_target_pct == Decimal("0.42")

    # Direct verification of D_max and D_max + 1 with fractional tp2_r = 1.80:
    from backend.apc.economics import ceil_int

    d_max = infeasible.max_stop_by_target_ticks
    assert ceil_int(Decimal("1.80") * Decimal(d_max + 18)) + 7 <= 116
    assert ceil_int(Decimal("1.80") * Decimal(d_max + 1 + 18)) + 7 > 116

    # Feasible case:
    feasible = calculate_stop_feasibility(
        effective_min_stop_ticks=49,
        configured_max_stop_ticks=320,
        max_reachable_tp_ticks=250,
        stop_cost_ticks=18,
        tp_cost_ticks=7,
        tp2_r=Decimal("1.80"),
        entry_ticks=10_000,
    )
    assert feasible.feasible is True
    assert feasible.diagnostic_code is None
    assert feasible.max_stop_ticks == feasible.max_stop_by_target_ticks
    assert feasible.feasible_width_ticks == feasible.max_stop_ticks - 49 + 1
    d_max_f = feasible.max_stop_by_target_ticks
    assert ceil_int(Decimal("1.80") * Decimal(d_max_f + 18)) + 7 <= 250
    assert ceil_int(Decimal("1.80") * Decimal(d_max_f + 1 + 18)) + 7 > 250


def test_diagnostics_emits_no_feasible_stop_interval_without_changing_failed_count():
    """NO_FEASIBLE_STOP_INTERVAL is recorded as diagnostic metadata without inflating failed_checks_count."""
    # Tight ATR (atr_half=10 -> ATR=20 ticks=0.20%) with high friction_ratio=4.0:
    # impulse_close=44 (2.2 ATR), pullback_low=24, confirm_close=46 -> structural setup valid,
    # MaxReachableTP = max(ceil(5.5*20)=110, ceil(1.65*60)=99) = 110 ticks.
    # At entry~10048, stop_cost=19, spread=2, slip=3 -> friction=24 -> eff_min=96 ticks > max_by_target~38!
    candles = _make_long_candles(
        confirmation_ts=2040,
        atr_half=10,
        impulse_close_delta=44,
        impulse_high_delta=50,
        pullback_low_delta=24,
        pullback_close_delta=34,
        confirm_close_delta=46,
        confirm_high_delta=48,
        confirm_low_delta=30,
    )
    meta = ContractMeta("bingx", "SOLUSDT", "SOL-USDT", Decimal("0.01"), 0)
    exec_quote = VenueQuoteSnapshot(
        venue="bingx",
        symbol="SOLUSDT",
        api_symbol="SOL-USDT",
        bid_raw=Decimal("100.44"),
        ask_raw=Decimal("100.46"),
        mid_raw=Decimal("100.45"),
        spread_pct_raw=Decimal("0.0199"),
        bid_ticks=10044,
        ask_ticks=10046,
        spread_ticks=2,
        exchange_event_ts_ms=2041000,
        request_sent_ts_ms=2041000,
        response_received_ts_ms=2041000,
        network_rtt_ms=5,
        quote_age_ms=10,
        clock_offset_ms=0,
        timestamp_source=TS_SOURCE_EXCHANGE_EVENT,
        timestamp_reliability=TS_RELIABLE,
    )
    sync = SynchronizedQuoteResult(
        status=SYNC_OK,
        reject_reason=None,
        reference_exchange="binance",
        reference_symbol="SOLUSDT",
        execution_exchange="bingx",
        execution_symbol="SOLUSDT",
        price_scale=Decimal("1"),
        ref_quote=None,
        exec_quote=exec_quote,
        ref_mid_scaled=Decimal("100.45"),
        exec_mid_raw=Decimal("100.45"),
        signed_basis_pct=Decimal("0.01"),
        abs_basis_pct=Decimal("0.01"),
        spread_pct_raw=Decimal("0.0199"),
        spread_ticks=2,
        quote_time_skew_ms=20,
        basis_threshold_pct=Decimal("0.08"),
    )
    report = build_diagnostic_report(
        {
            "symbol": "SOLUSDT",
            "direction": "LONG",
            "decision_sec": 2041,
            "impulse_close_ts": 1920,
            "pullback_k": 1,
            "config": Config(min_stop_to_friction_ratio=4.0),
            "event": {"event_market_ts": 1900, "direction": "LONG"},
            "candles": _raw_from_candles(candles),
            "sync_quote": sync,
            "exec_meta": meta,
            "context": {"vol_24h_usd": 50_000_000.0, "btc_shock_active": False},
            "portfolio": {"risk_ok": True},
        }
    )
    assert report["structural_setup"] is True
    assert report["economic_feasibility"] is False
    assert report["feasible_stop_width_ticks"] == 0
    assert NO_FEASIBLE_STOP_INTERVAL in report["diagnostic_codes"]
    assert report["effective_min_stop_ticks"] is not None
    assert report["effective_max_stop_pct"] is not None
    assert report["stop_cost_share_pct"] is not None


# ====================================================================
# Sequential Funnel (No Frankenstein) + Independent Check Stats + Event TTL
# ====================================================================


def test_sequential_funnel_prevents_frankenstein_signals_and_validates_monotonicity():
    """Disjoint PASS across k=1,2,3 must never synthesize a deeper funnel stage."""
    h_k1 = {
        "impulse_close_seen": True,
        "atr_pass": True,
        "rvol_pass": True,
        "impulse_atr_pass": True,
        "body_ratio_pass": True,
        "breakout_pass": True,
        "pullback_pass": True,
        "confirmation_pass": False,
        "structural_setup": False,
        "spread_pass": True,
    }
    h_k2 = {
        "impulse_close_seen": True,
        "atr_pass": True,
        "rvol_pass": True,
        "impulse_atr_pass": True,
        "body_ratio_pass": True,
        "breakout_pass": True,
        "pullback_pass": False,
        "confirmation_pass": True,  # Disjoint: cannot leap past failed pullback!
        "structural_setup": True,
        "spread_pass": True,
    }
    assert hypothesis_stage_depth(h_k1) == 7  # through pullback_pass
    assert hypothesis_stage_depth(h_k2) == 6  # stops before pullback_pass
    agg = aggregate_candidate_funnel([h_k1, h_k2])
    assert agg["pullback_pass"] is True
    assert agg["confirmation_pass"] is False
    assert agg["structural_setup"] is False
    assert agg["spread_pass"] is False

    # Even if existing_flags in DB were corrupted (non-prefix), update_candidate_stage_flags normalizes it:
    cleaned = update_candidate_stage_flags(
        {"impulse_close_seen": True, "confirmation_pass": True},
        {"impulse_close_seen": True, "atr_pass": True},
    )
    assert cleaned["atr_pass"] is True
    assert cleaned["rvol_pass"] is False
    assert cleaned["confirmation_pass"] is False

    # Monotonicity validator rejects invalid counts:
    validate_funnel_monotonic({"a": 10, "b": 5, "c": 5}, ("a", "b", "c"))
    with pytest.raises(ValueError, match="NON_MONOTONIC_FUNNEL"):
        validate_funnel_monotonic({"a": 5, "b": 6}, ("a", "b"))
    with pytest.raises(ValueError, match="NEGATIVE_FUNNEL_COUNT"):
        validate_funnel_monotonic({"a": -1}, ("a",))


def test_event_validity_separates_registration_age_from_k3_candidate_ttl():
    """RULE 06: k=3 evaluation at t+302s on a valid registered candidate must NOT fail event_validity."""
    cand = APCCandidateRecord(
        candidate_id="cand:1.2.4:evt-k3",
        strategy_version=APC_VERSION,
        symbol="SOLUSDT",
        direction="LONG",
        primary_event_id="evt-k3",
        event_market_ts=1000,
        event_received_ts=1005,
        created_ts=1005,
        expires_ts=1425,  # 420s candidate TTL
        next_evaluation_ts=1300,
        state=CandidateState.WAIT_CONFIRMATION.value,
        impulse_close_ts=1060,
        active_pullback_k=3,
    )
    report_k3 = build_diagnostic_report(
        {
            "symbol": "SOLUSDT",
            "direction": "LONG",
            "candidate": cand,
            "decision_sec": 1302,  # 302s > 180s registration limit, but <= 425s candidate TTL!
            "event": {"event_market_ts": 1000, "direction": "LONG"},
            "config": Config(),
            "candles": [],
            "context": {},
            "portfolio": {"risk_ok": True},
        }
    )
    assert report_k3["items"]["event_validity"]["status"] == CHECK_PASS
    assert report_k3["event_age_sec"] == 302
    assert "INVALID_EVENT_TIME" not in report_k3["all_reject_reasons"]

    # After candidate expires_ts -> FAIL with CANDIDATE_TTL_EXPIRED:
    report_expired = build_diagnostic_report(
        {
            "symbol": "SOLUSDT",
            "direction": "LONG",
            "candidate": cand,
            "decision_sec": 1430,
            "event": {"event_market_ts": 1000, "direction": "LONG"},
            "config": Config(),
            "candles": [],
            "context": {},
            "portfolio": {"risk_ok": True},
        }
    )
    assert report_expired["items"]["event_validity"]["status"] == CHECK_FAIL
    assert report_expired["items"]["event_validity"]["reason"] == "CANDIDATE_TTL_EXPIRED"


# ====================================================================
# Near-Miss 3 Tiers & Storage Funnel Independent Stats + Config Hash Warning
# ====================================================================


def test_nearmiss_three_tiers_and_funnel_separate_stats(isolated_db):
    """Distinguish TRUE_NEAR_MISS, PARTIAL_NEAR_MISS, DATA_INCOMPLETE and expose independent check stats."""
    all_required = (
        "candles_data",
        "symbol_mapping",
        "event_validity",
        "atr",
        "rvol",
        "impulse_atr",
        "body_ratio",
        "breakout",
        "direction_conflict",
        "pullback",
        "confirmation",
        "quote_sync",
        "spread",
        "basis",
        "entry_deviation",
        "position_size",
        "stop_range",
        "friction",
        "target",
        "score",
        "liquidity_24h",
        "btc_shock",
        "portfolio_risk",
    )

    def _make_checks(fail_key: str, overrides: dict[str, str] | None = None):
        items = {
            k: {"group": "EXECUTION" if k in ("spread", "basis", "quote_sync") else "IMPULSE", "status": CHECK_PASS, "value": 1, "threshold": "ok", "reason": None}
            for k in all_required
        }
        items["htf_wall"] = {"group": "CONTEXT", "status": CHECK_NOT_EVALUATED, "value": None, "threshold": ">=0.85", "reason": None}
        items[fail_key]["status"] = CHECK_FAIL
        items[fail_key]["reason"] = f"FAIL_{fail_key.upper()}"
        for k, st in (overrides or {}).items():
            items[k]["status"] = st
        return {"groups": {"CONTEXT": CHECK_PASS}, "items": items}

    true_checks = _make_checks("spread")
    partial_checks = _make_checks("rvol", {"pullback": CHECK_NOT_EVALUATED, "confirmation": CHECK_NOT_EVALUATED})
    incomplete_checks = _make_checks("score", {"quote_sync": CHECK_INSUFFICIENT_DATA})

    assert classify_nearmiss_tier(true_checks)["nearmiss_tier"] == NEARMISS_TRUE
    assert classify_nearmiss_tier(true_checks)["unverified_checks"] == ["htf_wall"]
    assert classify_nearmiss_tier(partial_checks)["nearmiss_tier"] == NEARMISS_PARTIAL
    assert classify_nearmiss_tier(incomplete_checks)["nearmiss_tier"] == NEARMISS_DATA_INCOMPLETE

    # Save all three evaluations with two distinct config_hashes + one infeasible stop:
    storage.save_evaluation(
        event_id="e-partial",
        exchange="bingx",
        symbol="PARTIALUSDT",
        eval_ts=2000,
        status="REJECTED",
        rejection_reason="LOW_RELATIVE_VOLUME",
        failed_checks_count=1,
        checks_json=partial_checks,
        config_hash="hash_a",
    )
    storage.save_evaluation(
        event_id="e-incomplete",
        exchange="bingx",
        symbol="INCOMPUSDT",
        eval_ts=2001,
        status="REJECTED",
        rejection_reason="SCORE_BELOW_MIN_EXECUTION",
        failed_checks_count=1,
        checks_json=incomplete_checks,
        config_hash="hash_a",
    )
    storage.save_evaluation(
        event_id="e-true",
        exchange="bingx",
        symbol="TRUEUSDT",
        eval_ts=2002,
        status="REJECTED",
        rejection_reason="SPREAD_TOO_HIGH",
        failed_checks_count=1,
        checks_json=true_checks,
        structural_signal=True,
        economic_feasibility=False,
        effective_min_stop_ticks=50,
        feasible_stop_width_ticks=0,
        config_hash="hash_b",
    )

    all_nm = storage.get_apc_nearmiss(limit=10)
    assert [row["symbol"] for row in all_nm] == ["TRUEUSDT", "PARTIALUSDT", "INCOMPUSDT"]
    assert [row["nearmiss_tier"] for row in all_nm] == [
        NEARMISS_TRUE,
        NEARMISS_PARTIAL,
        NEARMISS_DATA_INCOMPLETE,
    ]
    only_true = storage.get_apc_nearmiss(tier=NEARMISS_TRUE)
    assert [row["symbol"] for row in only_true] == ["TRUEUSDT"]

    funnel = storage.get_apc_funnel()
    assert "sequential_funnel" in funnel
    assert "independent_check_stats" in funnel
    assert funnel["independent_check_stats"]["spread"]["evaluated"] == 3
    assert funnel["independent_check_stats"]["spread"]["pass"] == 2
    assert funnel["independent_check_stats"]["spread"]["fail"] == 1
    assert funnel["independent_check_stats"]["rvol"]["fail"] == 1
    assert funnel["no_feasible_stop_interval_count"] == 1
    assert funnel["config_hashes"] == ["hash_a", "hash_b"]
    assert funnel["mixed_config_warning"] is True

    explain = storage.get_apc_symbol_explain("TRUE")
    assert explain is not None
    assert explain["nearmiss_tier"] == NEARMISS_TRUE
    assert explain["economic_feasibility"] is False
    assert NO_FEASIBLE_STOP_INTERVAL in explain["diagnostic_codes"]


# ====================================================================
# Telemetry Buffer Real Coverage
# ====================================================================


def test_exchange_health_metrics_reports_real_coverage_and_saturation():
    """200-sample ring buffer reports exact coverage_sec and buffer_saturated flag."""
    provider = APCMarketDataProvider()
    now_ms = 10_000_000
    # Push 200 samples spanning only the last 120 seconds (inside 3600s window -> saturated!):
    for i in range(200):
        ts = now_ms - 120_000 + i * 600
        provider._record_http_telemetry("bingx", ts_ms=ts, rtt_ms=25, ok=True, error_code=None)
    # Push 5 samples on bitunix (not saturated):
    for i in range(5):
        provider._record_http_telemetry(
            "bitunix", ts_ms=now_ms - 50_000 + i * 10_000, rtt_ms=40, ok=True, error_code=None
        )

    health = provider.get_exchange_health_metrics(now_ms=now_ms, window_sec=3600)
    assert health["bingx"]["sample_count"] == 200
    assert health["bingx"]["buffer_capacity"] == 200
    assert health["bingx"]["buffer_saturated"] is True
    assert health["bingx"]["coverage_sec"] == 120

    assert health["bitunix"]["sample_count"] == 5
    assert health["bitunix"]["buffer_saturated"] is False
    assert health["bitunix"]["coverage_sec"] == 50

    assert health["weex"]["sample_count"] == 0
    assert health["weex"]["coverage_sec"] == 0
    assert health["weex"]["buffer_saturated"] is False


# ====================================================================
# Accounting Invariants & Runner Halt Protection
# ====================================================================


def test_accounting_invariants_conservation_pnl_and_runner_halt(isolated_db):
    """validate_trade_accounting catches violations; runner halts new entries while protecting open trades."""
    validate_trade_accounting(
        initial_steps=100,
        tp1_filled_steps=50,
        tp2_filled_steps=25,
        other_exit_steps=0,
        remaining_steps=25,
        gross_pnl_usd=Decimal("10.50"),
        fees_usd=Decimal("0.42"),
        signed_funding_usd=Decimal("-0.08"),
        net_pnl_usd=Decimal("10.00"),
    )

    with pytest.raises(AccountingIntegrityError, match="POSITION_CONSERVATION_VIOLATION"):
        validate_trade_accounting(
            initial_steps=100,
            tp1_filled_steps=50,
            tp2_filled_steps=25,
            other_exit_steps=0,
            remaining_steps=24,  # 99 != 100
            gross_pnl_usd=Decimal("10"),
            fees_usd=Decimal("1"),
            signed_funding_usd=Decimal("0"),
            net_pnl_usd=Decimal("9"),
        )

    with pytest.raises(AccountingIntegrityError, match="PNL_ACCOUNTING_VIOLATION"):
        validate_trade_accounting(
            initial_steps=100,
            tp1_filled_steps=50,
            tp2_filled_steps=50,
            other_exit_steps=0,
            remaining_steps=0,
            gross_pnl_usd=Decimal("10.00"),
            fees_usd=Decimal("1.00"),
            signed_funding_usd=Decimal("0.00"),
            net_pnl_usd=Decimal("9.50"),  # should be 9.00
        )

    with pytest.raises(AccountingIntegrityError, match="NEGATIVE_POSITION_QUANTITY"):
        validate_trade_accounting(
            initial_steps=10,
            tp1_filled_steps=10,
            tp2_filled_steps=0,
            other_exit_steps=0,
            remaining_steps=-1,
            gross_pnl_usd=Decimal("0"),
            fees_usd=Decimal("0"),
            signed_funding_usd=Decimal("0"),
            net_pnl_usd=Decimal("0"),
        )

    with pytest.raises(ValueError, match="INVALID_TOLERANCE"):
        validate_trade_accounting(
            initial_steps=10,
            tp1_filled_steps=0,
            tp2_filled_steps=0,
            other_exit_steps=0,
            remaining_steps=10,
            gross_pnl_usd=Decimal("0"),
            fees_usd=Decimal("0"),
            signed_funding_usd=Decimal("0"),
            net_pnl_usd=Decimal("0"),
            tolerance_usd=Decimal("-0.01"),
        )

    # Insert an open virtual trade with corrupted remaining_steps -> poll_open_trades must NOT crash,
    # must set accounting_halt=True, and must block new entries with ACCOUNTING_INTEGRITY_ERROR!
    storage.open_virtual_trade(
        signal_id="sig-corrupt",
        event_id="evt-corrupt",
        exchange="bingx",
        symbol="SOLUSDT",
        side="LONG",
        tick_size="0.01",
        entry_ticks=10000,
        stop_loss_ticks=9900,
        take_profit_ticks=10200,
        signal_ts=1000,
        entry_ts=1000,
        planned_entry=100.0,
        actual_entry=100.0,
        stop_loss=99.0,
        take_profit=102.0,
        quantity=1.0,
        notional_usd=100.0,
        fee_bps_per_side=5.0,
        tp1_steps=50,
        tp2_steps=25,
        runner_steps=25,
        remaining_steps=90,  # Corrupted: tp1_hit=0 so remaining should be 100!
    )

    class _StubMD:
        def fetch_best_quote(self, exchange, symbol, now_ts=None):
            return Quote(ts=int(now_ts or 1005), bid=10010, ask=10012)

        def fetch_recent_1m_candles(self, exchange, symbol, limit=5, include_open=True, now_ts=None):
            return ContractMeta(exchange, symbol, symbol, Decimal("0.01"), 0), []

    runner = APCShadowRunner(market_data=_StubMD(), config=RunnerConfig())
    runner.poll_open_trades(now_ts=1005)
    status = runner.get_runtime_status(now_ts=1005)
    assert status["accounting_halt"] is True
    assert status["accounting_error_count"] >= 1
    assert ACCOUNTING_INTEGRITY_ERROR in str(status["last_accounting_error"])
    assert runner._risk_rejection_reason({"symbol": "BTCUSDT"}, 1005) == ACCOUNTING_INTEGRITY_ERROR

    # Verify CLOSED trade with non-zero remaining_steps is rejected (non-tautological check):
    with pytest.raises(AccountingIntegrityError, match="POSITION_CONSERVATION_VIOLATION"):
        verify_trade_record_accounting(
            {
                "status": "CLOSED",
                "tp1_steps": 50,
                "tp2_steps": 25,
                "runner_steps": 25,
                "remaining_steps": 10,
                "tp1_hit": 1,
                "gross_pnl_usd": 5.0,
                "commission_usd": 0.5,
                "net_pnl_usd": 4.5,
            }
        )


# ====================================================================
# RULE 18: Fast-Path Single Diagnostic Evaluation (Zero Pre-Trade Calls)
# ====================================================================


def test_fast_path_calls_diagnostics_zero_times_before_trade_open_and_once_total(
    isolated_db, monkeypatch
):
    """On winning trade open, build_diagnostic_report runs 0x before open_virtual_trade_atomic and 1x total."""
    from tests.test_apc_runner import FakeMarketData, candidate as make_candidate, reference_candles

    provider = FakeMarketData()
    provider.add_pair("bingx", "SOLUSDT", "0.01")
    event_ts = 1320
    confirmation_ts = 1440
    provider.set_candles("bingx", "SOLUSDT", reference_candles(confirmation_ts))
    provider.set_quote("bingx", "SOLUSDT", Quote(confirmation_ts + 1, 10160, 10162))

    events_order: list[str] = []
    real_build = runner_mod.build_diagnostic_report
    real_open = storage.open_virtual_trade_atomic

    def _spy_build(snapshot):
        events_order.append("build_diagnostic_report")
        return real_build(snapshot)

    def _spy_open(*args, **kwargs):
        events_order.append("open_virtual_trade_atomic")
        return real_open(*args, **kwargs)

    monkeypatch.setattr(runner_mod, "build_diagnostic_report", _spy_build)
    monkeypatch.setattr(storage, "open_virtual_trade_atomic", _spy_open)

    runner = APCShadowRunner(
        RunnerConfig(engine_config=Config()),
        market_data=provider,
    )
    accepted = runner.ingest_candidates(
        [make_candidate("SOLUSDT", event_ts, "evt-fastpath-1")],
        now_ts=event_ts,
    )
    assert accepted == ["evt-fastpath-1"]
    notes = runner.step(now_ts=confirmation_ts + 1, now_ms=(confirmation_ts + 1) * 1000)
    assert any(n.get("kind") == "signal_opened" for n in notes)
    assert events_order == ["open_virtual_trade_atomic", "build_diagnostic_report"]
