from __future__ import annotations

from decimal import Decimal

import pytest

from backend.apc import (
    Candle,
    Config,
    Decision,
    EvalMetrics,
    Event,
    ExitResult,
    ExitStage,
    ExitState,
    LotSpec,
    Quote,
    Signal,
    advance_exit_stage,
    allocate_leg_steps,
    analyze,
    build_trade_plan,
    calculate_atr,
    calculate_blended_pnl,
    calculate_net_pnl,
    calculate_score,
    ceil_bps_ticks,
    check_confirmation_candle,
    check_exit,
    compute_entry_and_friction,
    monotonic_stop_ticks,
    normalize_direction,
    open_ms_to_close_sec,
    price_to_ticks,
    ticks_to_price,
)

TICK = 0.01


def history(
    n: int = 21,
    *,
    ts_start: int = 60,
    o: int = 10000,
    h: int = 10025,
    l: int = 9975,
    c: int = 10000,
    vol: float = 1000,
) -> list[Candle]:
    return [Candle(ts_start + 60 * i, o, h, l, c, vol) for i in range(n)]


def long_candles() -> list[Candle]:
    """v1.2.1 reference setup: ATR=50 ticks, impulse 3 ATR, score 75 (Grade B)."""
    return history() + [
        Candle(1320, 10000, 10180, 9990, 10150, 3000),
        Candle(1380, 10145, 10148, 10080, 10120, 1200),
        Candle(1440, 10120, 10170, 10115, 10160, 1800),
    ]


def short_candles() -> list[Candle]:
    """Mirror of the reference long setup."""
    return history() + [
        Candle(1320, 10000, 10010, 9820, 9850, 3000),
        Candle(1380, 9855, 9920, 9852, 9880, 1200),
        Candle(1440, 9880, 9885, 9830, 9840, 1800),
    ]


def shift_candles(candles: list[Candle], delta: int) -> list[Candle]:
    return [
        Candle(
            c.ts,
            c.open + delta,
            c.high + delta,
            c.low + delta,
            c.close + delta,
            c.volume,
        )
        for c in candles
    ]


def multi_pullback_long_candles(pullback_len: int) -> list[Candle]:
    """21 flat history candles + impulse + flat pullback + confirmation."""
    impulse = Candle(1320, 10000, 10180, 9990, 10150, 3000)
    pullbacks = [
        Candle(1380 + 60 * i, 10130, 10140, 10090, 10110, 1000)
        for i in range(pullback_len)
    ]
    confirmation = Candle(
        1380 + 60 * pullback_len, 10140, 10170, 10130, 10162, 1800
    )
    return history(ts_start=60) + [impulse] + pullbacks + [confirmation]


def long_event(**overrides) -> Event:
    values = {
        "event_id": "evt-1",
        "exchange": "weex",
        "symbol": "BTCUSDT",
        "ts": 1300,
        "received_ts": 1301,
        "direction": "LONG",
    }
    values.update(overrides)
    return Event(**values)


def short_event(**overrides) -> Event:
    values = {
        "event_id": "evt-2",
        "exchange": "weex",
        "symbol": "BTCUSDT",
        "ts": 1300,
        "received_ts": 1301,
        "direction": "SHORT",
    }
    values.update(overrides)
    return Event(**values)


def long_quote() -> Quote:
    return Quote(1441, 10160, 10162)


def short_quote() -> Quote:
    return Quote(1441, 9838, 9840)


def reject_reason(
    candles: list[Candle],
    event: Event | None = None,
    quote: Quote | None = None,
    now: int = 1441,
    config: Config | None = None,
) -> str:
    decision = analyze(
        event or long_event(),
        candles,
        quote or long_quote(),
        now,
        config or Config(),
    )
    assert decision.status == "REJECTED"
    assert decision.signal is None
    return decision.reason


# ---------------------------------------------------------------------------
# Reference setups
# ---------------------------------------------------------------------------


def test_reference_long_signal():
    decision = analyze(long_event(), long_candles(), long_quote(), 1441)
    assert decision.status == "SIGNAL"
    assert decision.reason == "APC_CONFIRMED"
    signal = decision.signal
    assert signal is not None
    assert signal.side == "LONG"
    assert signal.atr == 50
    assert calculate_atr(long_candles()[:-3]) == 50
    assert signal.entry == 10165
    assert signal.stop_loss == 10075
    assert signal.tp1 == 10282
    assert signal.be_stop == 10184
    assert signal.take_profit == 10370
    assert signal.tp2 == 10370
    assert signal.be_trigger == 10315
    assert signal.sl_stage1 == 10134
    assert signal.tp1_fraction == pytest.approx(0.70)
    assert signal.pullback_candles == 1
    assert signal.cost_ticks == 19
    assert signal.cost_stop_ticks == 19
    assert signal.cost_tp_ticks == 8
    assert signal.total_friction_ticks == 24
    assert signal.spread_ticks == 2
    assert signal.entry_slip_ticks == 3
    assert signal.net_rr == pytest.approx(1.8073, abs=1e-3)
    assert signal.score == 75
    assert signal.grade == "B"
    assert signal.risk_pct == pytest.approx(0.20)
    assert signal.risk_profile == "2_LEG_70_30"
    assert signal.data_coverage == pytest.approx(0.4286)
    assert signal.created_ts == 1440
    assert signal.expires_ts == 1455
    assert decision.score == 75
    assert decision.grade == "B"
    assert decision.metrics.score == 75
    assert decision.metrics.grade == "B"


def test_reference_short_signal():
    decision = analyze(short_event(), short_candles(), short_quote(), 1441)
    assert decision.status == "SIGNAL"
    assert decision.reason == "APC_CONFIRMED"
    signal = decision.signal
    assert signal is not None
    assert signal.side == "SHORT"
    assert signal.atr == 50
    assert signal.entry == 9836
    assert signal.stop_loss == 9925
    assert signal.tp1 == 9722
    assert signal.be_stop == 9818
    assert signal.take_profit == 9636
    assert signal.be_trigger == 9689
    assert signal.sl_stage1 == 9867
    assert signal.tp1_fraction == pytest.approx(0.70)
    assert signal.pullback_candles == 1
    assert signal.cost_ticks == 18
    assert signal.cost_stop_ticks == 18
    assert signal.cost_tp_ticks == 7
    assert signal.net_rr >= 1.80
    assert signal.score == 75
    assert signal.grade == "B"
    assert signal.risk_pct == pytest.approx(0.20)


def test_unknown_direction_uses_impulse_side():
    decision = analyze(
        long_event(direction="UNKNOWN"), long_candles(), long_quote(), 1441
    )
    assert decision.status == "SIGNAL"
    assert decision.signal is not None
    assert decision.signal.side == "LONG"


# ---------------------------------------------------------------------------
# event_grace_sec boundary
# ---------------------------------------------------------------------------


def test_event_grace_sec_accepts_within_window():
    decision = analyze(
        long_event(ts=1323, received_ts=1324),
        long_candles(),
        long_quote(),
        1441,
    )
    assert decision.status == "SIGNAL"


def test_event_grace_sec_rejects_after_window():
    decision = analyze(
        long_event(ts=1326, received_ts=1327),
        long_candles(),
        long_quote(),
        1441,
    )
    assert decision.status == "REJECTED"
    assert decision.reason == "EVENT_CANDLE_MISMATCH"


@pytest.mark.parametrize("pullback_len", [2, 3])
def test_multi_candle_pullback_with_radar_delay(pullback_len):
    candles = multi_pullback_long_candles(pullback_len)
    impulse_ts = 1320
    event_ts = impulse_ts + 180  # delayed 5m Radar event (grace 185s)
    confirmation_ts = candles[-1].ts
    now = confirmation_ts + 1
    decision = analyze(
        long_event(ts=event_ts, received_ts=event_ts + 1),
        candles,
        Quote(now, 10160, 10162),
        now,
        Config(event_grace_sec=185),
    )
    assert decision.status == "SIGNAL"
    assert decision.reason == "APC_CONFIRMED"
    signal = decision.signal
    assert signal is not None
    assert signal.side == "LONG"
    assert signal.pullback_candles == pullback_len
    assert signal.tp1 == signal.entry + 107
    assert signal.be_stop == signal.entry + signal.cost_ticks
    assert decision.metrics.pullback_candles == pullback_len
    assert decision.metrics.pullback_ratio is not None


# ---------------------------------------------------------------------------
# Rejection reasons
# ---------------------------------------------------------------------------


def test_invalid_config():
    assert reject_reason(long_candles(), config=Config(min_rvol=0)) == "INVALID_CONFIG"
    assert reject_reason(long_candles(), config=Config(event_grace_sec=-1)) == "INVALID_CONFIG"
    assert reject_reason(long_candles(), config=Config(min_stop_pct=3.60)) == "INVALID_CONFIG"
    assert reject_reason(long_candles(), config=Config(tp1_fraction=1.0)) == "INVALID_CONFIG"
    assert reject_reason(long_candles(), config=Config(max_pullback_candles=0)) == "INVALID_CONFIG"
    assert reject_reason(long_candles(), config=Config(confirm_min_clv=1.5)) == "INVALID_CONFIG"
    assert reject_reason(long_candles(), config=Config(min_execution_score=101)) == "INVALID_CONFIG"


def test_not_enough_candles():
    assert reject_reason(long_candles()[1:]) == "NOT_ENOUGH_CANDLES"
    assert reject_reason([]) == "NOT_ENOUGH_CANDLES"


def test_invalid_candle():
    candles = long_candles()
    candles[0] = Candle(60, 10000, 9990, 10010, 10000, 1000)  # high < low
    assert reject_reason(candles) == "INVALID_CANDLE"

    candles = long_candles()
    candles[0] = Candle(60, 10000, 10010, 9990, 10000, -1)
    assert reject_reason(candles) == "INVALID_CANDLE"

    candles = long_candles()
    candles[0] = Candle(60, 0, 10010, 9990, 10000, 1000)
    assert reject_reason(candles) == "INVALID_CANDLE"


def test_invalid_quote():
    assert reject_reason(long_candles(), quote=Quote(1441, 10162, 10160)) == "INVALID_QUOTE"
    assert reject_reason(long_candles(), quote=Quote(1441, 0, 10161)) == "INVALID_QUOTE"


def test_invalid_event_direction():
    assert (
        reject_reason(long_candles(), event=long_event(direction="SIDEWAYS"))
        == "INVALID_EVENT_DIRECTION"
    )


def test_invalid_event_time():
    assert (
        reject_reason(
            long_candles(), event=long_event(ts=1301, received_ts=1300)
        )
        == "INVALID_EVENT_TIME"
    )
    assert (
        reject_reason(
            long_candles(), event=long_event(ts=1300, received_ts=1301), now=1300
        )
        == "INVALID_EVENT_TIME"
    )
    assert (
        reject_reason(long_candles(), event=long_event(ts=-1, received_ts=0))
        == "INVALID_EVENT_TIME"
    )


def test_candle_gap():
    candles = long_candles()
    candles[22] = Candle(1390, 10145, 10148, 10080, 10120, 1200)
    assert reject_reason(candles) == "CANDLE_GAP"


def test_direction_conflict():
    assert (
        reject_reason(long_candles(), event=long_event(direction="SHORT"))
        == "DIRECTION_CONFLICT"
    )


def test_low_relative_volume():
    candles = long_candles()
    candles[21] = Candle(1320, 10000, 10180, 9990, 10150, 1500)
    assert reject_reason(candles) == "LOW_RELATIVE_VOLUME"


def test_no_breakout():
    candles = long_candles()
    # Candle index 1 is outside the last 14 TRs (ATR unchanged) but inside the
    # 20-candle breakout lookback.
    candles[1] = Candle(120, 10000, 10200, 9990, 10000, 1000)
    assert reject_reason(candles) == "NO_BREAKOUT"

    candles = short_candles()
    candles[1] = Candle(120, 10000, 10010, 9800, 10000, 1000)
    assert reject_reason(candles, event=short_event(), quote=short_quote()) == "NO_BREAKOUT"


def test_weak_impulse_body():
    candles = long_candles()
    candles[21] = Candle(1320, 10000, 10180, 9990, 10100, 3000)
    assert reject_reason(candles) == "WEAK_IMPULSE_BODY"


def test_impulse_out_of_range():
    candles = long_candles()
    candles[21] = Candle(1320, 10000, 10280, 9990, 10250, 3000)
    assert reject_reason(candles) == "IMPULSE_OUT_OF_RANGE"


def test_atr_out_of_range():
    # ATR = 240 ticks on price 10000 -> ATR% = 2.40, above the 2.20 cap.
    candles = history(h=10230, l=9990) + long_candles()[-3:]
    assert reject_reason(candles) == "ATR_OUT_OF_RANGE"


def test_invalid_pullback():
    candles = long_candles()
    candles[22] = Candle(1380, 10145, 10155, 10080, 10150, 1200)
    assert reject_reason(candles) == "INVALID_PULLBACK"


def test_pullback_out_of_range():
    candles = long_candles()
    candles[22] = Candle(1380, 10140, 10148, 10125, 10130, 1200)
    assert reject_reason(candles) == "PULLBACK_OUT_OF_RANGE"


def test_excess_pullback_volume():
    candles = long_candles()
    candles[22] = Candle(1380, 10145, 10148, 10080, 10120, 2500)
    assert reject_reason(candles) == "EXCESS_PULLBACK_VOLUME"


def test_no_confirmation():
    candles = long_candles()
    candles[23] = Candle(1440, 10120, 10170, 10115, 10140, 1800)
    assert reject_reason(candles) == "NO_CONFIRMATION"


def test_low_confirmation_volume():
    candles = long_candles()
    candles[23] = Candle(1440, 10120, 10170, 10115, 10160, 1100)
    assert reject_reason(candles) == "LOW_CONFIRMATION_VOLUME"


def test_spread_too_high():
    decision = analyze(
        long_event(), long_candles(), Quote(1441, 10150, 10190), 1441
    )
    assert decision.status == "REJECTED"
    assert decision.reason == "SPREAD_TOO_HIGH"
    assert decision.metrics.spread_pct is not None
    assert decision.metrics.spread_pct > 0.04
    assert decision.metrics.atr_pct == pytest.approx(0.5)
    assert decision.metrics.atr == pytest.approx(50)


def test_spread_boundary_004_allowed_but_above_rejected():
    allowed = analyze(
        long_event(), long_candles(), Quote(1441, 10160, 10164), 1441
    )
    assert allowed.status == "SIGNAL"
    rejected = analyze(
        long_event(), long_candles(), Quote(1441, 10160, 10165), 1441
    )
    assert rejected.status == "REJECTED"
    assert rejected.reason == "SPREAD_TOO_HIGH"


def test_metrics_on_low_relative_volume():
    candles = long_candles()
    candles[21] = Candle(1320, 10000, 10180, 9990, 10150, 1500)
    decision = analyze(long_event(), candles, long_quote(), 1441)
    assert decision.status == "REJECTED"
    assert decision.reason == "LOW_RELATIVE_VOLUME"
    metrics = decision.metrics
    assert isinstance(metrics, EvalMetrics)
    assert metrics.atr_pct == pytest.approx(0.5)
    assert metrics.rvol == pytest.approx(1.5)
    assert metrics.impulse_atr == pytest.approx(3.0)
    assert metrics.spread_pct is not None
    assert metrics.pullback_candles == 1


def test_metrics_on_pullback_out_of_range():
    candles = long_candles()
    candles[22] = Candle(1380, 10140, 10148, 10125, 10130, 1200)
    decision = analyze(long_event(), candles, long_quote(), 1441)
    assert decision.status == "REJECTED"
    assert decision.reason == "PULLBACK_OUT_OF_RANGE"
    metrics = decision.metrics
    assert metrics.atr_pct is not None
    assert metrics.rvol is not None
    assert metrics.impulse_atr is not None
    assert metrics.pullback_ratio == pytest.approx(25 / 150)
    assert metrics.spread_pct is not None
    assert metrics.pullback_candles == 1
    assert metrics.score == 70
    assert metrics.grade == "B"


def test_metrics_on_no_confirmation():
    candles = long_candles()
    candles[23] = Candle(1440, 10120, 10170, 10115, 10140, 1800)
    decision = analyze(long_event(), candles, long_quote(), 1441)
    assert decision.status == "REJECTED"
    assert decision.reason == "NO_CONFIRMATION"
    metrics = decision.metrics
    assert metrics.atr_pct is not None
    assert metrics.rvol is not None
    assert metrics.impulse_atr is not None
    assert metrics.pullback_ratio is not None
    assert metrics.spread_pct is not None
    assert metrics.pullback_candles == 1
    assert metrics.score == 75
    assert metrics.grade == "B"


def test_stale_quote():
    assert reject_reason(long_candles(), quote=long_quote(), now=1450) == "STALE_QUOTE"


def test_invalid_quote_time():
    assert reject_reason(long_candles(), quote=Quote(1439, 10160, 10162)) == "INVALID_QUOTE_TIME"
    assert reject_reason(long_candles(), quote=Quote(1442, 10160, 10162)) == "INVALID_QUOTE_TIME"


def test_signal_expired():
    assert reject_reason(long_candles(), quote=Quote(1460, 10160, 10162), now=1460) == "SIGNAL_EXPIRED"


def test_future_candle():
    assert reject_reason(long_candles(), quote=Quote(1439, 10160, 10162), now=1439) == "FUTURE_CANDLE"


def test_target_too_far():
    assert (
        reject_reason(long_candles(), config=Config(tp2_r=4.0))
        == "TARGET_TOO_FAR"
    )


def test_target_too_far_strong_impulse_uses_r_i_and_ignores_old_atr_cap():
    # 5 ATR impulse from a narrow base: TP2 = 277 ticks > old 5.0 * ATR (250),
    # but <= 1.65 * R_I (462), so it must pass.
    candles = history() + [
        Candle(1320, 10000, 10270, 9990, 10250, 3000),
        Candle(1380, 10240, 10245, 10150, 10190, 1200),
        Candle(1440, 10220, 10290, 10215, 10270, 1800),
    ]
    decision = analyze(
        long_event(),
        candles,
        Quote(1441, 10270, 10272),
        1441,
        Config(max_impulse_atr=5.5),
    )
    assert decision.status == "SIGNAL"
    assert decision.signal is not None
    assert decision.signal.take_profit - decision.signal.entry == 277
    assert decision.signal.take_profit - decision.signal.entry > 5 * 50
    assert decision.signal.impulse_atr == pytest.approx(5.0)


def test_entry_too_far():
    # LONG entry 10199 vs confirmation close 10160 -> deviation 0.38% > 0.25%.
    assert reject_reason(long_candles(), quote=Quote(1441, 10195, 10196)) == "ENTRY_TOO_FAR"


def test_stop_out_of_range_too_narrow():
    # ATR% = 0.05% at price 100000; stop distance is only ~0.11% (< 0.45%).
    candles = shift_candles(long_candles(), 90000)
    assert (
        reject_reason(
            candles,
            quote=Quote(1441, 10160 + 90000, 10162 + 90000),
        )
        == "STOP_OUT_OF_RANGE"
    )


def test_stop_out_of_range_too_wide():
    # At price 2400 the same 88-tick stop is ~3.43% (> 3.20% cap).
    candles = shift_candles(long_candles(), -7600)
    assert (
        reject_reason(
            candles,
            quote=Quote(1441, 10160 - 7600 + 1, 10162 - 7600),
        )
        == "STOP_OUT_OF_RANGE"
    )


def test_volatile_altcoin_with_atr_1_4_and_stop_2_2_passes():
    candles = history(h=10070, l=9930) + [
        Candle(1320, 10000, 10400, 9990, 10385, 3000),
        Candle(1380, 10360, 10365, 10177, 10320, 1200),
        Candle(1440, 10320, 10415, 10310, 10390, 1800),
    ]
    decision = analyze(
        long_event(), candles, Quote(1441, 10388, 10390), 1441
    )
    assert decision.status == "SIGNAL"
    assert decision.signal is not None
    assert decision.signal.atr_pct == pytest.approx(1.40)
    assert decision.signal.stop_pct == pytest.approx(2.2, abs=0.05)
    assert decision.signal.pullback_candles == 1


# ---------------------------------------------------------------------------
# v1.2.1 microstructure / friction / confirmation / grades / lot cascade
# ---------------------------------------------------------------------------


def test_ceil_bps_ticks_integer_rounding():
    assert ceil_bps_ticks(0, 5.0) == 0
    assert ceil_bps_ticks(10000, 0.0) == 0
    assert ceil_bps_ticks(10000, 2.0) == 2
    assert ceil_bps_ticks(10001, 2.0) == 3
    assert ceil_bps_ticks(10000, 18.0) == 18
    assert ceil_bps_ticks(10000, 7.0) == 7


def test_compute_entry_and_friction_split_costs():
    long_f = compute_entry_and_friction(
        "LONG", 10059, 10061, 0.04, 5.0, 2.0, 2.0, 8.0
    )
    assert long_f["ok"] is True
    assert long_f["spread_ticks"] == 2
    assert long_f["slip_entry_ticks"] == 3
    assert long_f["entry_ticks"] == 10064
    assert long_f["cost_stop_ticks"] == 19  # 18 bps of 10064, ceiled
    assert long_f["cost_tp_ticks"] == 8  # 7 bps of 10064, ceiled
    assert long_f["total_friction_ticks"] == 2 + 3 + 19

    short_f = compute_entry_and_friction(
        "SHORT", 9939, 9941, 0.04, 5.0, 2.0, 2.0, 8.0
    )
    assert short_f["ok"] is True
    assert short_f["slip_entry_ticks"] == 2
    assert short_f["entry_ticks"] == 9937
    assert short_f["cost_stop_ticks"] == 18
    assert short_f["cost_tp_ticks"] == 7
    assert short_f["total_friction_ticks"] == 2 + 2 + 18

    too_wide = compute_entry_and_friction(
        "LONG", 10000, 10010, 0.04, 5.0, 2.0, 2.0, 8.0
    )
    assert too_wide["ok"] is False
    assert too_wide["reject_reason"] == "SPREAD_TOO_HIGH"
    with pytest.raises(ValueError):
        compute_entry_and_friction("LONG", 0, 10, 0.04, 5.0, 2.0, 2.0, 8.0)


def test_stop_dominated_by_friction_and_normal_stop_pass():
    # Wide 0.04% spread, D = 48 ticks (~0.47%): 2.2 * Friction (58 ticks) > D.
    config = Config(max_entry_deviation_pct=1.0)
    rejected = analyze(
        long_event(),
        long_candles(),
        Quote(1441, 10116, 10120),
        1441,
        config,
    )
    assert rejected.status == "REJECTED"
    assert rejected.reason == "STOP_DOMINATED_BY_FRICTION"
    assert rejected.metrics.score == 75
    assert rejected.metrics.grade == "B"

    # Normal narrow spread and D = 56 ticks (~0.55%): Friction passes.
    accepted = analyze(
        long_event(),
        long_candles(),
        Quote(1441, 10127, 10128),
        1441,
        config,
    )
    assert accepted.status == "SIGNAL"
    assert accepted.signal is not None
    assert accepted.signal.stop_pct == pytest.approx(0.55, abs=0.02)
    assert accepted.signal.stop_loss == 10075


def test_confirmation_k1_high_inertial_wick_does_not_block():
    impulse = Candle(1320, 10000, 10180, 9990, 10150, 3000)
    # P1.high is +0.8 ATR above I.close (10190 vs 10150).
    pullback = [Candle(1380, 10145, 10190, 10080, 10120, 1200)]
    confirm = Candle(1440, 10120, 10170, 10115, 10160, 1800)
    result = check_confirmation_candle(
        "LONG", impulse, pullback, confirm, atr_ticks=50, sl_buffer_ticks=5
    )
    assert result["ok"] is True
    assert result["sl_ticks"] == 10075

    candles = long_candles()
    candles[22] = pullback[0]
    decision = analyze(long_event(), candles, long_quote(), 1441)
    assert decision.status == "SIGNAL"
    assert decision.signal is not None
    assert decision.signal.stop_loss == 10075


def test_confirmation_micro_sweep_uses_c_low_for_stop():
    impulse = Candle(1320, 10000, 10180, 9990, 10150, 3000)
    pullback = [Candle(1380, 10145, 10148, 10080, 10120, 1200)]
    # Wick sweeps 10 ticks below P1.low; body stays inside the structure.
    confirm = Candle(1440, 10120, 10170, 10070, 10160, 1800)
    result = check_confirmation_candle(
        "LONG", impulse, pullback, confirm, atr_ticks=50, sl_buffer_ticks=5
    )
    assert result["ok"] is True
    assert result["micro_swept"] is True
    assert result["structure_extreme_ticks"] == 10070
    assert result["sl_ticks"] == 10065

    candles = long_candles()
    candles[23] = confirm
    decision = analyze(long_event(), candles, long_quote(), 1441)
    assert decision.status == "SIGNAL"
    assert decision.signal is not None
    assert decision.signal.stop_loss == 10065


def test_confirmation_bad_clv_rejected():
    impulse = Candle(1320, 10000, 10180, 9990, 10150, 3000)
    pullback = [Candle(1380, 10145, 10148, 10080, 10120, 1200)]
    # Long upper wick: CLV = 45 / 95 = 0.47 < 0.60.
    confirm = Candle(1440, 10120, 10210, 10115, 10160, 1800)
    result = check_confirmation_candle(
        "LONG", impulse, pullback, confirm, atr_ticks=50, sl_buffer_ticks=5
    )
    assert result == {"ok": False, "reject_reason": "NO_CONFIRMATION"}

    candles = long_candles()
    candles[23] = confirm
    assert reject_reason(candles) == "NO_CONFIRMATION"


def test_grade_c_score_kept_and_rejected():
    candles = history() + [
        Candle(1320, 10000, 10180, 9990, 10150, 2500),  # rvol 2.5 -> no +5
        Candle(1380, 10145, 10148, 10113, 10120, 1200),  # ratio ~0.247 -> no +5
        Candle(1440, 10120, 10170, 10115, 10160, 1800),
    ]
    decision = analyze(long_event(), candles, long_quote(), 1441)
    assert decision.status == "REJECTED"
    assert decision.reason == "SCORE_BELOW_MIN_EXECUTION"
    assert decision.signal is None
    assert decision.score == 65
    assert decision.grade == "C"
    assert decision.metrics.score == 65
    assert decision.metrics.grade == "C"


def test_grade_a_and_a_plus_risk_profiles():
    decision_a = analyze(
        long_event(),
        long_candles(),
        long_quote(),
        1441,
        extra_features={"taker_confirmed": True},
    )
    assert decision_a.status == "SIGNAL"
    assert decision_a.signal is not None
    assert decision_a.signal.score == 85
    assert decision_a.signal.grade == "A"
    assert decision_a.signal.risk_pct == pytest.approx(0.35)
    assert decision_a.signal.risk_profile == "3_LEG_50_25_25"
    assert decision_a.signal.tp1_fraction == pytest.approx(0.50)

    decision_a_plus = analyze(
        long_event(),
        long_candles(),
        long_quote(),
        1441,
        extra_features={"taker_confirmed": True, "obi_confirmed": True},
    )
    assert decision_a_plus.status == "SIGNAL"
    assert decision_a_plus.signal is not None
    assert decision_a_plus.signal.score == 90
    assert decision_a_plus.signal.grade == "A+"
    assert decision_a_plus.signal.risk_pct == pytest.approx(0.40)
    assert decision_a_plus.signal.risk_profile == "3_LEG_50_25_25"


def test_allocate_leg_steps_grade_b_and_a():
    expected_b = {
        1: (1, 0, 0, True),
        2: (1, 1, 0, False),
        3: (2, 1, 0, False),
        4: (3, 1, 0, False),
        8: (6, 2, 0, False),
    }
    expected_a = {
        1: (1, 0, 0, True),
        2: (1, 1, 0, True),
        3: (2, 1, 0, True),
        4: (2, 1, 1, False),
        8: (4, 2, 2, False),
    }
    for total, expected in expected_b.items():
        assert allocate_leg_steps(total, 1, False) == expected
    for total, expected in expected_a.items():
        assert allocate_leg_steps(total, 1, True) == expected
    assert allocate_leg_steps(0, 1, True) == (0, 0, 0, True)
    assert allocate_leg_steps(1, 2, False) == (0, 0, 0, True)


def test_trade_plan_flags_saved_on_decision_and_signal():
    # Grade B target risk = 0.20% * 1000 = $2.00; risk/unit = (90+19)*0.01 = $1.09.
    # qty_step=1 -> 1 step ($1.09 actual): both distortion and split degradation fire.
    decision = analyze(
        long_event(),
        long_candles(),
        long_quote(),
        1441,
        lot_spec=LotSpec(
            equity_usd=1000.0, tick_size=0.01, qty_step=1.0, min_qty=1.0
        ),
    )
    assert decision.status == "SIGNAL"
    assert decision.plan is not None
    assert decision.plan.total_steps == 1
    assert decision.plan.tp1_steps == 1
    assert decision.plan.lot_split_degraded is True
    assert decision.plan.lot_step_distortion is True
    assert decision.signal is not None
    assert decision.signal.tp1_steps == 1
    assert decision.signal.lot_split_degraded is True
    assert decision.signal.lot_step_distortion is True

    # Grade A target risk = $3.50; 3 steps of $1.09 = $3.27 -> distortion < 25%.
    decision_a = analyze(
        long_event(),
        long_candles(),
        long_quote(),
        1441,
        extra_features={"taker_confirmed": True},
        lot_spec=LotSpec(
            equity_usd=1000.0, tick_size=0.01, qty_step=1.0, min_qty=1.0
        ),
    )
    assert decision_a.status == "SIGNAL"
    assert decision_a.plan is not None
    assert decision_a.plan.total_steps == 3
    assert decision_a.plan.risk_profile == "3_LEG_50_25_25"
    assert decision_a.plan.lot_split_degraded is True
    assert decision_a.plan.lot_step_distortion is False

    plan = build_trade_plan(
        grade="B",
        equity_usd=1000.0,
        entry_ticks=10165,
        stop_ticks=90,
        cost_stop_ticks=19,
        tick_size=0.01,
        qty_step=1.0,
        min_qty=1.0,
    )
    assert plan.tp1_steps + plan.tp2_steps + plan.runner_steps == plan.total_steps


def test_exit_stage_monotonic_long_transitions():
    long_signal = analyze(long_event(), long_candles(), long_quote(), 1441).signal
    assert long_signal is not None
    entry = long_signal.entry
    d_ticks = entry - long_signal.stop_loss
    state = ExitState(
        stage=ExitStage.STAGE_0_INIT,
        sl_ticks=long_signal.stop_loss,
        sl_active_since_ms=0,
    )
    state = advance_exit_stage(
        state,
        side="LONG",
        event="TP1_FILLED",
        event_ts_ms=1000,
        entry_ticks=entry,
        d_ticks=d_ticks,
        cost_stop_ticks=long_signal.cost_stop_ticks,
        stage1_sl_retain_d_ratio=0.35,
    )
    assert state.stage is ExitStage.STAGE_1_TP1
    assert state.sl_ticks == 10134
    assert state.sl_ticks > long_signal.stop_loss
    assert state.sl_active_since_ms == 1000

    state = advance_exit_stage(
        state,
        side="LONG",
        event="BE_TRIGGER",
        event_ts_ms=2000,
        entry_ticks=entry,
        d_ticks=d_ticks,
        cost_stop_ticks=long_signal.cost_stop_ticks,
    )
    assert state.stage is ExitStage.STAGE_2_BE
    assert state.sl_ticks == 10184
    assert state.sl_active_since_ms == 2000

    state = advance_exit_stage(
        state,
        side="LONG",
        event="TP2_FILLED",
        event_ts_ms=3000,
        entry_ticks=entry,
        d_ticks=d_ticks,
        cost_stop_ticks=long_signal.cost_stop_ticks,
        runner_steps=1,
    )
    assert state.stage is ExitStage.STAGE_3_RUNNER
    assert state.sl_ticks == 10184
    assert state.sl_active_since_ms == 2000  # stop unchanged -> timestamp kept

    c_prev1 = Candle(1, 10200, 10260, 10250, 10255, 1)
    c_prev2 = Candle(2, 10200, 10250, 10240, 10245, 1)
    state = advance_exit_stage(
        state,
        side="LONG",
        event="TRAIL_UPDATE",
        event_ts_ms=4000,
        entry_ticks=entry,
        d_ticks=d_ticks,
        cost_stop_ticks=long_signal.cost_stop_ticks,
        trail_buffer_ticks=5,
        c_prev1=c_prev1,
        c_prev2=c_prev2,
        current_bid_ticks=10300,
    )
    assert state.stage is ExitStage.STAGE_3_RUNNER
    assert state.sl_ticks == 10235  # min(lows) - buffer
    assert state.sl_active_since_ms == 4000

    # A lower structural trail candidate must not move the stop backwards.
    worse = advance_exit_stage(
        state,
        side="LONG",
        event="TRAIL_UPDATE",
        event_ts_ms=5000,
        entry_ticks=entry,
        d_ticks=d_ticks,
        cost_stop_ticks=long_signal.cost_stop_ticks,
        trail_buffer_ticks=5,
        c_prev1=Candle(3, 10200, 10220, 10195, 10200, 1),
        c_prev2=Candle(4, 10200, 10225, 10200, 10210, 1),
        current_bid_ticks=10300,
    )
    assert worse.sl_ticks == 10235
    assert worse.sl_active_since_ms == 4000

    # Candidate above the current bid is not tradable and is ignored.
    skipped = advance_exit_stage(
        state,
        side="LONG",
        event="TRAIL_UPDATE",
        event_ts_ms=6000,
        entry_ticks=entry,
        d_ticks=d_ticks,
        cost_stop_ticks=long_signal.cost_stop_ticks,
        trail_buffer_ticks=5,
        c_prev1=c_prev1,
        c_prev2=c_prev2,
        current_bid_ticks=10230,
    )
    assert skipped.sl_ticks == 10235
    assert skipped.sl_active_since_ms == 4000


def test_exit_stage_monotonic_short_and_no_runner_degradation():
    short_signal = analyze(short_event(), short_candles(), short_quote(), 1441).signal
    assert short_signal is not None
    entry = short_signal.entry
    d_ticks = short_signal.stop_loss - entry
    state = ExitState(
        stage=ExitStage.STAGE_0_INIT,
        sl_ticks=short_signal.stop_loss,
        sl_active_since_ms=0,
    )
    state = advance_exit_stage(
        state,
        side="SHORT",
        event="TP1",
        event_ts_ms=1000,
        entry_ticks=entry,
        d_ticks=d_ticks,
        cost_stop_ticks=short_signal.cost_stop_ticks,
    )
    assert state.stage is ExitStage.STAGE_1_TP1
    assert state.sl_ticks == 9867
    assert state.sl_ticks < short_signal.stop_loss

    state = advance_exit_stage(
        state,
        side="SHORT",
        event="BE_TRIGGER",
        event_ts_ms=2000,
        entry_ticks=entry,
        d_ticks=d_ticks,
        cost_stop_ticks=short_signal.cost_stop_ticks,
    )
    assert state.stage is ExitStage.STAGE_2_BE
    assert state.sl_ticks == 9818

    # No runner leaves the stage at BE after TP2.
    no_runner = advance_exit_stage(
        state,
        side="SHORT",
        event="TP2_FILLED",
        event_ts_ms=3000,
        entry_ticks=entry,
        d_ticks=d_ticks,
        cost_stop_ticks=short_signal.cost_stop_ticks,
        runner_steps=0,
    )
    assert no_runner.stage is ExitStage.STAGE_2_BE
    assert no_runner.sl_ticks == 9818

    state = advance_exit_stage(
        state,
        side="SHORT",
        event="TP2_FILLED",
        event_ts_ms=3000,
        entry_ticks=entry,
        d_ticks=d_ticks,
        cost_stop_ticks=short_signal.cost_stop_ticks,
        runner_steps=1,
    )
    assert state.stage is ExitStage.STAGE_3_RUNNER
    state = advance_exit_stage(
        state,
        side="SHORT",
        event="TRAIL",
        event_ts_ms=4000,
        entry_ticks=entry,
        d_ticks=d_ticks,
        cost_stop_ticks=short_signal.cost_stop_ticks,
        trail_buffer_ticks=5,
        c_prev1=Candle(1, 9750, 9750, 9740, 9745, 1),
        c_prev2=Candle(2, 9740, 9745, 9730, 9735, 1),
        current_ask_ticks=9700,
    )
    assert state.sl_ticks == 9755  # max(highs) + buffer
    # Worse (higher) candidate cannot move SHORT stop backwards.
    worse = advance_exit_stage(
        state,
        side="SHORT",
        event="TRAIL",
        event_ts_ms=5000,
        entry_ticks=entry,
        d_ticks=d_ticks,
        cost_stop_ticks=short_signal.cost_stop_ticks,
        trail_buffer_ticks=5,
        c_prev1=Candle(3, 9800, 9800, 9790, 9795, 1),
        c_prev2=Candle(4, 9790, 9795, 9780, 9785, 1),
        current_ask_ticks=9700,
    )
    assert worse.sl_ticks == 9755
    assert worse.sl_active_since_ms == 4000


def test_monotonic_stop_helper():
    assert monotonic_stop_ticks("LONG", 100, 90) == 100
    assert monotonic_stop_ticks("LONG", 100, 110) == 110
    assert monotonic_stop_ticks("SHORT", 100, 110) == 100
    assert monotonic_stop_ticks("SHORT", 100, 90) == 90
    with pytest.raises(ValueError):
        monotonic_stop_ticks("UP", 100, 90)


# ---------------------------------------------------------------------------
# Exits and PnL
# ---------------------------------------------------------------------------


def reference_signals() -> tuple[Signal, Signal]:
    long_signal = analyze(long_event(), long_candles(), long_quote(), 1441).signal
    short_signal = analyze(short_event(), short_candles(), short_quote(), 1441).signal
    assert long_signal is not None and short_signal is not None
    return long_signal, short_signal


def test_check_exit_long():
    long_signal, _ = reference_signals()
    opened_ts = 1441

    result = check_exit(long_signal, Quote(1500, 10370, 10372), opened_ts)
    assert result == ExitResult(status="TAKE_PROFIT", exit_price=10368)

    result = check_exit(long_signal, Quote(1500, 10075, 10077), opened_ts)
    assert result == ExitResult(status="STOP_LOSS", exit_price=10073)

    result = check_exit(long_signal, Quote(opened_ts + 600, 10180, 10182), opened_ts)
    assert result == ExitResult(status="TIMEOUT", exit_price=10178)

    result = check_exit(long_signal, Quote(1450, 10180, 10182), opened_ts)
    assert result == ExitResult(status="ACTIVE")
    assert result.exit_price is None


def test_check_exit_short():
    _, short_signal = reference_signals()
    opened_ts = 1441

    result = check_exit(short_signal, Quote(1500, 9634, 9636), opened_ts)
    assert result == ExitResult(status="TAKE_PROFIT", exit_price=9638)

    result = check_exit(short_signal, Quote(1500, 9925, 9926), opened_ts)
    assert result == ExitResult(status="STOP_LOSS", exit_price=9927)

    result = check_exit(short_signal, Quote(opened_ts + 600, 9800, 9802), opened_ts)
    assert result == ExitResult(status="TIMEOUT", exit_price=9804)

    result = check_exit(short_signal, Quote(1450, 9800, 9802), opened_ts)
    assert result == ExitResult(status="ACTIVE")


def test_check_exit_tp1_partial_long():
    long_signal, _ = reference_signals()
    opened_ts = 1441
    result = check_exit(long_signal, Quote(1500, 10282, 10284), opened_ts)
    assert result == ExitResult(status="TP1_PARTIAL", exit_price=10280)

    # A gap straight through TP2 still reports the final target.
    result = check_exit(long_signal, Quote(1500, 10375, 10377), opened_ts)
    assert result == ExitResult(status="TAKE_PROFIT", exit_price=10368)


def test_check_exit_tp1_partial_short():
    _, short_signal = reference_signals()
    opened_ts = 1441
    result = check_exit(short_signal, Quote(1500, 9720, 9722), opened_ts)
    assert result == ExitResult(status="TP1_PARTIAL", exit_price=9724)

    result = check_exit(short_signal, Quote(1500, 9818, 9819), opened_ts, tp1_hit=True)
    assert result == ExitResult(status="BREAKEVEN_STOP", exit_price=9820)


def test_tp1_partial_then_breakeven_stop_blended_pnl():
    long_signal, _ = reference_signals()
    opened_ts = 1441
    quantity = 5.0

    tp1_result = check_exit(long_signal, Quote(1500, 10282, 10284), opened_ts)
    assert tp1_result == ExitResult(status="TP1_PARTIAL", exit_price=10280)
    be_result = check_exit(
        long_signal, Quote(1501, 10184, 10186), opened_ts, tp1_hit=True
    )
    assert be_result == ExitResult(status="BREAKEVEN_STOP", exit_price=10182)

    blended = calculate_blended_pnl(
        long_signal,
        tp1_exit_price=tp1_result.exit_price,
        final_exit_price=be_result.exit_price,
        quantity=quantity,
        tick_size=TICK,
        fee_bps_per_side=5,
    )
    risk_currency = (
        abs(long_signal.entry - long_signal.stop_loss) + long_signal.cost_ticks
    ) * TICK * quantity
    assert blended > 0
    assert blended / risk_currency == pytest.approx(0.69, rel=0.05)


def test_tp1_partial_then_take_profit_blended_pnl():
    long_signal, _ = reference_signals()
    opened_ts = 1441
    quantity = 5.0

    tp1_result = check_exit(long_signal, Quote(1500, 10282, 10284), opened_ts)
    assert tp1_result == ExitResult(status="TP1_PARTIAL", exit_price=10280)
    tp2_result = check_exit(
        long_signal, Quote(1501, 10370, 10372), opened_ts, tp1_hit=True
    )
    assert tp2_result == ExitResult(status="TAKE_PROFIT", exit_price=10368)

    blended = calculate_blended_pnl(
        long_signal,
        tp1_exit_price=tp1_result.exit_price,
        final_exit_price=tp2_result.exit_price,
        quantity=quantity,
        tick_size=TICK,
        fee_bps_per_side=5,
    )
    risk_currency = (
        abs(long_signal.entry - long_signal.stop_loss) + long_signal.cost_ticks
    ) * TICK * quantity
    assert blended / risk_currency == pytest.approx(1.20, rel=0.05)

    # Without a TP1 fill the helper is identical to the plain net PnL.
    assert calculate_blended_pnl(
        long_signal,
        tp1_exit_price=None,
        final_exit_price=10368,
        quantity=quantity,
        tick_size=TICK,
        fee_bps_per_side=5,
    ) == pytest.approx(
        calculate_net_pnl(
            long_signal, 10368, quantity=quantity, tick_size=TICK, fee_bps_per_side=5
        )
    )


def test_calculate_net_pnl():
    long_signal, _ = reference_signals()
    tp_pnl = calculate_net_pnl(
        long_signal, 10368, quantity=5, tick_size=TICK, fee_bps_per_side=5
    )
    sl_pnl = calculate_net_pnl(
        long_signal, 10073, quantity=5, tick_size=TICK, fee_bps_per_side=5
    )
    assert tp_pnl == pytest.approx(9.636675)
    assert sl_pnl == pytest.approx(-5.10595)

    # check_exit already returns the actual fill: no double tick deduction.
    tp_exit = check_exit(long_signal, Quote(1500, 10370, 10372), 1441)
    sl_exit = check_exit(long_signal, Quote(1500, 10075, 10077), 1441)
    assert tp_exit.exit_price == 10368
    assert sl_exit.exit_price == 10073
    assert calculate_net_pnl(
        long_signal, tp_exit.exit_price, quantity=5, tick_size=TICK, fee_bps_per_side=5
    ) == pytest.approx(9.636675)
    assert calculate_net_pnl(
        long_signal, sl_exit.exit_price, quantity=5, tick_size=TICK, fee_bps_per_side=5
    ) == pytest.approx(-5.10595)


# ---------------------------------------------------------------------------
# Utilities and scoring
# ---------------------------------------------------------------------------


def test_price_tick_conversions():
    assert price_to_ticks("100.00", "0.01") == 10000
    assert price_to_ticks(100.005, 0.01) == 10001  # ROUND_HALF_UP
    assert price_to_ticks(Decimal("101.51"), Decimal("0.01")) == 10151
    assert ticks_to_price(10000, "0.01") == Decimal("100.00")
    assert ticks_to_price(10151, 0.01) == Decimal("101.51")
    with pytest.raises(ValueError):
        price_to_ticks(0, 0.01)
    with pytest.raises(ValueError):
        price_to_ticks(100, 0)
    with pytest.raises(ValueError):
        ticks_to_price(100, 0)


def test_open_ms_to_close_sec():
    assert open_ms_to_close_sec(1_320_000) == 1380
    assert open_ms_to_close_sec(60_000, 60) == 120
    assert open_ms_to_close_sec(60_000, 300) == 360


def test_normalize_direction():
    assert normalize_direction("PUMP") == "LONG"
    assert normalize_direction("DUMP") == "SHORT"
    assert normalize_direction("VOLUME_SURGE") == "UNKNOWN"
    assert normalize_direction(None, "PUMP") == "LONG"
    assert normalize_direction(None, "DUMP") == "SHORT"
    assert normalize_direction(None, "VOLUME_SURGE") == "UNKNOWN"
    assert normalize_direction("LONG") == "LONG"
    assert normalize_direction("UP") == "LONG"
    assert normalize_direction("BUY") == "LONG"
    assert normalize_direction("SHORT") == "SHORT"
    assert normalize_direction("DOWN") == "SHORT"
    assert normalize_direction("SELL") == "SHORT"
    assert normalize_direction("neutral") == "UNKNOWN"
    assert normalize_direction("") == "UNKNOWN"


def test_calculate_score_full_coverage():
    result = calculate_score(
        3.0,
        2.5,
        0.40,
        {
            "taker_confirmed": True,
            "obi_confirmed": True,
            "cross_exchange_confirmed": True,
            "oi_confirmed": True,
        },
    )
    assert result.score == 100
    assert result.grade == "A+"
    assert result.data_coverage == 1.0
    assert all(value is True for value in result.details.values())


def test_calculate_score_grades_and_coverage():
    base = calculate_score(1.0, 1.0, 0.10)
    assert base.score == 60
    assert base.grade == "C"
    assert base.data_coverage == pytest.approx(0.4286)
    assert base.details["taker_confirmed"] is None

    b_result = calculate_score(1.0, 1.0, 0.10, {"taker_confirmed": True})
    assert b_result.score == 70
    assert b_result.grade == "B"
    assert b_result.data_coverage == pytest.approx(4 / 7, abs=1e-4)

    a_result = calculate_score(
        3.0,
        2.5,
        0.40,
        {"cross_exchange_confirmed": True, "oi_confirmed": True},
    )
    assert a_result.score == 85
    assert a_result.grade == "A"
    assert a_result.data_coverage == pytest.approx(5 / 7, abs=1e-4)

    a_plus = calculate_score(
        3.0,
        2.5,
        0.40,
        {"taker_confirmed": True, "obi_confirmed": True},
    )
    assert a_plus.score == 90
    assert a_plus.grade == "A+"

    rejected = calculate_score(
        3.0,
        2.5,
        0.40,
        {"taker_confirmed": False, "obi_confirmed": None},
    )
    assert rejected.score == 75
    assert rejected.grade == "B"
    assert rejected.details["taker_confirmed"] is False
    assert rejected.details["obi_confirmed"] is None
    assert rejected.data_coverage == pytest.approx(4 / 7, abs=1e-4)


def test_decimal_spread_threshold_boundaries_preserve_raw_precision():
    too_wide = analyze(
        long_event(),
        long_candles(),
        Quote(1441, 10160, 10164, spread_pct_raw=Decimal("0.0437")),
        1441,
    )
    assert too_wide.status == "REJECTED"
    assert too_wide.reason == "SPREAD_TOO_HIGH"
    assert too_wide.metrics.spread_pct == pytest.approx(0.0437)
    assert too_wide.metrics.spread_pct_raw == pytest.approx(0.0437)

    boundary = analyze(
        long_event(),
        long_candles(),
        Quote(1441, 10160, 10164, spread_pct_raw=Decimal("0.0400")),
        1441,
    )
    assert boundary.status == "SIGNAL"
    assert boundary.metrics.spread_pct_raw == pytest.approx(0.0400)

    thin = analyze(
        long_event(),
        long_candles(),
        Quote(1441, 10160, 10162, spread_pct_raw=Decimal("0.0032")),
        1441,
    )
    assert thin.status == "SIGNAL"
    assert thin.metrics.spread_pct_raw == pytest.approx(0.0032)
    assert thin.signal is not None
    assert thin.signal.spread_pct_raw == pytest.approx(0.0032)

    friction_too_wide = compute_entry_and_friction(
        "LONG", 10000, 10004, 0.04, 5.0, 2.0, 2.0, 8.0,
        spread_pct_raw=Decimal("0.0437"),
    )
    assert friction_too_wide["ok"] is False
    assert friction_too_wide["reject_reason"] == "SPREAD_TOO_HIGH"
    friction_boundary = compute_entry_and_friction(
        "LONG", 10000, 10004, 0.04, 5.0, 2.0, 2.0, 8.0,
        spread_pct_raw=Decimal("0.0400"),
    )
    assert friction_boundary["ok"] is True


def test_locked_and_crossed_quotes_are_invalid_quote():
    locked = analyze(
        long_event(), long_candles(), Quote(1441, 10160, 10160), 1441
    )
    assert (locked.status, locked.reason) == ("REJECTED", "INVALID_QUOTE")
    crossed = analyze(
        long_event(), long_candles(), Quote(1441, 10162, 10160), 1441
    )
    assert (crossed.status, crossed.reason) == ("REJECTED", "INVALID_QUOTE")
    raw_locked = analyze(
        long_event(),
        long_candles(),
        Quote(
            1441, 10160, 10162,
            bid_raw=Decimal("101.60"), ask_raw=Decimal("101.60"),
        ),
        1441,
    )
    assert (raw_locked.status, raw_locked.reason) == ("REJECTED", "INVALID_QUOTE")
    raw_crossed = analyze(
        long_event(),
        long_candles(),
        Quote(
            1441, 10160, 10162,
            bid_raw=Decimal("101.62"), ask_raw=Decimal("101.60"),
        ),
        1441,
    )
    assert (raw_crossed.status, raw_crossed.reason) == ("REJECTED", "INVALID_QUOTE")
    with pytest.raises(ValueError):
        compute_entry_and_friction("LONG", 10000, 10000, 0.04, 5.0, 2.0, 2.0, 8.0)
