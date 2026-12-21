from __future__ import annotations

from dataclasses import replace
from decimal import Decimal
import random

import pytest

from backend.apc import (
    APCCandidateRecord,
    Candle,
    CandidateState,
    Config,
    Event,
    LifecycleConfig,
    RawCandle,
    SynchronizedQuoteResult,
    VenueExecutionCandidate,
    VenueQuoteSnapshot,
    advance_candidate_on_candles,
    build_impulse_hypotheses,
    check_irreversible_pullback_break,
    classify_execution_retry,
    compute_config_hash,
    evaluate_structural_setup_on_close,
    evaluate_venue_execution,
    get_confirmation_close_ts,
    is_event_registration_eligible,
    select_best_execution_venue,
    validate_impulse_on_close,
)
from backend.apc.market_data import ContractMeta

T_1200 = 12 * 3600  # 12:00:00
I1 = T_1200 + 60  # 12:01:00 (impulse close)
P1_TS = T_1200 + 120  # 12:02:00
C1_TS = T_1200 + 180  # 12:03:00
C2_TS = T_1200 + 240  # 12:04:00
C3_TS = T_1200 + 300  # 12:05:00
EVENT_TS = T_1200 + 30  # 12:00:30 inside the impulse candle


def _flat(ts: int, *, vol: float = 1000.0) -> RawCandle:
    return RawCandle(
        ts=ts,
        open=Decimal("100.00"),
        high=Decimal("100.25"),
        low=Decimal("99.75"),
        close=Decimal("100.00"),
        volume=vol,
    )


def _history(end_ts: int, n: int = 21, *, vol: float = 1000.0) -> list[RawCandle]:
    return [_flat(end_ts - 60 * (n - 1 - i), vol=vol) for i in range(n)]


def _impulse_long(ts: int = I1) -> RawCandle:
    return RawCandle(
        ts=ts,
        open=Decimal("100.00"),
        high=Decimal("101.80"),
        low=Decimal("99.90"),
        close=Decimal("101.50"),
        volume=3000.0,
    )


def _pullback1(ts: int = P1_TS) -> RawCandle:
    return RawCandle(
        ts=ts,
        open=Decimal("101.45"),
        high=Decimal("101.48"),
        low=Decimal("100.80"),
        close=Decimal("101.20"),
        volume=1200.0,
    )


def _confirm_ok(ts: int = C1_TS, *, vol: float = 1800.0) -> RawCandle:
    return RawCandle(
        ts=ts,
        open=Decimal("101.20"),
        high=Decimal("101.70"),
        low=Decimal("101.15"),
        close=Decimal("101.60"),
        volume=vol,
    )


def _pullback2_failed_confirm(ts: int = C1_TS) -> RawCandle:
    # Second pullback candle for k=2 (also fails as the k=1 confirmation).
    return RawCandle(
        ts=ts,
        open=Decimal("101.30"),
        high=Decimal("101.35"),
        low=Decimal("100.70"),
        close=Decimal("101.10"),
        volume=1500.0,
    )


def _pullback3_failed_confirm(ts: int = C2_TS) -> RawCandle:
    # Third pullback candle for k=3 (also fails as the k=2 confirmation).
    return RawCandle(
        ts=ts,
        open=Decimal("101.25"),
        high=Decimal("101.30"),
        low=Decimal("100.75"),
        close=Decimal("101.05"),
        volume=1500.0,
    )


def _candidate(
    *,
    event_ts: int = EVENT_TS,
    now_ts: int = EVENT_TS,
    created_ts: int | None = None,
    expires_ts: int | None = None,
    candidate_id: str = "cand-1",
    direction: str = "LONG",
    state: str = CandidateState.DETECTED.value,
) -> APCCandidateRecord:
    created = now_ts if created_ts is None else created_ts
    expires = created + 420 if expires_ts is None else expires_ts
    return APCCandidateRecord(
        candidate_id=candidate_id,
        strategy_version="1.2.2",
        symbol="BTCUSDT",
        direction=direction,
        primary_event_id="evt-1",
        event_market_ts=event_ts,
        event_received_ts=event_ts + 1,
        created_ts=created,
        expires_ts=expires,
        next_evaluation_ts=((event_ts // 60) + 1) * 60,
        state=state,
        updated_ts=created,
    )


CFG = LifecycleConfig()


def test_test_08_event_inside_forming_candle_waits_without_premature_reject():
    candidate = _candidate(event_ts=T_1200 + 22, now_ts=T_1200 + 22)
    candles = _history(T_1200)
    out = advance_candidate_on_candles(
        candidate, candles, T_1200 + 22, lifecycle_cfg=CFG
    )
    assert out.state == CandidateState.WAIT_IMPULSE_CLOSE
    assert out.candidate.state == "WAIT_IMPULSE_CLOSE"
    assert out.next_evaluation_ts == I1
    assert out.candidate.next_evaluation_ts == I1
    assert out.candidate.final_reject_reason is None

    # At :29 seconds there must be no false SIGNAL_EXPIRED.
    out_later = advance_candidate_on_candles(
        candidate, candles, T_1200 + 29, lifecycle_cfg=CFG
    )
    assert out_later.state == CandidateState.WAIT_IMPULSE_CLOSE
    assert out_later.candidate.final_reject_reason is None
    assert out_later.next_evaluation_ts == I1


def test_test_09_valid_impulse_pullback_and_k1_confirmation_reaches_setup_ready():
    candidate = _candidate()
    base = _history(T_1200)
    out_impulse = advance_candidate_on_candles(
        candidate,
        base + [_impulse_long()],
        I1,
        lifecycle_cfg=CFG,
    )
    assert out_impulse.state == CandidateState.WAIT_PULLBACK
    assert out_impulse.candidate.impulse_close_ts == I1
    assert out_impulse.next_evaluation_ts == P1_TS

    out_pullback = advance_candidate_on_candles(
        out_impulse.candidate,
        base + [_impulse_long(), _pullback1()],
        P1_TS,
        lifecycle_cfg=CFG,
    )
    assert out_pullback.state == CandidateState.WAIT_CONFIRMATION
    assert out_pullback.next_evaluation_ts == C1_TS

    out_confirmed = advance_candidate_on_candles(
        out_pullback.candidate,
        base + [_impulse_long(), _pullback1(), _confirm_ok()],
        C1_TS,
        lifecycle_cfg=CFG,
    )
    assert out_confirmed.state == CandidateState.SETUP_READY
    assert out_confirmed.candidate.setup_confirmation_close_ts == C1_TS
    assert out_confirmed.candidate.active_pullback_k == 1
    assert set(out_confirmed.eligible_profiles) == {"BASELINE"}
    assert out_confirmed.eligible_profiles["BASELINE"].passed is True


def test_test_10_k1_confirmation_failure_extends_to_k2():
    candidate = _candidate()
    base = _history(T_1200)
    considered = base + [_impulse_long(), _pullback1(), _pullback2_failed_confirm()]
    out_k1 = advance_candidate_on_candles(
        candidate, considered, C1_TS, lifecycle_cfg=CFG
    )
    assert out_k1.state == CandidateState.WAIT_CONFIRMATION
    assert out_k1.candidate.last_reject_reason in (
        "NO_CONFIRMATION",
        "LOW_CONFIRMATION_VOLUME",
    )
    assert out_k1.next_evaluation_ts == C2_TS
    assert 1 in [
        int(k)
        for k in __import__("json").loads(out_k1.candidate.evaluated_k_json)
    ]

    out_k2 = advance_candidate_on_candles(
        out_k1.candidate,
        considered + [_confirm_ok(C2_TS)],
        C2_TS,
        lifecycle_cfg=CFG,
    )
    assert out_k2.state == CandidateState.SETUP_READY
    assert out_k2.candidate.active_pullback_k == 2
    assert out_k2.candidate.setup_confirmation_close_ts == C2_TS
    assert out_k2.eligible_profiles["BASELINE"].passed is True


def test_test_11_k1_and_k2_failures_extend_to_k3():
    candidate = _candidate()
    base = _history(T_1200)
    up_to_k2_fail = base + [
        _impulse_long(),
        _pullback1(),
        _pullback2_failed_confirm(),
        _pullback3_failed_confirm(),
    ]
    out = advance_candidate_on_candles(
        candidate, up_to_k2_fail, C2_TS, lifecycle_cfg=CFG
    )
    assert out.state == CandidateState.WAIT_CONFIRMATION
    assert out.next_evaluation_ts == C3_TS
    assert out.candidate.active_pullback_k == 3

    out_k3 = advance_candidate_on_candles(
        out.candidate,
        up_to_k2_fail + [_confirm_ok(C3_TS)],
        C3_TS,
        lifecycle_cfg=CFG,
    )
    assert out_k3.state == CandidateState.SETUP_READY
    assert out_k3.candidate.active_pullback_k == 3
    assert out_k3.candidate.setup_confirmation_close_ts == C3_TS
    assert out_k3.eligible_profiles["BASELINE"].passed is True


def test_test_12_event_age_after_registration_does_not_kill_live_candidate():
    candidate = _candidate(event_ts=EVENT_TS, now_ts=EVENT_TS)
    base = _history(T_1200)
    # t = +245s after the event, candidate_ttl (420s) is still alive.
    now_age_245 = EVENT_TS + 245
    assert now_age_245 - EVENT_TS == 245
    assert now_age_245 < candidate.expires_ts
    out = advance_candidate_on_candles(
        candidate,
        base
        + [
            _impulse_long(),
            _pullback1(),
            _pullback2_failed_confirm(),
            _pullback3_failed_confirm(),
        ],
        now_age_245,
        lifecycle_cfg=CFG,
    )
    assert out.state == CandidateState.WAIT_CONFIRMATION
    assert out.next_evaluation_ts == C3_TS
    assert out.candidate.expires_ts == candidate.expires_ts

    out_k3 = advance_candidate_on_candles(
        out.candidate,
        base
        + [
            _impulse_long(),
            _pullback1(),
            _pullback2_failed_confirm(),
            _pullback3_failed_confirm(),
            _confirm_ok(C3_TS),
        ],
        C3_TS,
        lifecycle_cfg=CFG,
    )
    assert out_k3.state == CandidateState.SETUP_READY
    assert out_k3.candidate.active_pullback_k == 3

    # A new event aged 210s > 180s is not eligible for registration.
    assert is_event_registration_eligible(EVENT_TS, EVENT_TS + 210, CFG) is False
    assert is_event_registration_eligible(EVENT_TS, EVENT_TS + 180, CFG) is True


def test_test_13_minute_boundary_and_confirmation_ttl_expiry():
    # event 12:00:54 triggered at 12:01:07; both hypotheses are considered.
    event_ts = T_1200 + 54
    now_ts = T_1200 + 67
    hypotheses = build_impulse_hypotheses(event_ts, now_ts, CFG)
    closes = [h.impulse_close_ts for h in hypotheses]
    assert closes == sorted(closes)
    assert closes[-2:] == [T_1200, I1]
    assert I1 in closes

    # First hypothesis (candle 11:59-12:00) is weak, second (12:00-12:01) valid.
    base = _history(T_1200, n=22)
    candidate = _candidate(
        event_ts=event_ts,
        now_ts=event_ts,
        created_ts=event_ts,
        expires_ts=event_ts + 420,
    )
    out = advance_candidate_on_candles(
        candidate,
        base + [_impulse_long(I1)],
        now_ts,
        lifecycle_cfg=CFG,
    )
    assert out.candidate.impulse_close_ts == I1
    assert out.state == CandidateState.WAIT_PULLBACK

    # Confirmation entry TTL = 30s turns EXECUTION_PENDING into SIGNAL_EXPIRED.
    pending = replace(
        out.candidate,
        state=CandidateState.EXECUTION_PENDING.value,
        setup_confirmation_close_ts=C1_TS,
        next_evaluation_ts=C1_TS,
    )
    out_expired = advance_candidate_on_candles(
        pending, base, C1_TS + 31, lifecycle_cfg=CFG
    )
    assert out_expired.state == CandidateState.SIGNAL_EXPIRED
    assert out_expired.candidate.final_reject_reason == "SIGNAL_EXPIRED"


def _geometry_pattern() -> list[RawCandle]:
    # RVOL=1.85, ImpulseATR=1.65, BodyRatio=0.58: fails BASELINE impulse
    # thresholds but passes GEOMETRY_RESEARCH.
    impulse = RawCandle(
        ts=I1,
        open=Decimal("100.00"),
        high=Decimal("101.10"),
        low=Decimal("99.67759"),
        close=Decimal("100.825"),
        volume=1850.0,
    )
    pullback = RawCandle(
        ts=P1_TS,
        open=Decimal("100.75"),
        high=Decimal("100.80"),
        low=Decimal("100.50"),
        close=Decimal("100.60"),
        volume=1000.0,
    )
    confirmation = RawCandle(
        ts=C1_TS,
        open=Decimal("100.85"),
        high=Decimal("100.95"),
        low=Decimal("100.84"),
        close=Decimal("100.92"),
        volume=1300.0,
    )
    return _history(T_1200) + [impulse, pullback, confirmation]


GEOMETRY_RESEARCH = Config(
    min_rvol=1.70,
    min_impulse_atr=1.50,
    min_body_ratio=0.55,
    min_pullback_ratio=0.15,
    max_pullback_ratio=0.65,
)


def test_test_31_32_profile_independence_baseline_reject_does_not_kill_geometry():
    raw = _geometry_pattern()
    impulse_base = validate_impulse_on_close(raw, I1, "LONG", Config())
    impulse_geom = validate_impulse_on_close(raw, I1, "LONG", GEOMETRY_RESEARCH)
    assert impulse_base.passed is False
    assert impulse_geom.passed is True

    candidate = _candidate()
    out = advance_candidate_on_candles(
        candidate,
        raw,
        C1_TS,
        lifecycle_cfg=CFG,
        profile_configs={"BASELINE": Config(), "GEOMETRY_RESEARCH": GEOMETRY_RESEARCH},
    )
    assert out.state == CandidateState.SETUP_READY
    assert "GEOMETRY_RESEARCH" in out.eligible_profiles
    assert out.eligible_profiles["GEOMETRY_RESEARCH"].passed is True
    assert "BASELINE" not in out.eligible_profiles
    assert out.profile_results["BASELINE"].passed is False


def _venue_candidate(
    venue: str,
    *,
    eligible: bool = False,
    reason: str | None = None,
    reliability_tier: int = 0,
) -> VenueExecutionCandidate:
    return VenueExecutionCandidate(
        venue=venue,
        eligible=eligible,
        reject_reason=reason,
        reliability_tier=reliability_tier,
    )


def test_test_33_34_35_36_execution_retry_policy():
    confirmation_close = 1000
    window_end_ms = (confirmation_close + 30) * 1000
    spread_only = [_venue_candidate("bingx", reason="SPREAD_TOO_HIGH")]
    ok, next_ms, reason = classify_execution_retry(
        spread_only,
        attempt_no=1,
        now_ms=window_end_ms - 5000,
        confirmation_close_ts=confirmation_close,
        lifecycle_cfg=CFG,
    )
    assert ok is True
    assert next_ms == window_end_ms - 5000 + 2000
    assert reason == "SPREAD_TOO_HIGH"

    desync_only = [_venue_candidate("bitunix", reason="VENUE_PRICE_DESYNC")]
    ok2, next_ms2, reason2 = classify_execution_retry(
        desync_only,
        attempt_no=2,
        now_ms=window_end_ms - 4000,
        confirmation_close_ts=confirmation_close,
        lifecycle_cfg=CFG,
    )
    assert ok2 is True
    assert next_ms2 == window_end_ms - 2000
    assert reason2 == "VENUE_PRICE_DESYNC"

    # Price already ran away on every venue -> ENTRY_TOO_FAR stops retries.
    too_far = [
        _venue_candidate("bingx", reason="ENTRY_TOO_FAR"),
        _venue_candidate("bitunix", reason="ENTRY_TOO_FAR"),
        _venue_candidate("weex", reason="ENTRY_TOO_FAR"),
    ]
    ok3, next_ms3, reason3 = classify_execution_retry(
        too_far,
        attempt_no=1,
        now_ms=window_end_ms - 5000,
        confirmation_close_ts=confirmation_close,
        lifecycle_cfg=CFG,
    )
    assert (ok3, next_ms3, reason3) == (False, None, "ENTRY_TOO_FAR")

    # After the 30s window an ongoing retry sequence ends as SIGNAL_EXPIRED.
    ok4, next_ms4, reason4 = classify_execution_retry(
        spread_only,
        attempt_no=2,
        now_ms=window_end_ms + 1,
        confirmation_close_ts=confirmation_close,
        lifecycle_cfg=CFG,
    )
    assert (ok4, next_ms4, reason4) == (False, None, "SIGNAL_EXPIRED")


def _qsnap(
    venue: str,
    *,
    bid: Decimal,
    ask: Decimal,
    age_ms: int = 20,
    rtt_ms: int = 10,
) -> VenueQuoteSnapshot:
    mid = (bid + ask) / Decimal("2")
    spread = ((ask - bid) / mid) * Decimal("100")
    return VenueQuoteSnapshot(
        venue=venue,
        symbol="BTCUSDT",
        api_symbol="BTCUSDT",
        bid_raw=bid,
        ask_raw=ask,
        mid_raw=mid,
        spread_pct_raw=spread,
        bid_ticks=None,
        ask_ticks=None,
        spread_ticks=None,
        exchange_event_ts_ms=1_700_000_000_000 - age_ms,
        request_sent_ts_ms=1_700_000_000_000 - age_ms - rtt_ms,
        response_received_ts_ms=1_700_000_000_000 - age_ms,
        network_rtt_ms=rtt_ms,
        quote_age_ms=age_ms,
        clock_offset_ms=age_ms,
        timestamp_source="EXCHANGE_EVENT_TIME",
        timestamp_reliability="TIMESTAMP_RELIABLE",
    )


def _sync_ok(
    venue: str,
    *,
    bid: Decimal,
    ask: Decimal,
    basis_pct: Decimal,
) -> SynchronizedQuoteResult:
    snap = _qsnap(venue, bid=bid, ask=ask)
    return SynchronizedQuoteResult(
        status="OK",
        reject_reason=None,
        reference_exchange="binance",
        reference_symbol="BTCUSDT",
        execution_exchange=venue,
        execution_symbol="BTCUSDT",
        price_scale=Decimal("1"),
        ref_quote=None,
        exec_quote=snap,
        ref_mid_scaled=None,
        exec_mid_raw=snap.mid_raw,
        signed_basis_pct=basis_pct,
        abs_basis_pct=abs(basis_pct),
        spread_pct_raw=snap.spread_pct_raw,
        spread_ticks=None,
        quote_time_skew_ms=0,
        basis_threshold_pct=Decimal("0.08"),
    )


def _meta(venue: str, tick: str, qty_step: str) -> ContractMeta:
    return ContractMeta(
        exchange=venue,
        symbol="BTCUSDT",
        raw_symbol="BTCUSDT",
        tick_size=Decimal(tick),
        fetched_ts=0,
        qty_step=Decimal(qty_step),
        min_qty=Decimal(qty_step),
        min_notional=Decimal("0"),
    )


def _venue_setup():
    raw = _history(T_1200) + [_impulse_long(), _pullback1(), _confirm_ok()]
    event = Event(
        event_id="evt-42",
        exchange="bingx",
        symbol="BTCUSDT",
        ts=EVENT_TS,
        received_ts=EVENT_TS + 1,
        direction="LONG",
    )
    venues = [
        (
            "bingx",
            _meta("bingx", "0.0001", "0.0001"),
            _sync_ok(
                "bingx",
                bid=Decimal("101.5695"),
                ask=Decimal("101.6305"),
                basis_pct=Decimal("0.02"),
            ),
        ),
        (
            "bitunix",
            _meta("bitunix", "0.00001", "0.001"),
            _sync_ok(
                "bitunix",
                bid=Decimal("101.58984"),
                ask=Decimal("101.61016"),
                basis_pct=Decimal("0.03"),
            ),
        ),
        (
            "weex",
            _meta("weex", "0.0005", "0.01"),
            _sync_ok(
                "weex",
                bid=Decimal("101.585"),
                ask=Decimal("101.615"),
                basis_pct=Decimal("0.06"),
            ),
        ),
    ]
    return raw, event, venues


def test_test_42_53_three_venues_independent_plans_deterministic_winner():
    raw, event, venues = _venue_setup()
    candidates = []
    for venue, meta, sync in venues:
        candidate = evaluate_venue_execution(
            venue,
            meta,
            raw,
            sync,
            event=event,
            decision_now_sec=C1_TS,
            engine_cfg=Config(),
            paper_equity_usd=1000.0,
            max_leverage=3.0,
        )
        candidates.append(candidate)
    by_venue = {c.venue: c for c in candidates}
    assert by_venue["bingx"].eligible is False
    assert by_venue["bingx"].reject_reason == "SPREAD_TOO_HIGH"
    assert by_venue["bitunix"].eligible is True
    assert by_venue["weex"].eligible is True
    # Different tick sizes produce genuinely different independent plans.
    assert by_venue["bitunix"].meta.tick_size == Decimal("0.00001")
    assert by_venue["weex"].meta.tick_size == Decimal("0.0005")
    winner = select_best_execution_venue(candidates)
    assert winner is not None
    assert winner.venue == "bitunix"

    baseline_plan = winner.plan
    baseline_signal = winner.signal
    # 10 permutations of the venue input order give identical result.
    rng = random.Random(53)
    for _ in range(10):
        shuffled = list(candidates)
        rng.shuffle(shuffled)
        picked = select_best_execution_venue(shuffled)
        assert picked is not None
        assert picked.venue == "bitunix"
        assert picked.plan == baseline_plan
        assert picked.signal == baseline_signal
        assert picked.entry_price == winner.entry_price
        assert picked.qty == winner.qty


def test_test_43_zero_available_equity_on_bitunix_falls_back_to_weex():
    raw, event, venues = _venue_setup()
    candidates = []
    for venue, meta, sync in venues:
        available = 0.0 if venue == "bitunix" else None
        candidate = evaluate_venue_execution(
            venue,
            meta,
            raw,
            sync,
            event=event,
            decision_now_sec=C1_TS,
            engine_cfg=Config(),
            paper_equity_usd=1000.0,
            max_leverage=3.0,
            available_venue_equity_usd=available,
        )
        candidates.append(candidate)
    by_venue = {c.venue: c for c in candidates}
    assert by_venue["bitunix"].eligible is False
    assert by_venue["bitunix"].reject_reason == "INSUFFICIENT_AVAILABLE_MARGIN"
    winner = select_best_execution_venue(candidates)
    assert winner is not None
    assert winner.venue == "weex"


def test_compute_config_hash_excludes_secrets_and_changes_with_thresholds():
    engine = Config()
    runner = {
        "api_key": "SECRET-KEY",
        "api_secret": "SECRET",
        "telegram_token": "TOKEN",
        "password": "PASS",
        "chat_id": "123",
        "db_path": "/tmp/x.db",
        "base_url": "https://x",
        "admin_ids": [1],
        "max_open_positions": 3,
        "desync_pct": 0.08,
    }
    lifecycle = LifecycleConfig()
    first = compute_config_hash(engine, runner, lifecycle, profile_id="BASELINE")
    runner_with_other_secrets = dict(runner)
    runner_with_other_secrets.update(
        {
            "api_key": "OTHER",
            "api_secret": "OTHER-SECRET",
            "telegram_token": "OTHER-TOKEN",
            "password": "OTHER-PASS",
            "chat_id": "999",
            "db_path": "/other.db",
            "base_url": "https://y",
            "admin_ids": [777],
        }
    )
    assert first == compute_config_hash(
        engine, runner_with_other_secrets, lifecycle, profile_id="BASELINE"
    )
    changed_engine = Config(min_rvol=2.1)
    assert first != compute_config_hash(
        changed_engine, runner, lifecycle, profile_id="BASELINE"
    )
    runner_changed = dict(runner)
    runner_changed["max_open_positions"] = 4
    assert first != compute_config_hash(
        engine, runner_changed, lifecycle, profile_id="BASELINE"
    )
    assert first != compute_config_hash(
        engine, runner, lifecycle, profile_id="GEOMETRY_RESEARCH"
    )
    assert len(first) == 16


def test_irreversible_pullback_break_keeps_shallow_pullback_alive():
    raw = _history(T_1200) + [_impulse_long(), _pullback1()]
    # Shallow pullback: depth ~0.20 (< max 0.60) is not broken.
    assert (
        check_irreversible_pullback_break(
            raw, I1, P1_TS, "LONG", Config().max_pullback_ratio
        )
        is None
    )
    # A close at/below impulse open irreversibly breaks the LONG structure.
    broken = RawCandle(
        ts=P1_TS,
        open=Decimal("101.00"),
        high=Decimal("101.05"),
        low=Decimal("99.95"),
        close=Decimal("100.00"),
        volume=1000.0,
    )
    assert (
        check_irreversible_pullback_break(
            _history(T_1200) + [_impulse_long(), broken],
            I1,
            P1_TS,
            "LONG",
            0.9,
        )
        == "INVALID_PULLBACK"
    )
    # Excess pullback volume is also irreversible.
    heavy = RawCandle(
        ts=P1_TS,
        open=Decimal("101.20"),
        high=Decimal("101.30"),
        low=Decimal("100.90"),
        close=Decimal("101.10"),
        volume=3500.0,
    )
    assert (
        check_irreversible_pullback_break(
            _history(T_1200) + [_impulse_long(), heavy],
            I1,
            P1_TS,
            "LONG",
            0.9,
        )
        == "EXCESS_PULLBACK_VOLUME"
    )


def test_structural_setup_matches_engine_candle_rules():
    raw = _history(T_1200) + [_impulse_long(), _pullback1(), _confirm_ok()]
    result = evaluate_structural_setup_on_close(
        raw,
        impulse_close_ts=I1,
        k=1,
        direction="LONG",
        engine_cfg=Config(),
    )
    assert result.passed is True
    assert result.reason == "STRUCTURAL_OK"
    assert result.side == "LONG"
    assert result.score is not None and result.grade is not None
    assert result.metrics.pullback_candles == 1
    assert get_confirmation_close_ts(I1, 1) == C1_TS
    with pytest.raises(ValueError):
        get_confirmation_close_ts(I1, 4)
