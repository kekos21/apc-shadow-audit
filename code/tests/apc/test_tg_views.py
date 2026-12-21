from __future__ import annotations

import json
from types import SimpleNamespace
from unittest import mock

import pytest

from backend import db
from backend.apc import (
    APC_OBSERVABILITY_COMMANDS,
    APCCandidateRecord,
    APC_VERSION,
    CandidateState,
    Config,
    RunnerConfig,
    storage,
    tg_views,
)
from backend.apc.diagnostics import (
    CHECK_FAIL,
    CHECK_GROUPS,
    CHECK_INSUFFICIENT_DATA,
    CHECK_NOT_EVALUATED,
    CHECK_PASS,
    NEARMISS_DATA_INCOMPLETE,
    NEARMISS_PARTIAL,
    NEARMISS_TRUE,
)
from backend.apc.economics import NO_FEASIBLE_STOP_INTERVAL
from backend.apc.effective_config import (
    CONFIG_PARAMETER_UNUSED,
    HISTORICAL_CONFIG_UNKNOWN,
)
from bot import main as bot_main


class RecordingBot:
    def __init__(self) -> None:
        self.sent: list[dict] = []

    def send(self, chat_id, text, keyboard=None, parse_mode=None):
        self.sent.append(
            {
                "chat_id": chat_id,
                "text": text,
                "keyboard": keyboard,
                "parse_mode": parse_mode,
            }
        )
        return {"message_id": len(self.sent)}


def _private_message(user_id: int, text: str) -> dict:
    return {
        "message_id": 1,
        "chat": {"id": user_id, "type": "private"},
        "from": {"id": user_id, "username": f"user_{user_id}", "first_name": "Test"},
        "text": text,
    }


@pytest.fixture
def apc_tg_env(tmp_path, monkeypatch):
    db_path = tmp_path / "apc_tg_views.db"
    monkeypatch.setenv("DB_PATH", str(db_path))
    monkeypatch.setenv("ADMIN_TELEGRAM_IDS", "9001")
    monkeypatch.setenv("ALLOWED_TELEGRAM_IDS", "9001,9002")
    monkeypatch.setenv("APC_ADMIN_CHAT_IDS", "9001")
    monkeypatch.setenv("APC_ENABLED", "false")
    monkeypatch.setenv("ENCRYPTION_KEY", "SUPER_SECRET_ENC_KEY_DO_NOT_LEAK")
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "123456:SUPER_SECRET_BOT_TOKEN")
    monkeypatch.setenv("WEEX_API_SECRET", "SUPER_SECRET_WEEX_VALUE")
    monkeypatch.setattr(bot_main, "_APC_WORKER", None)
    db.init_db()
    return db_path


def _make_full_checks(
    *,
    fail_key: str,
    fail_group: str,
    fail_reason: str,
    fail_val=0.0456,
    fail_thr=0.0300,
    extra_not_eval: tuple[str, ...] = (),
    extra_insuff: tuple[str, ...] = (),
) -> dict:
    base_items = {
        "candles_data": ("DATA", CHECK_PASS),
        "symbol_mapping": ("DATA", CHECK_PASS),
        "event_validity": ("EVENT", CHECK_PASS),
        "atr": ("IMPULSE", CHECK_PASS),
        "rvol": ("IMPULSE", CHECK_PASS),
        "impulse_atr": ("IMPULSE", CHECK_PASS),
        "body_ratio": ("IMPULSE", CHECK_PASS),
        "breakout": ("IMPULSE", CHECK_PASS),
        "direction_conflict": ("IMPULSE", CHECK_PASS),
        "pullback": ("PULLBACK", CHECK_PASS),
        "confirmation": ("CONFIRMATION", CHECK_PASS),
        "quote_sync": ("EXECUTION", CHECK_PASS),
        "spread": ("EXECUTION", CHECK_PASS),
        "basis": ("EXECUTION", CHECK_PASS),
        "entry_deviation": ("EXECUTION", CHECK_PASS),
        "position_size": ("EXECUTION", CHECK_PASS),
        "stop_range": ("ECONOMICS", CHECK_PASS),
        "friction": ("ECONOMICS", CHECK_PASS),
        "target": ("ECONOMICS", CHECK_PASS),
        "score": ("ECONOMICS", CHECK_PASS),
        "liquidity_24h": ("CONTEXT", CHECK_PASS),
        "btc_shock": ("CONTEXT", CHECK_PASS),
        "portfolio_risk": ("RISK", CHECK_PASS),
    }
    items: dict[str, dict] = {}
    for k, (grp, st) in base_items.items():
        if k == fail_key:
            items[k] = {
                "group": fail_group,
                "status": CHECK_FAIL,
                "value": fail_val,
                "threshold": fail_thr,
                "reason": fail_reason,
            }
        elif k in extra_not_eval:
            items[k] = {"group": grp, "status": CHECK_NOT_EVALUATED}
        elif k in extra_insuff:
            items[k] = {"group": grp, "status": CHECK_INSUFFICIENT_DATA}
        else:
            items[k] = {"group": grp, "status": CHECK_PASS}
    groups = {grp: CHECK_PASS for grp in CHECK_GROUPS}
    groups[fail_group] = CHECK_FAIL
    if extra_insuff:
        for k in extra_insuff:
            grp = items[k]["group"]
            if groups[grp] == CHECK_PASS:
                groups[grp] = CHECK_INSUFFICIENT_DATA
    if extra_not_eval:
        for k in extra_not_eval:
            grp = items[k]["group"]
            if groups[grp] == CHECK_PASS:
                groups[grp] = CHECK_NOT_EVALUATED
    return {"groups": groups, "items": items}


def test_bot_observability_commands_admin_only_and_empty_db(apc_tg_env):
    bot = RecordingBot()
    with mock.patch.object(bot_main.bot_copilot, "handle_bot_message") as copilot_mock:
        for cmd in APC_OBSERVABILITY_COMMANDS:
            bot.sent.clear()
            text_in = f"{cmd} SOLUSDT" if cmd == "/apc_explain" else cmd
            bot_main.handle_message(bot, _private_message(9001, text_in), "")
            assert len(bot.sent) == 1
            msg = bot.sent[-1]
            assert msg["chat_id"] == 9001
            assert msg["parse_mode"] is None
            assert len(msg["text"]) <= tg_views.TELEGRAM_SAFE_LIMIT
            assert "None" not in msg["text"]
            assert "SUPER_SECRET" not in msg["text"]

        for cmd in APC_OBSERVABILITY_COMMANDS:
            bot.sent.clear()
            bot_main.handle_message(bot, _private_message(9002, cmd), "")
            assert len(bot.sent) == 1
            msg = bot.sent[-1]
            assert msg["chat_id"] == 9002
            assert msg["parse_mode"] is None
            assert msg["text"] == "Команда доступна только администратору."
        copilot_mock.assert_not_called()


def test_apc_funnel_sqlite_parity_mixed_config_and_window(apc_tg_env):
    now = 1_770_000_000
    storage.save_market_event(
        event_id="evt-1",
        exchange="bingx",
        symbol="SOLUSDT",
        event_type="PRICE_IMPULSE",
        direction="LONG",
        event_ts=now - 600,
        received_ts=now - 599,
    )
    storage.save_market_event(
        event_id="evt-old",
        exchange="bingx",
        symbol="BTCUSDT",
        event_type="PRICE_IMPULSE",
        direction="LONG",
        event_ts=now - 200_000,
        received_ts=now - 199_999,
    )

    cand_recent = APCCandidateRecord(
        candidate_id="cand-1",
        strategy_version=APC_VERSION,
        symbol="SOLUSDT",
        direction="LONG",
        primary_event_id="evt-1",
        event_market_ts=now - 600,
        event_received_ts=now - 599,
        created_ts=now - 600,
        expires_ts=now - 180,
        next_evaluation_ts=now - 540,
        state=CandidateState.REJECTED.value,
        updated_ts=now - 500,
        stage_flags_json=json.dumps(
            {
                "impulse_close_seen": True,
                "atr_pass": True,
                "rvol_pass": False,
                # Downstream flag intentionally set to verify anti-Frankenstein clipping.
                "confirmation_pass": True,
            }
        ),
        hypotheses_evaluated_count=3,
        missed_confirmation_count=1,
        api_error_count=2,
        mapping_error_count=1,
    )
    cand_old = APCCandidateRecord(
        candidate_id="cand-old",
        strategy_version=APC_VERSION,
        symbol="BTCUSDT",
        direction="LONG",
        primary_event_id="evt-old",
        event_market_ts=now - 200_000,
        event_received_ts=now - 199_999,
        created_ts=now - 200_000,
        expires_ts=now - 199_580,
        next_evaluation_ts=now - 199_940,
        state=CandidateState.EXPIRED.value,
        updated_ts=now - 199_500,
        stage_flags_json=json.dumps({"impulse_close_seen": True}),
        hypotheses_evaluated_count=1,
    )
    storage.upsert_candidate(cand_recent)
    storage.upsert_candidate(cand_old)

    checks_1 = _make_full_checks(
        fail_key="rvol",
        fail_group="IMPULSE",
        fail_reason="LOW_RVOL",
        fail_val=1.5,
        fail_thr=2.0,
    )
    storage.save_evaluation(
        event_id="evt-1",
        exchange="bingx",
        symbol="SOLUSDT",
        side="LONG",
        eval_ts=now - 540,
        status="REJECTED",
        rejection_reason="LOW_RVOL",
        strategy_version=APC_VERSION,
        candidate_id="cand-1",
        checks_json=json.dumps(checks_1),
        failed_checks_count=1,
        economic_feasibility=0,
        config_hash="hash_aaaa1111",
    )
    storage.save_evaluation(
        event_id="evt-1",
        exchange="bingx",
        symbol="SOLUSDT",
        side="LONG",
        eval_ts=now - 480,
        status="REJECTED",
        rejection_reason="LOW_RVOL",
        strategy_version=APC_VERSION,
        candidate_id="cand-1",
        checks_json=json.dumps(checks_1),
        failed_checks_count=1,
        economic_feasibility=1,
        config_hash="hash_bbbb2222",
    )

    text_24h = tg_views.handle_apc_observability_command(
        "/apc_funnel", ["24h"], now_ts=now
    )
    sqlite_24h = storage.get_apc_funnel(
        since_ts=now - 86400, strategy_version=APC_VERSION
    )
    assert f"Событий: {sqlite_24h['market_events']}" in text_24h
    assert f"Кандидатов: {sqlite_24h['registered_candidates']}" in text_24h
    assert "SEQUENTIAL_FUNNEL" in text_24h
    assert "INDEPENDENT_CHECK_STATS" in text_24h
    assert "MIXED CONFIG HASHES (2): hash_aaaa1111, hash_bbbb2222" in text_24h
    assert "NO_FEASIBLE_STOP_INTERVAL: 1" in text_24h
    assert "Confirmation: 0 (0.0%)" in text_24h  # Frankenstein prevented
    assert "rvol: 0/2 (0.0%)" in text_24h
    assert "Пропуски окна C: 1 · API err: 2 · Mapping err: 1" in text_24h

    text_all = tg_views.handle_apc_observability_command(
        "/apc_funnel", ["all"], now_ts=now
    )
    assert "всё время" in text_all
    assert "Кандидатов: 2" in text_all


def test_apc_desync_four_decimals_and_counters(apc_tg_env):
    now = 1_770_000_000
    cand = APCCandidateRecord(
        candidate_id="cand-desync",
        strategy_version=APC_VERSION,
        symbol="ETHUSDT",
        direction="LONG",
        primary_event_id="evt-d1",
        event_market_ts=now - 100,
        event_received_ts=now - 99,
        created_ts=now - 100,
        expires_ts=now + 300,
        next_evaluation_ts=now - 40,
        state=CandidateState.WAIT_CONFIRMATION.value,
        updated_ts=now - 40,
    )
    storage.upsert_candidate(cand)
    storage.save_execution_attempts(
        [
            {
                "candidate_id": "cand-desync",
                "attempt_no": 1,
                "attempt_ts_ms": (now - 30) * 1000,
                "venue": "bingx",
                "reference_exchange": "weex",
                "eligible": 0,
                "selected": 0,
                "reject_reason": "STALE_REFERENCE_QUOTE",
                "signed_basis_pct": 0.01234,
                "abs_basis_pct": 0.01234,
            },
            {
                "candidate_id": "cand-desync",
                "attempt_no": 2,
                "attempt_ts_ms": (now - 20) * 1000,
                "venue": "bingx",
                "reference_exchange": "weex",
                "eligible": 0,
                "selected": 0,
                "reject_reason": "QUOTE_TIME_SKEW",
                "signed_basis_pct": -0.09502,
                "abs_basis_pct": 0.09502,
            },
            {
                "candidate_id": "cand-desync",
                "attempt_no": 3,
                "attempt_ts_ms": (now - 10) * 1000,
                "venue": "bingx",
                "reference_exchange": "weex",
                "eligible": 0,
                "selected": 0,
                "reject_reason": "INVALID_SYMBOL_MAPPING",
                "signed_basis_pct": 0.21504,
                "abs_basis_pct": 0.21504,
            },
        ]
    )

    text = tg_views.handle_apc_observability_command(
        "/apc_desync", ["24h"], now_ts=now
    )
    assert "Всего сэмплов: 3" in text
    assert "WEEX → BingX (n=3)" in text
    assert "+0.0123%" in text
    assert "0.0950%" in text
    assert "0.2150%" in text
    assert ">0.08% 66.67%" in text
    assert ">0.12% 33.33%" in text
    assert ">0.20% 33.33%" in text
    assert "stale_ref=1" in text
    assert "skew=1" in text
    assert "mapping/scale=1" in text


def test_apc_health_telemetry_saturation_and_accounting_halt(apc_tg_env):
    now = 1_770_000_000
    runtime_status = {
        "paused": False,
        "db_error_count": 0,
        "accounting_halt": True,
        "accounting_error_count": 2,
        "last_accounting_error": "POSITION_CONSERVATION_VIOLATION",
        "loop_latency_ms": 42.5,
        "loop_latency_p95_ms": 118.2,
        "exchange_health": {
            "bingx": {
                "sample_count": 200,
                "buffer_capacity": 200,
                "coverage_sec": 185,
                "buffer_saturated": True,
                "ok_count": 198,
                "error_count": 2,
                "last_rtt_ms": 84,
                "median_rtt_ms": 91.0,
                "p95_rtt_ms": 210.5,
                "circuit_open": False,
                "circuit_remaining_sec": 0,
                "last_error_code": "HTTP_502",
            },
            "weex": {
                "sample_count": 0,
                "buffer_capacity": 200,
                "coverage_sec": 0,
                "buffer_saturated": False,
                "ok_count": 0,
                "error_count": 0,
                "last_rtt_ms": None,
                "median_rtt_ms": None,
                "p95_rtt_ms": None,
                "circuit_open": True,
                "circuit_remaining_sec": 45,
                "last_error_code": None,
            },
        },
    }
    text = tg_views.handle_apc_observability_command(
        "/apc_health",
        [],
        now_ts=now,
        runtime_status_fn=lambda _: runtime_status,
        worker_enabled=True,
    )
    assert "SQLite: ✅ OK" in text
    assert "Accounting: ⛔ HALT (ошибок: 2: POSITION_CONSERVATION_VIOLATION)" in text
    assert "Loop latency: last 42.5ms · p95 118.2ms" in text
    assert "BingX: n=200/200 · окно 3m 05s [SATURATED] · ok=198 err=2" in text
    assert "RTT last/med/p95: 84ms / 91ms / 210.5ms · err=HTTP_502" in text
    assert "WEEX: нет REST-замеров (0/200) · ⛔ circuit 45s" in text


def test_apc_candidates_active_only_with_stage_k_and_ttl(apc_tg_env):
    now = 1_770_000_000
    storage.upsert_candidate(
        APCCandidateRecord(
            candidate_id="cand-live",
            strategy_version=APC_VERSION,
            symbol="SOLUSDT",
            direction="LONG",
            primary_event_id="evt-live",
            event_market_ts=now - 120,
            event_received_ts=now - 119,
            created_ts=now - 120,
            expires_ts=now + 185,
            next_evaluation_ts=now + 5,
            state=CandidateState.WAIT_CONFIRMATION.value,
            locked_reference_exchange="weex",
            locked_execution_exchange="bingx",
            active_pullback_k=2,
            evaluated_k_json="[1,2]",
            execution_attempts=1,
            best_score=78,
            last_reject_reason="CONFIRMATION_WAIT",
            updated_ts=now - 10,
            stage_flags_json=json.dumps(
                {
                    "impulse_close_seen": True,
                    "atr_pass": True,
                    "rvol_pass": True,
                    "impulse_atr_pass": True,
                    "body_ratio_pass": True,
                    "breakout_pass": True,
                    "pullback_pass": True,
                }
            ),
        )
    )
    storage.upsert_candidate(
        APCCandidateRecord(
            candidate_id="cand-done",
            strategy_version=APC_VERSION,
            symbol="XRPUSDT",
            direction="SHORT",
            primary_event_id="evt-done",
            event_market_ts=now - 500,
            event_received_ts=now - 499,
            created_ts=now - 500,
            expires_ts=now - 80,
            next_evaluation_ts=now - 80,
            state=CandidateState.EXPIRED.value,
            updated_ts=now - 80,
        )
    )

    text = tg_views.handle_apc_observability_command(
        "/apc_candidates", [], now_ts=now
    )
    assert "Активные кандидаты (1)" in text
    assert "SOLUSDT LONG · WAIT_CONFIRMATION · k=2 · TTL 3m 05s" in text
    assert "этап: pullback_pass · WEEX→BingX · att=1 · score=78 · last=CONFIRMATION_WAIT" in text
    assert "XRPUSDT" not in text


def test_apc_nearmiss_tiers_priority_filter_and_4dp_spread(apc_tg_env):
    now = 1_770_000_000
    true_checks = _make_full_checks(
        fail_key="spread",
        fail_group="EXECUTION",
        fail_reason="SPREAD_TOO_WIDE",
        fail_val=0.0412,
        fail_thr=0.0300,
    )
    partial_checks = _make_full_checks(
        fail_key="rvol",
        fail_group="IMPULSE",
        fail_reason="LOW_RVOL",
        fail_val=1.8,
        fail_thr=2.0,
        extra_not_eval=("pullback", "confirmation"),
    )
    insuff_checks = _make_full_checks(
        fail_key="basis",
        fail_group="EXECUTION",
        fail_reason="VENUE_PRICE_DESYNC",
        fail_val=0.1456,
        fail_thr=0.1200,
        extra_insuff=("friction",),
    )

    storage.save_evaluation(
        event_id="ev-partial",
        exchange="bingx",
        reference_exchange="weex",
        symbol="DOGEUSDT",
        side="LONG",
        eval_ts=now - 10,
        status="REJECTED",
        rejection_reason="LOW_RVOL",
        strategy_version=APC_VERSION,
        checks_json=json.dumps(partial_checks),
        failed_checks_count=1,
        score=70,
    )
    storage.save_evaluation(
        event_id="ev-insuff",
        exchange="bitunix",
        reference_exchange="weex",
        symbol="AVAXUSDT",
        side="SHORT",
        eval_ts=now - 5,
        status="REJECTED",
        rejection_reason="VENUE_PRICE_DESYNC",
        strategy_version=APC_VERSION,
        checks_json=json.dumps(insuff_checks),
        failed_checks_count=1,
        score=72,
    )
    storage.save_evaluation(
        event_id="ev-true",
        exchange="bingx",
        reference_exchange="weex",
        symbol="SOLUSDT",
        side="LONG",
        eval_ts=now - 30,
        status="REJECTED",
        rejection_reason="SPREAD_TOO_WIDE",
        strategy_version=APC_VERSION,
        checks_json=json.dumps(true_checks),
        failed_checks_count=1,
        score=82,
    )

    text_default = tg_views.handle_apc_observability_command(
        "/apc_nearmiss", [], now_ts=now
    )
    assert "Тиры: TRUE 1 · PARTIAL 1 · DATA_INCOMPLETE 1" in text_default
    assert text_default.index("SOLUSDT") < text_default.index("DOGEUSDT")
    assert text_default.index("DOGEUSDT") < text_default.index("AVAXUSDT")
    assert f"[{NEARMISS_TRUE}]" in text_default
    assert f"[{NEARMISS_PARTIAL}]" in text_default
    assert f"[{NEARMISS_DATA_INCOMPLETE}]" in text_default
    assert "0.0412% vs 0.0300%" in text_default
    assert "0.1456% vs 0.1200%" in text_default
    assert "Не проверено (2): confirmation, pullback" in text_default

    text_true = tg_views.handle_apc_observability_command(
        "/apc_nearmiss", ["true"], now_ts=now
    )
    assert "SOLUSDT" in text_true
    assert "DOGEUSDT" not in text_true
    assert "AVAXUSDT" not in text_true

    text_one = tg_views.handle_apc_observability_command(
        "/apc_nearmiss", ["1"], now_ts=now
    )
    assert "SOLUSDT" in text_one
    assert "DOGEUSDT" not in text_one


def test_apc_explain_groups_economics_4dp_and_attempts(apc_tg_env):
    now = 1_770_000_000
    cand = APCCandidateRecord(
        candidate_id="cand-exp",
        strategy_version=APC_VERSION,
        symbol="SOLUSDT",
        direction="LONG",
        primary_event_id="evt-exp",
        event_market_ts=now - 60,
        event_received_ts=now - 59,
        created_ts=now - 60,
        expires_ts=now + 360,
        next_evaluation_ts=now - 30,
        state=CandidateState.REJECTED.value,
        updated_ts=now - 20,
    )
    storage.upsert_candidate(cand)
    checks = _make_full_checks(
        fail_key="friction",
        fail_group="ECONOMICS",
        fail_reason="STOP_DOMINATED_BY_FRICTION",
        fail_val=1.85,
        fail_thr=2.20,
    )
    storage.save_evaluation(
        event_id="evt-exp",
        exchange="bingx",
        reference_exchange="weex",
        symbol="SOLUSDT",
        side="LONG",
        eval_ts=now - 20,
        status="REJECTED",
        rejection_reason="STOP_DOMINATED_BY_FRICTION",
        strategy_version=APC_VERSION,
        candidate_id="cand-exp",
        pullback_candles=2,
        score=76,
        grade="B",
        spread_pct=0.02,
        spread_pct_raw=0.0234,
        signed_basis_pct=-0.0156,
        abs_basis_pct=0.0156,
        ref_quote_age_ms=420,
        exec_quote_age_ms=610,
        quote_time_skew_ms=190,
        structural_stop_pct=0.4125,
        effective_min_stop_pct=0.5280,
        friction_pct=0.2230,
        stop_to_friction_ratio=1.85,
        effective_min_stop_ticks=53,
        min_stop_by_config_ticks=45,
        min_stop_by_friction_ticks=53,
        stop_cost_share_pct=27.14,
        effective_max_stop_pct=0.5000,
        max_stop_by_target_pct=0.5000,
        feasible_stop_width_ticks=-3,
        economic_feasibility=0,
        checks_json=json.dumps(checks),
        all_reject_reasons_json=json.dumps(["STOP_DOMINATED_BY_FRICTION"]),
        failed_checks_count=1,
    )
    storage.save_execution_attempts(
        [
            {
                "candidate_id": "cand-exp",
                "attempt_no": 1,
                "attempt_ts_ms": (now - 22) * 1000,
                "venue": "bingx",
                "reference_exchange": "weex",
                "eligible": 0,
                "selected": 0,
                "reject_reason": "STOP_DOMINATED_BY_FRICTION",
                "spread_bps": 2.34,
                "signed_basis_pct": -0.0156,
                "abs_basis_pct": 0.0156,
            }
        ]
    )

    text = tg_views.handle_apc_observability_command(
        "/apc_explain", ["SOL"], now_ts=now
    )
    assert "APC Explain — SOLUSDT (LONG · REJECTED" in text
    for grp in CHECK_GROUPS:
        assert f"{grp}:" in text
    assert "ECONOMICS:" in text
    assert "Structural SL: 0.4125%" in text
    assert "Configured Min SL: 45 ticks" in text
    assert "Effective Min SL: 0.5280% (53 ticks; friction=53)" in text
    assert "Effective Max SL: 0.5000% (target=0.5000% · width=-3 ticks)" in text
    assert "SL/Friction: 1.85 · Friction: 0.2230% · Cost share in R: 27.14%" in text
    assert NO_FEASIBLE_STOP_INTERVAL in text
    assert "Spread: 0.0234%" in text
    assert "Basis: signed -0.0156% / abs 0.0156%" in text
    assert "#1 BingX: STOP_DOMINATED_BY_FRICTION · sp=0.0234% · bs=-0.0156%" in text

    usage_text = tg_views.handle_apc_observability_command("/apc_explain", [], now_ts=now)
    assert "Использование: /apc_explain" in usage_text

    missing_text = tg_views.handle_apc_observability_command(
        "/apc_explain", ["NOPECOIN"], now_ts=now
    )
    assert "оценок в базе не найдено" in missing_text


def test_apc_config_modes_env_override_and_zero_secrets(apc_tg_env, monkeypatch):
    monkeypatch.setenv("APC_MIN_STOP_TO_FRICTION_RATIO", "3.5")

    bot = RecordingBot()
    for cmd_text in ("/apc_config", "/apc_config diff", "/apc_config all"):
        bot.sent.clear()
        bot_main.handle_message(bot, _private_message(9001, cmd_text), "")
        assert len(bot.sent) == 1
        out = bot.sent[-1]["text"]
        assert len(out) <= tg_views.TELEGRAM_SAFE_LIMIT
        assert "SUPER_SECRET" not in out
        assert "Config Hash:" in out
        assert HISTORICAL_CONFIG_UNKNOWN in out
        assert CONFIG_PARAMETER_UNUSED in out
        assert "max_confirmation_extension_atr" in out
        assert "max_target_atr" in out
        assert "min_stop_to_friction_ratio" in out
        if cmd_text in ("/apc_config", "/apc_config diff"):
            assert "Effective value:  3.5" in out
            assert "Source:           ENV" in out
        else:
            assert "min_stop_to_friction_ratio=3.5 (ENV)" in out

    # Verify running worker programmatic override is picked up by /apc_config.
    custom_runner_cfg = RunnerConfig(
        engine_config=Config(min_stop_to_friction_ratio=3.8)
    )
    fake_worker = SimpleNamespace(runner=SimpleNamespace(config=custom_runner_cfg))
    monkeypatch.setattr(bot_main, "_APC_WORKER", fake_worker)
    bot.sent.clear()
    bot_main.handle_message(bot, _private_message(9001, "/apc_config diff"), "")
    override_out = bot.sent[-1]["text"]
    assert "Effective value:  3.8" in override_out
    assert "Source:           OVERRIDE" in override_out


def test_apc_views_edge_cases_sqlite_error_and_candidate_pagination():
    err_health = tg_views.format_health_message(
        {"sqlite_ok": False},
        {"db_error_count": 3, "accounting_halt": False, "accounting_error_count": 0},
        worker_enabled=False,
    )
    assert "SQLite: ⛔ ERROR (db_errors: 3)" in err_health
    assert "Accounting: ✅ OK" in err_health

    now = 1_770_000_000
    many = [
        {
            "symbol": f"COIN{i}USDT",
            "direction": "LONG",
            "state": "WAIT_PULLBACK",
            "expires_ts": now + 120,
            "stage_flags_json": '{"impulse_close_seen": true}',
        }
        for i in range(18)
    ]
    cand_text = tg_views.format_candidates_message(many, now_ts=now, limit=15)
    assert "Активные кандидаты (18)" in cand_text
    assert "… и ещё 3 кандидатов." in cand_text
    assert len(cand_text) <= tg_views.TELEGRAM_SAFE_LIMIT

    single_hash = tg_views.format_funnel_message(
        {
            "registered_candidates": 1,
            "config_hashes": ["0854579fc1c4eef8"],
            "mixed_config_warning": False,
            "sequential_funnel": {"registered_candidates": 1, "atr_pass": None},
            "independent_check_stats": {},
        }
    )
    assert "Config Hash: 0854579fc1c4eef8" in single_hash
    assert "MIXED CONFIG HASHES" not in single_hash
    assert "ATR: 0 (0.0%)" in single_hash


def test_auditor_regressions_health_db_down_config_resilience_and_units(
    apc_tg_env, tmp_path, monkeypatch
):
    # 1. End-to-end /apc_health when SQLite path is unreadable/broken must NOT crash.
    bad_db_dir = tmp_path / "broken_sqlite_dir"
    bad_db_dir.mkdir()
    monkeypatch.setenv("DB_PATH", str(bad_db_dir))
    bot = RecordingBot()
    bot_main.handle_message(bot, _private_message(9001, "/apc_health"), "")
    assert len(bot.sent) == 1
    assert "SQLite: ⛔ ERROR" in bot.sent[-1]["text"]

    # 2. /apc_config must survive empty/None/partial dicts without KeyError/TypeError or literal "None".
    for mode in ("summary", "diff", "all"):
        for broken in ({}, {"parameters": None}, {"parameters": [{"parameter": "x", "discrepancy": True}]}):
            out = tg_views.format_config_message(broken, mode=mode)
            assert "None" not in out
            assert len(out) <= tg_views.TELEGRAM_SAFE_LIMIT

    # Summary block (including CONFIG_PARAMETER_UNUSED) must survive clipping with 30 discrepancies.
    many_disc = {
        "strategy_version": "1.2.4",
        "signal_model_version": "1.2.1",
        "schema_version": 15,
        "config_hash": "abc123",
        "historical_v121_status": HISTORICAL_CONFIG_UNKNOWN,
        "parameters": [
            {
                "parameter": f"param_{i:02d}",
                "documented_value": 1,
                "code_default_value": 2,
                "configured_value": 2,
                "effective_value": 2,
                "value_source": "DEFAULT",
                "consumed_by": "engine.test",
                "is_effective": i != 0,
                "status": CONFIG_PARAMETER_UNUSED if i == 0 else "EFFECTIVE",
                "discrepancy": True,
            }
            for i in range(30)
        ],
        "discrepancies": [f"param_{i:02d}" for i in range(30)],
        "unused_parameters": ["param_00"],
    }
    clipped_summary = tg_views.format_config_message(many_disc, mode="summary")
    assert len(clipped_summary) <= tg_views.TELEGRAM_SAFE_LIMIT
    assert f"{CONFIG_PARAMETER_UNUSED}: param_00" in clipped_summary
    assert "Всего параметров: 30 · Расхождений: 30" in clipped_summary

    # 3. Near-miss units: friction is ratio (x), stop_range is 4dp percent (%).
    nm_text = tg_views.format_nearmiss_message(
        [
            {
                "symbol": "SOLUSDT",
                "reference_exchange": "weex",
                "execution_exchange": "bingx",
                "eval_ts": 1_770_000_000,
                "nearmiss_tier": NEARMISS_TRUE,
                "group": "ECONOMICS",
                "check_key": "friction",
                "reason": "STOP_DOMINATED_BY_FRICTION",
                "value": 1.85,
                "threshold": ">= 2.20x",
                "score": 80,
                "unverified_checks": [],
            },
            {
                "symbol": "ETHUSDT",
                "reference_exchange": "weex",
                "execution_exchange": "bingx",
                "eval_ts": 1_770_000_000,
                "nearmiss_tier": NEARMISS_TRUE,
                "group": "ECONOMICS",
                "check_key": "stop_range",
                "reason": "STOP_TOO_TIGHT",
                "value": 0.4125,
                "threshold": 0.4840,
                "score": 78,
                "unverified_checks": [],
            },
        ]
    )
    assert "1.85x vs >= 2.20x" in nm_text
    assert "1.8500%" not in nm_text
    assert "0.4125% vs 0.4840%" in nm_text

    # 4. parse_nearmiss_args order-independence + explain empty scope / None attempt_no.
    assert tg_views.parse_nearmiss_args(["5", "all"])[0] == 5
    assert tg_views.parse_nearmiss_args(["all", "5"])[0] == 5
    exp_text = tg_views.format_explain_message(
        {
            "symbol": "SOLUSDT",
            "evaluation": {"side": "LONG", "status": "REJECTED"},
            "nearmiss_tier": NEARMISS_TRUE,
            "nearmiss_scope": "",
            "execution_attempts": [{"attempt_no": None, "venue": "bingx", "reject_reason": "ERR"}],
        }
    )
    assert "()" not in exp_text
    assert "#None" not in exp_text
    assert "#? BingX: ERR" in exp_text
