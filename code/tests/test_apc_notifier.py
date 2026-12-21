from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from unittest import mock

import pytest

from backend import db
from backend.apc import (
    APCBackgroundWorker,
    APCShadowRunner,
    Candle,
    Config,
    ContractMeta,
    MarketDataError,
    Quote,
    RunnerConfig,
    storage,
)
from backend.apc.notifier import (
    format_diagnostics_message,
    format_exit_message,
    format_last_evaluations,
    format_signal_message,
    format_tp1_message,
    format_tp2_message,
    format_stats_message,
    format_status_message,
    get_apc_admin_ids,
    is_apc_admin,
)
from bot import main as bot_main


def _norm(symbol: str) -> str:
    text = str(symbol or "").strip().upper()
    if text.startswith("CMT_"):
        text = text[4:]
    cleaned = "".join(ch for ch in text if ch.isalnum())
    return cleaned if cleaned.endswith(("USDT", "USDC", "USD")) else f"{cleaned}USDT"


class FakeMarketData:
    def __init__(self) -> None:
        self.metas: dict[tuple[str, str], ContractMeta] = {}
        self.candles: dict[tuple[str, str], list[Candle]] = {}
        self.quotes: dict[tuple[str, str], object] = {}

    def add_pair(self, exchange: str, symbol: str, tick_size: str = "0.01") -> None:
        ex = exchange.lower()
        sym = _norm(symbol)
        base = sym[:-4] if sym.endswith("USDT") else sym
        raw = f"{base}-USDT" if ex == "bingx" and sym.endswith("USDT") else sym
        self.metas[(ex, sym)] = ContractMeta(
            exchange=ex,
            symbol=sym,
            raw_symbol=raw,
            tick_size=Decimal(str(tick_size)),
            fetched_ts=0,
        )

    def set_candles(self, exchange: str, symbol: str, candles: list[Candle]) -> None:
        self.candles[(exchange.lower(), _norm(symbol))] = candles

    def set_quote(self, exchange: str, symbol: str, quote: object) -> None:
        self.quotes[(exchange.lower(), _norm(symbol))] = quote

    def get_contract_meta(self, exchange, symbol, now_ts=None):
        key = (str(exchange).lower(), _norm(symbol))
        if key in self.metas:
            return self.metas[key]
        raise MarketDataError("SYMBOL_NOT_FOUND", "missing")

    def fetch_closed_1m_candles(self, exchange, symbol, limit=26, now_ts=None):
        key = (str(exchange).lower(), _norm(symbol))
        value = self.candles.get(key)
        if value is None:
            raise MarketDataError("MISSING_CONTRACT_SPEC", "no candles")
        return self.metas[key], list(value)

    def fetch_recent_1m_candles(
        self, exchange, symbol, limit=5, include_open=True, now_ts=None
    ):
        key = (str(exchange).lower(), _norm(symbol))
        if key not in self.metas:
            raise MarketDataError("MISSING_CONTRACT_SPEC", "missing")
        value = self.candles.get(key)
        if value is None:
            raise MarketDataError("MISSING_CONTRACT_SPEC", "no candles")
        if isinstance(value, Exception):
            raise value
        cutoff = int(now_ts) if now_ts is not None else 10**18
        if include_open:
            cutoff += 60
        selected = [c for c in value if int(c.ts) <= cutoff]
        return self.metas[key], selected[-max(1, int(limit)):]

    def fetch_best_quote(self, exchange, symbol, now_ts=None):
        key = (str(exchange).lower(), _norm(symbol))
        value = self.quotes.get(key)
        if value is None:
            raise MarketDataError("MISSING_BID_ASK", "no quote")
        if isinstance(value, Exception):
            raise value
        return value


def reference_candles(confirmation_ts: int = 1440) -> list[Candle]:
    """v1.2.1 reference setup: ATR=50 ticks, score 75 (Grade B)."""
    shift = confirmation_ts - 1440
    history = [
        Candle(60 + 60 * i + shift, 10000, 10025, 9975, 10000, 1000)
        for i in range(21)
    ]
    return history + [
        Candle(1320 + shift, 10000, 10180, 9990, 10150, 3000),
        Candle(1380 + shift, 10145, 10148, 10080, 10120, 1200),
        Candle(1440 + shift, 10120, 10170, 10115, 10160, 1800),
    ]


def _signal_payload(**overrides):
    payload = {
        "kind": "signal_opened",
        "signal_id": "sol-1",
        "event_id": "evt-1",
        "exchange": "bingx",
        "symbol": "SOLUSDT",
        "side": "LONG",
        "entry_ticks": 10063,
        "stop_loss_ticks": 10026,
        "take_profit_ticks": 10151,
        "tp1_ticks": 10126,
        "be_stop_ticks": 10076,
        "tick_size": "0.01",
        "entry_price": 100.63,
        "stop_loss_price": 100.26,
        "take_profit_price": 101.51,
        "tp1_price": 101.26,
        "be_stop_price": 100.76,
        "tp1_fraction": 0.6,
        "pullback_candles": 1,
        "quantity": 5.0,
        "notional_usd": 503.15,
        "risk_usd": 2.5,
        "initial_risk_usd": 2.5,
        "net_rr": 1.5,
        "score": 75,
        "grade": "B",
        "data_coverage": 0.4286,
        "created_ts": 1440,
        "expires_ts": 1455,
        "opened_ts": 1441,
        "atr": 20.0,
        "atr_pct": 0.2,
        "rvol": 3.0,
        "impulse_atr": 2.75,
        "pullback_ratio": 27 / 55,
        "stop_pct": 37 / 10063 * 100,
        "spread_pct": 0.0199,
        "cost_ticks": 13,
        "oi_change_pct": None,
        "funding_rate_pct": None,
        "paper_equity_usd": 1000.0,
        "risk_per_trade_pct": 0.25,
        "max_position_sec": 600,
        "fee_bps_per_side": 5.0,
    }
    payload.update(overrides)
    return payload


@pytest.fixture
def apc_db(tmp_path, monkeypatch):
    path = tmp_path / "apc_notifier.db"
    monkeypatch.setenv("DB_PATH", str(path))
    db.init_db()
    return path


def test_format_signal_message_plain_text_and_missing_derivatives():
    text = format_signal_message(_signal_payload())
    assert "🟢 LONG — SOLUSDT" in text
    assert "Биржа: BingX" in text
    assert "Стратегия: APC v1.2.4" in text
    assert "B (75/100)" in text
    assert "Данные: 42.9%" in text
    assert "Вход: 100.63" in text
    assert "TP1 (60%): 101.26 (стоп -> БУ 100.76)" in text
    assert "TP2 (40%): 101.51" in text
    assert "Stop Loss: 10026" not in text
    assert "Stop Loss: 100.26" in text
    assert "Net RR: 1:1.50" in text
    assert "Импульс (2.75 ATR)" in text
    assert "Объём (x3.00)" in text
    assert "Откат: 49.1% (1 св.)" in text
    assert "ATR%: 0.20%" in text
    assert "Спред (%): 0.0199%" in text
    assert "OI Δ: нет данных" in text
    assert "Funding: нет данных" in text
    assert "Вход актуален до: 00:24:15 UTC" in text
    assert "Удержание: до 10 мин" in text
    assert "🧪 Режим: SHADOW (депозит $1000 · риск 0.25%)" in text
    assert "None" not in text
    assert "100.630000" not in text
    assert "━━━━━━━━━━━━━━━━━━━━━━" in text

    short_text = format_signal_message(
        _signal_payload(side="SHORT", symbol="BTCUSDT", tick_size="0.0001", entry_ticks=1006300)
    )
    assert "🔴 SHORT — BTCUSDT" in short_text
    assert "Вход: 100.6300" in short_text


def test_format_exit_message_variants():
    payload = {
        "kind": "trade_closed",
        "signal_id": "sig-1",
        "event_id": "evt-1",
        "exchange": "bingx",
        "symbol": "SOLUSDT",
        "side": "LONG",
        "exit_reason": "TAKE_PROFIT",
        "exit_ticks": 10149,
        "entry_ticks": 10063,
        "tick_size": "0.01",
        "actual_entry": 100.63,
        "actual_exit": 101.49,
        "gross_pnl_usd": 4.3,
        "commission_usd": 0.5053,
        "net_pnl_usd": 3.7947,
        "result_r": 1.5,
        "mae_pct": 0.13,
        "mfe_pct": 0.27,
        "duration_sec": 65,
    }
    text = format_exit_message(payload)
    assert "✅ TAKE PROFIT — SOLUSDT" in text
    assert "Направление: LONG" in text
    assert "Биржа: BingX" in text
    assert "Вход: 100.63" in text
    assert "Выход: 101.49" in text
    assert "Время в сделке: 1m 05s" in text
    assert "Gross PnL: +4.30 USDT" in text
    assert "Комиссии: −0.51 USDT" in text
    assert "Net PnL: +3.79 USDT" in text
    assert "Результат: +1.50R" in text
    assert "MFE: +0.27%" in text
    assert "MAE: -0.13%" in text
    assert "None" not in text

    stop_text = format_exit_message(
        {
            **payload,
            "exit_reason": "STOP_LOSS",
            "net_pnl_usd": -2.452175,
            "gross_pnl_usd": -1.95,
            "result_r": -0.98,
            "exit_ticks": 10024,
        }
    )
    assert "🛑 STOP LOSS — SOLUSDT" in stop_text
    assert "Выход: 100.24" in stop_text
    assert "Net PnL: −2.45 USDT" in stop_text
    assert "Результат: -0.98R" in stop_text

    be_text = format_exit_message(
        {
            **payload,
            "exit_reason": "BREAKEVEN_STOP",
            "tp1_hit": True,
            "tp1_fraction": 0.6,
            "net_pnl_usd": 1.545825,
        }
    )
    assert "🛡️ BREAKEVEN STOP — SOLUSDT" in be_text
    assert "60% позиции ранее закрыто по TP1" in be_text
    assert "None" not in be_text

    timeout_text = format_exit_message({**payload, "exit_reason": "TIMEOUT"})
    assert "⌛ TIMEOUT — SOLUSDT" in timeout_text


def test_format_tp1_message():
    payload = _signal_payload()
    text = format_tp1_message(payload)
    assert "🎯 TP1 + БЕЗУБЫТОК — SOLUSDT" in text
    assert "60%" in text
    assert "101.26" in text
    assert "100.76" in text
    assert "TP2" in text
    assert "101.51" in text
    assert "None" not in text


def test_format_status_message_with_open_trade_and_cooldowns():
    status = {
        "paused": False,
        "pending_candidates": 2,
        "open_trades": 1,
        "open_virtual_trades": [
            {
                "symbol": "SOLUSDT",
                "side": "LONG",
                "tick_size": "0.01",
                "entry_ticks": 10063,
                "stop_loss_ticks": 10026,
                "take_profit_ticks": 10151,
                "actual_entry": 100.63,
                "mfe_pct": 0.27,
                "mae_pct": 0.13,
            }
        ],
        "symbol_cooldowns": {"SOLUSDT": 2000, "ETHUSDT": 3000},
        "loss_streak_cooldown_until": 4000,
        "loss_streak_cooldown_active": True,
        "consecutive_losses": 0,
    }
    text = format_status_message(status, True, 5)
    assert "Фоновый воркер (APC_ENABLED): ВКЛ" in text
    assert "Статус приёма: АКТИВЕН" in text
    assert "Интервал опроса: 5 сек" in text
    assert "Кандидатов в очереди: 2" in text
    assert "Открытых виртуальных сделок: 1" in text
    assert "SOLUSDT LONG: вход 100.63 · стоп 100.26 · тейк 101.51" in text
    assert "MFE: +0.27% · MAE: -0.13%" in text
    assert "SOLUSDT: до 00:33:20 UTC" in text
    assert "ETHUSDT: до 00:50:00 UTC" in text
    assert "Глобальный кулдаун серии убытков: до 01:06:40 UTC" in text
    assert "None" not in text

    paused = format_status_message(
        {
            "paused": True,
            "pending_candidates": 0,
            "open_trades": 0,
            "open_virtual_trades": [],
            "symbol_cooldowns": {},
            "loss_streak_cooldown_until": 0,
            "loss_streak_cooldown_active": False,
            "consecutive_losses": 0,
        },
        False,
        5,
    )
    assert "Фоновый воркер (APC_ENABLED): ВЫКЛ" in paused
    assert "Статус приёма: ПАУЗА" in paused
    assert "Кулдауны по символам: нет" in paused
    assert "Глобальный кулдаун серии убытков: нет" in paused
    assert "None" not in paused


def test_format_stats_message_two_blocks():
    summary_24h = {
        "total_events": 4,
        "signals_count": 1,
        "rejected_count": 2,
        "expired_count": 1,
        "open_trades": 1,
        "closed_trades": 3,
        "win_rate_pct": 66.67,
        "expectancy_r": 0.25,
        "gross_pnl_usd": 2.95,
        "commission_usd": 1.107475,
        "net_pnl_usd": 1.842525,
        "avg_mae_pct": 0.6333,
        "avg_mfe_pct": 0.8333,
        "top_rejections": [("NO_BREAKOUT", 2), ("LOW_RELATIVE_VOLUME", 1)],
    }
    summary_all = {
        **summary_24h,
        "total_events": 10,
        "closed_trades": 4,
        "win_rate_pct": 75.0,
        "expectancy_r": 0.3125,
        "gross_pnl_usd": 3.95,
        "net_pnl_usd": 2.842525,
        "top_rejections": [],
    }
    text = format_stats_message(summary_24h, summary_all)
    assert "За 24 часа" in text
    assert "За всё время" in text
    assert "События: 4" in text
    assert "События: 10" in text
    assert "Сигналы / отказы / истёкшие: 1 / 2 / 1" in text
    assert "Win Rate %: 66.67" in text
    assert "Win Rate %: 75.00" in text
    assert "Expectancy (R): +0.25R" in text
    assert "Expectancy (R): +0.31R" in text
    assert "Gross PnL: +2.95 USDT" in text
    assert "Комиссии: 1.11 USDT" in text
    assert "Net PnL: +1.84 USDT" in text
    assert "NO_BREAKOUT: 2" in text
    assert "LOW_RELATIVE_VOLUME: 1" in text
    assert "Топ-5 причин отказа:\n• нет" in text
    assert "None" not in text


def test_format_last_evaluations_and_recent_trades():
    evaluations = [
        {
            "eval_ts": 1440,
            "symbol": "SOLUSDT",
            "exchange": "bingx",
            "status": "SIGNAL",
            "rejection_reason": None,
            "atr_pct": 0.2,
            "rvol": 3.0,
            "impulse_atr": 2.75,
            "pullback_ratio": 27 / 55,
            "spread_pct": 0.0199,
        },
        {
            "eval_ts": 1380,
            "symbol": "ADAUSDT",
            "exchange": "weex",
            "status": "REJECTED",
            "rejection_reason": "PULLBACK_OUT_OF_RANGE",
            "atr_pct": 0.3,
            "rvol": 2.1,
            "impulse_atr": 2.0,
            "pullback_ratio": 0.1,
            "spread_pct": 0.02,
        },
    ]
    trades = [
        {
            "exit_ts": 1500,
            "symbol": "SOLUSDT",
            "exit_reason": "TAKE_PROFIT",
            "net_pnl_usd": 3.7947,
            "result_r": 1.5,
        }
    ]
    text = format_last_evaluations(evaluations, trades)
    assert "00:24:00 UTC · SOLUSDT · BingX · SIGNAL" in text
    assert "00:23:00 UTC · ADAUSDT · WEEX · REJECTED — PULLBACK_OUT_OF_RANGE" in text
    assert "ATR%: 0.20% · RVOL: x3.00 · Impulse ATR: 2.75 · Pullback%: 49.1% · Spread%: 0.0199%" in text
    assert "ATR%: 0.30% · RVOL: x2.10 · Impulse ATR: 2.00 · Pullback%: 10.0% · Spread%: 0.0200%" in text
    assert "00:25:00 UTC · SOLUSDT · TAKE_PROFIT · Net: +3.79 USDT · +1.50R" in text
    assert "None" not in text

    empty = format_last_evaluations([], [])
    assert "Оценок пока нет." in empty
    assert "• нет" in empty
    assert "None" not in empty


def test_admin_ids_override_and_fallback(monkeypatch):
    monkeypatch.setenv("ADMIN_TELEGRAM_IDS", "111, 222")
    monkeypatch.setenv("ALLOWED_TELEGRAM_IDS", "333")
    monkeypatch.setenv("APC_ADMIN_CHAT_IDS", "555, 666, bad")
    assert get_apc_admin_ids() == {555, 666}
    assert is_apc_admin(555) is True
    assert is_apc_admin(111) is False
    monkeypatch.setenv("APC_ADMIN_CHAT_IDS", "")
    assert get_apc_admin_ids() == {111, 222}
    assert is_apc_admin(222) is True


def test_runner_waits_for_confirmation_candle_publication(apc_db):
    provider = FakeMarketData()
    provider.add_pair("bingx", "SOLUSDT", "0.01")
    full = reference_candles(1440)
    provider.set_candles("bingx", "SOLUSDT", full[:-1])  # latest closed = 1380
    provider.set_quote("bingx", "SOLUSDT", Quote(1445, 10160, 10162))
    runner = APCShadowRunner(RunnerConfig(engine_config=Config()), market_data=provider)
    assert runner.ingest_candidates(
        [
            {
                "event_id": "evt-delay",
                "symbol": "SOLUSDT",
                "event_type": "VOLUME_SURGE",
                "direction": "UP",
                "event_ts": 1320,
                "received_ts": 1320,
            }
        ],
        now_ts=1320,
    ) == ["evt-delay"]

    # t=1441: the 1440 candle is not published yet -> candidate stays queued.
    assert runner.step(now_ts=1441) == []
    assert runner.get_runtime_status(now_ts=1441)["pending_candidates"] == 1
    assert storage.get_open_virtual_trades() == []
    assert storage.get_recent_evaluations(limit=5) == []

    # t=1445: the 1440 candle appeared -> signal forms.
    provider.set_candles("bingx", "SOLUSDT", full)
    notifications = runner.step(now_ts=1445)
    assert len(notifications) == 1
    assert notifications[0]["kind"] == "signal_opened"
    assert len(storage.get_open_virtual_trades()) == 1


def test_runner_candle_delay_timeout(apc_db):
    provider = FakeMarketData()
    provider.add_pair("bingx", "SOLUSDT", "0.01")
    provider.set_candles("bingx", "SOLUSDT", reference_candles(1440)[:-1])
    runner = APCShadowRunner(RunnerConfig(engine_config=Config()), market_data=provider)
    runner.ingest_candidates(
        [
            {
                "event_id": "evt-delay-timeout",
                "symbol": "SOLUSDT",
                "event_type": "VOLUME_SURGE",
                "direction": "UP",
                "event_ts": 1320,
                "received_ts": 1320,
            }
        ],
        now_ts=1320,
    )
    notifications = runner.step(now_ts=1456)  # confirmation 1440 + ttl 15 + 1
    assert len(notifications) == 1
    assert notifications[0]["reason"] == "CANDLE_DELAY_TIMEOUT"
    assert storage.get_recent_evaluations(limit=1)[0]["rejection_reason"] == "CANDLE_DELAY_TIMEOUT"
    assert runner.get_runtime_status(now_ts=1456)["pending_candidates"] == 0


def test_background_worker_run_once_and_admin_delivery(apc_db, monkeypatch):
    monkeypatch.setenv("APC_ADMIN_CHAT_IDS", "9001, 9002")
    provider = FakeMarketData()
    exchange = "bingx"
    symbol = "SOLUSDT"
    event_ts = 1_700_000_100
    confirmation_ts = event_ts + 120
    step_now = confirmation_ts + 1
    provider.add_pair(exchange, symbol, "0.01")
    provider.set_candles(exchange, symbol, reference_candles(confirmation_ts))
    provider.set_quote(exchange, symbol, Quote(step_now, 10160, 10162))

    created_at = (
        datetime.fromtimestamp(event_ts, timezone.utc)
        .replace(microsecond=0)
        .isoformat()
    )
    db.insert_radar_events(
        [
            {
                "source": "market",
                "external_id": "radar-worker-1",
                "symbol": "SOL",
                "event_type": "PUMP",
                "direction": "UP",
                "price": 100.0,
                "meta": {"oi_change_pct": 1.5, "funding_rate_pct": 0.01},
                "created_at": created_at,
            }
        ]
    )

    sent: list[tuple[int, str]] = []
    worker = APCBackgroundWorker(
        config=RunnerConfig(engine_config=Config()),
        provider=provider,
        send_message=lambda chat_id, text: sent.append((chat_id, text)),
    )

    worker.run_once(now_ts=event_ts + 1)
    assert sent == []
    assert worker.runner.get_runtime_status(now_ts=step_now)["pending_candidates"] == 1

    worker.run_once(now_ts=step_now)
    assert len(sent) == 2
    assert {chat_id for chat_id, _ in sent} == {9001, 9002}
    assert all("🟢 LONG — SOLUSDT" in text for _, text in sent)
    assert all("APC v1.2.4" in text for _, text in sent)
    assert len(storage.get_open_virtual_trades()) == 1

    exit_now = step_now + 10
    provider.set_quote(exchange, symbol, Quote(exit_now, 10370, 10372))
    worker.run_once(now_ts=exit_now)
    assert len(sent) == 6
    assert all("🎯 TP1 + БЕЗУБЫТОК — SOLUSDT" in text for _, text in sent[2:4])
    exit_messages = [text for _, text in sent[4:]]
    assert all("✅ TAKE PROFIT — SOLUSDT" in text for text in exit_messages)
    closed = storage.get_recent_closed_trades(limit=1)
    assert len(closed) == 1 and closed[0]["status"] == "CLOSED"


def test_background_worker_tp1_and_breakeven_delivery(apc_db, monkeypatch):
    monkeypatch.setenv("APC_ADMIN_CHAT_IDS", "9001")
    provider = FakeMarketData()
    exchange = "bingx"
    symbol = "SOLUSDT"
    event_ts = 1_700_000_100
    confirmation_ts = event_ts + 120
    step_now = confirmation_ts + 1
    provider.add_pair(exchange, symbol, "0.01")
    provider.set_candles(exchange, symbol, reference_candles(confirmation_ts))
    provider.set_quote(exchange, symbol, Quote(step_now, 10160, 10162))

    created_at = (
        datetime.fromtimestamp(event_ts, timezone.utc)
        .replace(microsecond=0)
        .isoformat()
    )
    db.insert_radar_events(
        [
            {
                "source": "market",
                "external_id": "radar-worker-tp1",
                "symbol": "SOL",
                "event_type": "PUMP",
                "direction": "UP",
                "price": 100.0,
                "created_at": created_at,
            }
        ]
    )

    sent: list[tuple[int, str]] = []
    worker = APCBackgroundWorker(
        config=RunnerConfig(engine_config=Config()),
        provider=provider,
        send_message=lambda chat_id, text: sent.append((chat_id, text)),
    )
    worker.run_once(now_ts=event_ts + 1)
    worker.run_once(now_ts=step_now)
    assert len(sent) == 1
    assert "🟢 LONG — SOLUSDT" in sent[0][1]

    tp1_now = step_now + 10
    provider.set_quote(exchange, symbol, Quote(tp1_now, 10282, 10284))
    worker.run_once(now_ts=tp1_now)
    assert len(sent) == 2
    assert "🎯 TP1 + БЕЗУБЫТОК — SOLUSDT" in sent[1][1]
    assert "70%" in sent[1][1]
    assert "102.82" in sent[1][1]

    be_trigger_now = tp1_now + 10
    provider.set_quote(exchange, symbol, Quote(be_trigger_now, 10315, 10317))
    worker.run_once(now_ts=be_trigger_now)
    assert len(sent) == 2  # BE trigger only moves the stop, no notification

    be_now = be_trigger_now + 10
    provider.set_quote(exchange, symbol, Quote(be_now, 10184, 10186))
    worker.run_once(now_ts=be_now)
    assert len(sent) == 3
    assert "🛡️ BREAKEVEN STOP — SOLUSDT" in sent[2][1]
    assert "70% позиции ранее закрыто по TP1" in sent[2][1]


def test_background_worker_start_stop(apc_db):
    provider = FakeMarketData()
    worker = APCBackgroundWorker(
        config=RunnerConfig(engine_config=Config()),
        provider=provider,
        send_message=lambda chat_id, text: None,
        poll_interval_sec=0.01,
    )
    worker.start()
    try:
        assert worker.is_running is True
    finally:
        worker.stop()
    assert worker.is_running is False


class RecordingBot:
    def __init__(self) -> None:
        self.sent: list[dict] = []

    def send(self, chat_id: int, text: str, keyboard: dict | None = None, parse_mode: str | None = None):
        self.sent.append(
            {
                "chat_id": chat_id,
                "text": text,
                "keyboard": keyboard,
                "parse_mode": parse_mode,
            }
        )


def _private_message(user_id: int, text: str) -> dict:
    return {
        "from": {"id": user_id, "username": f"u{user_id}"},
        "chat": {"id": user_id, "type": "private"},
        "text": text,
    }


def test_bot_apc_commands_admin_and_non_admin(monkeypatch, tmp_path):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "bot_apc.db"))
    monkeypatch.setenv("ADMIN_TELEGRAM_IDS", "9001")
    monkeypatch.setenv("ALLOWED_TELEGRAM_IDS", "9001,9002")
    monkeypatch.setenv("APC_ADMIN_CHAT_IDS", "")
    monkeypatch.setenv("APC_ENABLED", "false")
    monkeypatch.setenv("ENCRYPTION_KEY", "test-key")
    monkeypatch.setattr(bot_main, "_APC_WORKER", None)
    db.init_db()

    commands = ("/apc", "/apc_status", "/apc_stats", "/apc_last", "/apc_pause", "/apc_resume")
    with mock.patch.object(bot_main.bot_copilot, "handle_bot_message") as copilot_mock:
        bot = RecordingBot()
        for cmd in commands:
            bot.sent.clear()
            bot_main.handle_message(bot, _private_message(9001, cmd), "")
            assert len(bot.sent) == 1
            entry = bot.sent[-1]
            assert entry["chat_id"] == 9001
            assert entry["parse_mode"] is None
            assert "None" not in entry["text"]
            if cmd in ("/apc", "/apc_status"):
                assert "APC Shadow — статус" in entry["text"]
                assert "Фоновый воркер (APC_ENABLED): ВЫКЛ" in entry["text"]
                assert "Статус приёма:" in entry["text"]
            elif cmd == "/apc_stats":
                assert "За 24 часа" in entry["text"]
                assert "За всё время" in entry["text"]
            elif cmd == "/apc_last":
                assert "APC — последние оценки" in entry["text"]
            elif cmd == "/apc_pause":
                assert "ПАУЗА" in entry["text"]
                assert storage.is_apc_paused() is True
            else:
                assert "возобновлён" in entry["text"]
                assert storage.is_apc_paused() is False

        for cmd in commands:
            bot.sent.clear()
            bot_main.handle_message(bot, _private_message(9002, cmd), "")
            assert len(bot.sent) == 1
            entry = bot.sent[-1]
            assert entry["chat_id"] == 9002
            assert entry["parse_mode"] is None
            assert entry["text"] == "Команда доступна только администратору."
        copilot_mock.assert_not_called()


def test_format_signal_message_grade_a_runner_and_grade_b_two_leg():
    grade_a = format_signal_message(
        _signal_payload(
            grade="A",
            score=85,
            risk_pct=0.35,
            tp1_steps=6,
            tp2_steps=3,
            runner_steps=3,
            tp1_fraction=0.5,
            sl_stage1_ticks=10134,
            be_trigger_ticks=10315,
            lot_step_distortion=True,
        )
    )
    assert "Класс: A (85/100)" in grade_a
    assert "риск 0.35%" in grade_a
    assert "TP1 (50%):" in grade_a
    assert "TP2 (25%):" in grade_a
    assert "Runner (25%): 2-свечной трейлинг" in grade_a
    assert "Стоп Stage1 / БУ: 101.34 -> 103.15" in grade_a
    assert "⚠️" in grade_a and "lot_step_distortion" in grade_a
    assert "None" not in grade_a
    assert len(grade_a) < 3900

    grade_b = format_signal_message(
        _signal_payload(
            grade="B",
            score=75,
            risk_pct=0.20,
            tp1_steps=7,
            tp2_steps=3,
            runner_steps=0,
            tp1_fraction=0.70,
        )
    )
    assert "Класс: B (75/100)" in grade_b
    assert "риск 0.20%" in grade_b
    assert "TP1 (70%):" in grade_b
    assert "TP2 (30%):" in grade_b
    assert "Runner (" not in grade_b
    assert "None" not in grade_b


def test_format_tp2_message_and_worker_broadcast(apc_db, monkeypatch):
    payload = _signal_payload(
        kind="trade_tp2",
        symbol="SOLUSDT",
        tp2_exit_price=103.70,
        tp2_exit_ticks=10370,
        current_sl=10184,
        exit_stage="STAGE_3_RUNNER",
        remaining_steps=3,
        runner_steps=3,
    )
    text = format_tp2_message(payload)
    assert "🚀 TP2 + RUNNER — SOLUSDT" in text
    assert "103.70" in text
    assert "2-bar Runner Trail" in text
    assert "101.84" in text
    assert "None" not in text
    assert len(text) < 3900

    monkeypatch.setenv("APC_ADMIN_CHAT_IDS", "9001")
    sent: list[tuple[int, str]] = []
    worker = APCBackgroundWorker(
        config=RunnerConfig(engine_config=Config()),
        provider=FakeMarketData(),
        send_message=lambda chat_id, text: sent.append((chat_id, text)),
    )
    assert callable(getattr(worker.runner, "_on_trade_tp2", None))
    worker._on_trade_tp2(payload)
    assert len(sent) == 1
    assert sent[0][0] == 9001
    assert "🚀 TP2 + RUNNER — SOLUSDT" in sent[0][1]


def test_format_diagnostics_message_plain_text_no_none_and_limited(apc_db):
    diag = storage.get_apc_diagnostics(strategy_version="1.2.1")
    text = format_diagnostics_message(diag)
    assert "1. Классы Grade" in text
    assert "2. Ширина стопа D%" in text
    assert "3. Длина отката k и выходы" in text
    assert "4. MFE / MAE по исходам" in text
    assert "Готовность к Live (0/150 сделок)" in text
    assert "✅" not in text
    assert "NOT_OBSERVED" in text
    assert "None" not in text
    assert len(text) < 3900


def test_format_diagnostics_live_readiness_honest_states():
    base = {
        "strategy_version": "1.2.4",
        "by_grade": {},
        "by_stop_bucket": {},
        "by_pullback_k": {},
        "mfe_mae_by_outcome": {},
        "timeout_share_pct": 0.0,
    }
    # 1) trades == 0 -> NOT_OBSERVED, zero green checkmarks
    zero_text = format_diagnostics_message(
        {
            **base,
            "live_readiness": {
                "trades_cnt": 0,
                "min_trades_target": 150,
                "expectancy_r": 0.0,
                "profit_factor": None,
                "timeout_share_pct": 0.0,
                "net_r_ex_top2": 0.0,
                "net_pnl_ex_top2_usd": 0.0,
                "max_losing_streak": 0,
                "ready_for_live": False,
            },
        }
    )
    assert "✅" not in zero_text
    assert "NOT_OBSERVED" in zero_text
    assert "⛔ РАНО к Live (NOT_OBSERVED)" in zero_text

    # 2) 0 < trades < target -> INSUFFICIENT_DATA, zero green checkmarks
    small_text = format_diagnostics_message(
        {
            **base,
            "live_readiness": {
                "trades_cnt": 12,
                "min_trades_target": 150,
                "expectancy_r": 0.45,
                "profit_factor": 2.1,
                "timeout_share_pct": 5.0,
                "net_r_ex_top2": 3.5,
                "net_pnl_ex_top2_usd": 35.0,
                "max_losing_streak": 1,
                "ready_for_live": False,
            },
        }
    )
    assert "✅" not in small_text
    assert "INSUFFICIENT_DATA" in small_text
    assert "⛔ РАНО к Live (INSUFFICIENT_DATA)" in small_text

    # 3) trades >= target -> actual pass/fail checks evaluated
    full_text = format_diagnostics_message(
        {
            **base,
            "live_readiness": {
                "trades_cnt": 150,
                "min_trades_target": 150,
                "expectancy_r": 0.25,
                "profit_factor": 1.5,
                "timeout_share_pct": 12.0,
                "net_r_ex_top2": 10.0,
                "net_pnl_ex_top2_usd": -5.0,
                "max_losing_streak": 4,
                "ready_for_live": False,
            },
        }
    )
    assert "✅ Сделок: 150/150" in full_text
    assert "✅ Expectancy R: +0.25R" in full_text
    assert "⛔ Net PnL без топ-2: −5.00 USDT" in full_text
    assert "ℹ️ Макс. серия убытков: 4" in full_text
    assert "NOT_OBSERVED" not in full_text
    assert "INSUFFICIENT_DATA" not in full_text


def test_bot_apc_diag_and_version_filtered_stats(monkeypatch, apc_db):
    monkeypatch.setenv("ADMIN_TELEGRAM_IDS", "9001")
    monkeypatch.setenv("ALLOWED_TELEGRAM_IDS", "9001,9002")
    monkeypatch.setenv("APC_ADMIN_CHAT_IDS", "")
    monkeypatch.setenv("APC_ENABLED", "false")
    monkeypatch.setenv("ENCRYPTION_KEY", "test-key")
    monkeypatch.setattr(bot_main, "_APC_WORKER", None)
    db.init_db()

    with mock.patch.object(bot_main.bot_copilot, "handle_bot_message") as copilot_mock:
        bot = RecordingBot()
        for cmd in ("/apc_diag", "/apc_diag all", "/apc_stats 1.2.1", "/apc_stats all"):
            bot.sent.clear()
            bot_main.handle_message(bot, _private_message(9001, cmd), "")
            assert len(bot.sent) == 1
            entry = bot.sent[-1]
            assert entry["chat_id"] == 9001
            assert entry["parse_mode"] is None
            assert "None" not in entry["text"]
            assert len(entry["text"]) < 3900
            if cmd.startswith("/apc_diag"):
                assert "APC — диагностика" in entry["text"]
                assert "1. Классы Grade" in entry["text"]
                if cmd.endswith("all"):
                    assert "все версии" in entry["text"]
                else:
                    assert "1.2.4" in entry["text"]
            else:
                assert "За 24 часа" in entry["text"]
                assert "За всё время" in entry["text"]
                if "1.2.1" in cmd:
                    assert "v1.2.1" in entry["text"]
                else:
                    assert "все версии" in entry["text"]

        for cmd in ("/apc_diag", "/apc_diag all", "/apc_stats 1.2.1"):
            bot.sent.clear()
            bot_main.handle_message(bot, _private_message(9002, cmd), "")
            assert len(bot.sent) == 1
            entry = bot.sent[-1]
            assert entry["parse_mode"] is None
            assert entry["text"] == "Команда доступна только администратору."
        copilot_mock.assert_not_called()


def test_format_signal_message_four_decimal_spread_raw_priority():
    wide = format_signal_message(
        _signal_payload(spread_pct=0.02, spread_pct_raw=0.0437)
    )
    assert "Спред (%): 0.0437%" in wide
    assert "0.0200%" not in wide
    thin = format_signal_message(
        _signal_payload(spread_pct=0.02, spread_pct_raw=0.0032)
    )
    assert "Спред (%): 0.0032%" in thin
    assert "None" not in wide and "None" not in thin


def test_format_last_evaluations_four_decimals_basis_skew_and_length():
    evaluations = [
        {
            "eval_ts": 1440,
            "symbol": "SOLUSDT",
            "exchange": "bingx",
            "status": "SIGNAL",
            "rejection_reason": None,
            "atr_pct": 0.2,
            "rvol": 3.0,
            "impulse_atr": 2.75,
            "pullback_ratio": 0.5,
            "spread_pct": 0.02,
            "spread_pct_raw": 0.0437,
            "reference_exchange": "binance",
            "signed_basis_pct": 0.1863,
            "abs_basis_pct": 0.1863,
            "quote_time_skew_ms": 68,
        },
        {
            "eval_ts": 1380,
            "symbol": "ADAUSDT",
            "exchange": "weex",
            "status": "REJECTED",
            "rejection_reason": "SPREAD_TOO_HIGH",
            "atr_pct": 0.3,
            "rvol": 2.1,
            "impulse_atr": 2.0,
            "pullback_ratio": 0.1,
            "spread_pct": 0.02,
            "spread_pct_raw": 0.0032,
            "abs_basis_pct": 0.1863,
        },
    ]
    text = format_last_evaluations(evaluations, [])
    assert "Spread%: 0.0437%" in text
    assert "Spread%: 0.0032%" in text
    assert "Ref: binance · Basis: +0.1863% · Skew: 68ms" in text
    assert "Basis: 0.1863%" in text
    assert "None" not in text
    assert len(text) < 3900


def test_format_status_message_exposes_v123_version():
    text = format_status_message(
        {
            "paused": False,
            "pending_candidates": 0,
            "open_trades": 0,
            "open_virtual_trades": [],
            "symbol_cooldowns": {},
            "loss_streak_cooldown_until": 0,
            "loss_streak_cooldown_active": False,
            "consecutive_losses": 0,
        },
        True,
        5,
    )
    assert "Стратегия: APC v1.2.4" in text
    assert "None" not in text


# ====================================================================
# Gate 2 (APC v1.2.4) worker / notification tests
# ====================================================================

import sqlite3  # noqa: E402

from backend.apc import APC_VERSION  # noqa: E402
from backend.apc.lifecycle import APCCandidateRecord  # noqa: E402


def test_gate2_worker_redelivers_unnotified_entry_once_after_restart(apc_db, monkeypatch):
    monkeypatch.setenv("APC_ADMIN_CHAT_IDS", "9001")
    provider = FakeMarketData()
    exchange = "bingx"
    symbol = "SOLUSDT"
    event_ts = 1_700_000_100
    confirmation_ts = event_ts + 120
    step_now = confirmation_ts + 1
    provider.add_pair(exchange, symbol, "0.01")
    provider.set_candles(exchange, symbol, reference_candles(confirmation_ts))
    provider.set_quote(exchange, symbol, Quote(step_now, 10160, 10162))
    config = RunnerConfig(engine_config=Config(entry_ttl_sec=30))
    # Simulated crash: the trade is committed atomically (entry_notified=0)
    # but the process dies before the Telegram card is sent.
    runner = APCShadowRunner(config=config, market_data=provider)
    assert runner.ingest_candidates(
        [
            {
                "event_id": "evt-restart-notify",
                "symbol": symbol,
                "event_type": "VOLUME_SURGE",
                "direction": "UP",
                "event_ts": event_ts,
                "received_ts": event_ts,
                "vol_24h_usd": 25_000_000.0,
            }
        ],
        now_ts=event_ts,
    ) == ["evt-restart-notify"]
    opened = runner.step(now_ts=step_now)
    assert len(opened) == 1 and opened[0]["kind"] == "signal_opened"
    trade = storage.get_open_virtual_trades()[0]
    assert trade["entry_notified"] == 0
    assert len(storage.get_unnotified_open_trades(strategy_version=APC_VERSION)) == 1

    sent: list[tuple[int, str]] = []
    provider.set_quote(exchange, symbol, Quote(step_now + 1, 10160, 10162))
    worker = APCBackgroundWorker(
        config=config,
        provider=provider,
        send_message=lambda chat_id, text: sent.append((chat_id, text)),
    )
    worker.run_once(now_ts=step_now + 1)
    assert len(sent) == 1
    assert "🟢 LONG — SOLUSDT" in sent[0][1]
    assert "APC v1.2.4" in sent[0][1]
    trade = storage.get_open_virtual_trades()[0]
    assert trade["entry_notified"] == 1
    assert storage.get_unnotified_open_trades(strategy_version=APC_VERSION) == []

    provider.set_quote(exchange, symbol, Quote(step_now + 2, 10160, 10162))
    worker.run_once(now_ts=step_now + 2)
    assert len(sent) == 1  # exactly once, no duplicate card
    assert len(storage.get_open_virtual_trades()) == 1  # no duplicate trade


def test_gate2_worker_sqlite_open_failure_sends_no_false_signal(apc_db, monkeypatch):
    monkeypatch.setenv("APC_ADMIN_CHAT_IDS", "9001")
    provider = FakeMarketData()
    exchange = "bingx"
    symbol = "SOLUSDT"
    event_ts = 1_700_000_100
    confirmation_ts = event_ts + 120
    step_now = confirmation_ts + 1
    provider.add_pair(exchange, symbol, "0.01")
    provider.set_candles(exchange, symbol, reference_candles(confirmation_ts))
    provider.set_quote(exchange, symbol, Quote(step_now, 10160, 10162))
    created_at = (
        datetime.fromtimestamp(event_ts, timezone.utc)
        .replace(microsecond=0)
        .isoformat()
    )
    db.insert_radar_events(
        [
            {
                "source": "market",
                "external_id": "radar-worker-sqlite",
                "symbol": "SOL",
                "event_type": "PUMP",
                "direction": "UP",
                "price": 100.0,
                "created_at": created_at,
            }
        ]
    )
    sent: list[tuple[int, str]] = []
    worker = APCBackgroundWorker(
        config=RunnerConfig(engine_config=Config(entry_ttl_sec=30)),
        provider=provider,
        send_message=lambda chat_id, text: sent.append((chat_id, text)),
    )
    worker.run_once(now_ts=event_ts + 1)
    original_open = storage.open_virtual_trade_atomic
    calls = {"count": 0}

    def flaky_open(*args, **kwargs):
        calls["count"] += 1
        if calls["count"] == 1:
            raise sqlite3.OperationalError("database is locked")
        return original_open(*args, **kwargs)

    monkeypatch.setattr(storage, "open_virtual_trade_atomic", flaky_open)
    worker.run_once(now_ts=step_now)  # must not raise
    assert sent == []
    assert storage.get_open_virtual_trades() == []
    status = worker.runner.get_runtime_status(now_ts=step_now)
    assert status["db_health"]["ok"] is False
    assert status["db_health"]["error_count"] >= 1
    rows = storage.get_recent_evaluations(limit=10)
    assert all(row["status"] != "SIGNAL" for row in rows)

    # Next retry with a fresh quote succeeds and the real signal card is delivered once.
    provider.set_quote(exchange, symbol, Quote(step_now + 2, 10160, 10162))
    worker.run_once(now_ts=step_now + 2)
    assert len(sent) == 1
    assert "🟢 LONG — SOLUSDT" in sent[0][1]
    assert len(storage.get_open_virtual_trades()) == 1


def test_gate2_worker_priority_polls_open_position_before_candidate_queue(apc_db, monkeypatch):
    monkeypatch.setenv("APC_ADMIN_CHAT_IDS", "9001")
    provider = FakeMarketData()
    exchange = "bingx"
    symbol = "ETHUSDT"
    provider.add_pair(exchange, symbol, "0.01")
    provider.set_candles(exchange, symbol, [])
    provider.set_quote(exchange, symbol, Quote(1100, 10020, 10022))
    storage.open_virtual_trade(
        signal_id="open-active",
        event_id="evt-open-active",
        exchange=exchange,
        symbol=symbol,
        side="LONG",
        tick_size="0.01",
        entry_ticks=10063,
        stop_loss_ticks=10026,
        take_profit_ticks=10151,
        tp1_ticks=10126,
        be_stop_ticks=10076,
        tp1_price=101.26,
        be_stop_price=100.76,
        tp1_fraction=0.6,
        signal_ts=900,
        entry_ts=1000,
        planned_entry=100.63,
        actual_entry=100.63,
        stop_loss=100.26,
        take_profit=101.51,
        quantity=5.0,
        notional_usd=503.15,
        initial_risk_usd=2.5,
        strategy_version=APC_VERSION,
        tp1_steps=3,
        tp2_steps=2,
        remaining_steps=5,
    )
    # 40 due candidates in the queue.
    for index in range(40):
        storage.upsert_candidate(
            APCCandidateRecord(
                candidate_id=f"cand:queue:{index}",
                strategy_version=APC_VERSION,
                symbol=f"Q{index}USDT",
                direction="LONG",
                primary_event_id=f"evt-q-{index}",
                event_market_ts=1000,
                event_received_ts=1000,
                created_ts=1000,
                expires_ts=5000,
                next_evaluation_ts=1000,
                state="DETECTED",
                updated_ts=1000,
            )
        )
    events: list[str] = []
    runner = APCShadowRunner(
        config=RunnerConfig(engine_config=Config(entry_ttl_sec=30)),
        market_data=provider,
        on_trade_closed=lambda payload: events.append("closed"),
    )
    original_step = runner.step

    def recording_step(*args, **kwargs):
        events.append("step")
        return original_step(*args, **kwargs)

    runner.step = recording_step  # type: ignore[method-assign]
    worker = APCBackgroundWorker(
        config=runner.config,
        runner=runner,
        send_message=lambda chat_id, text: events.append("message"),
    )
    worker.run_once(now_ts=1100)
    assert "closed" in events and "step" in events
    assert events.index("closed") < events.index("step")
    assert storage.get_open_virtual_trades() == []
