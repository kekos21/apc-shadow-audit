from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal

import pytest

from backend import db
from backend.apc import (
    APCShadowRunner,
    Candle,
    Config,
    ContractMeta,
    MarketDataError,
    Quote,
    REJECT_INVALID_PRICE_SCALE,
    REJECT_QUOTE_TIME_SKEW,
    REJECT_STALE_EXECUTION_QUOTE,
    REJECT_STALE_REFERENCE_QUOTE,
    REJECT_VENUE_PRICE_DESYNC,
    RunnerConfig,
    SYNC_OK,
    SynchronizedQuoteResult,
    TS_RELIABLE,
    TS_SOURCE_EXCHANGE_EVENT,
    VenueQuoteSnapshot,
    normalize_direction,
    storage,
)


def _norm(symbol: str) -> str:
    text = str(symbol or "").strip().upper()
    if text.startswith("CMT_"):
        text = text[4:]
    cleaned = "".join(ch for ch in text if ch.isalnum())
    if cleaned.endswith(("USDT", "USDC", "USD")):
        return cleaned
    return f"{cleaned}USDT"


class FakeMarketData:
    def __init__(self) -> None:
        self.metas: dict[tuple[str, str], ContractMeta] = {}
        self.candles: dict[tuple[str, str], object] = {}
        self.quotes: dict[tuple[str, str], object] = {}
        self.spec_calls: list[tuple[str, str, object]] = []
        self.candle_calls: list[tuple[str, str, int, object]] = []
        self.quote_calls: list[tuple[str, str, object]] = []

    def add_pair(
        self,
        exchange: str,
        symbol: str,
        tick_size: str = "0.01",
        *,
        qty_step: str = "0.0001",
        min_qty: str = "0.0001",
        min_notional: str = "0",
        contract_multiplier: str = "1",
    ) -> None:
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
            qty_step=Decimal(str(qty_step)),
            min_qty=Decimal(str(min_qty)),
            min_notional=Decimal(str(min_notional)),
            contract_multiplier=Decimal(str(contract_multiplier)),
        )

    def set_candles(self, exchange: str, symbol: str, candles: list[Candle]) -> None:
        self.candles[(exchange.lower(), _norm(symbol))] = candles

    def set_quote(self, exchange: str, symbol: str, quote: object) -> None:
        self.quotes[(exchange.lower(), _norm(symbol))] = quote

    def get_contract_meta(self, exchange, symbol, now_ts=None):
        key = (str(exchange).lower(), _norm(symbol))
        self.spec_calls.append((key[0], key[1], now_ts))
        if key in self.metas:
            return self.metas[key]
        raise MarketDataError("SYMBOL_NOT_FOUND", f"{symbol} not on {exchange}")

    def fetch_closed_1m_candles(self, exchange, symbol, limit=26, now_ts=None):
        key = (str(exchange).lower(), _norm(symbol))
        self.candle_calls.append((key[0], key[1], limit, now_ts))
        value = self.candles.get(key)
        if isinstance(value, Exception):
            raise value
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
        self.quote_calls.append((key[0], key[1], now_ts))
        if key not in self.quotes:
            raise MarketDataError("MISSING_BID_ASK", "no quote")
        value = self.quotes[key]
        if isinstance(value, list):
            item = value.pop(0) if len(value) > 1 else value[0]
        elif callable(value):
            item = value(now_ts)
        else:
            item = value
        if isinstance(item, Exception):
            raise item
        return item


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


def multi_pullback_long_candles(pullback_len: int) -> list[Candle]:
    impulse = Candle(1320, 10000, 10180, 9990, 10150, 3000)
    pullbacks = [
        Candle(1380 + 60 * i, 10130, 10140, 10090, 10110, 1000)
        for i in range(pullback_len)
    ]
    confirmation = Candle(
        1380 + 60 * pullback_len, 10140, 10170, 10130, 10162, 1800
    )
    history = [
        Candle(60 + 60 * i, 10000, 10025, 9975, 10000, 1000)
        for i in range(21)
    ]
    return history + [impulse] + pullbacks + [confirmation]


def weak_volume_candles(confirmation_ts: int) -> list[Candle]:
    candles = reference_candles(confirmation_ts)
    impulse = candles[21]
    candles[21] = Candle(
        impulse.ts, impulse.open, impulse.high, impulse.low, impulse.close, 1500
    )
    return candles


def candidate(
    symbol: str,
    event_ts: int,
    event_id: str | None = None,
    *,
    direction: str = "UP",
    event_type: str = "VOLUME_SURGE",
    received_ts: int | None = None,
    **extra,
):
    data = {
        "symbol": symbol,
        "event_type": event_type,
        "direction": direction,
        "event_ts": int(event_ts),
        "received_ts": int(received_ts if received_ts is not None else event_ts),
        "vol_24h_usd": 25_000_000.0,
    }
    if event_id is not None:
        data["event_id"] = event_id
    data.update(extra)
    return data


@pytest.fixture
def runner_db(tmp_path, monkeypatch):
    path = tmp_path / "apc_runner.db"
    monkeypatch.setenv("DB_PATH", str(path))
    db.init_db()
    return path


def _open_position(runner: APCShadowRunner, provider: FakeMarketData, symbol: str, event_ts: int, event_id: str):
    exchange = "bingx"
    provider.add_pair(exchange, symbol, "0.01")
    confirmation_ts = event_ts + 120
    provider.set_candles(exchange, symbol, reference_candles(confirmation_ts))
    provider.set_quote(exchange, symbol, Quote(event_ts + 121, 10160, 10162))
    accepted = runner.ingest_candidates([candidate(symbol, event_ts, event_id)], now_ts=event_ts)
    assert accepted == [event_id]
    step_now = confirmation_ts + 1
    notifications = runner.step(now_ts=step_now)
    assert len(notifications) == 1
    assert notifications[0]["kind"] == "signal_opened"
    return step_now


def _close_at_stop(runner: APCShadowRunner, provider: FakeMarketData, symbol: str, from_ts: int):
    exit_ts = from_ts + 10
    provider.set_quote("bingx", symbol, Quote(exit_ts, 10075, 10077))
    closed = runner.poll_open_trades(now_ts=exit_ts)
    assert len(closed) == 1
    assert closed[0]["exit_reason"] == "STOP_LOSS"
    return closed[0]


def _run_stop_trade(runner: APCShadowRunner, provider: FakeMarketData, symbol: str, event_ts: int):
    opened_ts = _open_position(runner, provider, symbol, event_ts, f"evt-{symbol}-{event_ts}")
    return _close_at_stop(runner, provider, symbol, opened_ts)


def test_runner_config_from_env(monkeypatch):
    names = (
        "APC_ENTRY_TTL_SEC",
        "APC_MAX_QUOTE_AGE_SEC",
        "APC_MAX_SPREAD_PCT",
        "APC_MIN_ATR_PCT",
        "APC_MAX_ATR_PCT",
        "APC_MIN_STOP_PCT",
        "APC_MAX_STOP_PCT",
        "APC_MIN_STOP_TO_FRICTION_RATIO",
        "APC_MAX_ENTRY_DEVIATION_PCT",
        "APC_EVENT_GRACE_SEC",
        "APC_MIN_VOL_24H_USD",
        "APC_MAX_ABS_FUNDING_PCT",
        "APC_BTC_MAX_ADVERSE_5M_PCT",
        "APC_FEE_BPS_PER_SIDE",
        "APC_TAKER_FEE_BPS",
        "APC_MAKER_FEE_BPS",
        "APC_ENTRY_SLIP_BPS",
        "APC_STOP_SLIP_BPS",
        "APC_CONFIRM_MIN_CLV",
        "APC_TP1_R",
        "APC_BE_TRIGGER_R",
        "APC_TP2_R",
        "APC_STAGE1_SL_RETAIN_D_RATIO",
        "APC_MIN_EXECUTION_SCORE",
        "APC_RISK_PCT_GRADE_B",
        "APC_RISK_PCT_GRADE_A",
        "APC_RISK_PCT_GRADE_A_PLUS",
        "APC_SLIPPAGE_TICKS",
        "APC_PAPER_EQUITY_USD",
        "APC_MAX_OPEN_POSITIONS",
        "APC_SHADOW_MAX_OPEN_POSITIONS",
        "APC_LIVE_MAX_OPEN_POSITIONS",
        "APC_MAX_TRADES_PER_DAY",
        "APC_SHADOW_MAX_TRADES_PER_DAY",
        "APC_POLL_INTERVAL_SEC",
        "APC_TRADE_TIMEOUT_SEC",
    )
    for name in names:
        monkeypatch.delenv(name, raising=False)
    cfg = RunnerConfig.from_env()
    assert cfg.engine_config.entry_ttl_sec == 30
    assert cfg.engine_config.max_quote_age_sec == 5
    assert cfg.engine_config.max_spread_pct == pytest.approx(0.04)
    assert cfg.engine_config.min_atr_pct == pytest.approx(0.05)
    assert cfg.engine_config.max_atr_pct == pytest.approx(2.20)
    assert cfg.engine_config.min_stop_pct == pytest.approx(0.45)
    assert cfg.engine_config.max_stop_pct == pytest.approx(3.20)
    assert cfg.engine_config.min_stop_to_friction_ratio == pytest.approx(2.2)
    assert cfg.engine_config.max_entry_deviation_pct == pytest.approx(0.25)
    assert cfg.engine_config.event_grace_sec == 185
    assert cfg.engine_config.taker_fee_bps == pytest.approx(5.0)
    assert cfg.engine_config.maker_fee_bps == pytest.approx(2.0)
    assert cfg.engine_config.entry_slip_bps == pytest.approx(2.0)
    assert cfg.engine_config.stop_slip_bps == pytest.approx(8.0)
    assert cfg.engine_config.confirm_min_clv == pytest.approx(0.60)
    assert cfg.engine_config.tp1_r == pytest.approx(1.00)
    assert cfg.engine_config.be_trigger_r == pytest.approx(1.30)
    assert cfg.engine_config.tp2_r == pytest.approx(1.80)
    assert cfg.engine_config.stage1_sl_retain_d_ratio == pytest.approx(0.35)
    assert cfg.engine_config.min_execution_score == 70
    assert cfg.engine_config.risk_pct_grade_b == pytest.approx(0.20)
    assert cfg.engine_config.risk_pct_grade_a == pytest.approx(0.35)
    assert cfg.engine_config.risk_pct_grade_a_plus == pytest.approx(0.40)
    assert cfg.min_vol_24h_usd == pytest.approx(15_000_000.0)
    assert cfg.max_abs_funding_pct == pytest.approx(0.05)
    assert cfg.btc_max_adverse_5m_pct == pytest.approx(0.35)
    assert cfg.engine_config.fee_bps_per_side == pytest.approx(5.0)
    assert cfg.engine_config.slippage_ticks == 2
    assert cfg.paper_equity_usd == pytest.approx(1000.0)
    assert cfg.max_open_positions is None
    assert cfg.effective_max_open_positions() == 8
    assert cfg.shadow_max_open_positions == 8
    assert cfg.live_max_open_positions == 2
    assert cfg.poll_interval_sec == pytest.approx(2.0)
    assert cfg.trade_timeout_sec == 1200
    assert cfg.engine_config.max_position_sec == 1200
    assert cfg.risk_per_trade_pct == pytest.approx(0.25)
    assert cfg.max_leverage == pytest.approx(3.0)
    assert cfg.max_daily_loss_pct == pytest.approx(1.50)
    assert cfg.max_positions_per_asset == 1
    assert cfg.max_trades_per_day is None
    assert cfg.effective_max_trades_per_day() == 50
    assert cfg.shadow_max_trades_per_day == 50
    assert cfg.max_consecutive_losses == 3
    assert cfg.cooldown_sec == 900
    assert cfg.cooldown_after_loss_sec == 1800
    assert cfg.cooldown_after_loss_streak_sec == 7200
    assert cfg.preferred_exchanges == ("bingx", "bitunix", "weex")

    default_cfg = RunnerConfig()
    assert default_cfg.engine_config.max_spread_pct == pytest.approx(0.04)
    assert default_cfg.engine_config.max_atr_pct == pytest.approx(2.20)
    assert default_cfg.engine_config.min_stop_pct == pytest.approx(0.45)
    assert default_cfg.engine_config.max_stop_pct == pytest.approx(3.20)
    assert default_cfg.engine_config.max_entry_deviation_pct == pytest.approx(0.25)
    assert default_cfg.engine_config.event_grace_sec == 185
    assert default_cfg.engine_config.entry_ttl_sec == 30
    assert default_cfg.min_vol_24h_usd == pytest.approx(15_000_000.0)
    assert default_cfg.effective_max_open_positions() == 8
    assert default_cfg.effective_max_trades_per_day() == 50
    assert default_cfg.trade_timeout_sec == 1200
    assert default_cfg.poll_interval_sec == pytest.approx(2.0)

    monkeypatch.setenv("APC_ENTRY_TTL_SEC", "45")
    monkeypatch.setenv("APC_MAX_QUOTE_AGE_SEC", "7")
    monkeypatch.setenv("APC_MAX_SPREAD_PCT", "0.12")
    monkeypatch.setenv("APC_MIN_ATR_PCT", "0.10")
    monkeypatch.setenv("APC_MAX_ATR_PCT", "1.80")
    monkeypatch.setenv("APC_MIN_STOP_PCT", "0.50")
    monkeypatch.setenv("APC_MAX_STOP_PCT", "2.50")
    monkeypatch.setenv("APC_MIN_STOP_TO_FRICTION_RATIO", "2.5")
    monkeypatch.setenv("APC_MAX_ENTRY_DEVIATION_PCT", "0.40")
    monkeypatch.setenv("APC_EVENT_GRACE_SEC", "120")
    monkeypatch.setenv("APC_MIN_VOL_24H_USD", "123456")
    monkeypatch.setenv("APC_MAX_ABS_FUNDING_PCT", "0.10")
    monkeypatch.setenv("APC_BTC_MAX_ADVERSE_5M_PCT", "0.50")
    monkeypatch.setenv("APC_FEE_BPS_PER_SIDE", "4.5")
    monkeypatch.setenv("APC_TAKER_FEE_BPS", "4.0")
    monkeypatch.setenv("APC_MAKER_FEE_BPS", "1.5")
    monkeypatch.setenv("APC_ENTRY_SLIP_BPS", "1.0")
    monkeypatch.setenv("APC_STOP_SLIP_BPS", "6.0")
    monkeypatch.setenv("APC_CONFIRM_MIN_CLV", "0.55")
    monkeypatch.setenv("APC_TP1_R", "0.90")
    monkeypatch.setenv("APC_BE_TRIGGER_R", "1.20")
    monkeypatch.setenv("APC_TP2_R", "1.60")
    monkeypatch.setenv("APC_STAGE1_SL_RETAIN_D_RATIO", "0.30")
    monkeypatch.setenv("APC_MIN_EXECUTION_SCORE", "72")
    monkeypatch.setenv("APC_RISK_PCT_GRADE_B", "0.18")
    monkeypatch.setenv("APC_RISK_PCT_GRADE_A", "0.30")
    monkeypatch.setenv("APC_RISK_PCT_GRADE_A_PLUS", "0.45")
    monkeypatch.setenv("APC_SLIPPAGE_TICKS", "3")
    monkeypatch.setenv("APC_PAPER_EQUITY_USD", "2500")
    monkeypatch.setenv("APC_MAX_OPEN_POSITIONS", "2")
    monkeypatch.setenv("APC_SHADOW_MAX_OPEN_POSITIONS", "7")
    monkeypatch.setenv("APC_LIVE_MAX_OPEN_POSITIONS", "3")
    monkeypatch.setenv("APC_SHADOW_MAX_TRADES_PER_DAY", "40")
    monkeypatch.setenv("APC_POLL_INTERVAL_SEC", "1.5")
    monkeypatch.setenv("APC_TRADE_TIMEOUT_SEC", "900")
    cfg2 = RunnerConfig.from_env()
    assert cfg2.engine_config.entry_ttl_sec == 45
    assert cfg2.engine_config.max_quote_age_sec == 7
    assert cfg2.engine_config.max_spread_pct == pytest.approx(0.12)
    assert cfg2.engine_config.min_atr_pct == pytest.approx(0.10)
    assert cfg2.engine_config.max_atr_pct == pytest.approx(1.80)
    assert cfg2.engine_config.min_stop_pct == pytest.approx(0.50)
    assert cfg2.engine_config.max_stop_pct == pytest.approx(2.50)
    assert cfg2.engine_config.min_stop_to_friction_ratio == pytest.approx(2.5)
    assert cfg2.engine_config.max_entry_deviation_pct == pytest.approx(0.40)
    assert cfg2.engine_config.event_grace_sec == 120
    assert cfg2.engine_config.max_position_sec == 900
    assert cfg2.trade_timeout_sec == 900
    assert cfg2.poll_interval_sec == pytest.approx(1.5)
    assert cfg2.shadow_max_open_positions == 7
    assert cfg2.live_max_open_positions == 3
    assert cfg2.effective_max_open_positions() == 7
    assert cfg2.shadow_max_trades_per_day == 40
    assert cfg2.effective_max_trades_per_day() == 40
    assert cfg2.min_vol_24h_usd == pytest.approx(123456.0)
    assert cfg2.max_abs_funding_pct == pytest.approx(0.10)
    assert cfg2.btc_max_adverse_5m_pct == pytest.approx(0.50)
    assert cfg2.engine_config.fee_bps_per_side == pytest.approx(4.5)
    assert cfg2.engine_config.taker_fee_bps == pytest.approx(4.0)
    assert cfg2.engine_config.maker_fee_bps == pytest.approx(1.5)
    assert cfg2.engine_config.entry_slip_bps == pytest.approx(1.0)
    assert cfg2.engine_config.stop_slip_bps == pytest.approx(6.0)
    assert cfg2.engine_config.confirm_min_clv == pytest.approx(0.55)
    assert cfg2.engine_config.tp1_r == pytest.approx(0.90)
    assert cfg2.engine_config.be_trigger_r == pytest.approx(1.20)
    assert cfg2.engine_config.tp2_r == pytest.approx(1.60)
    assert cfg2.engine_config.stage1_sl_retain_d_ratio == pytest.approx(0.30)
    assert cfg2.engine_config.min_execution_score == 72
    assert cfg2.engine_config.risk_pct_grade_b == pytest.approx(0.18)
    assert cfg2.engine_config.risk_pct_grade_a == pytest.approx(0.30)
    assert cfg2.engine_config.risk_pct_grade_a_plus == pytest.approx(0.45)
    assert cfg2.engine_config.slippage_ticks == 3
    assert cfg2.paper_equity_usd == pytest.approx(2500.0)
    # New SHADOW key takes priority when both env vars are present.
    assert cfg2.max_open_positions is None
    monkeypatch.delenv("APC_SHADOW_MAX_OPEN_POSITIONS", raising=False)
    cfg3 = RunnerConfig.from_env()
    assert cfg3.max_open_positions == 2
    assert cfg3.effective_max_open_positions() == 2


def test_full_long_cycle_take_profit_and_symbol_cooldown(runner_db):
    provider = FakeMarketData()
    symbol = "SOLUSDT"
    provider.add_pair("bingx", symbol, "0.01")
    provider.set_candles("bingx", symbol, reference_candles(1440))
    provider.set_quote("bingx", symbol, Quote(1441, 10160, 10162))
    opened_payloads: list[dict] = []
    closed_payloads: list[dict] = []
    runner = APCShadowRunner(
        RunnerConfig(engine_config=Config()),
        market_data=provider,
        on_signal_opened=opened_payloads.append,
        on_trade_closed=closed_payloads.append,
    )

    assert runner.ingest_candidates(
        [candidate(symbol, 1320, "evt-long-1")], now_ts=1320
    ) == ["evt-long-1"]
    assert runner.get_runtime_status(now_ts=1320)["pending_candidates"] == 1

    # Confirmation candle closes at 1440; nothing happens before that.
    assert runner.step(now_ts=1439) == []
    assert storage.get_open_virtual_trades() == []

    notifications = runner.step(now_ts=1441)
    assert len(notifications) == 1
    assert notifications[0]["kind"] == "signal_opened"
    assert len(opened_payloads) == 1
    assert opened_payloads[0]["symbol"] == symbol

    open_trades = storage.get_open_virtual_trades()
    assert len(open_trades) == 1
    trade = open_trades[0]
    assert trade["exchange"] == "bingx"
    assert trade["symbol"] == symbol
    assert trade["side"] == "LONG"
    assert trade["entry_ticks"] == 10165
    assert trade["stop_loss_ticks"] == 10075
    assert trade["take_profit_ticks"] == 10370
    assert trade["quantity"] == pytest.approx(1.8348)
    assert trade["initial_risk_usd"] == pytest.approx(1.999932)
    assert trade["notional_usd"] == pytest.approx(186.50742, rel=1e-4)
    assert trade["tp1_steps"] + trade["tp2_steps"] == trade["remaining_steps"]
    assert trade["tp2_steps"] > 0 and trade["runner_steps"] == 0
    assert trade["exit_stage"] == "STAGE_0_INIT"

    # Intermediate poll: adverse move grows MAE, MFE stays 0.
    provider.set_quote("bingx", symbol, Quote(1450, 10090, 10092))
    assert runner.poll_open_trades(now_ts=1450) == []
    open_trades = storage.get_open_virtual_trades()
    assert open_trades[0]["mae_pct"] > 0
    assert open_trades[0]["mfe_pct"] == 0.0
    mae_after_first = open_trades[0]["mae_pct"]

    # Next poll: favourable move grows MFE, previous MAE is preserved.
    provider.set_quote("bingx", symbol, Quote(1460, 10250, 10252))
    assert runner.poll_open_trades(now_ts=1460) == []
    open_trades = storage.get_open_virtual_trades()
    assert open_trades[0]["mfe_pct"] > 0
    assert open_trades[0]["mae_pct"] == pytest.approx(mae_after_first)
    assert open_trades[0]["mae_pct"] > 0

    # Exit at take profit.
    provider.set_quote("bingx", symbol, Quote(1470, 10370, 10372))
    closed_notifications = runner.poll_open_trades(now_ts=1470)
    trade_closed = [
        item for item in closed_notifications if item["kind"] == "trade_closed"
    ]
    assert len(trade_closed) == 1
    closed_payload = trade_closed[0]
    assert closed_payload["exit_reason"] == "TAKE_PROFIT"
    assert closed_payload["exit_ticks"] == 10370
    assert closed_payload["net_pnl_usd"] == pytest.approx(2.4999865924, rel=1e-4)
    assert closed_payload["gross_pnl_usd"] == pytest.approx(2.631068, rel=1e-4)
    assert closed_payload["commission_usd"] == pytest.approx(0.1310814076, rel=1e-4)
    assert closed_payload["result_r"] > 0
    assert closed_payload["mae_pct"] > 0
    assert closed_payload["mfe_pct"] > 0
    assert closed_payloads == [closed_payload]
    assert storage.get_open_virtual_trades() == []

    closed = storage.get_recent_closed_trades(limit=5)
    assert len(closed) == 1
    assert closed[0]["net_pnl_usd"] > 0
    assert closed[0]["result_r"] > 0
    assert closed[0]["status"] == "CLOSED"

    status = runner.get_runtime_status(now_ts=1470)
    assert status["symbol_cooldowns"][symbol] == 1470 + 900

    # A new impulse on the same symbol inside the 15-minute cooldown is rejected.
    provider.add_pair("bingx", symbol, "0.01")
    retry_event_ts = 1500  # already inside the symbol cooldown
    accepted = runner.ingest_candidates(
        [candidate(symbol, retry_event_ts, "evt-long-2")], now_ts=retry_event_ts
    )
    assert accepted == ["evt-long-2"]
    retry_notifications = runner.step(now_ts=retry_event_ts + 121)
    assert len(retry_notifications) == 1
    assert retry_notifications[0]["kind"] == "evaluation_rejected"
    assert retry_notifications[0]["reason"] == "SYMBOL_COOLDOWN"
    assert storage.get_open_virtual_trades() == []
    assert storage.get_recent_evaluations(limit=1)[0]["rejection_reason"] == "SYMBOL_COOLDOWN"

    # After the cooldown expiry the same symbol can open again.
    later_event_ts = 2400
    provider.set_candles("bingx", symbol, reference_candles(later_event_ts + 120))
    provider.set_quote("bingx", symbol, Quote(later_event_ts + 121, 10160, 10162))
    assert runner.ingest_candidates(
        [candidate(symbol, later_event_ts, "evt-long-3")], now_ts=later_event_ts
    ) == ["evt-long-3"]
    later_notifications = runner.step(now_ts=later_event_ts + 121)
    assert later_notifications[0]["kind"] == "signal_opened"
    assert len(storage.get_open_virtual_trades()) == 1


def test_stop_loss_cooldown_and_loss_streak_cooldown(runner_db):
    provider = FakeMarketData()
    runner = APCShadowRunner(RunnerConfig(engine_config=Config()), market_data=provider)

    first = _run_stop_trade(runner, provider, "SOLUSDT", 100_020)
    assert first["net_pnl_usd"] == pytest.approx(-2.0020511940)
    assert first["result_r"] < 0
    exit1 = first["closed_ts"]
    status = runner.get_runtime_status(now_ts=exit1 + 1)
    assert status["symbol_cooldowns"]["SOLUSDT"] == exit1 + 1800

    # Same symbol within 30 minutes -> SYMBOL_COOLDOWN.
    same_symbol_ts = 100_620
    runner.ingest_candidates(
        [candidate("SOLUSDT", same_symbol_ts, "evt-sol-cooldown")], now_ts=same_symbol_ts
    )
    rejected = runner.step(now_ts=same_symbol_ts + 121)
    assert rejected[0]["reason"] == "SYMBOL_COOLDOWN"
    assert storage.get_open_virtual_trades() == []

    # Three losing trades in a row across different symbols trigger global pause.
    _run_stop_trade(runner, provider, "ADAUSDT", 100_680)
    third = _run_stop_trade(runner, provider, "DOTUSDT", 100_740)
    exit3 = third["closed_ts"]
    status = runner.get_runtime_status(now_ts=exit3 + 1)
    assert status["loss_streak_cooldown_until"] == exit3 + 7200
    assert status["loss_streak_cooldown_active"] is True
    assert status["symbol_cooldowns"]["DOTUSDT"] == exit3 + 1800

    # Fresh symbol is still blocked by the 120-minute global cooldown.
    provider.add_pair("bingx", "LINKUSDT", "0.01")
    link_ts = 101_400
    assert runner.ingest_candidates(
        [candidate("LINKUSDT", link_ts, "evt-link-global")], now_ts=link_ts
    ) == ["evt-link-global"]
    blocked = runner.step(now_ts=link_ts + 121)
    assert len(blocked) == 1
    assert blocked[0]["kind"] == "evaluation_rejected"
    assert blocked[0]["reason"] == "LOSS_STREAK_COOLDOWN"
    assert storage.get_open_virtual_trades() == []


def test_runner_restores_cooldowns_and_loss_streak_on_startup(runner_db):
    def seed_closed(signal_id: str, symbol: str, exit_ts: int) -> None:
        storage.open_virtual_trade(
            signal_id=signal_id,
            event_id=f"evt-{signal_id}",
            exchange="bingx",
            symbol=symbol,
            side="LONG",
            tick_size="0.01",
            entry_ticks=10063,
            stop_loss_ticks=10026,
            take_profit_ticks=10151,
            signal_ts=exit_ts - 10,
            entry_ts=exit_ts - 5,
            planned_entry=100.63,
            actual_entry=100.63,
            stop_loss=100.26,
            take_profit=101.51,
            quantity=5.0,
            notional_usd=503.15,
            fee_bps_per_side=5.0,
            initial_risk_usd=2.5,
        )
        storage.close_virtual_trade(
            signal_id,
            exit_ts=exit_ts,
            exit_ticks=10024,
            actual_exit=100.24,
            gross_pnl_usd=-1.95,
            commission_usd=0.502175,
            net_pnl_usd=-2.452175,
            result_r=-0.9809,
            mae_pct=1.0,
            mfe_pct=0.1,
            exit_reason="STOP_LOSS",
        )

    seed_closed("sig-1", "BTCUSDT", 1000)
    seed_closed("sig-2", "ETHUSDT", 1100)
    seed_closed("sig-3", "SOLUSDT", 1200)

    runner = APCShadowRunner(RunnerConfig(engine_config=Config()), market_data=FakeMarketData())
    status = runner.get_runtime_status(now_ts=1300)
    assert status["pending_candidates"] == 0
    assert status["open_trades"] == 0
    assert status["paused"] is False
    assert status["symbol_cooldowns"]["BTCUSDT"] == 1000 + 1800
    assert status["symbol_cooldowns"]["ETHUSDT"] == 1100 + 1800
    assert status["symbol_cooldowns"]["SOLUSDT"] == 1200 + 1800
    assert status["loss_streak_cooldown_until"] == 1200 + 7200
    assert status["loss_streak_cooldown_active"] is True


def test_rejected_candidates_are_persisted_without_opening_trades(runner_db):
    provider = FakeMarketData()
    exchange = "bingx"
    event_ts = 100_020
    confirmation_ts = event_ts + 120
    step_now = confirmation_ts + 1

    provider.add_pair(exchange, "SOLUSDT", "0.01")
    provider.set_candles(exchange, "SOLUSDT", weak_volume_candles(confirmation_ts))
    provider.set_quote(exchange, "SOLUSDT", Quote(step_now, 10160, 10162))

    provider.add_pair(exchange, "ADAUSDT", "0.01")
    provider.set_candles(exchange, "ADAUSDT", reference_candles(confirmation_ts))
    provider.set_quote(exchange, "ADAUSDT", MarketDataError("MISSING_BID_ASK", "no bid/ask"))

    provider.add_pair(exchange, "ETHUSDT", "0.01")
    provider.set_candles(exchange, "ETHUSDT", reference_candles(confirmation_ts))
    provider.set_quote(exchange, "ETHUSDT", Quote(step_now, 10050, 10080))

    runner = APCShadowRunner(
        RunnerConfig(
            engine_config=Config(max_pullback_candles=1),
            execution_retry_enabled=False,
        ),
        market_data=provider,
    )
    accepted = runner.ingest_candidates(
        [
            candidate("SOLUSDT", event_ts, "evt-weak-volume"),
            candidate("ADAUSDT", event_ts, "evt-missing-quote"),
            candidate("ETHUSDT", event_ts, "evt-wide-spread"),
        ],
        now_ts=event_ts,
    )
    assert len(accepted) == 3

    notifications = runner.step(now_ts=step_now)
    assert len(notifications) == 3
    reasons = {item["symbol"]: item["reason"] for item in notifications}
    assert reasons["SOLUSDT"] == "LOW_RELATIVE_VOLUME"
    assert reasons["ADAUSDT"] == "MISSING_BID_ASK"
    assert reasons["ETHUSDT"] == "SPREAD_TOO_HIGH"
    assert storage.get_open_virtual_trades() == []

    evaluations = {row["symbol"]: row for row in storage.get_recent_evaluations(limit=10)}
    assert evaluations["SOLUSDT"]["status"] == "REJECTED"
    assert evaluations["SOLUSDT"]["rejection_reason"] == "LOW_RELATIVE_VOLUME"
    assert evaluations["SOLUSDT"]["atr_pct"] == pytest.approx(0.5)
    assert evaluations["SOLUSDT"]["rvol"] == pytest.approx(1.5)
    assert evaluations["SOLUSDT"]["impulse_atr"] is not None
    assert evaluations["SOLUSDT"]["pullback_candles"] == 1
    assert evaluations["ADAUSDT"]["status"] == "REJECTED"
    assert evaluations["ADAUSDT"]["rejection_reason"] == "MISSING_BID_ASK"
    assert evaluations["ETHUSDT"]["status"] == "REJECTED"
    assert evaluations["ETHUSDT"]["rejection_reason"] == "SPREAD_TOO_HIGH"
    assert evaluations["ETHUSDT"]["atr_pct"] == pytest.approx(0.5)
    assert evaluations["ETHUSDT"]["spread_pct"] is not None


def test_stale_candidate_rejected_at_ingest(runner_db):
    provider = FakeMarketData()
    provider.add_pair("bingx", "SOLUSDT", "0.01")
    runner = APCShadowRunner(RunnerConfig(engine_config=Config()), market_data=provider)
    # confirmation_close_ts = 1440, TTL 15 -> stale from 1456 onward.
    event_ts = 1320
    accepted = runner.ingest_candidates(
        [candidate("SOLUSDT", event_ts, "evt-stale")], now_ts=1456
    )
    assert accepted == ["evt-stale"]
    evaluations = storage.get_recent_evaluations(limit=1)
    assert evaluations[0]["status"] == "REJECTED"
    assert evaluations[0]["rejection_reason"] == "SIGNAL_EXPIRED"
    assert runner.get_runtime_status(now_ts=1456)["pending_candidates"] == 0
    assert storage.get_open_virtual_trades() == []


def test_fresh_event_with_earlier_hypotheses_registers_candidate(runner_db):
    """Regression: live 0s-old event must not be falsely rejected as SIGNAL_EXPIRED."""
    provider = FakeMarketData()
    provider.add_pair("bingx", "BTWUSDT", "0.0001")
    runner = APCShadowRunner(
        RunnerConfig(
            engine_config=Config(entry_ttl_sec=30, event_grace_sec=185),
            reference_exchanges=("binance", "bybit"),
        ),
        market_data=provider,
    )
    # Real VDS timestamp pattern: 21:30:11 UTC with earlier hypotheses back to 21:28:00.
    event_ts = 1_797_802_211
    accepted = runner.ingest_candidates(
        [candidate("BTWUSDT", event_ts, "evt-fresh-live", direction="SHORT")],
        now_ts=event_ts,
    )
    assert accepted == ["evt-fresh-live"]
    active = storage.get_active_candidates(strategy_version=APC_VERSION)
    assert len(active) == 1
    assert active[0].symbol == "BTWUSDT"
    assert active[0].direction == "SHORT"
    assert runner.get_runtime_status(now_ts=event_ts)["pending_candidates"] == 1
    assert storage.get_recent_evaluations(limit=1) == []


def test_market_event_next_eval_ts_aligned_to_60s_candle_close(runner_db):
    """Regression: source='market' must not set unaligned next_evaluation_ts causing false CANDLE_DELAY_TIMEOUT."""
    provider = FakeMarketData()
    provider.add_pair("binance", "BTCUSDT", "0.1")
    provider.add_pair("bingx", "BTCUSDT", "0.1")
    # Real VDS timestamp: 04:41:08 UTC, received 04:41:09 UTC; last closed 1m candle is 04:41:00.
    event_ts = 1_797_828_068
    now_ts = 1_797_828_069
    last_closed_ts = (now_ts // 60) * 60  # 1_797_828_060
    candles = [
        Candle(last_closed_ts - 60 * i, 450000, 450100, 449900, 450000, 100)
        for i in range(30, -1, -1)
    ]
    provider.set_candles("binance", "BTCUSDT", candles)
    provider.set_candles("bingx", "BTCUSDT", candles)

    runner = APCShadowRunner(
        RunnerConfig(
            engine_config=Config(entry_ttl_sec=30, event_grace_sec=185),
            reference_exchanges=("binance", "bybit"),
        ),
        market_data=provider,
    )
    accepted = runner.ingest_candidates(
        [
            {
                "event_id": "mkt:move:BTC:5m:test",
                "exchange": "bingx",
                "symbol": "BTCUSDT",
                "event_type": "PUMP",
                "direction": "LONG",
                "event_ts": event_ts,
                "received_ts": now_ts,
                "source": "market",
            }
        ],
        now_ts=now_ts,
    )
    assert accepted == ["mkt:move:BTC:5m:test"]
    active = storage.get_active_candidates(strategy_version=APC_VERSION)
    assert len(active) == 1
    assert active[0].next_evaluation_ts % 60 == 0
    assert active[0].next_evaluation_ts == last_closed_ts

    # Advancing 31s later (04:41:40, before 04:42:00 closes) must NOT trigger CANDLE_DELAY_TIMEOUT.
    runner.step(now_ts=now_ts + 31)
    cand = storage.get_candidate(active[0].candidate_id)
    assert cand is not None
    assert cand.final_reject_reason != "CANDLE_DELAY_TIMEOUT"
    assert int(cand.missed_confirmation_count or 0) == 0


def test_same_impulse_deduplicated_including_event_grace_window(runner_db):
    provider = FakeMarketData()
    symbol = "SOLUSDT"
    provider.add_pair("bingx", symbol, "0.01")
    provider.set_candles("bingx", symbol, reference_candles(1440))
    provider.set_quote("bingx", symbol, Quote(1441, 10160, 10162))
    runner = APCShadowRunner(RunnerConfig(engine_config=Config()), market_data=provider)

    accepted = runner.ingest_candidates(
        [
            candidate(symbol, 1320, "evt-grace-1", received_ts=1325),
            candidate(symbol, 1323, "evt-grace-2", received_ts=1325),
        ],
        now_ts=1325,
    )
    assert accepted == ["evt-grace-1"]
    assert runner.get_runtime_status(now_ts=1325)["pending_candidates"] == 1
    with db.connect() as conn:
        event_count = conn.execute(
            "SELECT COUNT(*) FROM apc_market_events WHERE symbol = ?", (symbol,)
        ).fetchone()[0]
    assert event_count == 2

    notifications = runner.step(now_ts=1441)
    assert len(notifications) == 1
    assert notifications[0]["kind"] == "signal_opened"
    assert len(storage.get_open_virtual_trades()) == 1
    assert len(storage.get_recent_evaluations(limit=10)) == 1

    # Another event for the same impulse after evaluation is also ignored.
    accepted_again = runner.ingest_candidates(
        [candidate(symbol, 1324, "evt-grace-3", received_ts=1441)], now_ts=1441
    )
    assert accepted_again == []
    assert runner.step(now_ts=1500) == []
    assert len(storage.get_open_virtual_trades()) == 1


def test_sync_from_radar_db_reads_real_table_and_meta(monkeypatch, runner_db):
    provider = FakeMarketData()
    exchange = "bingx"
    symbol_norm = "SOLUSDT"
    event_ts = 1_700_000_100
    confirmation_ts = event_ts + 120
    step_now = confirmation_ts + 1
    provider.add_pair(exchange, symbol_norm, "0.01")
    provider.set_candles(exchange, symbol_norm, reference_candles(confirmation_ts))
    provider.set_quote(exchange, symbol_norm, Quote(step_now, 10160, 10162))

    def _iso(ts: int) -> str:
        return datetime.fromtimestamp(ts, timezone.utc).replace(microsecond=0).isoformat()

    db.insert_radar_events(
        [
            {
                "source": "market",
                "external_id": "radar-old-1",
                "symbol": "SOL",
                "event_type": "PUMP",
                "direction": "UP",
                "price": 100.0,
                "created_at": _iso(event_ts - 300),
            },
            {
                "source": "market",
                "external_id": "radar-fresh-1",
                "symbol": "SOL",
                "event_type": "PUMP",
                "direction": "UP",
                "price": 100.0,
                "meta": {"oi_change_pct": 2.5, "funding_rate_pct": 0.01},
                "created_at": _iso(event_ts),
            },
        ]
    )

    opened: list[dict] = []
    runner = APCShadowRunner(
        RunnerConfig(engine_config=Config()),
        market_data=provider,
        on_signal_opened=opened.append,
    )
    accepted = runner.sync_from_radar_db(now_ts=event_ts + 1, lookback_sec=180)
    assert accepted == ["radar-fresh-1"]
    assert runner.sync_from_radar_db(now_ts=event_ts + 1, lookback_sec=180) == []

    notifications = runner.step(now_ts=step_now)
    assert notifications[0]["kind"] == "signal_opened"
    assert len(opened) == 1
    assert opened[0]["symbol"] == symbol_norm
    assert opened[0]["exchange"] == exchange
    evaluations = storage.get_recent_evaluations(limit=1)
    assert evaluations[0]["event_id"] == "radar-fresh-1"
    assert evaluations[0]["status"] == "SIGNAL"
    assert evaluations[0]["side"] == "LONG"
    assert evaluations[0]["oi_change_pct"] == pytest.approx(2.5)
    assert evaluations[0]["funding_rate_pct"] == pytest.approx(0.01)
    assert evaluations[0]["score"] == 75
    assert evaluations[0]["grade"] == "B"
    assert evaluations[0]["data_coverage"] == pytest.approx(0.4286)
    with db.connect() as conn:
        event_row = conn.execute(
            "SELECT * FROM apc_market_events WHERE event_id = 'radar-fresh-1'"
        ).fetchone()
    assert event_row["source"] == "market"
    assert event_row["symbol"] == symbol_norm


def test_sync_from_radar_db_uses_radar_state_derivatives(monkeypatch, runner_db):
    import backend.radar.state as radar_state_mod

    monkeypatch.setitem(
        radar_state_mod._STATE,
        "derivatives_metrics",
        {"ETH": {"oi_change_pct": -1.5, "funding_rate_pct": 0.02}},
    )
    provider = FakeMarketData()
    exchange = "bingx"
    event_ts = 1_700_000_100
    confirmation_ts = event_ts + 120
    step_now = confirmation_ts + 1
    provider.add_pair(exchange, "ETHUSDT", "0.01")
    provider.set_candles(exchange, "ETHUSDT", weak_volume_candles(confirmation_ts))
    provider.set_quote(exchange, "ETHUSDT", Quote(step_now, 10160, 10162))

    created_at = (
        datetime.fromtimestamp(event_ts, timezone.utc)
        .replace(microsecond=0)
        .isoformat()
    )
    db.insert_radar_events(
        [
            {
                "source": "market",
                "external_id": "radar-eth-1",
                "symbol": "ETH",
                "event_type": "PUMP",
                "direction": "UP",
                "price": 100.0,
                "meta": {"note": "no derivatives in meta"},
                "created_at": created_at,
            }
        ]
    )
    runner = APCShadowRunner(
        RunnerConfig(engine_config=Config(max_pullback_candles=1)),
        market_data=provider,
    )
    assert runner.sync_from_radar_db(now_ts=event_ts + 1, lookback_sec=180) == ["radar-eth-1"]
    runner.step(now_ts=step_now)
    evaluation = storage.get_recent_evaluations(limit=1)[0]
    assert evaluation["status"] == "REJECTED"
    assert evaluation["rejection_reason"] == "LOW_RELATIVE_VOLUME"
    assert evaluation["oi_change_pct"] == pytest.approx(-1.5)
    assert evaluation["funding_rate_pct"] == pytest.approx(0.02)


def test_pause_blocks_new_candidates_but_closes_open_trade(runner_db):
    provider = FakeMarketData()
    symbol = "SOLUSDT"
    provider.add_pair("bingx", symbol, "0.01")
    provider.set_candles("bingx", symbol, reference_candles(1440))
    provider.set_quote("bingx", symbol, Quote(1441, 10160, 10162))
    runner = APCShadowRunner(RunnerConfig(engine_config=Config()), market_data=provider)
    assert runner.ingest_candidates(
        [candidate(symbol, 1320, "evt-pause-1")], now_ts=1320
    ) == ["evt-pause-1"]
    assert runner.step(now_ts=1441)[0]["kind"] == "signal_opened"
    assert len(storage.get_open_virtual_trades()) == 1

    # Queue a candidate while still unpaused.
    provider.add_pair("bingx", "ADAUSDT", "0.01")
    assert runner.ingest_candidates(
        [candidate("ADAUSDT", 1500, "evt-pause-ada")], now_ts=1500
    ) == ["evt-pause-ada"]

    storage.set_apc_paused(True)
    provider.add_pair("bingx", "DOTUSDT", "0.01")
    assert runner.ingest_candidates(
        [candidate("DOTUSDT", 1560, "evt-pause-dot")], now_ts=1560
    ) == []
    status = runner.get_runtime_status(now_ts=1560)
    assert status["paused"] is True
    assert status["pending_candidates"] == 1

    # Queued candidate is rejected with APC_PAUSED once its candle closes.
    notifications = runner.step(now_ts=1621)
    assert len(notifications) == 1
    assert notifications[0]["kind"] == "evaluation_rejected"
    assert notifications[0]["reason"] == "APC_PAUSED"
    assert [t["symbol"] for t in storage.get_open_virtual_trades()] == [symbol]

    # Existing trade still closes normally while paused.
    provider.set_quote("bingx", symbol, Quote(1700, 10370, 10372))
    closed = runner.poll_open_trades(now_ts=1700)
    closed = [item for item in closed if item["kind"] == "trade_closed"]
    assert len(closed) == 1
    assert closed[0]["exit_reason"] == "TAKE_PROFIT"
    assert storage.get_open_virtual_trades() == []
    assert storage.get_recent_closed_trades(limit=1)[0]["status"] == "CLOSED"


def test_poll_keeps_trade_active_on_market_data_error(runner_db):
    provider = FakeMarketData()
    symbol = "SOLUSDT"
    provider.add_pair("bingx", symbol, "0.01")
    provider.set_candles("bingx", symbol, reference_candles(1440))
    provider.set_quote("bingx", symbol, Quote(1441, 10160, 10162))
    runner = APCShadowRunner(RunnerConfig(engine_config=Config()), market_data=provider)
    runner.ingest_candidates([candidate(symbol, 1320, "evt-poll-err")], now_ts=1320)
    runner.step(now_ts=1441)
    assert len(storage.get_open_virtual_trades()) == 1

    provider.set_quote("bingx", symbol, MarketDataError("EXCHANGE_HTTP_ERROR", "down"))
    assert runner.poll_open_trades(now_ts=1450) == []
    assert len(storage.get_open_virtual_trades()) == 1


def _iso_ts(ts: int) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).replace(microsecond=0).isoformat()


def test_normalize_direction_maps_buy_sell_spikes():
    assert normalize_direction("UP", "BUY_SPIKE") == "LONG"
    assert normalize_direction("", "SELL_SPIKE") == "SHORT"
    assert normalize_direction("SELL_SPIKE") == "SHORT"


def test_radar_fast_buy_spike_triggers_entry(runner_db):
    provider = FakeMarketData()
    symbol = "SOLUSDT"
    event_ts = 1_700_000_100
    confirmation_ts = event_ts + 120
    step_now = confirmation_ts + 1
    provider.add_pair("bingx", symbol, "0.01")
    provider.set_candles("bingx", symbol, reference_candles(confirmation_ts))
    provider.set_quote("bingx", symbol, Quote(step_now, 10160, 10162))

    db.insert_radar_events(
        [
            {
                "source": "cryptoarsenal",
                "external_id": "ca-fast-33s",
                "symbol": "SOL",
                "event_type": "BUY_SPIKE",
                "direction": "UP",
                "meta": {"window_seconds": 33, "exchange": "Binance"},
                "created_at": _iso_ts(event_ts),
            }
        ]
    )
    runner = APCShadowRunner(RunnerConfig(engine_config=Config()), market_data=provider)
    accepted = runner.sync_from_radar_db(now_ts=event_ts + 1, lookback_sec=180)
    assert accepted == ["ca-fast-33s"]
    assert runner.get_runtime_status(now_ts=event_ts + 1)["pending_candidates"] == 1

    notifications = runner.step(now_ts=step_now)
    assert len(notifications) == 1
    assert notifications[0]["kind"] == "signal_opened"
    evaluation = storage.get_recent_evaluations(limit=1)[0]
    assert evaluation["status"] == "SIGNAL"
    assert evaluation["side"] == "LONG"


def test_radar_slow_spike_liquidation_and_oi_are_context_only(runner_db):
    provider = FakeMarketData()
    event_ts = 1_700_000_100
    provider.add_pair("bingx", "SOLUSDT", "0.01")
    provider.set_candles("bingx", "SOLUSDT", reference_candles(event_ts + 120))
    provider.set_quote("bingx", "SOLUSDT", Quote(event_ts + 121, 10160, 10162))

    db.insert_radar_events(
        [
            {
                "source": "cryptoarsenal",
                "external_id": "ca-slow-13m",
                "symbol": "SOL",
                "event_type": "BUY_SPIKE",
                "direction": "UP",
                "meta": {"window_seconds": 780, "exchange": "Binance"},
                "created_at": _iso_ts(event_ts),
            },
            {
                "source": "binanceliquidations",
                "external_id": "bl-ctx-liq",
                "symbol": "SOL",
                "event_type": "LIQUIDATION",
                "direction": "DOWN",
                "spike_vol_usd": 120_000.0,
                "meta": {"liquidated_side": "LONG", "exchange": "Binance"},
                "created_at": _iso_ts(event_ts),
            },
            {
                "source": "oiscreener",
                "external_id": "ois-ctx-1",
                "symbol": "SOL",
                "event_type": "OI_SPIKE",
                "direction": "UP",
                "change_pct": 5.03,
                "window_label": "15m",
                "meta": {"exchange": "Binance", "oi_change_pct": 5.03},
                "created_at": _iso_ts(event_ts),
            },
        ]
    )
    runner = APCShadowRunner(RunnerConfig(engine_config=Config()), market_data=provider)
    assert runner.sync_from_radar_db(now_ts=event_ts + 1, lookback_sec=180) == []
    assert runner.get_runtime_status(now_ts=event_ts + 1)["pending_candidates"] == 0
    with runner._lock:
        assert len(runner._symbol_context.get("SOL", [])) == 3
    assert runner.step(now_ts=event_ts + 121) == []
    assert storage.get_open_virtual_trades() == []


def test_radar_context_boosters_raise_signal_score(monkeypatch, runner_db):
    import backend.radar.state as radar_state_mod

    monkeypatch.setitem(radar_state_mod._STATE, "derivatives_metrics", {})
    provider = FakeMarketData()
    symbol = "SOLUSDT"
    event_ts = 1_700_000_100
    confirmation_ts = event_ts + 120
    step_now = confirmation_ts + 1
    provider.add_pair("bingx", symbol, "0.01")
    provider.set_candles("bingx", symbol, reference_candles(confirmation_ts))
    provider.set_quote("bingx", symbol, Quote(step_now, 10160, 10162))

    db.insert_radar_events(
        [
            {
                "source": "skrenner",
                "external_id": "ctx-bybit-spike",
                "symbol": "SOL",
                "event_type": "BUY_SPIKE",
                "direction": "UP",
                "meta": {"exchange": "Bybit"},
                "created_at": _iso_ts(event_ts - 30),
            },
            {
                "source": "oiscreener",
                "external_id": "ctx-oi-spike",
                "symbol": "SOL",
                "event_type": "OI_SPIKE",
                "direction": "UP",
                "change_pct": 5.03,
                "window_label": "15m",
                "meta": {
                    "exchange": "Binance",
                    "oi_change_pct": 5.03,
                    "price_change_5m_pct": 1.0,
                },
                "created_at": _iso_ts(event_ts - 20),
            },
            {
                "source": "cryptoarsenal",
                "external_id": "boost-trigger",
                "symbol": "SOL",
                "event_type": "BUY_SPIKE",
                "direction": "UP",
                "meta": {"window_seconds": 33, "exchange": "Binance"},
                "created_at": _iso_ts(event_ts),
            },
        ]
    )
    runner = APCShadowRunner(RunnerConfig(engine_config=Config()), market_data=provider)
    accepted = runner.sync_from_radar_db(now_ts=event_ts + 1, lookback_sec=180)
    assert accepted == ["boost-trigger"]

    features = runner._context_extra_features(
        {
            "symbol": symbol,
            "direction": "LONG",
            "venue": "binance",
            "oi_change_pct": None,
        },
        step_now,
    )
    assert features["taker_confirmed"] is True
    assert features["oi_confirmed"] is True
    assert features["cross_exchange_confirmed"] is True

    notifications = runner.step(now_ts=step_now)
    assert len(notifications) == 1
    assert notifications[0]["kind"] == "signal_opened"
    evaluation = storage.get_recent_evaluations(limit=1)[0]
    assert evaluation["status"] == "SIGNAL"
    assert evaluation["side"] == "LONG"
    assert evaluation["score"] == 95
    assert evaluation["grade"] == "A+"
    assert evaluation["data_coverage"] == pytest.approx(0.8571)


def test_runner_tp1_partial_then_breakeven_stop_cycle(runner_db):
    provider = FakeMarketData()
    symbol = "SOLUSDT"
    provider.add_pair("bingx", symbol, "0.01")
    provider.set_candles("bingx", symbol, reference_candles(1440))
    provider.set_quote("bingx", symbol, Quote(1441, 10160, 10162))
    tp1_payloads: list[dict] = []
    closed_payloads: list[dict] = []
    runner = APCShadowRunner(
        RunnerConfig(engine_config=Config()),
        market_data=provider,
        on_trade_tp1=tp1_payloads.append,
        on_trade_closed=closed_payloads.append,
    )
    assert runner.ingest_candidates(
        [candidate(symbol, 1320, "evt-tp1-cycle")], now_ts=1320
    ) == ["evt-tp1-cycle"]
    opened = runner.step(1441)
    assert len(opened) == 1 and opened[0]["kind"] == "signal_opened"

    trade = storage.get_open_virtual_trades()[0]
    assert trade["tp1_ticks"] == 10282
    assert trade["be_stop_ticks"] == 10184
    assert trade["tp1_fraction"] == pytest.approx(0.70)
    assert trade["tp1_hit"] == 0

    provider.set_quote("bingx", symbol, Quote(1500, 10282, 10284))
    partial = runner.poll_open_trades(now_ts=1500)
    assert len(partial) == 1
    assert partial[0]["kind"] == "trade_tp1"
    assert partial[0]["exit_reason"] == "TP1_PARTIAL"
    assert partial[0]["tp1_exit_ticks"] == 10282
    assert partial[0]["tp1_exit_price"] == pytest.approx(102.82)
    assert partial[0]["tp1_fraction"] == pytest.approx(0.70)
    assert tp1_payloads == partial
    trade = storage.get_open_virtual_trades()[0]
    assert trade["status"] == "ACTIVE"
    assert trade["tp1_hit"] == 1
    assert trade["tp1_exit_ticks"] == 10282
    assert trade["tp1_exit_price"] == pytest.approx(102.82)

    # +1.30R BE trigger moves the stop to full breakeven (entry + costs).
    provider.set_quote("bingx", symbol, Quote(1510, 10315, 10317))
    assert runner.poll_open_trades(now_ts=1510) == []
    trade = storage.get_open_virtual_trades()[0]
    assert trade["current_sl"] == 10184
    assert trade["exit_stage"] == "STAGE_2_BE"

    provider.set_quote("bingx", symbol, Quote(1520, 10184, 10186))
    closed = runner.poll_open_trades(now_ts=1520)
    assert len(closed) == 1
    assert closed[0]["kind"] == "trade_closed"
    assert closed[0]["exit_reason"] == "BREAKEVEN_STOP"
    assert closed[0]["exit_ticks"] == 10175  # 10184 - ceil(8 bps)
    assert closed[0]["tp1_hit"] is True
    assert closed[0]["tp1_exit_ticks"] == 10282
    assert closed[0]["net_pnl_usd"] > 0
    assert closed[0]["result_r"] > 0
    assert closed_payloads == closed
    assert storage.get_open_virtual_trades() == []

    summary = storage.get_apc_summary()
    assert summary["closed_trades"] == 1
    assert summary["wins"] == 1
    assert summary["losses"] == 0
    assert summary["breakeven_exits"] == 1
    assert summary["net_pnl_usd"] > 0
    assert summary["win_rate_pct"] == 100.0

    status = runner.get_runtime_status(now_ts=1520)
    assert status["symbol_cooldowns"][symbol] == 1520 + 900
    assert status["consecutive_losses"] == 0


def test_runner_waits_through_two_candle_pullback(runner_db):
    provider = FakeMarketData()
    symbol = "SOLUSDT"
    provider.add_pair("bingx", symbol, "0.01")
    provider.set_candles("bingx", symbol, multi_pullback_long_candles(2))
    provider.set_quote("bingx", symbol, lambda ts: Quote(ts, 10160, 10162))
    runner = APCShadowRunner(RunnerConfig(engine_config=Config()), market_data=provider)
    assert runner.ingest_candidates(
        [candidate(symbol, 1320, "evt-wait-2pb")], now_ts=1320
    ) == ["evt-wait-2pb"]
    assert runner.get_runtime_status(now_ts=1320)["pending_candidates"] == 1

    # 1-candle look at 1440 is not final yet: the candidate waits for 1500.
    assert runner.step(now_ts=1441) == []
    assert storage.get_recent_evaluations(limit=5) == []
    assert runner.get_runtime_status(now_ts=1441)["pending_candidates"] == 1

    notifications = runner.step(now_ts=1501)
    assert len(notifications) == 1
    assert notifications[0]["kind"] == "signal_opened"
    assert notifications[0]["pullback_candles"] == 2
    assert notifications[0]["tp1_ticks"] == notifications[0]["entry_ticks"] + 107
    open_trades = storage.get_open_virtual_trades()
    assert len(open_trades) == 1
    assert open_trades[0]["stop_loss_ticks"] == 10085
    assert open_trades[0]["tp1_ticks"] == 10272
    assert open_trades[0]["be_stop_ticks"] == 10184


def test_low_liquidity_rejected_without_http(runner_db, monkeypatch):
    import backend.radar.state as radar_state_mod

    monkeypatch.setitem(
        radar_state_mod._STATE,
        "weex_tickers",
        {"ADA": {"vol_24h_usd": 9_000_000.0}},
    )
    provider = FakeMarketData()
    runner = APCShadowRunner(RunnerConfig(engine_config=Config()), market_data=provider)
    accepted = runner.ingest_candidates(
        [
            candidate(
                "SOLUSDT", 1320, "evt-low-liq-event", vol_24h_usd=10_000_000.0
            ),
            candidate("ADAUSDT", 1320, "evt-low-liq-state", vol_24h_usd=None),
        ],
        now_ts=1320,
    )
    assert accepted == ["evt-low-liq-event", "evt-low-liq-state"]
    assert provider.spec_calls == []
    assert provider.candle_calls == []
    assert provider.quote_calls == []
    assert runner.get_runtime_status(now_ts=1320)["pending_candidates"] == 0
    rows = storage.get_recent_evaluations(limit=5)
    assert {row["rejection_reason"] for row in rows} == {"LOW_LIQUIDITY_24H"}
    assert {row["status"] for row in rows} == {"REJECTED"}

    # Zero threshold disables the liquidity filter.
    provider_ok = FakeMarketData()
    provider_ok.add_pair("bingx", "ETHUSDT", "0.01")
    provider_ok.set_candles("bingx", "ETHUSDT", reference_candles(1440))
    provider_ok.set_quote("bingx", "ETHUSDT", Quote(1441, 10160, 10162))
    runner_ok = APCShadowRunner(
        RunnerConfig(engine_config=Config(), min_vol_24h_usd=0.0),
        market_data=provider_ok,
    )
    assert runner_ok.ingest_candidates(
        [candidate("ETHUSDT", 1320, "evt-low-liq-disabled", vol_24h_usd=1_000_000.0)],
        now_ts=1320,
    ) == ["evt-low-liq-disabled"]
    assert len(provider_ok.spec_calls) == 1
    assert runner_ok.get_runtime_status(now_ts=1320)["pending_candidates"] == 1


def test_funding_overheated_filter_keeps_rejection_metrics(runner_db):
    provider = FakeMarketData()
    symbol = "SOLUSDT"
    provider.add_pair("bingx", symbol, "0.01")
    provider.set_candles("bingx", symbol, reference_candles(1440))
    provider.set_quote("bingx", symbol, Quote(1441, 10160, 10162))
    runner = APCShadowRunner(RunnerConfig(engine_config=Config()), market_data=provider)
    assert runner.ingest_candidates(
        [
            candidate(
                symbol, 1320, "evt-funding", funding_rate_pct=0.06
            )
        ],
        now_ts=1320,
    ) == ["evt-funding"]
    notifications = runner.step(now_ts=1441)
    assert len(notifications) == 1
    assert notifications[0]["kind"] == "evaluation_rejected"
    assert notifications[0]["reason"] == "FUNDING_OVERHEATED"
    assert storage.get_open_virtual_trades() == []
    evaluation = storage.get_recent_evaluations(limit=1)[0]
    assert evaluation["status"] == "REJECTED"
    assert evaluation["rejection_reason"] == "FUNDING_OVERHEATED"
    assert evaluation["atr_pct"] == pytest.approx(0.5)
    assert evaluation["rvol"] == pytest.approx(3.0)
    assert evaluation["impulse_atr"] == pytest.approx(3.0)
    assert evaluation["pullback_ratio"] is not None
    assert evaluation["spread_pct"] is not None
    assert evaluation["pullback_candles"] == 1


def test_btc_adverse_move_filter_keeps_rejection_metrics(monkeypatch, runner_db):
    import backend.radar.state as radar_state_mod

    monkeypatch.setitem(
        radar_state_mod._STATE,
        "klines_metrics",
        {"BTC": {"change_5m": -0.50}},
    )
    provider = FakeMarketData()
    symbol = "SOLUSDT"
    provider.add_pair("bingx", symbol, "0.01")
    provider.set_candles("bingx", symbol, reference_candles(1440))
    provider.set_quote("bingx", symbol, Quote(1441, 10160, 10162))
    runner = APCShadowRunner(RunnerConfig(engine_config=Config()), market_data=provider)
    assert runner.ingest_candidates(
        [candidate(symbol, 1320, "evt-btc-adverse")], now_ts=1320
    ) == ["evt-btc-adverse"]
    notifications = runner.step(now_ts=1441)
    assert len(notifications) == 1
    assert notifications[0]["kind"] == "evaluation_rejected"
    assert notifications[0]["reason"] == "BTC_ADVERSE_MOVE"
    assert storage.get_open_virtual_trades() == []
    evaluation = storage.get_recent_evaluations(limit=1)[0]
    assert evaluation["status"] == "REJECTED"
    assert evaluation["rejection_reason"] == "BTC_ADVERSE_MOVE"
    assert evaluation["atr_pct"] == pytest.approx(0.5)
    assert evaluation["rvol"] == pytest.approx(3.0)
    assert evaluation["spread_pct"] is not None


def test_oi_confirmed_uses_price_adjusted_real_delta(monkeypatch, runner_db):
    import backend.radar.state as radar_state_mod

    for key in ("derivatives_metrics", "klines_metrics", "weex_tickers"):
        monkeypatch.setitem(radar_state_mod._STATE, key, {})
    runner = APCShadowRunner(
        RunnerConfig(engine_config=Config()), market_data=FakeMarketData()
    )
    low = runner._context_extra_features(
        {
            "symbol": "SOLUSDT",
            "direction": "LONG",
            "venue": "binance",
            "oi_change_pct": 0.20,
            "change_5m": 0.10,
        },
        1500,
    )
    assert low["oi_confirmed"] is False
    assert low["real_oi_delta_pct"] == pytest.approx(
        ((1.0 + 0.20 / 100.0) / (1.0 + 0.10 / 100.0) - 1.0) * 100.0
    )
    high = runner._context_extra_features(
        {
            "symbol": "SOLUSDT",
            "direction": "LONG",
            "venue": "binance",
            "oi_change_pct": 2.0,
            "change_5m": -1.0,
        },
        1500,
    )
    assert high["oi_confirmed"] is True
    assert high["real_oi_delta_pct"] == pytest.approx(
        ((1.0 + 2.0 / 100.0) / (1.0 - 1.0 / 100.0) - 1.0) * 100.0
    )
    coins = runner._context_extra_features(
        {
            "symbol": "SOLUSDT",
            "direction": "LONG",
            "venue": "binance",
            "oi_change_pct": 5.0,
            "oi_change_coins_pct": 1.5,
        },
        1500,
    )
    assert coins["real_oi_delta_pct"] == pytest.approx(1.5)
    assert coins["oi_confirmed"] is True
    fallback = runner._context_extra_features(
        {
            "symbol": "SOLUSDT",
            "direction": "LONG",
            "venue": "binance",
            "oi_change_pct": 0.20,
        },
        1500,
    )
    assert fallback["oi_confirmed"] is None
    assert fallback["real_oi_delta_pct"] is None


def _open_position_custom(
    runner: APCShadowRunner,
    provider: FakeMarketData,
    symbol: str,
    event_ts: int,
    event_id: str,
    *,
    qty_step: str = "0.25",
    min_qty: str = "0.25",
) -> int:
    exchange = "bingx"
    provider.add_pair(
        exchange, symbol, "0.01", qty_step=qty_step, min_qty=min_qty
    )
    confirmation_ts = event_ts + 120
    provider.set_candles(exchange, symbol, reference_candles(confirmation_ts))
    provider.set_quote(exchange, symbol, Quote(event_ts + 121, 10160, 10162))
    accepted = runner.ingest_candidates(
        [candidate(symbol, event_ts, event_id)], now_ts=event_ts
    )
    assert accepted == [event_id]
    step_now = confirmation_ts + 1
    notifications = runner.step(now_ts=step_now)
    assert len(notifications) == 1
    assert notifications[0]["kind"] == "signal_opened"
    return step_now


def test_grade_c_rejection_saved_with_score_and_stop_pct(runner_db):
    provider = FakeMarketData()
    symbol = "SOLUSDT"
    provider.add_pair("bingx", symbol, "0.01")
    history = [
        Candle(60 + 60 * i, 10000, 10025, 9975, 10000, 1000)
        for i in range(21)
    ]
    candles = history + [
        Candle(1320, 10000, 10180, 9990, 10150, 2500),  # rvol 2.5
        Candle(1380, 10145, 10148, 10113, 10120, 1200),  # pullback .247
        Candle(1440, 10120, 10170, 10115, 10160, 1800),
    ]
    provider.set_candles("bingx", symbol, candles)
    provider.set_quote("bingx", symbol, Quote(1441, 10160, 10162))
    runner = APCShadowRunner(
        RunnerConfig(engine_config=Config()), market_data=provider
    )
    accepted = runner.ingest_candidates(
        [candidate(symbol, 1320, "evt-grade-c")], now_ts=1320
    )
    assert accepted == ["evt-grade-c"]
    notifications = runner.step(now_ts=1441)
    assert notifications[0]["kind"] == "evaluation_rejected"
    assert notifications[0]["reason"] == "SCORE_BELOW_MIN_EXECUTION"
    assert storage.get_open_virtual_trades() == []
    evaluation = storage.get_recent_evaluations(limit=1)[0]
    assert evaluation["status"] == "REJECTED"
    assert evaluation["rejection_reason"] == "SCORE_BELOW_MIN_EXECUTION"
    assert evaluation["score"] == 65
    assert evaluation["grade"] == "C"
    assert evaluation["stop_pct"] == pytest.approx(57 / 10165 * 100)
    assert evaluation["total_friction_ticks"] == 24


def test_grade_a_three_stage_runner_cycle_exact_pnl(runner_db):
    provider = FakeMarketData()
    symbol = "SOLUSDT"
    tp1_payloads: list[dict] = []
    closed_payloads: list[dict] = []
    runner = APCShadowRunner(
        RunnerConfig(engine_config=Config()),
        market_data=provider,
        on_trade_tp1=tp1_payloads.append,
        on_trade_closed=closed_payloads.append,
    )
    # Seed one favorable taker event so the reference setup scores 85 (Grade A).
    with runner._lock:
        runner._symbol_context["SOL"] = [
            {
                "base": "SOL",
                "ts": 1320,
                "event_type": "BUY_SPIKE",
                "direction": "LONG",
                "venue": "radar",
                "meta": {},
            }
        ]
    entry_ts = _open_position_custom(
        runner, provider, symbol, 1320, "evt-grade-a"
    )
    trade = storage.get_open_virtual_trades()[0]
    assert trade["grade"] == "A"
    assert trade["score"] == 85
    assert trade["risk_pct"] == pytest.approx(0.35)
    assert trade["tp1_steps"] == 6
    assert trade["tp2_steps"] == 3
    assert trade["runner_steps"] == 3
    assert trade["remaining_steps"] == 12
    assert trade["quantity"] == pytest.approx(3.0)
    assert trade["initial_risk_usd"] == pytest.approx(3.27)

    # TP1 fill: limit price exactly, maker fee, Stage1 stop armed.
    provider.set_quote("bingx", symbol, Quote(entry_ts + 9, 10282, 10284))
    tp1_notes = runner.poll_open_trades(now_ts=entry_ts + 9)
    assert len(tp1_notes) == 1
    assert tp1_notes[0]["kind"] == "trade_tp1"
    assert tp1_notes[0]["tp1_exit_ticks"] == 10282
    assert tp1_notes[0]["tp1_exit_price"] == pytest.approx(102.82)
    trade = storage.get_open_virtual_trades()[0]
    assert trade["exit_stage"] == "STAGE_1_TP1"
    assert trade["current_sl"] == 10134
    assert trade["remaining_steps"] == 6
    assert trade["tp1_exit_ticks"] == 10282
    assert trade["realized_gross_pnl_usd"] == pytest.approx(1.755)
    assert trade["realized_commission_usd"] == pytest.approx(0.1070835)

    # +1.30R trigger moves the stop monotonically to full BE.
    provider.set_quote("bingx", symbol, Quote(entry_ts + 19, 10315, 10317))
    assert runner.poll_open_trades(now_ts=entry_ts + 19) == []
    trade = storage.get_open_virtual_trades()[0]
    assert trade["exit_stage"] == "STAGE_2_BE"
    assert trade["current_sl"] == 10184

    # TP2 fill: limit price exactly, maker fee, runner arm -> STAGE_3_RUNNER.
    provider.set_quote("bingx", symbol, Quote(entry_ts + 29, 10370, 10372))
    assert runner.poll_open_trades(now_ts=entry_ts + 29) == []
    trade = storage.get_open_virtual_trades()[0]
    assert trade["exit_stage"] == "STAGE_3_RUNNER"
    assert trade["remaining_steps"] == 3
    assert trade["tp2_exit_ticks"] == 10370
    assert trade["tp2_exit_price"] == pytest.approx(103.70)
    assert trade["realized_gross_pnl_usd"] == pytest.approx(3.2925)
    assert trade["realized_commission_usd"] == pytest.approx(0.16075725)

    # Two fully closed 1m candles after entry trail the runner stop.
    c1 = Candle(entry_ts + 119, 10290, 10300, 10280, 10295, 100)
    c2 = Candle(entry_ts + 179, 10295, 10305, 10270, 10290, 100)
    provider.set_candles("bingx", symbol, [c1, c2])
    trail_now = entry_ts + 200
    provider.set_quote("bingx", symbol, Quote(trail_now, 10300, 10302))
    assert runner.poll_open_trades(now_ts=trail_now) == []
    trade = storage.get_open_virtual_trades()[0]
    assert trade["current_sl"] == 10265  # min(10280, 10270) - 5
    assert trade["last_trail_candle_ts"] == c2.ts

    # RUNNER_TRAIL_STOP: stop-market with stop_slip_bps in the adverse direction.
    stop_now = trail_now + 10
    provider.set_quote("bingx", symbol, Quote(stop_now, 10265, 10267))
    closed = runner.poll_open_trades(now_ts=stop_now)
    assert len(closed) == 1
    payload = closed[0]
    assert payload["kind"] == "trade_closed"
    assert payload["exit_reason"] == "RUNNER_TRAIL_STOP"
    assert payload["exit_ticks"] == 10256  # 10265 - ceil(8 bps)
    assert payload["gross_pnl_usd"] == pytest.approx(3.975)
    assert payload["commission_usd"] == pytest.approx(0.237336)
    assert payload["net_pnl_usd"] == pytest.approx(3.737664)
    assert payload["result_r"] == pytest.approx(3.737664 / 3.27)
    assert closed_payloads == [payload]
    assert storage.get_open_virtual_trades() == []
    final_trade = storage.get_recent_closed_trades(limit=1)[0]
    assert final_trade["exit_stage"] == "STAGE_3_RUNNER"
    assert final_trade["remaining_steps"] == 0
    assert final_trade["tp1_exit_ticks"] == 10282
    assert final_trade["tp2_exit_ticks"] == 10370
    assert final_trade["net_pnl_usd"] == pytest.approx(3.737664)


def test_grade_b_full_close_at_tp2_without_runner(runner_db):
    provider = FakeMarketData()
    symbol = "SOLUSDT"
    closed_payloads: list[dict] = []
    runner = APCShadowRunner(
        RunnerConfig(engine_config=Config()),
        market_data=provider,
        on_trade_closed=closed_payloads.append,
    )
    entry_ts = _open_position_custom(
        runner, provider, symbol, 1320, "evt-grade-b"
    )
    trade = storage.get_open_virtual_trades()[0]
    assert trade["grade"] == "B"
    assert trade["tp1_steps"] == 5
    assert trade["tp2_steps"] == 2
    assert trade["runner_steps"] == 0
    assert trade["remaining_steps"] == 7

    # A jump straight through TP1/TP2 fills both legs and closes the trade.
    provider.set_quote("bingx", symbol, Quote(entry_ts + 9, 10370, 10372))
    notifications = runner.poll_open_trades(now_ts=entry_ts + 9)
    closed = [n for n in notifications if n["kind"] == "trade_closed"]
    assert len(closed) == 1
    payload = closed[0]
    assert payload["exit_reason"] == "TAKE_PROFIT"
    assert payload["exit_ticks"] == 10370
    assert payload["gross_pnl_usd"] == pytest.approx(2.4875)
    assert payload["commission_usd"] == pytest.approx(0.12501875)
    assert payload["net_pnl_usd"] == pytest.approx(2.36248125)
    assert payload["result_r"] == pytest.approx(2.36248125 / 1.9075)
    assert storage.get_open_virtual_trades() == []
    final_trade = storage.get_recent_closed_trades(limit=1)[0]
    assert final_trade["exit_reason"] == "TAKE_PROFIT"
    assert final_trade["runner_steps"] == 0
    assert final_trade["remaining_steps"] == 0
    assert final_trade["tp2_exit_ticks"] == 10370
    assert closed_payloads == [payload]


def test_high_low_audit_candle_wick_stops_even_when_quote_recovers(runner_db):
    provider = FakeMarketData()
    symbol = "SOLUSDT"
    runner = APCShadowRunner(
        RunnerConfig(engine_config=Config()), market_data=provider
    )
    entry_ts = _open_position_custom(
        runner, provider, symbol, 1320, "evt-audit-wick"
    )
    # Candle opened after entry pierced the initial stop; live bid recovered above SL.
    provider.set_candles(
        "bingx",
        symbol,
        [Candle(entry_ts + 119, 10100, 10105, 10070, 10080, 100)],
    )
    now = entry_ts + 130
    provider.set_quote("bingx", symbol, Quote(now, 10100, 10102))
    notifications = runner.poll_open_trades(now_ts=now)
    assert len(notifications) == 1
    assert notifications[0]["exit_reason"] == "STOP_LOSS"
    assert notifications[0]["exit_ticks"] == 10066
    assert storage.get_open_virtual_trades() == []


def test_high_low_audit_pessimistic_stop_beats_tp1_on_same_candle(runner_db):
    provider = FakeMarketData()
    symbol = "SOLUSDT"
    runner = APCShadowRunner(
        RunnerConfig(engine_config=Config()), market_data=provider
    )
    entry_ts = _open_position_custom(
        runner, provider, symbol, 1320, "evt-audit-pessimistic"
    )
    provider.set_candles(
        "bingx",
        symbol,
        [Candle(entry_ts + 119, 10160, 10300, 10070, 10160, 100)],
    )
    now = entry_ts + 130
    provider.set_quote("bingx", symbol, Quote(now, 10160, 10162))
    notifications = runner.poll_open_trades(now_ts=now)
    assert len(notifications) == 1
    assert notifications[0]["exit_reason"] == "STOP_LOSS"
    assert notifications[0]["tp1_hit"] is False
    assert notifications[0]["exit_ticks"] == 10066
    final_trade = storage.get_recent_closed_trades(limit=1)[0]
    assert final_trade["tp1_hit"] == 0
    assert storage.get_open_virtual_trades() == []


def test_high_low_audit_phantom_stops_in_entry_and_be_minutes(runner_db):
    provider = FakeMarketData()
    symbol = "SOLUSDT"
    runner = APCShadowRunner(
        RunnerConfig(engine_config=Config()), market_data=provider
    )
    entry_ts = _open_position_custom(
        runner, provider, symbol, 1320, "evt-audit-phantom"
    )
    # A candle of the entry minute (opened before entry) has a low below the stop.
    entry_minute = Candle(entry_ts + 59, 10160, 10170, 10070, 10160, 100)
    provider.set_candles("bingx", symbol, [entry_minute])
    provider.set_quote("bingx", symbol, Quote(entry_ts + 70, 10160, 10162))
    assert runner.poll_open_trades(now_ts=entry_ts + 70) == []
    assert len(storage.get_open_virtual_trades()) == 1

    # TP1 + BE trigger happen at entry_ts + 80; the stop is armed at that moment.
    provider.set_quote("bingx", symbol, Quote(entry_ts + 80, 10315, 10317))
    tp1_notes = runner.poll_open_trades(now_ts=entry_ts + 80)
    assert [n["kind"] for n in tp1_notes] == ["trade_tp1"]
    trade = storage.get_open_virtual_trades()[0]
    assert trade["exit_stage"] == "STAGE_2_BE"
    assert trade["current_sl"] == 10184

    # A candle opened before the BE arming timestamp must not pierce BE retroactively.
    be_minute = Candle(entry_ts + 99, 10200, 10210, 10100, 10200, 100)
    provider.set_candles("bingx", symbol, [be_minute])
    provider.set_quote("bingx", symbol, Quote(entry_ts + 110, 10200, 10202))
    assert runner.poll_open_trades(now_ts=entry_ts + 110) == []
    trade = storage.get_open_virtual_trades()[0]
    assert trade["status"] == "ACTIVE"
    assert trade["current_sl"] == 10184


def test_shadow_parallel_positions_different_assets_and_single_asset_limit(runner_db):
    provider = FakeMarketData()
    symbols = ("SOLUSDT", "ETHUSDT")
    for symbol in symbols:
        provider.add_pair(
            "bingx", symbol, "0.01", qty_step="0.25", min_qty="0.25"
        )
        provider.set_candles("bingx", symbol, reference_candles(1440))
        provider.set_quote("bingx", symbol, Quote(1441, 10160, 10162))
    runner = APCShadowRunner(
        RunnerConfig(engine_config=Config()), market_data=provider
    )
    assert runner.config.effective_max_open_positions() == 8
    accepted = runner.ingest_candidates(
        [
            candidate("SOLUSDT", 1320, "evt-par-sol"),
            candidate("ETHUSDT", 1320, "evt-par-eth"),
        ],
        now_ts=1320,
    )
    assert accepted == ["evt-par-sol", "evt-par-eth"]
    notifications = runner.step(now_ts=1441)
    assert [n["kind"] for n in notifications] == [
        "signal_opened",
        "signal_opened",
    ]
    open_trades = storage.get_open_virtual_trades()
    assert {t["symbol"] for t in open_trades} == {"SOLUSDT", "ETHUSDT"}

    # A second position on the same base asset is still forbidden (atomic open).
    provider.set_candles("bingx", "SOLUSDT", reference_candles(2520))
    provider.set_quote("bingx", "SOLUSDT", Quote(2521, 10160, 10162))
    accepted_same = runner.ingest_candidates(
        [candidate("SOLUSDT", 2400, "evt-par-sol-2")], now_ts=2400
    )
    assert accepted_same == ["evt-par-sol-2"]
    rejected = runner.step(now_ts=2521)
    assert rejected[0]["kind"] == "evaluation_rejected"
    assert rejected[0]["reason"] == "MAX_ASSET_POSITIONS"
    assert len(storage.get_open_virtual_trades()) == 2


class FeatureMarketData(FakeMarketData):
    """Fake provider with optional reference/OI/HTF/fast-scan feeds."""

    def __init__(self) -> None:
        super().__init__()
        self.ticker_stats: dict[tuple[str, str], object] = {}
        self.h1_candles: dict[tuple[str, str], list[Candle]] = {}
        self.coin_oi: dict[str, object] = {}
        self.batch_tickers: list[dict] = []
        self.reference_results: dict[tuple[str, str], object] = {}
        self.reference_calls: list[tuple[tuple[str, str], tuple[str, ...]]] = []

    def set_ticker_stats(self, exchange: str, symbol: str, stats: object) -> None:
        self.ticker_stats[(exchange.lower(), _norm(symbol))] = stats

    def set_h1_candles(self, exchange: str, symbol: str, candles: list[Candle]) -> None:
        self.h1_candles[(exchange.lower(), _norm(symbol))] = list(candles)

    def set_coin_oi(self, symbol: str, value: object) -> None:
        self.coin_oi[_norm(symbol)] = value

    def fetch_24h_ticker_stats(
        self,
        exchange,
        symbol,
        reference_exchanges=("binance", "bybit"),
        now_ts=None,
    ):
        value = self.ticker_stats.get((str(exchange).lower(), _norm(symbol)))
        if isinstance(value, Exception):
            raise value
        return value

    def fetch_coin_oi_delta_5m(
        self,
        symbol,
        reference_exchanges=("binance", "bybit"),
        now_ts=None,
    ):
        value = self.coin_oi.get(_norm(symbol))
        if isinstance(value, Exception):
            raise value
        return value

    def fetch_closed_1h_candles(
        self,
        exec_meta,
        limit=24,
        reference_exchanges=("binance", "bybit"),
        now_ts=None,
    ):
        key = (str(exec_meta.exchange).lower(), _norm(exec_meta.symbol))
        return list(self.h1_candles.get(key, []))[: int(limit)]

    def fetch_batch_market_tickers(
        self,
        venues=("bybit", "binance", "bingx"),
        now_ts=None,
    ):
        return [dict(row) for row in self.batch_tickers]

    def fetch_reference_1m_candles(
        self,
        exec_meta,
        limit=28,
        now_ts=None,
        reference_exchanges=("binance", "bybit"),
    ):
        key = (str(exec_meta.exchange).lower(), _norm(exec_meta.symbol))
        self.reference_calls.append((key, tuple(reference_exchanges)))
        value = self.reference_results.get(key)
        if value is not None:
            if callable(value):
                return value(exec_meta, limit, now_ts, reference_exchanges)
            return value
        meta, candles = self.fetch_closed_1m_candles(
            exec_meta.exchange, exec_meta.symbol, limit=limit, now_ts=now_ts
        )
        return meta.exchange, candles, None


def short_reference_candles(confirmation_ts: int = 1440) -> list[Candle]:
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


def test_runner_config_reference_and_fast_scan_env(monkeypatch):
    names = (
        "APC_REFERENCE_EXCHANGES",
        "APC_MAX_VENUE_DESYNC_PCT",
        "APC_HTF_WALL_TP1_RATIO",
        "APC_BTC_SHOCK_5M_PCT",
        "APC_BTC_SHOCK_1M_RANGE_PCT",
        "APC_BTC_SHOCK_COOLDOWN_SEC",
        "APC_FAST_SCAN_INTERVAL_SEC",
        "APC_FAST_SCAN_MIN_MOVE_PCT",
        "APC_MIN_VOL_24H_USD",
    )
    for name in names:
        monkeypatch.delenv(name, raising=False)
    cfg = RunnerConfig.from_env()
    assert cfg.min_vol_24h_usd == pytest.approx(15_000_000.0)
    assert cfg.reference_exchanges == ("binance", "bybit")
    assert cfg.max_venue_desync_pct == pytest.approx(0.08)
    assert cfg.htf_wall_tp1_ratio == pytest.approx(0.85)
    assert cfg.btc_shock_5m_pct == pytest.approx(0.90)
    assert cfg.btc_shock_1m_range_pct == pytest.approx(0.50)
    assert cfg.btc_shock_cooldown_sec == 300
    assert cfg.fast_scan_interval_sec == 10
    assert cfg.fast_scan_min_move_pct == pytest.approx(1.20)

    default_cfg = RunnerConfig()
    assert default_cfg.min_vol_24h_usd == pytest.approx(15_000_000.0)
    assert default_cfg.reference_exchanges == ("binance", "bybit")

    monkeypatch.setenv("APC_REFERENCE_EXCHANGES", "bybit, binance")
    monkeypatch.setenv("APC_MAX_VENUE_DESYNC_PCT", "0.12")
    monkeypatch.setenv("APC_HTF_WALL_TP1_RATIO", "0.70")
    monkeypatch.setenv("APC_BTC_SHOCK_5M_PCT", "1.10")
    monkeypatch.setenv("APC_BTC_SHOCK_1M_RANGE_PCT", "0.60")
    monkeypatch.setenv("APC_BTC_SHOCK_COOLDOWN_SEC", "450")
    monkeypatch.setenv("APC_FAST_SCAN_INTERVAL_SEC", "15")
    monkeypatch.setenv("APC_FAST_SCAN_MIN_MOVE_PCT", "1.50")
    monkeypatch.setenv("APC_MIN_VOL_24H_USD", "20000000")
    cfg2 = RunnerConfig.from_env()
    assert cfg2.reference_exchanges == ("bybit", "binance")
    assert cfg2.max_venue_desync_pct == pytest.approx(0.12)
    assert cfg2.htf_wall_tp1_ratio == pytest.approx(0.70)
    assert cfg2.btc_shock_5m_pct == pytest.approx(1.10)
    assert cfg2.btc_shock_1m_range_pct == pytest.approx(0.60)
    assert cfg2.btc_shock_cooldown_sec == 450
    assert cfg2.fast_scan_interval_sec == 15
    assert cfg2.fast_scan_min_move_pct == pytest.approx(1.50)
    assert cfg2.min_vol_24h_usd == pytest.approx(20_000_000.0)

    for raw in ("none", "off", ""):
        monkeypatch.setenv("APC_REFERENCE_EXCHANGES", raw)
        assert RunnerConfig.from_env().reference_exchanges == ()


def test_venue_price_desync_rejected_with_metrics(runner_db):
    provider = FeatureMarketData()
    symbol = "SOLUSDT"
    provider.add_pair("bingx", symbol, "0.01")
    provider.set_candles("bingx", symbol, reference_candles(1440))
    provider.set_quote("bingx", symbol, Quote(1441, 10160, 10162))
    provider.reference_results[("bingx", symbol)] = (
        "binance",
        reference_candles(1440),
        Decimal("102.00"),  # exec mid 101.61 -> ~0.383% desync > 0.08%
    )
    runner = APCShadowRunner(
        RunnerConfig(engine_config=Config(), execution_retry_enabled=False),
        market_data=provider,
    )
    assert runner.ingest_candidates(
        [candidate(symbol, 1320, "evt-desync")], now_ts=1320
    ) == ["evt-desync"]
    notifications = runner.step(now_ts=1441)
    assert len(notifications) == 1
    assert notifications[0]["kind"] == "evaluation_rejected"
    assert notifications[0]["reason"] == "VENUE_PRICE_DESYNC"
    assert storage.get_open_virtual_trades() == []
    evaluation = storage.get_recent_evaluations(limit=1)[0]
    assert evaluation["status"] == "REJECTED"
    assert evaluation["rejection_reason"] == "VENUE_PRICE_DESYNC"
    assert evaluation["primary_engine_reason"] == "SIGNAL"
    assert evaluation["abs_basis_pct"] is not None
    assert evaluation["abs_basis_pct"] > 0.08
    assert evaluation["score"] is not None
    assert evaluation["grade"] is not None
    assert evaluation["atr_pct"] == pytest.approx(0.5)
    assert provider.reference_calls


def test_runner_uses_provider_coin_oi_delta_for_oi_confirmed(
    monkeypatch, runner_db
):
    import backend.radar.state as radar_state_mod

    for key in ("derivatives_metrics", "klines_metrics", "weex_tickers"):
        monkeypatch.setitem(radar_state_mod._STATE, key, {})
    provider = FeatureMarketData()
    provider.set_coin_oi("SOLUSDT", 1.5)
    runner = APCShadowRunner(
        RunnerConfig(engine_config=Config()), market_data=provider
    )
    entry = {
        "symbol": "SOLUSDT",
        "direction": "LONG",
        "venue": "bingx",
        "oi_change_pct": 5.0,
        "change_5m": 3.0,
    }
    features = runner._context_extra_features(entry, 1500)
    assert features["real_oi_delta_pct"] == pytest.approx(1.5)
    assert features["oi_confirmed"] is True
    assert entry["oi_change_coins_pct"] == pytest.approx(1.5)


def test_htf_wall_ahead_rejects_near_24h_high_and_keeps_metrics(runner_db):
    provider = FeatureMarketData()
    symbol = "SOLUSDT"
    provider.add_pair("bingx", symbol, "0.01")
    provider.set_candles("bingx", symbol, reference_candles(1440))
    provider.set_quote("bingx", symbol, Quote(1441, 10160, 10162))
    # Reference signal entry=10165, TP1=10272 (dist=107 ticks). Wall at 102.18 is
    # 53 ticks above entry, well inside 0.85 * TP1 distance.
    provider.set_ticker_stats(
        "bingx",
        symbol,
        {
            "vol_24h_usd": 25_000_000.0,
            "high_24h": Decimal("102.18"),
            "low_24h": Decimal("90.00"),
        },
    )
    runner = APCShadowRunner(
        RunnerConfig(engine_config=Config()), market_data=provider
    )
    assert runner.ingest_candidates(
        [candidate(symbol, 1320, "evt-htf-wall")], now_ts=1320
    ) == ["evt-htf-wall"]
    notifications = runner.step(now_ts=1441)
    assert len(notifications) == 1
    assert notifications[0]["reason"] == "HTF_WALL_AHEAD"
    assert storage.get_open_virtual_trades() == []
    evaluation = storage.get_recent_evaluations(limit=1)[0]
    assert evaluation["status"] == "REJECTED"
    assert evaluation["rejection_reason"] == "HTF_WALL_AHEAD"
    assert evaluation["score"] is not None
    assert evaluation["grade"] is not None
    assert evaluation["atr_pct"] == pytest.approx(0.5)
    assert evaluation["rvol"] == pytest.approx(3.0)


def test_htf_wall_passes_when_far_or_already_broken(runner_db):
    symbol = "SOLUSDT"
    # Far wall: 103.00 is 135 ticks above entry, beyond 0.85 * 107 = 90.95.
    provider_far = FeatureMarketData()
    provider_far.add_pair("bingx", symbol, "0.01")
    provider_far.set_candles("bingx", symbol, reference_candles(1440))
    provider_far.set_quote("bingx", symbol, Quote(1441, 10160, 10162))
    provider_far.set_ticker_stats(
        "bingx",
        symbol,
        {
            "vol_24h_usd": 25_000_000.0,
            "high_24h": Decimal("103.00"),
            "low_24h": Decimal("90.00"),
        },
    )
    runner_far = APCShadowRunner(
        RunnerConfig(engine_config=Config()), market_data=provider_far
    )
    runner_far.ingest_candidates(
        [candidate(symbol, 1320, "evt-htf-far")], now_ts=1320
    )
    far_notes = runner_far.step(now_ts=1441)
    assert len(far_notes) == 1
    assert far_notes[0]["kind"] == "signal_opened"

    # Broken wall: 102.18 already closed above by a recent 1H candle.
    broken_symbol = "ADAUSDT"
    provider_broken = FeatureMarketData()
    provider_broken.add_pair("bingx", broken_symbol, "0.01")
    provider_broken.set_candles("bingx", broken_symbol, reference_candles(1440))
    provider_broken.set_quote("bingx", broken_symbol, Quote(1441, 10160, 10162))
    provider_broken.set_ticker_stats(
        "bingx",
        broken_symbol,
        {
            "vol_24h_usd": 25_000_000.0,
            "high_24h": Decimal("102.18"),
            "low_24h": Decimal("90.00"),
        },
    )
    provider_broken.set_h1_candles(
        "bingx",
        broken_symbol,
        [Candle(1200, 10200, 10300, 10100, 10250, 1000)],
    )
    runner_broken = APCShadowRunner(
        RunnerConfig(engine_config=Config()), market_data=provider_broken
    )
    runner_broken.ingest_candidates(
        [candidate(broken_symbol, 1320, "evt-htf-broken")], now_ts=1320
    )
    broken_notes = runner_broken.step(now_ts=1441)
    assert len(broken_notes) == 1
    assert broken_notes[0]["kind"] == "signal_opened"


def test_btc_volatility_shock_blocks_altcoin_long_and_short(
    monkeypatch, runner_db
):
    import backend.radar.state as radar_state_mod

    for key in ("derivatives_metrics", "klines_metrics", "weex_tickers"):
        monkeypatch.setitem(radar_state_mod._STATE, key, {})
    monkeypatch.setitem(
        radar_state_mod._STATE,
        "klines_metrics",
        {"BTC": {"change_5m": 1.10}},
    )
    provider = FeatureMarketData()
    provider.add_pair("bingx", "SOLUSDT", "0.01")
    provider.set_candles("bingx", "SOLUSDT", reference_candles(1440))
    provider.set_quote("bingx", "SOLUSDT", Quote(1441, 10160, 10162))
    provider.add_pair("bingx", "ETHUSDT", "0.01")
    provider.set_candles("bingx", "ETHUSDT", short_reference_candles(1440))
    provider.set_quote("bingx", "ETHUSDT", Quote(1441, 9838, 9840))
    runner = APCShadowRunner(
        RunnerConfig(engine_config=Config()), market_data=provider
    )
    accepted = runner.ingest_candidates(
        [
            candidate("SOLUSDT", 1320, "evt-shock-long"),
            candidate(
                "ETHUSDT",
                1320,
                "evt-shock-short",
                direction="DOWN",
                event_type="DUMP",
            ),
        ],
        now_ts=1320,
    )
    assert accepted == ["evt-shock-long", "evt-shock-short"]
    notifications = runner.step(now_ts=1441)
    assert len(notifications) == 2
    assert {n["reason"] for n in notifications} == {"BTC_VOLATILITY_SHOCK"}
    assert storage.get_open_virtual_trades() == []
    rows = storage.get_recent_evaluations(limit=5)
    assert len(rows) == 2
    assert {row["rejection_reason"] for row in rows} == {"BTC_VOLATILITY_SHOCK"}
    assert all(row["score"] is not None for row in rows)
    assert all(row["grade"] is not None for row in rows)
    status = runner.get_runtime_status(now_ts=1441)
    assert status["btc_shock_active"] is True
    assert status["btc_shock_until"] == 1741
    assert status["btc_shock_5m_pct"] == pytest.approx(1.10)
    assert runner.get_runtime_status(now_ts=1742)["btc_shock_active"] is False


def test_btc_shock_1m_range_from_btc_candle(monkeypatch, runner_db):
    import backend.radar.state as radar_state_mod

    for key in ("derivatives_metrics", "klines_metrics", "weex_tickers"):
        monkeypatch.setitem(radar_state_mod._STATE, key, {})
    provider = FeatureMarketData()
    provider.add_pair("bingx", "BTCUSDT", "0.01")
    provider.set_candles(
        "bingx",
        "BTCUSDT",
        [
            Candle(
                ts=1440,
                open=10000,
                high=10060,
                low=10000,
                close=10010,
                volume=1000,
            )
        ],
    )
    runner = APCShadowRunner(
        RunnerConfig(engine_config=Config()), market_data=provider
    )
    assert runner.step(now_ts=1441) == []
    status = runner.get_runtime_status(now_ts=1441)
    assert status["btc_shock_active"] is True
    assert status["btc_shock_until"] == 1741
    assert status["btc_shock_1m_range_pct"] == pytest.approx(0.60)


def test_fast_scan_market_detects_impulse_filters_liquidity_and_throttles(
    runner_db,
):
    provider = FeatureMarketData()
    provider.add_pair("bingx", "SOLUSDT", "0.01")
    runner = APCShadowRunner(
        RunnerConfig(engine_config=Config()), market_data=provider
    )
    provider.batch_tickers = [
        {
            "symbol": "SOLUSDT",
            "last_price": Decimal("100.00"),
            "vol_24h_usd": 25_000_000.0,
            "high_24h": Decimal("110.00"),
            "low_24h": Decimal("90.00"),
        },
        {
            "symbol": "LOWUSDT",
            "last_price": Decimal("100.00"),
            "vol_24h_usd": 10_000_000.0,
            "high_24h": Decimal("110.00"),
            "low_24h": Decimal("90.00"),
        },
    ]
    assert runner.fast_scan_market(now_ts=2000) == []

    provider.batch_tickers = [
        {
            "symbol": "SOLUSDT",
            "last_price": Decimal("101.25"),  # +1.25% in 20s
            "vol_24h_usd": 26_000_000.0,
            "high_24h": Decimal("110.00"),
            "low_24h": Decimal("90.00"),
        },
        {
            "symbol": "LOWUSDT",
            "last_price": Decimal("102.00"),  # +2.0% but < $15M liquidity
            "vol_24h_usd": 10_000_000.0,
            "high_24h": Decimal("110.00"),
            "low_24h": Decimal("90.00"),
        },
    ]
    first = runner.fast_scan_market(now_ts=2020)
    assert len(first) == 1
    assert "SOLUSDT" in first[0]
    with db.connect() as conn:
        rows = [
            dict(row)
            for row in conn.execute(
                "SELECT symbol, source, event_type, direction "
                "FROM apc_market_events WHERE source = 'apc_fast_scan' ORDER BY id"
            ).fetchall()
        ]
    assert rows == [
        {
            "symbol": "SOLUSDT",
            "source": "apc_fast_scan",
            "event_type": "PRICE_IMPULSE_UP",
            "direction": "LONG",
        }
    ]

    # Anti-spam throttle: 180s per symbol, even if price moves again.
    provider.batch_tickers = [
        {
            "symbol": "SOLUSDT",
            "last_price": Decimal("103.00"),
            "vol_24h_usd": 27_000_000.0,
            "high_24h": Decimal("110.00"),
            "low_24h": Decimal("90.00"),
        }
    ]
    assert runner.fast_scan_market(now_ts=2040) == []

    # After 180s the symbol can emit again (seed a fresh reference snapshot first).
    provider.batch_tickers = [
        {
            "symbol": "SOLUSDT",
            "last_price": Decimal("100.00"),
            "vol_24h_usd": 28_000_000.0,
            "high_24h": Decimal("110.00"),
            "low_24h": Decimal("90.00"),
        }
    ]
    assert runner.fast_scan_market(now_ts=2170) == []
    provider.batch_tickers = [
        {
            "symbol": "SOLUSDT",
            "last_price": Decimal("102.00"),  # +2.0% over 40s
            "vol_24h_usd": 29_000_000.0,
            "high_24h": Decimal("110.00"),
            "low_24h": Decimal("90.00"),
        }
    ]
    second = runner.fast_scan_market(now_ts=2210)
    # v1.2.3 candidate merge: a same-symbol same-direction event is merged into
    # the active candidate instead of creating a second candidate (RULE 06).
    assert second == []
    active = storage.get_active_candidates()
    assert len(active) == 1
    assert len(__import__("json").loads(active[0].source_events_json)) == 2
    with db.connect() as conn:
        count = conn.execute(
            "SELECT COUNT(*) FROM apc_market_events WHERE source = 'apc_fast_scan'"
        ).fetchone()[0]
    assert count == 2


def test_background_worker_runs_fast_scan_every_interval(runner_db):
    from backend.apc.notifier import APCBackgroundWorker

    provider = FeatureMarketData()
    provider.add_pair("bingx", "SOLUSDT", "0.01")
    provider.batch_tickers = [
        {
            "symbol": "SOLUSDT",
            "last_price": Decimal("100.00"),
            "vol_24h_usd": 25_000_000.0,
            "high_24h": Decimal("110.00"),
            "low_24h": Decimal("90.00"),
        }
    ]
    worker = APCBackgroundWorker(
        config=RunnerConfig(engine_config=Config(), fast_scan_interval_sec=10),
        provider=provider,
        send_message=lambda chat_id, text: None,
    )
    worker.run_once(now_ts=2000)
    provider.batch_tickers = [
        {
            "symbol": "SOLUSDT",
            "last_price": Decimal("101.25"),  # +1.25% over 10s
            "vol_24h_usd": 26_000_000.0,
            "high_24h": Decimal("110.00"),
            "low_24h": Decimal("90.00"),
        }
    ]
    worker.run_once(now_ts=2010)
    with db.connect() as conn:
        count = conn.execute(
            "SELECT COUNT(*) FROM apc_market_events WHERE source = 'apc_fast_scan'"
        ).fetchone()[0]
    assert count == 1


def test_htf_wall_ahead_mirrors_for_short(runner_db):
    provider = FeatureMarketData()
    symbol = "ETHUSDT"
    provider.add_pair("bingx", symbol, "0.01")
    provider.set_candles("bingx", symbol, short_reference_candles(1440))
    provider.set_quote("bingx", symbol, Quote(1441, 9838, 9840))
    # Short signal: entry=9836, TP1=9722 (dist=114 ticks). Low wall at 97.86 is
    # 50 ticks below entry, inside 0.85 * TP1 distance.
    provider.set_ticker_stats(
        "bingx",
        symbol,
        {
            "vol_24h_usd": 25_000_000.0,
            "high_24h": Decimal("120.00"),
            "low_24h": Decimal("97.86"),
        },
    )
    runner = APCShadowRunner(
        RunnerConfig(engine_config=Config()), market_data=provider
    )
    assert runner.ingest_candidates(
        [
            candidate(
                symbol,
                1320,
                "evt-htf-short",
                direction="DOWN",
                event_type="DUMP",
            )
        ],
        now_ts=1320,
    ) == ["evt-htf-short"]
    notifications = runner.step(now_ts=1441)
    assert len(notifications) == 1
    assert notifications[0]["reason"] == "HTF_WALL_AHEAD"
    assert storage.get_open_virtual_trades() == []
    evaluation = storage.get_recent_evaluations(limit=1)[0]
    assert evaluation["side"] == "SHORT"
    assert evaluation["rejection_reason"] == "HTF_WALL_AHEAD"
    assert evaluation["score"] is not None
    assert evaluation["grade"] is not None


def test_on_trade_tp2_only_with_runner_and_v121_payload_fields(runner_db):
    provider = FakeMarketData()
    symbol = "SOLUSDT"
    opened_payloads: list[dict] = []
    tp2_payloads: list[dict] = []
    closed_payloads: list[dict] = []
    runner = APCShadowRunner(
        RunnerConfig(engine_config=Config()),
        market_data=provider,
        on_signal_opened=opened_payloads.append,
        on_trade_tp2=tp2_payloads.append,
        on_trade_closed=closed_payloads.append,
    )
    with runner._lock:
        runner._symbol_context["SOL"] = [
            {
                "base": "SOL",
                "ts": 1320,
                "event_type": "BUY_SPIKE",
                "direction": "LONG",
                "venue": "radar",
                "meta": {},
            }
        ]
    entry_ts = _open_position_custom(
        runner, provider, symbol, 1320, "evt-tp2-runner"
    )
    signal_payload = opened_payloads[0]
    for key in (
        "grade", "score", "risk_pct", "tp1", "tp2", "sl_stage1",
        "be_trigger", "tp1_steps", "tp2_steps", "runner_steps",
        "lot_split_degraded", "lot_step_distortion", "exit_stage",
        "current_sl", "remaining_steps", "btc_shock_until_ts",
        "reference_exchanges", "fast_scan_interval_sec", "max_open_positions",
    ):
        assert key in signal_payload
    assert signal_payload["reference_exchanges"] == ["binance", "bybit"]
    assert signal_payload["fast_scan_interval_sec"] == 10
    assert signal_payload["max_open_positions"] == 8

    provider.set_quote("bingx", symbol, Quote(entry_ts + 9, 10282, 10284))
    tp1_notes = runner.poll_open_trades(now_ts=entry_ts + 9)
    assert tp1_notes[0]["kind"] == "trade_tp1"
    for key in (
        "grade", "score", "risk_pct", "tp1", "tp2", "sl_stage1",
        "be_trigger", "tp1_steps", "tp2_steps", "runner_steps",
        "exit_stage", "current_sl", "remaining_steps",
    ):
        assert key in tp1_notes[0]

    provider.set_quote("bingx", symbol, Quote(entry_ts + 19, 10315, 10317))
    assert runner.poll_open_trades(now_ts=entry_ts + 19) == []
    provider.set_quote("bingx", symbol, Quote(entry_ts + 29, 10370, 10372))
    tp2_notes = runner.poll_open_trades(now_ts=entry_ts + 29)
    assert len(tp2_notes) == 1
    assert tp2_notes[0]["kind"] == "trade_tp2"
    assert len(tp2_payloads) == 1
    payload = tp2_payloads[0]
    assert payload["grade"] == "A"
    assert payload["score"] == 85
    assert payload["risk_pct"] == pytest.approx(0.35)
    assert payload["tp1_steps"] == 6
    assert payload["tp2_steps"] == 3
    assert payload["runner_steps"] == 3
    assert payload["exit_stage"] == "STAGE_3_RUNNER"
    assert payload["remaining_steps"] == 3
    assert payload["current_sl"] == 10184
    assert payload["btc_shock_until_ts"] == 0
    assert payload["reference_exchanges"] == ["binance", "bybit"]
    assert payload["fast_scan_interval_sec"] == 10
    assert payload["max_open_positions"] == 8
    assert closed_payloads == []

    status = runner.get_runtime_status(now_ts=entry_ts + 29)
    for key in (
        "btc_shock_until_ts", "reference_exchanges",
        "fast_scan_interval_sec", "max_open_positions",
    ):
        assert key in status
    assert status["max_open_positions"] == 8


def test_on_trade_tp2_absent_for_grade_b_full_close(runner_db):
    provider = FakeMarketData()
    symbol = "SOLUSDT"
    tp2_payloads: list[dict] = []
    closed_payloads: list[dict] = []
    runner = APCShadowRunner(
        RunnerConfig(engine_config=Config()),
        market_data=provider,
        on_trade_tp2=tp2_payloads.append,
        on_trade_closed=closed_payloads.append,
    )
    entry_ts = _open_position_custom(
        runner, provider, symbol, 1320, "evt-tp2-grade-b"
    )
    provider.set_quote("bingx", symbol, Quote(entry_ts + 9, 10370, 10372))
    notifications = runner.poll_open_trades(now_ts=entry_ts + 9)
    closed = [n for n in notifications if n["kind"] == "trade_closed"]
    assert len(closed) == 1
    assert tp2_payloads == []
    assert len(closed_payloads) == 1
    payload = closed_payloads[0]
    for key in (
        "grade", "score", "risk_pct", "tp1", "tp2", "sl_stage1",
        "be_trigger", "tp1_steps", "tp2_steps", "runner_steps",
        "lot_split_degraded", "lot_step_distortion", "exit_stage",
        "current_sl", "remaining_steps", "btc_shock_until_ts",
        "reference_exchanges", "fast_scan_interval_sec", "max_open_positions",
    ):
        assert key in payload
    assert payload["runner_steps"] == 0
    assert payload["remaining_steps"] == 0
    assert payload["reference_exchanges"] == ["binance", "bybit"]


# ---------------------------------------------------------------------------
# APC v1.2.2 Gate 1: synchronized quote integration
# ---------------------------------------------------------------------------


class SyncMarketData(FeatureMarketData):
    def __init__(self) -> None:
        super().__init__()
        self.resolutions: dict[tuple[str, str, str], tuple[str, Decimal]] = {}
        self.sync_results: dict[tuple[str, str], object] = {}
        self.sync_calls: list[tuple[tuple[str, str], dict]] = []
        self.reference_calls_detailed: list[tuple[tuple[str, str], dict]] = []

    def set_resolution(
        self,
        exchange: str,
        symbol: str,
        ref_exchange: str,
        ref_symbol: str,
        price_scale: object = "1",
    ) -> None:
        self.resolutions[
            (exchange.lower(), _norm(symbol), ref_exchange.lower())
        ] = (ref_symbol, Decimal(str(price_scale)))

    def get_reference_resolution(self, exec_meta, reference_exchange):
        key = (
            str(exec_meta.exchange).lower(),
            _norm(exec_meta.symbol),
            str(reference_exchange).lower(),
        )
        return self.resolutions.get(key)

    def fetch_synchronized_quotes(
        self, execution_exchange, symbol, meta=None, **kwargs
    ):
        key = (str(execution_exchange).lower(), _norm(symbol))
        self.sync_calls.append((key, dict(kwargs)))
        value = self.sync_results.get(key)
        if callable(value):
            return value(meta, kwargs)
        if isinstance(value, list):
            return value.pop(0) if len(value) > 1 else value[0]
        if isinstance(value, Exception):
            raise value
        if value is None:
            raise MarketDataError("MISSING_BID_ASK", "no synchronized quote")
        return value

    def fetch_reference_1m_candles(
        self,
        exec_meta,
        limit=28,
        now_ts=None,
        reference_exchanges=("binance", "bybit"),
        **kwargs,
    ):
        key = (str(exec_meta.exchange).lower(), _norm(exec_meta.symbol))
        self.reference_calls.append((key, tuple(reference_exchanges)))
        self.reference_calls_detailed.append((key, dict(kwargs)))
        value = self.reference_results.get(key)
        if callable(value):
            return value(exec_meta, limit, now_ts, reference_exchanges, **kwargs)
        if isinstance(value, list):
            item = value.pop(0) if len(value) > 1 else value[0]
        else:
            item = value
        if item is None:
            meta, candles = self.fetch_closed_1m_candles(
                exec_meta.exchange, exec_meta.symbol, limit=limit, now_ts=now_ts
            )
            return meta.exchange, candles, None
        if isinstance(item, Exception):
            raise item
        return item


def _sync_snapshot(
    meta: ContractMeta,
    bid_ticks: int,
    ask_ticks: int,
    *,
    venue: str,
    api_symbol: str,
    event_ts_ms: int | None,
    received_ms: int,
    age_ms: int,
    rtt_ms: int = 20,
) -> VenueQuoteSnapshot:
    bid_raw = Decimal(bid_ticks) * meta.tick_size
    ask_raw = Decimal(ask_ticks) * meta.tick_size
    mid_raw = (bid_raw + ask_raw) / Decimal("2")
    spread_pct_raw = ((ask_raw - bid_raw) / mid_raw) * Decimal("100")
    return VenueQuoteSnapshot(
        venue=venue,
        symbol=meta.symbol,
        api_symbol=api_symbol,
        bid_raw=bid_raw,
        ask_raw=ask_raw,
        mid_raw=mid_raw,
        spread_pct_raw=spread_pct_raw,
        bid_ticks=bid_ticks,
        ask_ticks=ask_ticks,
        spread_ticks=ask_ticks - bid_ticks,
        exchange_event_ts_ms=event_ts_ms,
        request_sent_ts_ms=received_ms - rtt_ms,
        response_received_ts_ms=received_ms,
        network_rtt_ms=rtt_ms,
        quote_age_ms=age_ms,
        clock_offset_ms=(0 if event_ts_ms is not None else None),
        timestamp_source=TS_SOURCE_EXCHANGE_EVENT,
        timestamp_reliability=TS_RELIABLE,
    )


def _sync_runner_result(
    meta: ContractMeta,
    *,
    status: str,
    reject_reason: str | None,
    ref_quote: VenueQuoteSnapshot | None,
    exec_quote: VenueQuoteSnapshot | None,
    signed_basis_pct: Decimal | None = None,
    abs_basis_pct: Decimal | None = None,
    quote_time_skew_ms: int | None = None,
) -> SynchronizedQuoteResult:
    return SynchronizedQuoteResult(
        status=status,
        reject_reason=reject_reason,
        reference_exchange="binance" if ref_quote is not None else None,
        reference_symbol=meta.symbol if ref_quote is not None else None,
        execution_exchange=meta.exchange,
        execution_symbol=meta.symbol,
        price_scale=Decimal("1"),
        ref_quote=ref_quote,
        exec_quote=exec_quote,
        ref_mid_scaled=ref_quote.mid_raw if ref_quote is not None else None,
        exec_mid_raw=exec_quote.mid_raw if exec_quote is not None else None,
        signed_basis_pct=signed_basis_pct,
        abs_basis_pct=abs_basis_pct,
        spread_pct_raw=exec_quote.spread_pct_raw if exec_quote is not None else None,
        spread_ticks=exec_quote.spread_ticks if exec_quote is not None else None,
        quote_time_skew_ms=quote_time_skew_ms,
        basis_threshold_pct=Decimal("0.08"),
    )


def _runner_sync_pair(
    meta: ContractMeta,
    *,
    status: str,
    reject_reason: str | None,
    exec_age_ms: int = 10,
    ref_age_ms: int = 20,
    skew_ms: int = 40,
    signed_basis_pct: Decimal = Decimal("0"),
    abs_basis_pct: Decimal = Decimal("0"),
    base_ts: int = 1440,
) -> SynchronizedQuoteResult:
    exec_quote = _sync_snapshot(
        meta, 10160, 10162,
        venue="bingx", api_symbol=meta.raw_symbol,
        event_ts_ms=base_ts * 1000, received_ms=(base_ts + 1) * 1000,
        age_ms=exec_age_ms,
    )
    ref_quote = _sync_snapshot(
        meta, 10160, 10162,
        venue="binance", api_symbol=meta.symbol,
        event_ts_ms=base_ts * 1000, received_ms=(base_ts + 1) * 1000,
        age_ms=ref_age_ms,
    )
    return _sync_runner_result(
        meta,
        status=status,
        reject_reason=reject_reason,
        ref_quote=ref_quote,
        exec_quote=exec_quote,
        signed_basis_pct=signed_basis_pct,
        abs_basis_pct=abs_basis_pct,
        quote_time_skew_ms=skew_ms,
    )


def test_runner_forming_candidate_survives_temporary_desync(runner_db):
    # RULE 17 (v1.2.3): a temporary execution desync after C no longer rejects
    # the setup outright; the candidate enters EXECUTION_PENDING and the next
    # retry opens the trade when the venue becomes healthy.
    symbol = "SOLUSDT"
    provider = SyncMarketData()
    provider.add_pair("bingx", symbol, "0.01")
    provider.set_resolution("bingx", symbol, "binance", symbol, "1")
    meta = provider.get_contract_meta("bingx", symbol)

    def reference(exec_meta, limit, now_ts, refs, **kwargs):
        if int(now_ts or 0) >= 1500:
            return "binance", reference_candles(1500), None
        return "binance", weak_volume_candles(1440), None

    provider.reference_results[("bingx", symbol)] = reference
    desync_exec = _sync_snapshot(
        meta, 10160, 10162,
        venue="bingx", api_symbol=meta.raw_symbol,
        event_ts_ms=1500 * 1000, received_ms=1501 * 1000, age_ms=10,
    )
    desync_ref = _sync_snapshot(
        meta, 10150, 10152,
        venue="binance", api_symbol=meta.symbol,
        event_ts_ms=1500 * 1000, received_ms=1501 * 1000, age_ms=20,
    )
    desync = _sync_runner_result(
        meta,
        status=REJECT_VENUE_PRICE_DESYNC,
        reject_reason=REJECT_VENUE_PRICE_DESYNC,
        ref_quote=desync_ref,
        exec_quote=desync_exec,
        signed_basis_pct=Decimal("0.15"),
        abs_basis_pct=Decimal("0.15"),
        quote_time_skew_ms=40,
    )
    ok = _runner_sync_pair(
        meta,
        status=SYNC_OK,
        reject_reason=None,
        signed_basis_pct=Decimal("0.02"),
        abs_basis_pct=Decimal("0.02"),
        base_ts=1500,
    )
    provider.sync_results[("bingx", symbol)] = [desync, ok]
    runner = APCShadowRunner(
        RunnerConfig(engine_config=Config(entry_ttl_sec=30)),
        market_data=provider,
    )
    assert runner.ingest_candidates(
        [candidate(symbol, 1320, "evt-forming-sync")], now_ts=1320
    ) == ["evt-forming-sync"]

    first = runner.step(now_ts=1501)
    assert first == []
    cand = storage.get_candidate("cand:1.2.4:evt-forming-sync")
    assert cand.state == "EXECUTION_PENDING"
    assert storage.get_open_virtual_trades() == []

    second = runner.step(now_ts=1503)
    assert len(second) == 1
    assert second[0]["kind"] == "signal_opened"
    assert len(storage.get_open_virtual_trades()) == 1


def test_runner_signal_rejected_by_sync_reasons_persists_ms_fields(runner_db):
    # RULE 17 (v1.2.3): temporary execution failures enter EXECUTION_PENDING with
    # no final evaluation row; the final rejection is recorded when the 30s
    # confirmation window expires. Non-temporary failures finalize immediately.
    cases = [
        (REJECT_STALE_REFERENCE_QUOTE, "SIGNAL", 10, 2150),
        (REJECT_STALE_EXECUTION_QUOTE, "SIGNAL", 1600, 20),
        (REJECT_QUOTE_TIME_SKEW, "SIGNAL", 10, 20),
        (REJECT_INVALID_PRICE_SCALE, None, 10, 20),
        (REJECT_VENUE_PRICE_DESYNC, "SIGNAL", 10, 20),
    ]
    symbols = ("SOLUSDT", "ADAUSDT", "DOTUSDT", "LINKUSDT", "AVAXUSDT")
    for (status, expected_primary, exec_age, ref_age), symbol in zip(cases, symbols):
        provider = SyncMarketData()
        provider.add_pair("bingx", symbol, "0.01")
        provider.set_resolution("bingx", symbol, "binance", symbol, "1")
        meta = provider.get_contract_meta("bingx", symbol)
        provider.reference_results[("bingx", symbol)] = (
            "binance",
            reference_candles(1440),
            None,
        )
        signed = Decimal("0.15") if status == REJECT_VENUE_PRICE_DESYNC else Decimal("0")
        exec_quote = _sync_snapshot(
            meta, 10160, 10162,
            venue="bingx", api_symbol=meta.raw_symbol,
            event_ts_ms=1440 * 1000, received_ms=1441 * 1000, age_ms=exec_age,
        )
        ref_quote = _sync_snapshot(
            meta, 10160, 10162,
            venue="binance", api_symbol=meta.symbol,
            event_ts_ms=1440 * 1000, received_ms=1441 * 1000, age_ms=ref_age,
        )
        result = _sync_runner_result(
            meta,
            status=status,
            reject_reason=status,
            ref_quote=ref_quote,
            exec_quote=exec_quote,
            signed_basis_pct=signed,
            abs_basis_pct=signed,
            quote_time_skew_ms=(1150 if status == REJECT_QUOTE_TIME_SKEW else 40),
        )
        provider.sync_results[("bingx", symbol)] = result
        runner = APCShadowRunner(
            RunnerConfig(engine_config=Config(entry_ttl_sec=30)),
            market_data=provider,
        )
        event_id = f"evt-sync-{symbol}"
        assert runner.ingest_candidates(
            [candidate(symbol, 1320, event_id)], now_ts=1320
        ) == [event_id]
        first = runner.step(now_ts=1441)
        candidate_id = f"cand:1.2.4:{event_id}"
        if status == REJECT_INVALID_PRICE_SCALE:
            notifications = first
        else:
            assert first == []
            assert storage.get_candidate(candidate_id).state == "EXECUTION_PENDING"
            pending_rows = [
                r for r in storage.get_recent_evaluations(limit=20)
                if r["candidate_id"] == candidate_id
            ]
            assert pending_rows == []
            notifications = runner.step(now_ts=1472)  # > 1440 + 30s TTL
            assert storage.get_candidate(candidate_id).state == "SIGNAL_EXPIRED"
        assert len(notifications) == 1
        assert notifications[0]["kind"] == "evaluation_rejected"
        assert notifications[0]["reason"] == status
        assert storage.get_open_virtual_trades() == []
        row = [
            r for r in storage.get_recent_evaluations(limit=20)
            if r["candidate_id"] == candidate_id
        ][0]
        assert row["status"] == "REJECTED"
        assert row["rejection_reason"] == status
        assert row["primary_engine_reason"] == (
            expected_primary if status == REJECT_INVALID_PRICE_SCALE else "SIGNAL"
        )
        assert row["reference_exchange"] == "binance"
        assert row["reference_symbol"] == symbol
        assert row["exec_quote_ts_ms"] == 1440 * 1000
        assert row["exec_received_ts_ms"] == 1441 * 1000
        assert row["exec_quote_age_ms"] == exec_age
        assert row["ref_quote_age_ms"] == ref_age
        assert row["ref_quote_ts_ms"] == 1440 * 1000
        assert row["ref_received_ts_ms"] == 1441 * 1000
        assert row["quote_time_skew_ms"] == (
            1150 if status == REJECT_QUOTE_TIME_SKEW else 40
        )
        assert row["abs_basis_pct"] == pytest.approx(
            float(signed), abs=1e-9
        )


def test_runner_standing_fresh_quote_at_close_avoids_false_quote_time_reject(runner_db):
    symbol = "SOLUSDT"
    provider = SyncMarketData()
    provider.add_pair("bingx", symbol, "0.01")
    provider.set_resolution("bingx", symbol, "binance", symbol, "1")
    meta = provider.get_contract_meta("bingx", symbol)
    provider.reference_results[("bingx", symbol)] = (
        "binance",
        reference_candles(1440),
        None,
    )
    exec_quote = _sync_snapshot(
        meta, 10160, 10162,
        venue="bingx", api_symbol=meta.raw_symbol,
        event_ts_ms=1440 * 1000 - 250,
        received_ms=1440 * 1000 + 150,
        age_ms=400,
    )
    ref_quote = _sync_snapshot(
        meta, 10160, 10162,
        venue="binance", api_symbol=meta.symbol,
        event_ts_ms=1440 * 1000 - 200,
        received_ms=1440 * 1000 + 100,
        age_ms=400,
    )
    provider.sync_results[("bingx", symbol)] = _sync_runner_result(
        meta,
        status=SYNC_OK,
        reject_reason=None,
        ref_quote=ref_quote,
        exec_quote=exec_quote,
        signed_basis_pct=Decimal("0"),
        abs_basis_pct=Decimal("0"),
        quote_time_skew_ms=50,
    )
    runner = APCShadowRunner(
        RunnerConfig(engine_config=Config()), market_data=provider
    )
    assert runner.ingest_candidates(
        [candidate(symbol, 1320, "evt-standing")], now_ts=1320
    ) == ["evt-standing"]
    notifications = runner.step(now_ts=1441)
    assert len(notifications) == 1
    assert notifications[0]["kind"] == "signal_opened"
    row = storage.get_recent_evaluations(limit=1)[0]
    assert row["status"] == "SIGNAL"
    assert row["exec_quote_ts_ms"] == 1440 * 1000 - 250
    assert row["exec_received_ts_ms"] == 1440 * 1000 + 150
    assert row["exec_quote_age_ms"] == 400
    assert row["primary_engine_reason"] == "SIGNAL"


def test_runner_reference_continuity_broken_on_later_minute(runner_db):
    symbol = "SOLUSDT"
    provider = SyncMarketData()
    provider.add_pair("bingx", symbol, "0.01")
    provider.set_resolution("bingx", symbol, "binance", symbol, "1")
    meta = provider.get_contract_meta("bingx", symbol)
    continuity_candles = reference_candles(1440)
    weak_confirmation = continuity_candles[-1]
    continuity_candles[-1] = Candle(
        weak_confirmation.ts,
        weak_confirmation.open,
        weak_confirmation.high,
        weak_confirmation.low,
        weak_confirmation.close,
        500,
    )
    provider.reference_results[("bingx", symbol)] = [
        ("binance", continuity_candles, None),
        MarketDataError("REFERENCE_CONTINUITY_BROKEN", "binance down"),
    ]
    provider.sync_results[("bingx", symbol)] = _runner_sync_pair(
        meta, status=SYNC_OK, reject_reason=None
    )
    runner = APCShadowRunner(
        RunnerConfig(engine_config=Config()), market_data=provider
    )
    assert runner.ingest_candidates(
        [candidate(symbol, 1320, "evt-continuity")], now_ts=1320
    ) == ["evt-continuity"]
    assert runner.step(now_ts=1441) == []
    assert runner.get_runtime_status(now_ts=1441)["pending_candidates"] == 1

    notifications = runner.step(now_ts=1501)
    assert len(notifications) == 1
    assert notifications[0]["reason"] == "REFERENCE_CONTINUITY_BROKEN"
    row = storage.get_recent_evaluations(limit=1)[0]
    assert row["rejection_reason"] == "REFERENCE_CONTINUITY_BROKEN"
    assert storage.get_open_virtual_trades() == []
    second_call_kwargs = provider.reference_calls_detailed[1][1]
    assert second_call_kwargs.get("preferred_reference") == "binance"
    assert second_call_kwargs.get("strict_reference_continuity") is True
    assert second_call_kwargs.get("include_mid") is False


def test_runner_invalid_price_scale_retries_with_reference_hint(runner_db):
    symbol = "SOLUSDT"
    provider = SyncMarketData()
    provider.add_pair("bingx", symbol, "0.01")
    provider.set_resolution("bingx", symbol, "binance", symbol, "1")
    meta = provider.get_contract_meta("bingx", symbol)
    provider.reference_results[("bingx", symbol)] = [
        ("binance", reference_candles(1440), None),
        ("binance", reference_candles(1440), None),
    ]
    exec_quote = _sync_snapshot(
        meta, 10160, 10162,
        venue="bingx", api_symbol=meta.raw_symbol,
        event_ts_ms=1440 * 1000, received_ms=1441 * 1000, age_ms=10,
    )
    ref_quote = _sync_snapshot(
        meta, 10160, 10162,
        venue="binance", api_symbol=meta.symbol,
        event_ts_ms=1440 * 1000, received_ms=1441 * 1000, age_ms=20,
    )
    bad = _sync_runner_result(
        meta,
        status=REJECT_INVALID_PRICE_SCALE,
        reject_reason=REJECT_INVALID_PRICE_SCALE,
        ref_quote=ref_quote,
        exec_quote=exec_quote,
        signed_basis_pct=Decimal("99899"),
        abs_basis_pct=Decimal("99899"),
        quote_time_skew_ms=40,
    )
    ok = _runner_sync_pair(
        meta, status=SYNC_OK, reject_reason=None
    )
    provider.sync_results[("bingx", symbol)] = [bad, ok]
    runner = APCShadowRunner(
        RunnerConfig(engine_config=Config()), market_data=provider
    )
    assert runner.ingest_candidates(
        [candidate(symbol, 1320, "evt-scale-heal")], now_ts=1320
    ) == ["evt-scale-heal"]
    notifications = runner.step(now_ts=1441)
    assert len(notifications) == 1
    assert notifications[0]["kind"] == "signal_opened"
    assert len(provider.sync_calls) == 2
    retry_kwargs = provider.reference_calls_detailed[1][1]
    assert retry_kwargs.get("preferred_reference") == "binance"
    assert retry_kwargs.get("strict_reference_continuity") is True
    assert retry_kwargs.get("exec_price_hint") == exec_quote.mid_raw
    assert retry_kwargs.get("include_mid") is False


def test_runner_config_quote_sync_env(monkeypatch):
    names = (
        "APC_MAX_REFERENCE_QUOTE_AGE_MS",
        "APC_MAX_EXECUTION_QUOTE_AGE_MS",
        "APC_MAX_QUOTE_SKEW_MS",
        "APC_REQUIRE_RELIABLE_QUOTE_TIMESTAMPS",
    )
    for name in names:
        monkeypatch.delenv(name, raising=False)
    cfg = RunnerConfig.from_env()
    assert cfg.max_reference_quote_age_ms == 2000
    assert cfg.max_execution_quote_age_ms == 1500
    assert cfg.max_quote_skew_ms == 1000
    assert cfg.require_reliable_quote_timestamps is False
    assert cfg.max_venue_desync_pct == pytest.approx(0.08)
    assert cfg.engine_config.max_spread_pct == pytest.approx(0.04)
    monkeypatch.setenv("APC_MAX_REFERENCE_QUOTE_AGE_MS", "2100")
    monkeypatch.setenv("APC_MAX_EXECUTION_QUOTE_AGE_MS", "1600")
    monkeypatch.setenv("APC_MAX_QUOTE_SKEW_MS", "900")
    monkeypatch.setenv("APC_REQUIRE_RELIABLE_QUOTE_TIMESTAMPS", "true")
    cfg2 = RunnerConfig.from_env()
    assert cfg2.max_reference_quote_age_ms == 2100
    assert cfg2.max_execution_quote_age_ms == 1600
    assert cfg2.max_quote_skew_ms == 900
    assert cfg2.require_reliable_quote_timestamps is True


def test_runner_non_signal_legacy_rejection_keeps_true_reason_and_basis(runner_db):
    provider = FeatureMarketData()
    symbol = "SOLUSDT"
    provider.add_pair("bingx", symbol, "0.01")
    provider.set_candles("bingx", symbol, reference_candles(1440))
    provider.set_quote("bingx", symbol, Quote(1441, 10100, 10120))
    provider.reference_results[("bingx", symbol)] = (
        "binance",
        reference_candles(1440),
        Decimal("102.00"),
    )
    runner = APCShadowRunner(
        RunnerConfig(engine_config=Config(), execution_retry_enabled=False),
        market_data=provider,
    )
    assert runner.ingest_candidates(
        [candidate(symbol, 1320, "evt-desync-spread")], now_ts=1320
    ) == ["evt-desync-spread"]
    notifications = runner.step(now_ts=1441)
    assert len(notifications) == 1
    assert notifications[0]["reason"] == "SPREAD_TOO_HIGH"
    assert storage.get_open_virtual_trades() == []
    row = storage.get_recent_evaluations(limit=1)[0]
    assert row["rejection_reason"] == "SPREAD_TOO_HIGH"
    assert row["primary_engine_reason"] == "SPREAD_TOO_HIGH"
    assert row["abs_basis_pct"] is not None
    assert row["abs_basis_pct"] > 0.08
    assert row["signed_basis_pct"] == pytest.approx(-row["abs_basis_pct"], abs=1e-9)


# ====================================================================
# Gate 2 (APC v1.2.3) end-to-end tests
# ====================================================================

import sqlite3  # noqa: E402

from backend.apc import APC_VERSION, RawCandle  # noqa: E402
from backend.apc.engine import Candle as _EngineCandle  # noqa: E402
from backend.apc.lifecycle import APCCandidateRecord, CandidateState  # noqa: E402


def _shift_candles(candles: list[Candle], delta: int) -> list[Candle]:
    return [
        Candle(
            int(c.ts) + delta,
            c.open,
            c.high,
            c.low,
            c.close,
            c.volume,
        )
        for c in candles
    ]


def _raw_candles_from_legacy(
    candles: list[Candle], tick: Decimal = Decimal("0.01"), *, pad: int = 0
) -> list[RawCandle]:
    raw = [
        RawCandle(
            ts=int(c.ts),
            open=Decimal(int(c.open)) * tick,
            high=Decimal(int(c.high)) * tick,
            low=Decimal(int(c.low)) * tick,
            close=Decimal(int(c.close)) * tick,
            volume=float(c.volume),
        )
        for c in candles
    ]
    raw.sort(key=lambda c: c.ts)
    if pad > 0 and raw:
        first_ts = raw[0].ts
        extra = [
            RawCandle(
                ts=first_ts - 60 * (pad - index),
                open=Decimal("100.00"),
                high=Decimal("100.25"),
                low=Decimal("99.75"),
                close=Decimal("100.00"),
                volume=1000.0,
            )
            for index in range(pad)
        ]
        raw = extra + raw
    return raw


class RawReferenceMarketData(SyncMarketData):
    """SyncMarketData with a scripted raw-reference handler for RULE 09 tests."""

    def __init__(self) -> None:
        super().__init__()
        self.raw_handler = None
        self.raw_calls: list[tuple[str, dict]] = []

    def fetch_reference_raw_1m_candles(self, symbol, **kwargs):
        self.raw_calls.append((_norm(symbol), dict(kwargs)))
        if self.raw_handler is None:
            raise MarketDataError("REFERENCE_UNAVAILABLE", "no raw handler")
        return self.raw_handler(_norm(symbol), **kwargs)


def _multi_venue_provider(
    symbol: str,
    *,
    spreads: dict[str, Decimal | None] | None = None,
    failure: dict[str,object] | None = None,
) -> SyncMarketData:
    provider = SyncMarketData()
    provider.add_pair("bingx", symbol, "0.01")
    provider.add_pair("bitunix", symbol, "0.001", qty_step="0.1", min_qty="0.1")
    provider.add_pair("weex", symbol, "0.01")
    for venue in ("bingx", "bitunix", "weex"):
        provider.set_resolution(venue, symbol, "binance", symbol, "1")
    provider.reference_results[("bingx", symbol)] = (
        "binance",
        reference_candles(1440),
        None,
    )
    spreads = spreads or {}
    failure = failure or {}
    metas = {venue: provider.get_contract_meta(venue, symbol) for venue in ("bingx", "bitunix", "weex")}
    for venue in ("bingx", "bitunix", "weex"):
        if venue in failure:
            provider.sync_results[(venue, symbol)] = failure[venue]
            continue
        meta = metas[venue]
        tick = meta.tick_size
        if tick == Decimal("0.001"):
            bid_ticks, ask_ticks = 101580, 101598
            spread_pct = Decimal("0.018")
        elif venue == "bingx":
            bid_ticks, ask_ticks = 10158, 10164
            spread_pct = Decimal("0.055")
        else:
            bid_ticks, ask_ticks = 10158, 10164
            spread_pct = Decimal("0.055")
        wanted = spreads.get(venue)
        if wanted is not None:
            # Rebuild tight/wide ticks around 101.60 from desired spread percent.
            mid_ticks = 10160 if tick == Decimal("0.01") else 101600
            half = max(1, int(float(wanted) / 100.0 * float(mid_ticks) / 2.0))
            bid_ticks, ask_ticks = mid_ticks - half, mid_ticks + half
        result = _sync_runner_result(
            meta,
            status=SYNC_OK,
            reject_reason=None,
            ref_quote=None,
            exec_quote=_sync_snapshot(
                meta,
                bid_ticks,
                ask_ticks,
                venue=venue,
                api_symbol=meta.raw_symbol,
                event_ts_ms=1441 * 1000,
                received_ms=1441 * 1000,
                age_ms=10,
            ),
            signed_basis_pct=Decimal("0"),
            abs_basis_pct=Decimal("0"),
            quote_time_skew_ms=40,
        )
        # Force the requested spread percent into the snapshot.
        exec_quote = result.exec_quote
        if wanted is not None and exec_quote is not None and exec_quote.mid_raw > 0:
            spread_raw = wanted
            result = SynchronizedQuoteResult(
                **{
                    **result.__dict__,
                    "spread_pct_raw": spread_raw,
                    "exec_quote": VenueQuoteSnapshot(
                        **{**exec_quote.__dict__, "spread_pct_raw": spread_raw}
                    ),
                }
            )
        provider.sync_results[(venue, symbol)] = result
    return provider


T_FAST = 1_700_006_400


def _emit_fast_scan(runner, provider, symbol: str, T: int) -> list[str]:
    provider.batch_tickers = [
        {
            "symbol": symbol,
            "last_price": Decimal("100.00"),
            "vol_24h_usd": 25_000_000.0,
            "high_24h": Decimal("110.00"),
            "low_24h": Decimal("90.00"),
        }
    ]
    assert runner.fast_scan_market(now_ts=T - 20) == []
    provider.batch_tickers = [
        {
            "symbol": symbol,
            "last_price": Decimal("102.00"),
            "vol_24h_usd": 26_000_000.0,
            "high_24h": Decimal("110.00"),
            "low_24h": Decimal("90.00"),
        }
    ]
    return runner.fast_scan_market(now_ts=T + 29)


def test_gate2_fast_scan_k1_inside_forming_minute(runner_db):
    provider = FeatureMarketData()
    symbol = "SOLUSDT"
    provider.add_pair("bingx", symbol, "0.01")
    provider.set_candles("bingx", symbol, reference_candles(T_FAST + 180))
    provider.set_quote("bingx", symbol, Quote(T_FAST + 181, 10160, 10162))
    runner = APCShadowRunner(
        RunnerConfig(engine_config=Config(entry_ttl_sec=30)),
        market_data=provider,
    )
    emitted = _emit_fast_scan(runner, provider, symbol, T_FAST)
    assert len(emitted) == 1
    # 12:00:31: no false SIGNAL_EXPIRED and no order-book request.
    assert runner.step(now_ts=T_FAST + 31) == []
    assert storage.get_recent_evaluations(limit=5) == []
    assert provider.quote_calls == []
    assert [call for call in provider.candle_calls if call[1] == symbol] == []
    # Forming impulse minute closes at 12:01:00 -> waits confirmation.
    assert runner.step(now_ts=T_FAST + 61) == []
    assert provider.quote_calls == []
    assert storage.get_active_candidates(strategy_version=APC_VERSION)
    # k=1 confirmation closes at 12:03:00 and opens the trade.
    notifications = runner.step(now_ts=T_FAST + 181)
    assert len(notifications) == 1
    assert notifications[0]["kind"] == "signal_opened"
    trade = storage.get_open_virtual_trades()[0]
    assert trade["exchange"] == "bingx"
    assert trade["strategy_version"] == APC_VERSION
    assert trade["entry_notified"] == 0


def test_gate2_fast_scan_k2_after_k1_failure(runner_db):
    provider = FeatureMarketData()
    symbol = "SOLUSDT"
    provider.add_pair("bingx", symbol, "0.01")
    shift = (T_FAST + 60) - 1320
    provider.set_candles(
        "bingx", symbol, _shift_candles(multi_pullback_long_candles(2), shift)
    )
    provider.set_quote("bingx", symbol, Quote(T_FAST + 241, 10160, 10162))
    runner = APCShadowRunner(
        RunnerConfig(engine_config=Config(entry_ttl_sec=30)),
        market_data=provider,
    )
    emitted = _emit_fast_scan(runner, provider, symbol, T_FAST)
    assert len(emitted) == 1
    assert runner.step(now_ts=T_FAST + 61) == []
    assert runner.step(now_ts=T_FAST + 181) == []  # k=1 NO_CONFIRMATION
    assert provider.quote_calls == []
    cand = runner.get_runtime_status(now_ts=T_FAST + 182)["pending_candidates"]
    assert cand == 1
    notifications = runner.step(now_ts=T_FAST + 241)  # k=2 confirmation
    assert len(notifications) == 1
    assert notifications[0]["kind"] == "signal_opened"


def test_gate2_fast_scan_k3_after_k1_k2_failures(runner_db):
    provider = FeatureMarketData()
    symbol = "SOLUSDT"
    provider.add_pair("bingx", symbol, "0.01")
    shift = (T_FAST + 60) - 1320
    provider.set_candles(
        "bingx", symbol, _shift_candles(multi_pullback_long_candles(3), shift)
    )
    provider.set_quote("bingx", symbol, Quote(T_FAST + 301, 10160, 10162))
    runner = APCShadowRunner(
        RunnerConfig(engine_config=Config(entry_ttl_sec=30)),
        market_data=provider,
    )
    emitted = _emit_fast_scan(runner, provider, symbol, T_FAST)
    assert len(emitted) == 1
    assert runner.step(now_ts=T_FAST + 61) == []
    assert runner.step(now_ts=T_FAST + 181) == []
    assert runner.step(now_ts=T_FAST + 241) == []
    assert provider.quote_calls == []
    notifications = runner.step(now_ts=T_FAST + 301)
    assert len(notifications) == 1
    assert notifications[0]["kind"] == "signal_opened"


def test_gate2_early_spread_basis_http_spike_before_confirmation_does_not_kill(runner_db):
    symbol = "SOLUSDT"
    provider = SyncMarketData()
    provider.add_pair("bingx", symbol, "0.01")
    provider.set_resolution("bingx", symbol, "binance", symbol, "1")
    meta = provider.get_contract_meta("bingx", symbol)
    provider.reference_results[("bingx", symbol)] = (
        "binance",
        reference_candles(T_FAST + 180),
        None,
    )
    good = _runner_sync_pair(
        meta, status=SYNC_OK, reject_reason=None, base_ts=T_FAST + 181
    )
    provider.sync_results[("bingx", symbol)] = good
    runner = APCShadowRunner(
        RunnerConfig(engine_config=Config(entry_ttl_sec=30)),
        market_data=provider,
    )
    assert runner.ingest_candidates(
        [candidate(symbol, T_FAST + 29, "evt-early-spike", source="apc_fast_scan")],
        now_ts=T_FAST + 29,
    ) == ["evt-early-spike"]
    # At 12:01 and 12:02 the exchange quote is bad (spread/basis), but the
    # runner does not consume execution quotes before the C candle closes.
    assert runner.step(now_ts=T_FAST + 61) == []
    assert runner.step(now_ts=T_FAST + 121) == []
    assert provider.sync_calls == []
    assert storage.get_recent_evaluations(limit=5) == []
    notifications = runner.step(now_ts=T_FAST + 181)
    assert len(notifications) == 1
    assert notifications[0]["kind"] == "signal_opened"


def _sync_result_at(meta, *, bid_ticks: int, ask_ticks: int, status: str = SYNC_OK, reason: str | None = None, base_ts: int = 1441, abs_basis: Decimal = Decimal("0")):
    exec_quote = _sync_snapshot(
        meta,
        bid_ticks,
        ask_ticks,
        venue="bingx",
        api_symbol=meta.raw_symbol,
        event_ts_ms=base_ts * 1000,
        received_ms=base_ts * 1000,
        age_ms=10,
    )
    ref_quote = _sync_snapshot(
        meta,
        bid_ticks,
        ask_ticks,
        venue="binance",
        api_symbol=meta.symbol,
        event_ts_ms=base_ts * 1000,
        received_ms=base_ts * 1000,
        age_ms=20,
    )
    return _sync_runner_result(
        meta,
        status=status,
        reject_reason=reason,
        ref_quote=ref_quote,
        exec_quote=exec_quote,
        signed_basis_pct=abs_basis,
        abs_basis_pct=abs(abs_basis),
        quote_time_skew_ms=40,
    )


def test_gate2_execution_pending_spread_retry_then_open(runner_db):
    symbol = "SOLUSDT"
    # Widened spread snapshot (0.055%) first, normalized second.
    provider = SyncMarketData()
    provider.add_pair("bingx", symbol, "0.01")
    provider.set_resolution("bingx", symbol, "binance", symbol, "1")
    meta = provider.get_contract_meta("bingx", symbol)
    provider.reference_results[("bingx", symbol)] = ("binance", reference_candles(1440), None)
    wide_quote = _sync_snapshot(meta, 10158, 10170, venue="bingx", api_symbol=meta.raw_symbol, event_ts_ms=1441*1000, received_ms=1441*1000, age_ms=10)
    ref_quote = _sync_snapshot(meta, 10160, 10162, venue="binance", api_symbol=meta.symbol, event_ts_ms=1441*1000, received_ms=1441*1000, age_ms=20)
    wide_res = _sync_runner_result(meta, status=SYNC_OK, reject_reason=None, ref_quote=ref_quote, exec_quote=wide_quote, signed_basis_pct=Decimal("0"), abs_basis_pct=Decimal("0"), quote_time_skew_ms=40)
    ok = _sync_result_at(meta, bid_ticks=10160, ask_ticks=10162, base_ts=1443)
    provider.sync_results[("bingx", symbol)] = [wide_res, ok]
    runner = APCShadowRunner(RunnerConfig(engine_config=Config(entry_ttl_sec=30)), market_data=provider)
    assert runner.ingest_candidates([candidate(symbol, 1320, "evt-spread-retry")], now_ts=1320) == ["evt-spread-retry"]
    assert runner.step(now_ts=1441) == []
    cand = storage.get_candidate("cand:1.2.4:evt-spread-retry")
    assert cand.state == "EXECUTION_PENDING"
    assert cand.next_execution_retry_ts_ms == 1441 * 1000 + 2000
    # 1442 (+1000ms < 2000ms) -> no retry yet.
    assert runner.step(now_ms=1442 * 1000) == []
    assert len(provider.sync_calls) == 1
    # 1443 (+2000ms) -> valid quote, trade opens.
    notifications = runner.step(now_ms=1443 * 1000)
    assert len(notifications) == 1
    assert notifications[0]["kind"] == "signal_opened"
    attempts = storage.get_execution_attempts("cand:1.2.4:evt-spread-retry")
    assert len(attempts) == 2
    assert storage.get_open_virtual_trades()[0]["exchange"] == "bingx"


def test_gate2_execution_pending_desync_retry_then_open(runner_db):
    symbol = "SOLUSDT"
    provider = SyncMarketData()
    provider.add_pair("bingx", symbol, "0.01")
    provider.set_resolution("bingx", symbol, "binance", symbol, "1")
    meta = provider.get_contract_meta("bingx", symbol)
    provider.reference_results[("bingx", symbol)] = ("binance", reference_candles(1440), None)
    bad = _sync_result_at(meta, bid_ticks=10160, ask_ticks=10162, status=REJECT_VENUE_PRICE_DESYNC, reason=REJECT_VENUE_PRICE_DESYNC, base_ts=1441, abs_basis=Decimal("0.14"))
    ok = _sync_result_at(meta, bid_ticks=10160, ask_ticks=10162, base_ts=1443)
    provider.sync_results[("bingx", symbol)] = [bad, ok]
    runner = APCShadowRunner(RunnerConfig(engine_config=Config(entry_ttl_sec=30)), market_data=provider)
    assert runner.ingest_candidates([candidate(symbol, 1320, "evt-desync-retry")], now_ts=1320) == ["evt-desync-retry"]
    assert runner.step(now_ts=1441) == []
    assert storage.get_candidate("cand:1.2.4:evt-desync-retry").state == "EXECUTION_PENDING"
    assert runner.step(now_ms=1442 * 1000) == []
    notifications = runner.step(now_ms=1443 * 1000)
    assert len(notifications) == 1
    assert notifications[0]["kind"] == "signal_opened"
    assert len(storage.get_execution_attempts("cand:1.2.4:evt-desync-retry")) == 2


def test_gate2_entry_too_far_on_retry_is_final(runner_db):
    symbol = "SOLUSDT"
    provider = SyncMarketData()
    provider.add_pair("bingx", symbol, "0.01")
    provider.set_resolution("bingx", symbol, "binance", symbol, "1")
    meta = provider.get_contract_meta("bingx", symbol)
    provider.reference_results[("bingx", symbol)] = ("binance", reference_candles(1440), None)
    wide = _sync_result_at(meta, bid_ticks=10158, ask_ticks=10170, base_ts=1441)
    far = _sync_result_at(meta, bid_ticks=10200, ask_ticks=10202, base_ts=1443)
    provider.sync_results[("bingx", symbol)] = [wide, far, far]
    runner = APCShadowRunner(RunnerConfig(engine_config=Config(entry_ttl_sec=30)), market_data=provider)
    assert runner.ingest_candidates([candidate(symbol, 1320, "evt-far")], now_ts=1320) == ["evt-far"]
    assert runner.step(now_ts=1441) == []
    notifications = runner.step(now_ms=1443 * 1000)
    assert len(notifications) == 1
    assert notifications[0]["reason"] == "ENTRY_TOO_FAR"
    cand = storage.get_candidate("cand:1.2.4:evt-far")
    assert cand.state == "REJECTED"
    assert storage.get_open_virtual_trades() == []
    assert runner.step(now_ms=1444 * 1000) == []
    assert len(provider.sync_calls) == 2


def test_gate2_execution_ttl_expiry_blocks_attempt_even_with_ideal_quote(runner_db):
    symbol = "SOLUSDT"
    provider = SyncMarketData()
    provider.add_pair("bingx", symbol, "0.01")
    provider.set_resolution("bingx", symbol, "binance", symbol, "1")
    meta = provider.get_contract_meta("bingx", symbol)
    provider.reference_results[("bingx", symbol)] = ("binance", reference_candles(1440), None)
    wide = _sync_result_at(meta, bid_ticks=10158, ask_ticks=10170, base_ts=1441)
    ok = _sync_result_at(meta, bid_ticks=10160, ask_ticks=10162, base_ts=1472)
    provider.sync_results[("bingx", symbol)] = [wide, ok, ok]
    runner = APCShadowRunner(RunnerConfig(engine_config=Config(entry_ttl_sec=30)), market_data=provider)
    assert runner.ingest_candidates([candidate(symbol, 1320, "evt-ttl")], now_ts=1320) == ["evt-ttl"]
    assert runner.step(now_ts=1441) == []
    notifications = runner.step(now_ms=1472 * 1000)  # > 1440 + 30
    assert len(notifications) == 1
    assert notifications[0]["reason"] == "SPREAD_TOO_HIGH"
    cand = storage.get_candidate("cand:1.2.4:evt-ttl")
    assert cand.state == "SIGNAL_EXPIRED"
    assert cand.final_reject_reason == "SIGNAL_EXPIRED"
    assert storage.get_open_virtual_trades() == []
    assert len(provider.sync_calls) == 1


def test_gate2_first_chronologically_valid_quote_is_used(runner_db):
    symbol = "SOLUSDT"
    provider = SyncMarketData()
    provider.add_pair("bingx", symbol, "0.01")
    provider.set_resolution("bingx", symbol, "binance", symbol, "1")
    meta = provider.get_contract_meta("bingx", symbol)
    provider.reference_results[("bingx", symbol)] = ("binance", reference_candles(1440), None)
    wide = _sync_result_at(meta, bid_ticks=10158, ask_ticks=10170, base_ts=1441)
    first_valid = _sync_result_at(meta, bid_ticks=10160, ask_ticks=10162, base_ts=1443)
    later_cheaper = _sync_result_at(meta, bid_ticks=10156, ask_ticks=10158, base_ts=1445)
    provider.sync_results[("bingx", symbol)] = [wide, first_valid, later_cheaper]
    runner = APCShadowRunner(RunnerConfig(engine_config=Config(entry_ttl_sec=30)), market_data=provider)
    assert runner.ingest_candidates([candidate(symbol, 1320, "evt-first")], now_ts=1320) == ["evt-first"]
    assert runner.step(now_ts=1441) == []
    notifications = runner.step(now_ms=1443 * 1000)
    assert len(notifications) == 1
    trade = storage.get_open_virtual_trades()[0]
    # First valid quote ask=101.62 -> entry_ticks must be above the later 101.58.
    assert trade["entry_ticks"] > 10162
    runner.step(now_ms=1445 * 1000)
    assert len(provider.sync_calls) == 2
    assert len(storage.get_open_virtual_trades()) == 1


def test_gate2_multi_venue_bitunix_wins_and_is_locked(runner_db):
    symbol = "SOLUSDT"
    provider = _multi_venue_provider(
        symbol,
        spreads={"bingx": Decimal("0.055"), "weex": Decimal("0.09")},
        failure={"weex": MarketDataError("EXCHANGE_HTTP_ERROR", "down")},
    )
    # Bitunix is the clean best venue (default .018% spread, own tick/qty step).
    runner = APCShadowRunner(RunnerConfig(engine_config=Config(entry_ttl_sec=30)), market_data=provider)
    assert runner.ingest_candidates([candidate(symbol, 1320, "evt-multi", exchange="bingx")], now_ts=1320) == ["evt-multi"]
    notifications = runner.step(now_ts=1441)
    assert len(notifications) == 1
    assert notifications[0]["kind"] == "signal_opened"
    trade = storage.get_open_virtual_trades()[0]
    assert trade["exchange"] == "bitunix"
    assert trade["tick_size"] == "0.001"
    assert trade["qty_step"] == pytest.approx(0.1)
    cand = storage.get_candidate("cand:1.2.4:evt-multi")
    assert cand.locked_execution_exchange == "bitunix"
    assert cand.state == "SIGNAL"
    attempts = storage.get_execution_attempts("cand:1.2.4:evt-multi")
    assert {a["venue"] for a in attempts} == {"bingx", "bitunix", "weex"}
    assert [a["venue"] for a in attempts if a["selected"]] == ["bitunix"]
    weex_attempt = next(a for a in attempts if a["venue"] == "weex")
    assert weex_attempt["eligible"] == 0


def test_gate2_venue_allocated_equity_skips_zero_capital_bitunix(runner_db):
    symbol = "SOLUSDT"
    provider = _multi_venue_provider(
        symbol,
        spreads={"bingx": Decimal("0.018"), "weex": Decimal("0.03")},
    )
    runner = APCShadowRunner(
        RunnerConfig(
            engine_config=Config(entry_ttl_sec=30),
            venue_allocated_equity_usd={"bingx": 1000.0, "bitunix": 0.0, "weex": 1000.0},
        ),
        market_data=provider,
    )
    assert runner.ingest_candidates([candidate(symbol, 1320, "evt-equity")], now_ts=1320) == ["evt-equity"]
    notifications = runner.step(now_ts=1441)
    assert len(notifications) == 1
    assert notifications[0]["kind"] == "signal_opened"
    trade = storage.get_open_virtual_trades()[0]
    assert trade["exchange"] == "bingx"
    attempts = storage.get_execution_attempts("cand:1.2.4:evt-equity")
    bitunix = next(a for a in attempts if a["venue"] == "bitunix")
    assert bitunix["eligible"] == 0
    assert bitunix["reject_reason"] == "INSUFFICIENT_AVAILABLE_MARGIN"


def test_gate2_venue_data_gap_persisted_and_high_low_audit_after_recovery(runner_db):
    symbol = "SOLUSDT"
    provider = _multi_venue_provider(
        symbol,
        spreads={"bingx": Decimal("0.055"), "weex": Decimal("0.09")},
        failure={"weex": MarketDataError("EXCHANGE_HTTP_ERROR", "down")},
    )
    runner = APCShadowRunner(RunnerConfig(engine_config=Config(entry_ttl_sec=30)), market_data=provider)
    assert runner.ingest_candidates([candidate(symbol, 1320, "evt-gap")], now_ts=1320) == ["evt-gap"]
    opened = runner.step(now_ts=1441)
    assert opened and opened[0]["kind"] == "signal_opened"
    trade = storage.get_open_virtual_trades()[0]
    assert trade["exchange"] == "bitunix"
    trade_id = int(trade["id"])
    entry_ts = int(trade["entry_ts"])
    current_sl = int(trade["current_sl"])
    # venue outage for two poll cycles
    provider.set_quote("bitunix", symbol, MarketDataError("EXCHANGE_HTTP_ERROR", "down"))
    assert runner.poll_open_trades(now_ts=entry_ts + 1) == []
    assert runner.poll_open_trades(now_ts=entry_ts + 2) == []
    gap_trade = storage.get_open_virtual_trades()[0]
    assert gap_trade["exchange"] == "bitunix"
    assert gap_trade["data_gap_count"] == 2
    assert gap_trade["trajectory_incomplete"] == 1
    assert gap_trade["max_data_gap_sec"] >= 1
    # Ensure polling never switched to BingX.
    assert all(call[0] == "bitunix" for call in provider.quote_calls[-2:])
    # Recovery: a missed 1m candle wicked through the stop even though the live
    # quote has recovered above it -> High/Low audit closes the position.
    missed_candle = Candle(
        ts=entry_ts + 60,
        open=int(trade["entry_ticks"]),
        high=int(trade["entry_ticks"]) + 5,
        low=current_sl - 5,
        close=int(trade["entry_ticks"]) + 1,
        volume=100.0,
    )
    provider.set_candles("bitunix", symbol, [missed_candle])
    provider.set_quote("bitunix", symbol, Quote(entry_ts + 180, int(trade["entry_ticks"]) + 1, int(trade["entry_ticks"]) + 3))
    closed = runner.poll_open_trades(now_ts=entry_ts + 180)
    closed = [n for n in closed if n["kind"] == "trade_closed"]
    assert len(closed) == 1
    assert closed[0]["exit_reason"] in ("STOP_LOSS", "BREAKEVEN_STOP")
    assert storage.get_open_virtual_trades() == []


def test_gate2_deterministic_repeat_new_runner_same_decision(runner_db, tmp_path, monkeypatch):
    def run_once_at(db_path):
        monkeypatch.setenv("DB_PATH", str(db_path))
        db.init_db()
        provider = _multi_venue_provider(
            "SOLUSDT",
            spreads={"bingx": Decimal("0.055"), "weex": Decimal("0.09")},
            failure={"weex": MarketDataError("EXCHANGE_HTTP_ERROR", "down")},
        )
        config = RunnerConfig(engine_config=Config(entry_ttl_sec=30))
        runner = APCShadowRunner(config=config, market_data=provider)
        assert runner.ingest_candidates(
            [candidate("SOLUSDT", 1320, "evt-deterministic")], now_ts=1320
        ) == ["evt-deterministic"]
        notes = runner.step(now_ts=1441)
        assert notes and notes[0]["kind"] == "signal_opened"
        trade = storage.get_open_virtual_trades()[0]
        eval_row = storage.get_recent_evaluations(limit=1)[0]
        return {
            "exchange": trade["exchange"],
            "entry_ticks": trade["entry_ticks"],
            "stop_loss_ticks": trade["stop_loss_ticks"],
            "quantity": trade["quantity"],
            "config_hash": trade["config_hash"],
            "signal_config_hash": eval_row["config_hash"],
            "snapshot_id": eval_row["snapshot_id"],
        }

    first = run_once_at(tmp_path / "det_a.db")
    second = run_once_at(tmp_path / "det_b.db")
    assert first == second
    assert first["exchange"] == "bitunix"
    assert first["config_hash"]
    assert first["config_hash"] == first["signal_config_hash"]


def _reference_switch_fixture(policy: str):
    symbol = "SOLUSDT"
    provider = RawReferenceMarketData()
    provider.add_pair("bingx", symbol, "0.01")
    provider.set_resolution("bingx", symbol, "binance", symbol, "1")
    provider.set_resolution("bingx", symbol, "bybit", symbol, "1")
    meta = provider.get_contract_meta("bingx", symbol)
    provider.sync_results[("bingx", symbol)] = _runner_sync_pair(
        meta, status=SYNC_OK, reject_reason=None, base_ts=1501
    )
    binance_candles = reference_candles(1440)
    weak_conf = binance_candles[-1]
    binance_candles[-1] = Candle(
        weak_conf.ts, weak_conf.open, weak_conf.high, weak_conf.low, weak_conf.close, 500
    )
    raw_binance = _raw_candles_from_legacy(binance_candles, pad=12)
    raw_bybit = _raw_candles_from_legacy(reference_candles(1500), pad=12)
    def handler(symbol_norm, **kwargs):
        preferred = kwargs.get("preferred_reference")
        refs = tuple(kwargs.get("reference_exchanges") or ())
        if preferred == "binance":
            code = (
                "REFERENCE_CONTINUITY_BROKEN"
                if kwargs.get("strict_reference_continuity")
                else "EXCHANGE_HTTP_ERROR"
            )
            raise MarketDataError(code, "binance feed down")
        if "binance" in refs:
            return ("binance", symbol_norm, raw_binance)
        if "bybit" in refs:
            return ("bybit", symbol_norm, raw_bybit)
        raise MarketDataError("REFERENCE_UNAVAILABLE", "no reference")
    provider.raw_handler = handler
    runner = APCShadowRunner(
        RunnerConfig(
            engine_config=Config(entry_ttl_sec=30),
            reference_switch_policy=policy,
        ),
        market_data=provider,
    )
    return provider, runner, symbol


def test_gate2_reference_switch_strict_invalidates(runner_db):
    provider, runner, symbol = _reference_switch_fixture("STRICT_INVALIDATE")
    assert runner.ingest_candidates([candidate(symbol, 1320, "evt-strict-ref")], now_ts=1320) == ["evt-strict-ref"]
    assert runner.step(now_ts=1441) == []
    cand = storage.get_candidate("cand:1.2.4:evt-strict-ref")
    assert cand.locked_reference_exchange == "binance"
    notifications = runner.step(now_ts=1501)
    assert len(notifications) == 1
    assert notifications[0]["reason"] == "REFERENCE_CONTINUITY_BROKEN"
    cand = storage.get_candidate("cand:1.2.4:evt-strict-ref")
    assert cand.state == "REJECTED"
    assert storage.get_open_virtual_trades() == []
    locked_calls = [kwargs for _s, kwargs in provider.raw_calls if kwargs.get("preferred_reference") == "binance"]
    assert any(k.get("strict_reference_continuity") is True for k in locked_calls)


def test_gate2_reference_switch_rebuild_full_window_from_bybit(runner_db):
    provider, runner, symbol = _reference_switch_fixture("REBUILD_FULL_WINDOW")
    assert runner.ingest_candidates([candidate(symbol, 1320, "evt-rebuild-ref")], now_ts=1320) == ["evt-rebuild-ref"]
    assert runner.step(now_ts=1441) == []
    cand = storage.get_candidate("cand:1.2.4:evt-rebuild-ref")
    assert cand.locked_reference_exchange == "binance"
    notifications = runner.step(now_ts=1501)
    assert len(notifications) == 1
    assert notifications[0]["kind"] == "signal_opened"
    cand = storage.get_candidate("cand:1.2.4:evt-rebuild-ref")
    assert cand.locked_reference_exchange == "bybit"
    assert cand.impulse_close_ts == 1380
    trade = storage.get_open_virtual_trades()[0]
    assert trade["exchange"] == "bingx"
    # Rebuild request excluded the dead binance feed and used a full >=32 window.
    rebuild_calls = [
        kwargs
        for _s, kwargs in provider.raw_calls
        if int(kwargs.get("now_ts") or 0) == 1501
        and kwargs.get("preferred_reference") is None
        and "bybit" in tuple(kwargs.get("reference_exchanges") or ())
    ]
    assert rebuild_calls
    assert int(rebuild_calls[0].get("limit") or 0) >= 32
    assert "binance" not in tuple(rebuild_calls[0].get("reference_exchanges") or ())


def test_gate2_runner_restart_between_impulse_and_confirmation_delivers_trade(runner_db):
    symbol = "SOLUSDT"
    provider = FakeMarketData()
    provider.add_pair("bingx", symbol, "0.01")
    provider.set_candles("bingx", symbol, reference_candles(T_FAST + 180))
    provider.set_quote("bingx", symbol, Quote(T_FAST + 181, 10160, 10162))
    config = RunnerConfig(engine_config=Config(entry_ttl_sec=30))
    runner1 = APCShadowRunner(config=config, market_data=provider)
    assert runner1.ingest_candidates(
        [candidate(symbol, T_FAST + 29, "evt-restart", source="apc_fast_scan")],
        now_ts=T_FAST + 29,
    ) == ["evt-restart"]
    assert runner1.step(now_ts=T_FAST + 61) == []
    cand = storage.get_candidate("cand:1.2.4:evt-restart")
    assert cand.state in ("WAIT_PULLBACK", "WAIT_CONFIRMATION")
    # Restart process: a fresh runner restores the persistent candidate.
    provider2 = FakeMarketData()
    provider2.add_pair("bingx", symbol, "0.01")
    provider2.set_candles("bingx", symbol, reference_candles(T_FAST + 180))
    provider2.set_quote("bingx", symbol, Quote(T_FAST + 181, 10160, 10162))
    runner2 = APCShadowRunner(config=config, market_data=provider2)
    notifications = runner2.step(now_ts=T_FAST + 181)
    assert len(notifications) == 1
    assert notifications[0]["kind"] == "signal_opened"
    assert len(storage.get_open_virtual_trades()) == 1


def test_gate2_utc_midnight_risk_budget_resets_yesterday_loss_and_keeps_open_reserve(runner_db):
    symbol = "BTCUSDT"
    day2 = 86400 * 10
    day1 = day2 - 86400
    # Yesterday closed loss must be ignored in the new UTC day.
    storage.open_virtual_trade(
        signal_id="closed-yesterday",
        event_id="evt-yesterday",
        exchange="bingx",
        symbol="ETHUSDT",
        side="LONG",
        tick_size="0.01",
        entry_ticks=10000,
        stop_loss_ticks=9900,
        take_profit_ticks=10200,
        signal_ts=day2 - 300,
        entry_ts=day2 - 250,
        planned_entry=100.0,
        actual_entry=100.0,
        stop_loss=99.0,
        take_profit=102.0,
        quantity=5.0,
        notional_usd=500.0,
        initial_risk_usd=5.0,
    )
    storage.close_virtual_trade(
        "closed-yesterday",
        exit_ts=day2 - 100,
        exit_ticks=9900,
        actual_exit=99.0,
        gross_pnl_usd=-5.0,
        commission_usd=0.0,
        net_pnl_usd=-5.0,
        result_r=-1.0,
        mae_pct=0.0,
        mfe_pct=0.0,
        exit_reason="STOP_LOSS",
    )
    # Position opened before midnight still consumes its remaining risk reserve.
    res1 = storage.open_virtual_trade_atomic(
        signal_id="pre-midnight",
        event_id="evt-pre-midnight",
        exchange="bingx",
        symbol="SOLUSDT",
        side="LONG",
        tick_size="0.01",
        entry_ticks=10063,
        stop_loss_ticks=10026,
        take_profit_ticks=10151,
        signal_ts=day2 - 20,
        entry_ts=day2 - 10,
        planned_entry=100.63,
        actual_entry=100.63,
        stop_loss=100.26,
        take_profit=101.51,
        quantity=5.0,
        notional_usd=503.15,
        initial_risk_usd=1.85,
        day_start_ts=day1,
        max_daily_loss_usd=100.0,
        entry_notified=1,
    )
    assert res1["opened"] is True
    # New day: no yesterday loss, but active pre-midnight risk (~1.85) + 0.5 > 2.0.
    res2 = storage.open_virtual_trade_atomic(
        signal_id="new-day-risk",
        event_id="evt-new-day-risk",
        exchange="bingx",
        symbol=symbol,
        side="LONG",
        tick_size="0.01",
        entry_ticks=10063,
        stop_loss_ticks=10026,
        take_profit_ticks=10151,
        signal_ts=day2 + 10,
        entry_ts=day2 + 20,
        planned_entry=100.63,
        actual_entry=100.63,
        stop_loss=100.26,
        take_profit=101.51,
        quantity=0.5,
        notional_usd=50.0,
        initial_risk_usd=0.5,
        day_start_ts=day2,
        max_daily_loss_usd=2.0,
        max_open_positions=5,
        max_positions_per_asset=5,
    )
    assert res2 == {"opened": False, "reject_reason": "DAILY_RISK_BUDGET_EXCEEDED"}
    # A breakeven-protected position contributes 0.0 open risk.
    with db.connect() as conn:
        conn.execute(
            "UPDATE apc_virtual_trades SET current_sl = entry_ticks, exit_stage = 'STAGE_1_TP1' WHERE signal_id = 'pre-midnight'"
        )
    res3 = storage.open_virtual_trade_atomic(
        signal_id="new-day-be",
        event_id="evt-new-day-be",
        exchange="bingx",
        symbol=symbol,
        side="LONG",
        tick_size="0.01",
        entry_ticks=10063,
        stop_loss_ticks=10026,
        take_profit_ticks=10151,
        signal_ts=day2 + 10,
        entry_ts=day2 + 20,
        planned_entry=100.63,
        actual_entry=100.63,
        stop_loss=100.26,
        take_profit=101.51,
        quantity=0.5,
        notional_usd=50.0,
        initial_risk_usd=0.5,
        day_start_ts=day2,
        max_daily_loss_usd=2.0,
        max_open_positions=5,
        max_positions_per_asset=5,
    )
    assert res3["opened"] is True


# ====================================================================
# Step 3.1 (APC v1.2.4-a) diagnostics & telemetry integration tests
# ====================================================================

import json as _json  # noqa: E402

from backend.apc import CHECK_GROUPS as _CHECK_GROUPS  # noqa: E402


def test_step3_1_signal_saves_diagnostics_and_monotone_stage_flags(runner_db):
    provider = FeatureMarketData()
    provider.get_exchange_health_metrics = lambda now_ms=None, window_sec=3600: {
        "bingx": {
            "samples": 1,
            "ok_count": 1,
            "error_count": 0,
            "last_rtt_ms": 12,
            "median_rtt_ms": 12.0,
            "p95_rtt_ms": 12.0,
            "circuit_open": False,
            "circuit_remaining_sec": 0,
            "last_error_code": None,
        }
    }
    symbol = "SOLUSDT"
    event_ts = 1_700_010_000
    runner = APCShadowRunner(
        RunnerConfig(engine_config=Config(entry_ttl_sec=30)),
        market_data=provider,
    )
    step_ts = _open_position(runner, provider, symbol, event_ts, "evt-step31-open")
    candidate = storage.get_candidate(f"cand:{APC_VERSION}:evt-step31-open")
    assert candidate is not None
    flags = _json.loads(candidate.stage_flags_json)
    assert flags["impulse_close_seen"] is True
    assert flags["atr_pass"] is True
    assert flags["rvol_pass"] is True
    assert flags["pullback_pass"] is True
    assert flags["confirmation_pass"] is True
    assert flags["structural_setup"] is True
    assert flags["spread_pass"] is True
    assert flags["basis_pass"] is True
    assert flags["friction_pass"] is True
    assert flags["target_pass"] is True
    assert flags["score_pass"] is True
    assert flags["context_pass"] is True
    assert flags["risk_pass"] is True
    assert flags["executable_signal"] is True
    assert flags["trade_opened"] is True
    assert candidate.hypotheses_evaluated_count >= 1

    row = storage.get_recent_evaluations(limit=1)[0]
    assert row["status"] == "SIGNAL"
    assert row["candidate_id"] == candidate.candidate_id
    checks = _json.loads(row["checks_json"])
    assert set(checks["groups"]) == set(_CHECK_GROUPS)
    assert _json.loads(row["all_reject_reasons_json"]) == []
    assert row["failed_checks_count"] == 0
    assert row["evaluation_latency_ms"] is not None
    assert row["event_age_sec"] is not None
    assert row["confirmation_age_sec"] is not None
    assert row["body_ratio"] is not None
    for field in (
        "structural_stop_pct",
        "effective_min_stop_pct",
        "friction_pct",
        "stop_to_friction_ratio",
        "net_risk_pct",
        "tp1_distance_pct",
        "tp2_distance_pct",
        "tp1_atr_multiple",
        "tp2_atr_multiple",
    ):
        assert row[field] is not None, field
    assert "1" in str(row["pullback_k_evaluated"])

    status = runner.get_runtime_status(now_ts=step_ts)
    assert status["exchange_health"]["bingx"]["samples"] == 1
    assert status["loop_latency_ms"] is not None
    assert status["loop_latency_p95_ms"] is not None
    assert status["db_error_count"] == 0


def test_step3_1_candle_delay_timeout_increments_missed_confirmation_counter(
    runner_db,
):
    from backend.apc.lifecycle import APCCandidateRecord

    runner = APCShadowRunner(
        RunnerConfig(engine_config=Config(max_pullback_candles=3)),
        market_data=FeatureMarketData(),
    )
    base = dict(
        strategy_version=APC_VERSION,
        symbol="SOLUSDT",
        direction="LONG",
        primary_event_id="evt-delay",
        event_market_ts=1_700_020_000,
        event_received_ts=1_700_020_001,
        created_ts=1_700_020_002,
        expires_ts=1_700_020_500,
        next_evaluation_ts=1_700_020_100,
        state="WAIT_CONFIRMATION",
        active_pullback_k=1,
        impulse_close_ts=1_700_020_040,
        updated_ts=1_700_020_050,
    )
    candidate = APCCandidateRecord(candidate_id="cand-delay-1", **base)
    storage.upsert_candidate(candidate)
    entry = runner._entry_from_candidate(candidate)
    updated, notes = runner._handle_candle_delay_timeout(
        candidate, 1_700_020_300, entry=entry
    )
    assert notes == []
    assert updated is not None
    assert updated.active_pullback_k == 2
    assert updated.missed_confirmation_count == 1
    stored = storage.get_candidate("cand-delay-1")
    assert stored.missed_confirmation_count == 1

    final_candidate = APCCandidateRecord(
        candidate_id="cand-delay-2",
        **{**base, "active_pullback_k": 3, "expires_ts": 1_700_020_400},
    )
    storage.upsert_candidate(final_candidate)
    entry2 = runner._entry_from_candidate(final_candidate)
    result, notes2 = runner._handle_candle_delay_timeout(
        final_candidate, 1_700_020_450, entry=entry2
    )
    assert result is None
    assert len(notes2) == 1
    stored2 = storage.get_candidate("cand-delay-2")
    assert stored2.state == "REJECTED"
    assert stored2.missed_confirmation_count == 1
