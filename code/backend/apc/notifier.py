"""Telegram plain-text notifications, admin helpers and background worker for APC shadow mode."""
from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import logging
import math
import os
import threading
import time
from typing import Any, Callable, Optional

import httpx

from backend import db

from .engine import APC_VERSION, ticks_to_price
from .effective_config import resolve_build_commit
from .market_data import APCMarketDataProvider
from .research import MultiStrategyFeatureFlags, ResearchRuntimeCoordinator
from .runner import APCShadowRunner, RunnerConfig
from .storage import (
    get_open_virtual_trades,
    get_unnotified_open_trades,
    is_apc_paused,
    mark_trade_entry_notified,
)

logger = logging.getLogger("backend.apc.notifier")

SEP = "━━━━━━━━━━━━━━━━━━━━━━"
_EXCHANGE_NAMES = {
    "weex": "WEEX",
    "bingx": "BingX",
    "bitunix": "Bitunix",
}


def _finite(value: Any) -> bool:
    if value is None or isinstance(value, bool):
        return False
    try:
        return math.isfinite(float(value))
    except (TypeError, ValueError):
        return False


def _safe_str(value: Any, default: str = "—") -> str:
    if value is None:
        return default
    text = str(value).strip()
    return text if text else default


def _format_pct4(value: Any, *, signed: bool = False) -> Optional[str]:
    if not _finite(value):
        return None
    number = float(value)
    return f"{number:+.4f}%" if signed else f"{number:.4f}%"


def _spread_pct_text(source: dict[str, Any]) -> str:
    value = source.get("spread_pct_raw")
    if not _finite(value):
        value = source.get("spread_pct")
    formatted = _format_pct4(value)
    return formatted if formatted is not None else "—"


def _basis_pct_text(source: dict[str, Any]) -> Optional[str]:
    signed = source.get("signed_basis_pct")
    if _finite(signed):
        return _format_pct4(signed, signed=True)
    absolute = source.get("abs_basis_pct")
    if _finite(absolute):
        return _format_pct4(absolute)
    return None


def _exchange_name(value: Any) -> str:
    if value is None:
        return "—"
    key = str(value).strip().lower()
    return _EXCHANGE_NAMES.get(key, str(value).strip().upper() or "—")


def _utc_hms(timestamp: Any) -> str:
    if not _finite(timestamp):
        return "—"
    try:
        return datetime.fromtimestamp(int(timestamp), timezone.utc).strftime("%H:%M:%S")
    except (ValueError, OSError, OverflowError):
        return "—"


def _fmt_duration(seconds: Any) -> str:
    if not _finite(seconds):
        return "нет данных"
    total = max(0, int(seconds))
    minutes, secs = divmod(total, 60)
    return f"{minutes}m {secs:02d}s"


def _price_from_mapping(
    source: dict[str, Any],
    ticks_key: str,
    fallback_keys: tuple[str, ...] = (),
) -> str:
    tick = source.get("tick_size")
    ticks = source.get(ticks_key)
    if tick is not None and ticks is not None:
        try:
            return format(ticks_to_price(int(ticks), tick), "f")
        except (ValueError, InvalidOperation, TypeError):
            pass
    for key in fallback_keys:
        value = source.get(key)
        if value is None:
            continue
        try:
            dec = Decimal(str(value))
            if dec.is_finite():
                return format(dec, "f")
        except (InvalidOperation, ValueError, TypeError):
            continue
    return "нет данных"


def _signed_money(value: Any) -> str:
    if not _finite(value):
        return "нет данных"
    val = float(value)
    sign = "+" if val >= 0 else "−"
    return f"{sign}{abs(val):.2f} USDT"


def _signed_money_neg(value: Any) -> str:
    if not _finite(value):
        return "нет данных"
    return _signed_money(-abs(float(value)))


def _signed_r(value: Any) -> str:
    if not _finite(value):
        return "нет данных"
    val = float(value)
    sign = "+" if val >= 0 else "-"
    return f"{sign}{abs(val):.2f}R"


def _clip_message(text: str, limit: int = 3890) -> str:
    """Keep every Telegram plain-text message comfortably below 4096 chars."""
    if len(text) <= int(limit):
        return text
    limit = max(1, int(limit))
    return text[: limit - 1] + "…"


def _finite_int(value: Any) -> Optional[int]:
    if not _finite(value):
        return None
    try:
        return int(value)
    except (TypeError, ValueError, OverflowError):
        return None


def _pct_text(value: float) -> str:
    return (
        f"{value:.0f}"
        if abs(value - round(value)) < 0.05
        else f"{value:.1f}"
    )


def _leg_percentages(payload: dict) -> tuple[str, str, str]:
    """Return TP1/TP2/Runner shares using actual lot steps when available."""
    tp1_steps = _finite_int(payload.get("tp1_steps")) or 0
    tp2_steps = _finite_int(payload.get("tp2_steps")) or 0
    runner_steps = _finite_int(payload.get("runner_steps")) or 0
    total = tp1_steps + tp2_steps + runner_steps
    if total > 0:
        pct1 = tp1_steps / total * 100.0
        pct2 = tp2_steps / total * 100.0
        pct3 = runner_steps / total * 100.0
    else:
        raw_frac = payload.get("tp1_fraction")
        frac = float(raw_frac) if _finite(raw_frac) else 0.60
        frac = max(0.0, min(1.0, frac))
        pct1 = frac * 100.0
        pct2 = max(0.0, 100.0 - pct1)
        pct3 = 0.0
    return _pct_text(pct1), _pct_text(pct2), _pct_text(pct3)


def _risk_pct_for_payload(payload: dict) -> Optional[float]:
    for key in ("risk_pct", "risk_per_trade_pct"):
        value = payload.get(key)
        if _finite(value):
            return float(value)
    return None


def _price_from_any(
    source: dict[str, Any],
    tick_keys: tuple[str, ...],
    price_keys: tuple[str, ...] = (),
) -> str:
    for tk in tick_keys:
        if source.get(tk) is None:
            continue
        if source.get("tick_size") is not None:
            try:
                return format(
                    ticks_to_price(int(source.get(tk)), source.get("tick_size")),
                    "f",
                )
            except (ValueError, InvalidOperation, TypeError):
                pass
    for pk in price_keys:
        value = source.get(pk)
        if value is None:
            continue
        try:
            dec = Decimal(str(value))
            if dec.is_finite():
                return format(dec, "f")
        except (InvalidOperation, ValueError, TypeError):
            continue
    return "нет данных"


def format_signal_message(payload: dict) -> str:
    symbol = _safe_str(payload.get("symbol"))
    side = str(payload.get("side") or "").strip().upper()
    if side == "LONG":
        header = f"🟢 LONG — {symbol}"
    elif side == "SHORT":
        header = f"🔴 SHORT — {symbol}"
    else:
        header = f"⚪ {_safe_str(side)} — {symbol}"

    exchange = _exchange_name(payload.get("exchange"))
    grade = _safe_str(payload.get("grade"))
    score = payload.get("score")
    score_text = f"{int(score)}/100" if _finite(score) else "—/100"
    coverage = payload.get("data_coverage")
    coverage_text = f"{float(coverage) * 100:.1f}%" if _finite(coverage) else "—"
    risk_value = _risk_pct_for_payload(payload)
    risk_pct_text = f"{risk_value:.2f}" if risk_value is not None else "—"

    entry_ticks = payload.get("entry_ticks")
    stop_ticks = payload.get("stop_loss_ticks")
    tp_ticks = payload.get("take_profit_ticks")
    entry_str = _price_from_mapping(payload, "entry_ticks", ("entry_price",))
    stop_str = _price_from_mapping(payload, "stop_loss_ticks", ("stop_loss_price",))
    tp_str = _price_from_mapping(payload, "take_profit_ticks", ("take_profit_price",))
    tp1_str = _price_from_mapping(payload, "tp1_ticks", ("tp1_price",))
    be_stop_str = _price_from_mapping(payload, "be_stop_ticks", ("be_stop_price",))
    sl_stage1_str = _price_from_any(
        payload,
        ("sl_stage1_ticks", "sl_stage1"),
        ("sl_stage1_price",),
    )
    be_trigger_str = _price_from_any(
        payload,
        ("be_trigger_ticks", "be_trigger"),
        ("be_trigger_price",),
    )
    tp1_pct_text, tp2_pct_text, runner_pct_text = _leg_percentages(payload)
    runner_steps = _finite_int(payload.get("runner_steps")) or 0

    potential_text = "—"
    if _finite(entry_ticks) and _finite(tp_ticks) and float(entry_ticks) > 0:
        if side == "SHORT":
            potential = (float(entry_ticks) - float(tp_ticks)) / float(entry_ticks) * 100.0
        else:
            potential = (float(tp_ticks) - float(entry_ticks)) / float(entry_ticks) * 100.0
        potential_text = f"{'+' if potential >= 0 else '−'}{abs(potential):.2f}%"

    stop_pct = payload.get("stop_pct")
    if not _finite(stop_pct) and _finite(entry_ticks) and _finite(stop_ticks) and float(entry_ticks) > 0:
        stop_pct = abs(float(entry_ticks) - float(stop_ticks)) / float(entry_ticks) * 100.0
    stop_pct_text = f"-{abs(float(stop_pct)):.2f}%" if _finite(stop_pct) else "—"

    net_rr = payload.get("net_rr")
    net_rr_text = f"1:{float(net_rr):.2f}" if _finite(net_rr) else "—"

    cost_ticks = payload.get("cost_ticks")
    cost_text = "—"
    if _finite(cost_ticks) and _finite(entry_ticks) and float(entry_ticks) > 0:
        cost_text = f"~{float(cost_ticks) / float(entry_ticks) * 100:.2f}%"

    impulse_atr = payload.get("impulse_atr")
    impulse_text = f"{float(impulse_atr):.2f} ATR" if _finite(impulse_atr) else "—"
    rvol = payload.get("rvol")
    rvol_text = f"x{float(rvol):.2f}" if _finite(rvol) else "—"
    pullback_ratio = payload.get("pullback_ratio")
    pullback_text = f"{float(pullback_ratio) * 100:.1f}%" if _finite(pullback_ratio) else "—"
    pullback_candles = payload.get("pullback_candles")
    pullback_candles_text = (
        f"{int(pullback_candles)}" if _finite(pullback_candles) else "—"
    )
    atr_pct = payload.get("atr_pct")
    atr_pct_text = f"{float(atr_pct):.2f}%" if _finite(atr_pct) else "—"
    spread_text = _spread_pct_text(payload)

    oi_change_pct = payload.get("oi_change_pct")
    oi_text = "нет данных" if not _finite(oi_change_pct) else f"{float(oi_change_pct):+.2f}%"
    funding_rate = payload.get("funding_rate_pct")
    funding_text = (
        "нет данных" if not _finite(funding_rate) else f"{float(funding_rate):+.4f}%"
    )

    quantity = payload.get("quantity")
    quantity_text = f"{float(quantity):.4f}" if _finite(quantity) else "нет данных"
    notional = payload.get("notional_usd")
    notional_text = f"${float(notional):,.2f}" if _finite(notional) else "нет данных"
    equity = payload.get("paper_equity_usd")
    if _finite(equity):
        eq = float(equity)
        equity_text = f"{int(eq)}" if eq.is_integer() else f"{eq:.2f}"
    else:
        equity_text = "—"
    risk_pct = payload.get("risk_per_trade_pct")
    risk_text = f"{float(risk_pct):.2f}%" if _finite(risk_pct) else "—"
    max_position_sec = payload.get("max_position_sec")
    if _finite(max_position_sec):
        secs = int(max_position_sec)
        hold_text = f"до {secs // 60} мин" if secs % 60 == 0 else f"до {secs} сек"
    else:
        hold_text = "—"
    expires_text = _utc_hms(payload.get("expires_ts"))

    lines = [
        header,
        SEP,
        f"Биржа: {exchange}",
        f"Стратегия: APC v{APC_VERSION}",
        f"Класс: {grade} ({score_text}) · риск {risk_pct_text}% · Данные: {coverage_text}",
        SEP,
        f"Вход: {entry_str}",
        f"TP1 ({tp1_pct_text}%): {tp1_str} (стоп -> БУ {be_stop_str})",
        f"TP2 ({tp2_pct_text}%): {tp_str}",
    ]
    if runner_steps > 0:
        lines.append(f"Runner ({runner_pct_text}%): 2-свечной трейлинг")
    lines.extend(
        [
            f"Стоп Stage1 / БУ: {sl_stage1_str} -> {be_trigger_str}",
            f"Stop Loss: {stop_str}",
            f"Потенциал: {potential_text}",
            f"Стоп: {stop_pct_text}",
            f"Net RR: {net_rr_text}",
            f"Расходы: {cost_text}",
            SEP,
            f"Импульс ({impulse_text})",
            f"Объём ({rvol_text})",
            f"Откат: {pullback_text} ({pullback_candles_text} св.)",
            f"ATR%: {atr_pct_text}",
            f"Спред (%): {spread_text}",
            SEP,
            f"OI Δ: {oi_text}",
            f"Funding: {funding_text}",
            SEP,
            "Виртуальная позиция",
            f"Кол-во: {quantity_text}",
            f"Ноционал: {notional_text}",
            f"Вход актуален до: {expires_text} UTC",
            f"Удержание: {hold_text}",
            f"🧪 Режим: SHADOW (депозит ${equity_text} · риск {risk_text})",
        ]
    )
    lot_warnings: list[str] = []
    if payload.get("lot_split_degraded"):
        lot_warnings.append("дробление лота (lot_split_degraded)")
    if payload.get("lot_step_distortion"):
        lot_warnings.append("искажение шага (lot_step_distortion)")
    if lot_warnings:
        lines.append("⚠️ " + " · ".join(lot_warnings))
    return _clip_message("\n".join(lines))

def format_tp1_message(payload: dict) -> str:
    symbol = _safe_str(payload.get("symbol"))
    tp1_pct_text, _tp2_pct_text, _runner_pct_text = _leg_percentages(payload)
    tp1_str = _price_from_mapping(payload, "tp1_ticks", ("tp1_price",))
    be_stop_str = _price_from_any(
        payload, ("be_stop_ticks",), ("be_stop_price",)
    )
    sl_stage1_str = _price_from_any(
        payload,
        ("sl_stage1_ticks", "sl_stage1"),
        ("sl_stage1_price", "current_sl_price"),
    )
    be_trigger_str = _price_from_any(
        payload,
        ("be_trigger_ticks", "be_trigger"),
        ("be_trigger_price",),
    )
    tp_str = _price_from_mapping(payload, "take_profit_ticks", ("take_profit_price",))
    return _clip_message(
        "\n".join(
            [
                f"🎯 TP1 + БЕЗУБЫТОК — {symbol}",
                SEP,
                f"Зафиксировано {tp1_pct_text}% по цене {tp1_str}",
                f"Стоп Stage1: {sl_stage1_str}",
                f"Стоп остатка переведён в БУ: {be_stop_str}",
                f"Полный БУ (be_trigger): {be_trigger_str}",
                f"Ждём TP2: {tp_str}",
            ]
        )
    )


def format_tp2_message(payload: dict) -> str:
    symbol = _safe_str(payload.get("symbol"))
    tp2_str = _price_from_any(
        payload,
        ("tp2_exit_ticks", "tp2_ticks", "take_profit_ticks", "tp2"),
        ("tp2_exit_price", "tp2_price", "take_profit_price"),
    )
    current_sl_str = _price_from_any(
        payload,
        ("current_sl", "current_sl_ticks"),
        ("current_sl_price",),
    )
    return _clip_message(
        "\n".join(
            [
                f"🚀 TP2 + RUNNER — {symbol}",
                SEP,
                f"Зафиксирована вторая часть по цене TP2: {tp2_str}",
                "Остаток позиции переведён в режим 2-bar Runner Trail",
                f"Текущий защитный стоп: {current_sl_str}",
            ]
        )
    )

def format_exit_message(payload: dict) -> str:
    symbol = _safe_str(payload.get("symbol"))
    reason = str(payload.get("exit_reason") or "").strip().upper()
    headers = {
        "TAKE_PROFIT": f"✅ TAKE PROFIT — {symbol}",
        "BREAKEVEN_STOP": f"🛡️ BREAKEVEN STOP — {symbol}",
        "STAGE1_STOP": f"🛡️ STAGE1 STOP — {symbol}",
        "RUNNER_TRAIL_STOP": f"🛡️ RUNNER TRAIL STOP — {symbol}",
        "STOP_LOSS": f"🛑 STOP LOSS — {symbol}",
        "INITIAL_SL": f"🛑 INITIAL SL — {symbol}",
        "TIMEOUT": f"⌛ TIMEOUT — {symbol}",
    }
    header = headers.get(reason, f"🏁 {_safe_str(reason)} — {symbol}")
    side = str(payload.get("side") or "").strip().upper() or "—"
    exchange = _exchange_name(payload.get("exchange"))

    entry_str = _price_from_mapping(
        payload, "entry_ticks", ("actual_entry", "planned_entry", "entry_price")
    )
    exit_str = _price_from_mapping(payload, "exit_ticks", ("actual_exit",))
    duration = payload.get("duration_sec")
    if not _finite(duration):
        closed_ts = payload.get("closed_ts")
        entry_ts = payload.get("entry_ts")
        if _finite(closed_ts) and _finite(entry_ts):
            duration = max(0, int(closed_ts) - int(entry_ts))
    duration_text = _fmt_duration(duration)

    gross_text = _signed_money(payload.get("gross_pnl_usd"))
    commission_text = _signed_money_neg(payload.get("commission_usd"))
    net_text = _signed_money(payload.get("net_pnl_usd"))
    result_text = _signed_r(payload.get("result_r"))

    mfe = payload.get("mfe_pct")
    mae = payload.get("mae_pct")
    mfe_text = f"+{abs(float(mfe)):.2f}%" if _finite(mfe) else "нет данных"
    mae_text = f"-{abs(float(mae)):.2f}%" if _finite(mae) else "нет данных"

    lines = [
        header,
        SEP,
        f"Направление: {side}",
        f"Биржа: {exchange}",
        f"Вход: {entry_str}",
        f"Выход: {exit_str}",
        f"Время в сделке: {duration_text}",
        SEP,
        f"Gross PnL: {gross_text}",
        f"Комиссии: {commission_text}",
        f"Net PnL: {net_text}",
        f"Результат: {result_text}",
        f"MFE: {mfe_text}",
        f"MAE: {mae_text}",
    ]
    tp1_hit = bool(payload.get("tp1_hit"))
    tp1_fraction_raw = payload.get("tp1_fraction")
    tp1_fraction = (
        float(tp1_fraction_raw) if _finite(tp1_fraction_raw) else 0.60
    )
    tp1_pct_value = max(0.0, min(1.0, tp1_fraction)) * 100.0
    tp1_pct_text = _pct_text(tp1_pct_value)
    tp2_exit_present = (
        payload.get("tp2_exit_price") is not None
        or payload.get("tp2_exit_ticks") is not None
        or payload.get("tp2_exit_ts") is not None
        or reason in ("RUNNER_TRAIL_STOP",)
    )
    if tp1_hit or reason in ("BREAKEVEN_STOP", "STAGE1_STOP", "RUNNER_TRAIL_STOP"):
        lines.append(f"TP1: взят ({tp1_pct_text}%)")
    else:
        lines.append("TP1: не взят")
    tp2_str = _price_from_any(
        payload,
        ("tp2_exit_ticks", "tp2_ticks", "take_profit_ticks"),
        ("tp2_exit_price", "tp2_price", "take_profit_price"),
    )
    if tp2_exit_present:
        lines.append(f"TP2: взят ({tp2_str})")
    elif reason == "TAKE_PROFIT":
        lines.append(f"TP2: {tp2_str}")
    else:
        lines.append("TP2: не взят")
    if reason in ("BREAKEVEN_STOP", "STAGE1_STOP"):
        lines.append(f"ℹ️ {tp1_pct_text}% позиции ранее закрыто по TP1")
    if reason == "RUNNER_TRAIL_STOP":
        lines.append("ℹ️ Остаток закрыт по 2-bar Runner Trail")
    return _clip_message("\n".join(lines))

def format_status_message(
    status: dict,
    worker_enabled: bool,
    poll_interval_sec: int,
) -> str:
    paused = bool(status.get("paused"))
    state_text = "ПАУЗА" if paused else "АКТИВЕН"
    worker_text = "ВКЛ" if worker_enabled else "ВЫКЛ"
    interval_value = poll_interval_sec if poll_interval_sec is not None else "—"

    open_list = status.get("open_virtual_trades")
    if not isinstance(open_list, list):
        raw_open = status.get("open_trades")
        open_list = raw_open if isinstance(raw_open, list) else []
    raw_count = status.get("open_trades")
    open_count = int(raw_count) if isinstance(raw_count, int) and not isinstance(raw_count, bool) else len(open_list)
    max_open = _finite_int(status.get("max_open_positions"))
    max_open_text = str(max_open) if max_open is not None else "—"

    reference_exchanges = status.get("reference_exchanges")
    if isinstance(reference_exchanges, (list, tuple)):
        ref_text = ",".join(str(x) for x in reference_exchanges) or "выключен"
    elif reference_exchanges is None:
        ref_text = "—"
    else:
        ref_text = str(reference_exchanges) or "выключен"
    fast_interval = _finite_int(status.get("fast_scan_interval_sec"))
    fast_text = (
        f"каждые {fast_interval} сек"
        if fast_interval is not None and fast_interval > 0
        else "выключен"
    )

    shock_until = status.get("btc_shock_until_ts")
    if shock_until is None:
        shock_until = status.get("btc_shock_until")
    shock_active = status.get("btc_shock_active")
    if shock_active is None:
        shock_active = status.get("btc_shock_cooldown_active")
    if shock_active is None:
        shock_active = _finite(shock_until) and int(shock_until) > 0
    if shock_active and _finite(shock_until) and int(shock_until) > 0:
        shock_text = f"активен до {_utc_hms(shock_until)} UTC"
    else:
        shock_text = "нет"

    lines = [
        "🤖 APC Shadow — статус",
        SEP,
        f"Стратегия: APC v{APC_VERSION}",
        f"Фоновый воркер (APC_ENABLED): {worker_text}",
        f"Статус приёма: {state_text}",
        f"Интервал опроса: {interval_value} сек",
        f"Кандидатов в очереди: {int(status.get('pending_candidates') or 0)}",
        f"Открытых виртуальных сделок: {open_count} / {max_open_text}",
        f"Reference Feed: {ref_text}",
        f"Быстрый сканер: {fast_text}",
        f"BTC Volatility Shock: {shock_text}",
        f"Диагностика: /apc_diag · /apc_stats {APC_VERSION} | all",
    ]
    for trade in open_list:
        if not isinstance(trade, dict):
            continue
        sym = _safe_str(trade.get("symbol"))
        side = str(trade.get("side") or "").strip().upper() or "—"
        entry = _price_from_mapping(trade, "entry_ticks", ("actual_entry", "planned_entry"))
        stop = _price_from_mapping(trade, "stop_loss_ticks", ("stop_loss",))
        tp = _price_from_mapping(trade, "take_profit_ticks", ("take_profit",))
        mfe = trade.get("mfe_pct")
        mae = trade.get("mae_pct")
        mfe_text = f"+{abs(float(mfe)):.2f}%" if _finite(mfe) else "нет данных"
        mae_text = f"-{abs(float(mae)):.2f}%" if _finite(mae) else "нет данных"
        stage = _safe_str(trade.get("exit_stage"))
        current_sl = _price_from_any(
            trade,
            ("current_sl", "current_sl_ticks"),
            ("current_sl_price",),
        )
        lines.append(f"• {sym} {side}: вход {entry} · стоп {stop} · тейк {tp}")
        lines.append(
            f"  Стадия: {stage} · Текущий SL: {current_sl}"
        )
        lines.append(f"  MFE: {mfe_text} · MAE: {mae_text}")

    cooldowns = status.get("symbol_cooldowns")
    if isinstance(cooldowns, dict) and cooldowns:
        lines.append("Кулдауны по символам:")
        for sym in sorted(cooldowns, key=str):
            until = cooldowns[sym]
            lines.append(f"• {sym}: до {_utc_hms(until)} UTC")
    else:
        lines.append("Кулдауны по символам: нет")

    streak_until = status.get("loss_streak_cooldown_until")
    streak_active = status.get("loss_streak_cooldown_active")
    if _finite(streak_until) and int(streak_until) > 0 and (streak_active is None or streak_active):
        lines.append(f"Глобальный кулдаун серии убытков: до {_utc_hms(streak_until)} UTC")
    else:
        lines.append("Глобальный кулдаун серии убытков: нет")
    lines.append(f"Серия убытков подряд: {int(status.get('consecutive_losses') or 0)}")
    return _clip_message("\n".join(lines))

def _fmt_factor(value: Any) -> str:
    return f"{float(value):.2f}" if _finite(value) else "—"


def _summary_exit_counts(s: dict) -> list[str]:
    return [
        ("Stage1", s.get("stage1_exits")),
        ("BE", s.get("breakeven_exits")),
        ("Runner", s.get("runner_trail_exits")),
        ("TP2", s.get("tp2_hits")),
        ("Timeout", s.get("timeout_exits", s.get("timeouts"))),
        ("SL", s.get("sl_exits")),
    ]


def _summary_block(title: str, summary: dict) -> list[str]:
    s = summary or {}
    top = s.get("top_rejections") or []
    lines = [
        title,
        f"События: {int(s.get('total_events') or 0)}",
        f"Сигналы / отказы / истёкшие: "
        f"{int(s.get('signals_count') or 0)} / {int(s.get('rejected_count') or 0)} / {int(s.get('expired_count') or 0)}",
        f"Закрытые сделки: {int(s.get('closed_trades') or 0)} (открытых: {int(s.get('open_trades') or 0)})",
        f"Win Rate %: {float(s.get('win_rate_pct') or 0.0):.2f}",
        f"Expectancy (R): {_signed_r(s.get('expectancy_r', 0.0))}",
        f"Profit Factor: {_fmt_factor(s.get('profit_factor'))}",
        "Выходы: "
        + " · ".join(
            f"{label} {int(s.get(key) or 0)}"
            for label, key in (
                ("Stage1", "stage1_exits"),
                ("BE", "breakeven_exits"),
                ("Runner", "runner_trail_exits"),
                ("TP2", "tp2_hits"),
                ("Timeout", "timeout_exits"),
                ("SL", "sl_exits"),
            )
        ),
    ]
    lines.extend(
        [
            f"Gross PnL: {_signed_money(s.get('gross_pnl_usd', 0.0))}",
            f"Комиссии: {float(s.get('commission_usd') or 0.0):.2f} USDT",
            f"Net PnL: {_signed_money(s.get('net_pnl_usd', 0.0))}",
            f"Средние MFE % / MAE %: +{abs(float(s.get('avg_mfe_pct') or 0.0)):.2f}% / "
            f"-{abs(float(s.get('avg_mae_pct') or 0.0)):.2f}%",
            "Топ-5 причин отказа:",
        ]
    )
    if top:
        for item in list(top)[:5]:
            if isinstance(item, (tuple, list)) and len(item) >= 2:
                reason, count = item[0], item[1]
            else:
                reason, count = item, ""
            lines.append(f"• {_safe_str(reason)}: {count}")
    else:
        lines.append("• нет")
    return lines


def _version_summary_line(label: str, summary: dict) -> str:
    s = summary or {}
    return (
        f"{label}: сделок {int(s.get('closed_trades') or 0)} · "
        f"Expectancy R {_signed_r(s.get('expectancy_r', 0.0))} · "
        f"Profit Factor {_fmt_factor(s.get('profit_factor'))} · "
        f"Выходы: "
        + " · ".join(
            f"{name} {int(s.get(key) or 0)}"
            for name, key in _summary_exit_counts(s)
        )
    )


def format_stats_message(
    summary_24h: dict,
    summary_all: dict,
    version_summary_24h: Optional[dict] = None,
    version_summary_all: Optional[dict] = None,
    strategy_version: Optional[str] = None,
    *,
    version_summary: Optional[dict] = None,
) -> str:
    if version_summary is not None and version_summary_all is None:
        version_summary_all = version_summary
    title = "📊 APC Shadow — статистика"
    if strategy_version:
        title += f" ({strategy_version})"
    lines = [title, SEP]
    lines.extend(_summary_block("За 24 часа", summary_24h))
    lines.append(SEP)
    lines.extend(_summary_block("За всё время", summary_all))
    if version_summary_24h is not None or version_summary_all is not None:
        lines.append(SEP)
        lines.append(f"Срез v{APC_VERSION}:")
        if version_summary_24h is not None:
            lines.append(_version_summary_line("24ч", version_summary_24h))
        if version_summary_all is not None:
            lines.append(_version_summary_line("всё время", version_summary_all))
    lines.append(
        f"💡 /apc_diag — срезы v{APC_VERSION} по Grade, Stop%, k и MFE/MAE"
    )
    return _clip_message("\n".join(lines))

def format_last_evaluations(
    evaluations: list[dict],
    recent_trades: Optional[list[dict]] = None,
) -> str:
    lines = ["🧾 APC — последние оценки", SEP]
    if not evaluations:
        lines.append("Оценок пока нет.")
    else:
        for row in evaluations:
            if not isinstance(row, dict):
                continue
            ts_text = _utc_hms(row.get("eval_ts"))
            symbol = _safe_str(row.get("symbol"))
            exchange = _exchange_name(row.get("exchange"))
            status = str(row.get("status") or "").strip().upper()
            reason = row.get("rejection_reason")
            if status == "REJECTED":
                status_text = f"REJECTED — {_safe_str(reason)}" if reason else "REJECTED"
            elif status == "EXPIRED":
                status_text = f"EXPIRED — {_safe_str(reason)}" if reason else "EXPIRED"
            else:
                status_text = status or "—"
            lines.append(f"• {ts_text} UTC · {symbol} · {exchange} · {status_text}")
            atr_pct = row.get("atr_pct")
            rvol = row.get("rvol")
            impulse_atr = row.get("impulse_atr")
            pullback = row.get("pullback_ratio")
            spread = row.get("spread_pct_raw")
            if not _finite(spread):
                spread = row.get("spread_pct")
            grade = row.get("grade")
            score = row.get("score")
            if grade is not None or _finite(score):
                grade_text = _safe_str(grade)
                score_text = f"{int(score)}" if _finite(score) else "—"
                grade_line = f" · Grade/Score: {grade_text}/{score_text}"
            else:
                grade_line = ""
            stop_pct = row.get("stop_pct")
            stop_line = (
                f" · Stop%: {float(stop_pct):.2f}%"
                if _finite(stop_pct)
                else " · Stop%: —"
            )
            lines.append(
                "  ATR%: "
                + (f"{float(atr_pct):.2f}%" if _finite(atr_pct) else "—")
                + " · RVOL: "
                + (f"x{float(rvol):.2f}" if _finite(rvol) else "—")
                + " · Impulse ATR: "
                + (f"{float(impulse_atr):.2f}" if _finite(impulse_atr) else "—")
                + " · Pullback%: "
                + (f"{float(pullback) * 100:.1f}%" if _finite(pullback) else "—")
                + " · Spread%: "
                + (f"{float(spread):.4f}%" if _finite(spread) else "—")
                + stop_line
                + grade_line
            )
            sync_parts: list[str] = []
            ref_exchange = row.get("reference_exchange")
            if ref_exchange is not None and str(ref_exchange).strip():
                sync_parts.append(f"Ref: {str(ref_exchange).strip()}")
            basis_text = _basis_pct_text(row)
            if basis_text is not None:
                sync_parts.append(f"Basis: {basis_text}")
            skew_ms = row.get("quote_time_skew_ms")
            if _finite(skew_ms):
                sync_parts.append(f"Skew: {int(float(skew_ms))}ms")
            if sync_parts:
                lines.append("  " + " · ".join(sync_parts))

    lines.append(SEP)
    lines.append("Последние закрытые виртуальные сделки:")
    trades = [t for t in (recent_trades or []) if isinstance(t, dict)][:3]
    if not trades:
        lines.append("• нет")
    else:
        for trade in trades:
            ts_text = _utc_hms(trade.get("exit_ts") or trade.get("closed_ts"))
            symbol = _safe_str(trade.get("symbol"))
            reason = _safe_str(trade.get("exit_reason"))
            net_text = _signed_money(trade.get("net_pnl_usd"))
            result_text = _signed_r(trade.get("result_r"))
            lines.append(
                f"• {ts_text} UTC · {symbol} · {reason} · Net: {net_text} · {result_text}"
            )
    return _clip_message("\n".join(lines))


def _diag_text_num(value: Any, digits: int = 2, signed: bool = False) -> str:
    if not _finite(value):
        return "—"
    number = float(value)
    if signed:
        sign = "+" if number >= 0 else "-"
        return f"{sign}{abs(number):.{digits}f}"
    return f"{number:.{digits}f}"


def _diag_text_pct(value: Any) -> str:
    return f"{_diag_text_num(value, 2)}%"


def format_diagnostics_message(diag: dict) -> str:
    data = diag if isinstance(diag, dict) else {}
    version = data.get("strategy_version")
    version_text = str(version) if version else "все версии"
    lines = [f"🧪 APC — диагностика v{APC_VERSION} ({version_text})", SEP]

    lines.append("1. Классы Grade")
    by_grade = data.get("by_grade") or {}
    for grade in ("A+", "A", "B", "C"):
        row = by_grade.get(grade) or {}
        lines.append(
            f"• {grade}: сигналов {int(row.get('evaluated_signals_or_c') or 0)}"
            f" · откл.C {int(row.get('rejected_grade_c') or 0)}"
            f" · сделок {int(row.get('trades_cnt') or 0)}"
            f" · WR {_diag_text_pct(row.get('win_rate_pct'))}"
            f" · E {_diag_text_num(row.get('expectancy_r'), 2, True)}R"
            f" · PF {_fmt_factor(row.get('profit_factor'))}"
            f" · Net {_signed_money(row.get('total_net_pnl_usd'))}"
        )

    lines.append(SEP)
    lines.append("2. Ширина стопа D%")
    by_stop = data.get("by_stop_bucket") or {}
    for bucket in ("<0.45%", "0.45-0.90%", "0.90-1.80%", ">=1.80%", "unknown"):
        row = by_stop.get(bucket) or {}
        lines.append(
            f"• {bucket}: сделок {int(row.get('trades_cnt') or 0)}"
            f" · WR {_diag_text_pct(row.get('win_rate_pct'))}"
            f" · E {_diag_text_num(row.get('expectancy_r'), 2, True)}R"
            f" · Net {_signed_money(row.get('total_net_pnl_usd'))}"
            f" · MFE/MAE {_diag_text_pct(row.get('avg_mfe_pct'))}/{_diag_text_pct(row.get('avg_mae_pct'))}"
            f" · таймаутов {int(row.get('timeouts_cnt') or 0)}"
        )
    matrix = data.get("grade_stop_matrix") or {}
    if isinstance(matrix, dict) and matrix:
        parts = []
        for grade in ("A+", "A", "B", "C"):
            grade_row = matrix.get(grade)
            if not isinstance(grade_row, dict):
                continue
            counts = [
                int(grade_row.get(bucket) or 0)
                for bucket in ("<0.45%", "0.45-0.90%", "0.90-1.80%", ">=1.80%", "unknown")
            ]
            if any(counts):
                parts.append(f"{grade} {'/'.join(str(c) for c in counts)}")
        if parts:
            lines.append("  Матрица Grade×Stop%: " + " · ".join(parts))

    lines.append(SEP)
    lines.append("3. Длина отката k и выходы")
    by_k = data.get("by_pullback_k") or {}
    for key in ("1", "2", "3"):
        row = by_k.get(key) or {}
        exits = row.get("exits") if isinstance(row.get("exits"), dict) else row
        lines.append(
            f"• k={key}: сделок {int(row.get('trades_cnt') or 0)}"
            f" · WR {_diag_text_pct(row.get('win_rate_pct'))}"
            f" · E {_diag_text_num(row.get('expectancy_r'), 2, True)}R"
            f" · SL {int(exits.get('INITIAL_SL') or 0)}"
            f" · Stage1 {int(exits.get('STAGE1_STOP') or 0)}"
            f" · BE {int(exits.get('BREAKEVEN_STOP') or 0)}"
            f" · TP {int(exits.get('TAKE_PROFIT') or 0)}"
            f" · Runner {int(exits.get('RUNNER_TRAIL_STOP') or 0)}"
            f" · Timeout {int(exits.get('TIMEOUT') or 0)}"
        )
    exit_breakdown = data.get("exit_breakdown") or {}
    timeout_share = exit_breakdown.get("timeout_share_pct")
    if timeout_share is None:
        timeout_share = data.get("timeout_share_pct")
    lines.append(f"• Доля TIMEOUT: {_diag_text_pct(timeout_share)}")

    lines.append(SEP)
    lines.append("4. MFE / MAE по исходам")
    excursions = data.get("excursion_by_outcome") or {}
    for outcome in ("SL_LOSS", "TP1_PROTECTED", "TREND_WIN", "TIMEOUT"):
        row = excursions.get(outcome) or {}
        lines.append(
            f"• {outcome}: сделок {int(row.get('trades_cnt') or 0)}"
            f" · MFE avg/med {_diag_text_pct(row.get('avg_mfe_pct'))}/{_diag_text_pct(row.get('median_mfe_pct'))}"
            f" · MAE avg/med {_diag_text_pct(row.get('avg_mae_pct'))}/{_diag_text_pct(row.get('median_mae_pct'))}"
            f" · MFE R med {_diag_text_num(row.get('median_mfe_r'), 2)}"
        )

    lines.append(SEP)
    live = data.get("live_readiness") or {}
    trades_cnt = int(live.get("trades_cnt") or 0)
    target = int(live.get("min_trades_target") or 150)
    exp_r = live.get("expectancy_r")
    pf = live.get("profit_factor")
    timeout_share = live.get("timeout_share_pct")
    net_r_ex2 = live.get("net_r_ex_top2")
    net_pnl_ex2 = live.get("net_pnl_ex_top2_usd")
    ready = bool(live.get("ready_for_live"))
    sample_status = (
        "NOT_OBSERVED"
        if trades_cnt <= 0
        else ("INSUFFICIENT_DATA" if trades_cnt < target else "OBSERVED")
    )
    criteria = [
        (
            f"Сделок: {trades_cnt}/{target}",
            trades_cnt >= target,
            False,
        ),
        (
            f"Expectancy R: {_diag_text_num(exp_r, 2, True)}R (цель ≥ 0.18R)",
            _finite(exp_r) and float(exp_r) >= 0.18,
            True,
        ),
        (
            f"Profit Factor: {_fmt_factor(pf)} (цель ≥ 1.35)",
            _finite(pf) and float(pf) >= 1.35,
            True,
        ),
        (
            f"Timeout: {_diag_text_pct(timeout_share)} (цель ≤ 20.0%)",
            _finite(timeout_share) and float(timeout_share) <= 20.0,
            True,
        ),
        (
            f"Net R без топ-2: {_diag_text_num(net_r_ex2, 2, True)}R",
            _finite(net_r_ex2) and float(net_r_ex2) > 0,
            True,
        ),
        (
            f"Net PnL без топ-2: {_signed_money(net_pnl_ex2)}",
            _finite(net_pnl_ex2) and float(net_pnl_ex2) > 0,
            True,
        ),
        (
            f"Макс. серия убытков: {int(live.get('max_losing_streak') or 0)}",
            None,
            True,
        ),
    ]
    lines.append(f"Готовность к Live ({trades_cnt}/{target} сделок)")
    for text, ok, requires_sample in criteria:
        if requires_sample and sample_status != "OBSERVED":
            lines.append(f"⏳ {text} [{sample_status}]")
        elif ok is None:
            lines.append(f"ℹ️ {text}")
        else:
            lines.append(f"{'✅' if ok else '⛔'} {text}")
    if sample_status == "NOT_OBSERVED":
        lines.append("⛔ РАНО к Live (NOT_OBSERVED)")
    elif sample_status == "INSUFFICIENT_DATA":
        lines.append("⛔ РАНО к Live (INSUFFICIENT_DATA)")
    else:
        lines.append("✅ ГОТОВО к Live" if ready else "⛔ РАНО к Live")
    return _clip_message("\n".join(lines))


def _parse_id_list(raw: str) -> set[int]:
    result: set[int] = set()
    for part in str(raw or "").split(","):
        token = part.strip()
        if not token:
            continue
        try:
            value = int(token)
        except ValueError:
            continue
        if value > 0:
            result.add(value)
    return result


def get_apc_admin_ids() -> set[int]:
    raw = str(os.getenv("APC_ADMIN_CHAT_IDS", "") or "").strip()
    if raw:
        return _parse_id_list(raw)
    return db.get_env_admin_ids()


def is_apc_admin(user_id: int) -> bool:
    try:
        uid = int(user_id)
    except (TypeError, ValueError):
        return False
    return uid in get_apc_admin_ids()


def get_apc_poll_interval_sec() -> int:
    raw = str(os.getenv("APC_POLL_INTERVAL_SEC", "") or "").strip()
    if not raw:
        return 2
    try:
        value = int(float(raw))
    except (TypeError, ValueError):
        return 2
    return max(1, value)


class APCBackgroundWorker:
    """Shadow-mode background loop: sync radar, evaluate, poll open trades, notify admins."""

    def __init__(
        self,
        *,
        config: Optional[RunnerConfig] = None,
        provider: Optional[Any] = None,
        runner: Optional[APCShadowRunner] = None,
        send_message: Optional[Callable[[int, str], Any]] = None,
        poll_interval_sec: Optional[float] = None,
        position_poll_interval_sec: Optional[float] = None,
        research_flags: Optional[MultiStrategyFeatureFlags] = None,
        research_coordinator: Optional[Any] = None,
    ) -> None:
        self.config = config or RunnerConfig.from_env()
        self._provider = provider
        self._runner = runner
        self._send_message = send_message
        self.research_flags = (
            research_flags
            if research_flags is not None
            else MultiStrategyFeatureFlags.from_env()
        )
        self._research_coordinator = research_coordinator
        if poll_interval_sec is not None:
            self.poll_interval_sec = float(poll_interval_sec)
        elif str(os.getenv("APC_POLL_INTERVAL_SEC", "") or "").strip():
            self.poll_interval_sec = float(get_apc_poll_interval_sec())
        else:
            self.poll_interval_sec = float(self.config.poll_interval_sec)
        if position_poll_interval_sec is not None:
            self.position_poll_interval_sec = max(0.005, float(position_poll_interval_sec))
        else:
            sla = float(getattr(self.config, "position_poll_sla_sec", 2.0) or 2.0)
            self.position_poll_interval_sec = max(0.25, min(self.poll_interval_sec, sla))
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._monitor_thread: Optional[threading.Thread] = None
        self._research_thread: Optional[threading.Thread] = None
        self.research_poll_interval_sec = 5.0
        self._last_fast_scan_ts: Optional[float] = None
        if self._runner is None and self._provider is not None:
            self._runner = self._build_runner(self._provider)

    def _research_flags_active(self) -> bool:
        f = self.research_flags
        return bool(f.opportunity_tracker_enabled or f.veb_enabled or f.lsr_enabled)

    def _build_research_coordinator(self, provider: Any) -> Optional[Any]:
        if self._research_coordinator is not None:
            return self._research_coordinator
        if not self._research_flags_active():
            return None
        coord = ResearchRuntimeCoordinator(
            provider=provider,
            runner_config=self.config,
            flags=self.research_flags,
            build_commit=resolve_build_commit(None),
            on_notification=self._broadcast,
        )
        self._research_coordinator = coord
        return coord

    def _build_runner(self, provider: Any) -> APCShadowRunner:
        coord = self._build_research_coordinator(provider)
        tracker = getattr(coord, "opportunity_tracker", None) if coord is not None else None
        runner = APCShadowRunner(
            config=self.config,
            market_data=provider,
            on_signal_opened=self._on_signal_opened,
            on_trade_closed=self._on_trade_closed,
            on_trade_tp1=self._on_trade_tp1,
            on_trade_tp2=self._on_trade_tp2,
            opportunity_tracker=tracker,
        )
        if coord is not None and hasattr(runner, "_config_hash"):
            try:
                cfg_hash = runner._config_hash()
                coord._config_hash = cfg_hash
                if tracker is not None:
                    tracker._config_hash = cfg_hash
            except Exception:
                pass
        return runner

    @property
    def research_coordinator(self) -> Optional[Any]:
        return self._research_coordinator

    def _ensure_runner(self) -> APCShadowRunner:
        if self._runner is None:
            self._runner = self._build_runner(APCMarketDataProvider())
        return self._runner

    @property
    def runner(self) -> APCShadowRunner:
        return self._ensure_runner()

    def _broadcast(self, text: str) -> bool:
        admins = sorted(get_apc_admin_ids())
        if not admins:
            return True
        if self._send_message is None:
            return False
        ok = True
        for chat_id in admins:
            try:
                self._send_message(chat_id, text)
            except Exception as exc:
                ok = False
                logger.warning(
                    "APC notification failed for chat %s: %s", chat_id, type(exc).__name__
                )
        return ok

    def _on_signal_opened(self, payload: dict) -> None:
        try:
            text = format_signal_message(payload)
        except Exception:
            logger.exception("APC signal message formatting failed")
            return
        delivered = self._broadcast(text)
        if delivered and payload.get("trade_id") is not None:
            try:
                mark_trade_entry_notified(int(payload["trade_id"]))
            except Exception:
                logger.exception("APC entry_notified mark failed")

    def _signal_payload_from_trade(self, trade: dict) -> dict:
        entry_ttl = int(self.config.engine_config.entry_ttl_sec)
        confirmation_close_ts = trade.get("confirmation_close_ts")
        signal_ts = trade.get("signal_ts")
        expires_ts = (
            int(confirmation_close_ts) + entry_ttl
            if confirmation_close_ts is not None
            else (int(signal_ts) + entry_ttl if signal_ts is not None else None)
        )
        risk_pct = float(trade.get("risk_pct")) if _finite(trade.get("risk_pct")) else 0.0
        return {
            "kind": "signal_opened",
            "trade_id": trade.get("id"),
            "signal_id": trade.get("signal_id"),
            "event_id": trade.get("event_id"),
            "exchange": trade.get("exchange"),
            "symbol": trade.get("symbol"),
            "side": trade.get("side"),
            "entry_ticks": trade.get("entry_ticks"),
            "stop_loss_ticks": trade.get("stop_loss_ticks"),
            "take_profit_ticks": trade.get("take_profit_ticks"),
            "tp2_ticks": trade.get("tp2") or trade.get("take_profit_ticks"),
            "tp1_ticks": trade.get("tp1_ticks"),
            "be_stop_ticks": trade.get("be_stop_ticks"),
            "be_trigger_ticks": trade.get("be_trigger"),
            "sl_stage1_ticks": trade.get("sl_stage1"),
            "entry_price": trade.get("actual_entry"),
            "stop_loss_price": trade.get("stop_loss"),
            "take_profit_price": trade.get("take_profit"),
            "tp1_price": trade.get("tp1_price"),
            "be_stop_price": trade.get("be_stop_price"),
            "tp1_fraction": trade.get("tp1_fraction"),
            "pullback_candles": trade.get("pullback_candles"),
            "risk_pct": trade.get("risk_pct"),
            "tp1": trade.get("tp1_ticks"),
            "tp2": trade.get("tp2") or trade.get("take_profit_ticks"),
            "sl_stage1": trade.get("sl_stage1"),
            "be_trigger": trade.get("be_trigger"),
            "exit_stage": trade.get("exit_stage"),
            "current_sl": trade.get("current_sl"),
            "remaining_steps": trade.get("remaining_steps"),
            "tp1_steps": trade.get("tp1_steps"),
            "tp2_steps": trade.get("tp2_steps"),
            "runner_steps": trade.get("runner_steps"),
            "lot_split_degraded": bool(trade.get("lot_split_degraded")),
            "lot_step_distortion": bool(trade.get("lot_step_distortion")),
            "quantity": trade.get("quantity"),
            "notional_usd": trade.get("notional_usd"),
            "risk_usd": float(self.config.paper_equity_usd) * risk_pct / 100.0,
            "initial_risk_usd": trade.get("initial_risk_usd"),
            "score": trade.get("score"),
            "grade": trade.get("grade"),
            "stop_pct": trade.get("stop_pct"),
            "spread_pct": trade.get("spread_pct"),
            "spread_pct_raw": trade.get("spread_pct_raw"),
            "cost_ticks": trade.get("cost_ticks"),
            "created_ts": signal_ts,
            "expires_ts": expires_ts,
            "opened_ts": trade.get("entry_ts"),
            "tick_size": str(trade.get("tick_size") or ""),
            "paper_equity_usd": self.config.paper_equity_usd,
            "risk_per_trade_pct": trade.get("risk_pct"),
            "max_position_sec": self.config.trade_timeout_sec,
            "fee_bps_per_side": trade.get("fee_bps_per_side"),
            "strategy_version": APC_VERSION,
        }

    def _deliver_unnotified_entries(self) -> None:
        try:
            trades = get_unnotified_open_trades(strategy_version=APC_VERSION)
        except Exception:
            logger.exception("APC unnotified trades query failed")
            return
        for trade in trades:
            try:
                payload = self._signal_payload_from_trade(trade)
                text = format_signal_message(payload)
            except Exception:
                logger.exception("APC delayed signal message formatting failed")
                continue
            delivered = self._broadcast(text)
            if delivered:
                try:
                    mark_trade_entry_notified(int(trade["id"]))
                except Exception:
                    logger.exception("APC entry_notified mark failed")

    def _on_trade_tp1(self, payload: dict) -> None:
        try:
            text = format_tp1_message(payload)
        except Exception:
            logger.exception("APC TP1 message formatting failed")
            return
        self._broadcast(text)

    def _on_trade_tp2(self, payload: dict) -> None:
        try:
            text = format_tp2_message(payload)
        except Exception:
            logger.exception("APC TP2 message formatting failed")
            return
        self._broadcast(text)

    def _on_trade_closed(self, payload: dict) -> None:
        try:
            text = format_exit_message(payload)
        except Exception:
            logger.exception("APC exit message formatting failed")
            return
        self._broadcast(text)

    def run_once(self, now_ts: Optional[int] = None) -> None:
        runner = self._ensure_runner()
        coord = self._research_coordinator
        now_ms = int(now_ts * 1000) if now_ts is not None else int(time.time() * 1000)
        # Priority 1 (RULE 18 / RULE 29): protect and account open positions first.
        try:
            if get_open_virtual_trades():
                runner.poll_open_trades(now_ts=now_ts)
        except Exception:
            logger.exception("APC priority poll_open_trades failed")
        if coord is not None:
            try:
                if coord.has_open_research_positions():
                    coord.poll_open_research_positions(now_ts_ms=now_ms)
            except Exception:
                logger.exception("APC priority poll_open_research_positions failed")
        # Deliver signal cards that were committed but not confirmed sent before
        # a restart (entry_notified == 0), exactly once.
        self._deliver_unnotified_entries()
        try:
            runner.sync_from_radar_db(now_ts=now_ts)
        except Exception:
            logger.exception("APC sync_from_radar_db failed")
        try:
            fast_interval = int(self.config.fast_scan_interval_sec)
        except (TypeError, ValueError):
            fast_interval = 0
        if fast_interval > 0 and not is_apc_paused():
            clock = float(now_ts) if now_ts is not None else time.time()
            if (
                self._last_fast_scan_ts is None
                or clock - self._last_fast_scan_ts >= fast_interval
            ):
                self._last_fast_scan_ts = clock
                try:
                    fast_scan = getattr(runner, "fast_scan_market", None)
                    if callable(fast_scan):
                        fast_scan(now_ts=now_ts)
                except Exception:
                    logger.exception("APC fast_scan_market failed")
        try:
            runner.step(now_ts=now_ts)
        except Exception:
            logger.exception("APC step failed")
        try:
            runner.poll_open_trades(now_ts=now_ts)
        except Exception:
            logger.exception("APC poll_open_trades failed")
        if coord is not None and not self.is_research_running:
            if not is_apc_paused() and (
                getattr(coord.flags, "veb_enabled", False)
                or getattr(coord.flags, "lsr_enabled", False)
            ):
                try:
                    btc_shock = (
                        bool(runner.is_btc_shock_active(now_ts=now_ts))
                        if hasattr(runner, "is_btc_shock_active")
                        else False
                    )
                    coord.step_research_strategies(
                        now_ts_ms=now_ms,
                        btc_shock_active=btc_shock,
                    )
                except Exception:
                    logger.exception("APC research step_research_strategies failed")
            if getattr(getattr(coord, "opportunity_tracker", None), "enabled", False):
                try:
                    coord.step_opportunity_streams(now_ts_ms=now_ms)
                except Exception:
                    logger.exception("APC research step_opportunity_streams failed")

    def _monitor_loop(self) -> None:
        """Independent Priority-1 position monitoring loop (RULE 18 / Gate 3A).

        Runs on its own deadline-paced cadence so slow candidate evaluation
        inside step() or fast_scan_market() cannot block open-position SL/TP
        protection or breach p95/p99 monitoring SLA.
        """
        interval = max(0.005, float(self.position_poll_interval_sec))
        while not self._stop_event.is_set():
            tick_start = time.monotonic()
            try:
                runner = self._runner
                if runner is not None and get_open_virtual_trades():
                    runner.poll_open_trades()
            except Exception:
                logger.exception("APC dedicated monitor poll_open_trades failed")
            try:
                coord = self._research_coordinator
                if coord is not None and coord.has_open_research_positions():
                    coord.poll_open_research_positions()
            except Exception:
                logger.exception("APC dedicated monitor poll_open_research_positions failed")
            wait_sec = max(0.0, interval - (time.monotonic() - tick_start))
            if self._stop_event.wait(wait_sec):
                break

    def _research_loop(self) -> None:
        """Isolated daemon loop for VEB/LSR closed-bar scanning & stream polling (v1.2.5.6).

        Prevents multi-symbol 5m/15m candle fetches from blocking the 1m APC BASELINE step.
        """
        interval = max(0.05, float(self.research_poll_interval_sec))
        while not self._stop_event.is_set():
            tick_start = time.monotonic()
            coord = self._research_coordinator
            runner = self._runner
            if coord is not None:
                now_ms = int(time.time() * 1000)
                if not is_apc_paused() and (
                    getattr(coord.flags, "veb_enabled", False)
                    or getattr(coord.flags, "lsr_enabled", False)
                ):
                    try:
                        btc_shock = (
                            bool(runner.is_btc_shock_active())
                            if runner is not None and hasattr(runner, "is_btc_shock_active")
                            else False
                        )
                        coord.step_research_strategies(
                            now_ts_ms=now_ms,
                            btc_shock_active=btc_shock,
                        )
                    except Exception:
                        logger.exception("APC research-worker step_research_strategies failed")
                if getattr(getattr(coord, "opportunity_tracker", None), "enabled", False):
                    try:
                        coord.step_opportunity_streams(now_ts_ms=now_ms)
                    except Exception:
                        logger.exception("APC research-worker step_opportunity_streams failed")
            wait_sec = max(0.0, interval - (time.monotonic() - tick_start))
            if self._stop_event.wait(wait_sec):
                break

    def _start_research_thread(self) -> None:
        if self._research_coordinator is None:
            return
        if self._research_thread is not None and self._research_thread.is_alive():
            return
        self._research_thread = threading.Thread(
            target=self._research_loop,
            name="apc-research-worker",
            daemon=True,
        )
        self._research_thread.start()

    def _stop_research_thread(self, timeout: float = 5.0) -> None:
        rt = self._research_thread
        if rt is not None and rt.is_alive():
            rt.join(timeout=timeout)
        self._research_thread = None

    def _start_monitor_thread(self) -> None:
        if self._monitor_thread is not None and self._monitor_thread.is_alive():
            return
        self._monitor_thread = threading.Thread(
            target=self._monitor_loop,
            name="apc-position-monitor",
            daemon=True,
        )
        self._monitor_thread.start()

    def _stop_monitor_thread(self, timeout: float = 5.0) -> None:
        monitor = self._monitor_thread
        if monitor is not None and monitor.is_alive():
            monitor.join(timeout=timeout)
        self._monitor_thread = None

    def _loop(self) -> None:
        while not self._stop_event.is_set():
            self.run_once()
            if self._stop_event.wait(self.poll_interval_sec):
                break

    def _run(self) -> None:
        try:
            if self._provider is None and self._runner is None:
                with httpx.Client(timeout=4.5) as client:
                    provider = APCMarketDataProvider(http_client=client)
                    self._runner = self._build_runner(provider)
                    self._start_monitor_thread()
                    self._start_research_thread()
                    try:
                        self._loop()
                    finally:
                        self._stop_event.set()
                        self._stop_research_thread(timeout=5.0)
                        self._stop_monitor_thread(timeout=5.0)
            else:
                self._ensure_runner()
                self._start_monitor_thread()
                self._start_research_thread()
                try:
                    self._loop()
                finally:
                    self._stop_event.set()
                    self._stop_research_thread(timeout=5.0)
                    self._stop_monitor_thread(timeout=5.0)
        except Exception:
            logger.exception("APC background worker stopped unexpectedly")

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._run, name="apc-shadow-worker", daemon=True
        )
        self._thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        self._stop_event.set()
        thread = self._thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=timeout)
        self._stop_research_thread(timeout=timeout)
        self._stop_monitor_thread(timeout=timeout)
        self._thread = None

    @property
    def is_running(self) -> bool:
        return self._thread is not None and self._thread.is_alive()

    @property
    def is_monitor_running(self) -> bool:
        return self._monitor_thread is not None and self._monitor_thread.is_alive()

    @property
    def is_research_running(self) -> bool:
        return self._research_thread is not None and self._research_thread.is_alive()


__all__ = [
    "format_signal_message",
    "format_tp1_message",
    "format_tp2_message",
    "format_exit_message",
    "format_status_message",
    "format_stats_message",
    "format_last_evaluations",
    "format_diagnostics_message",
    "get_apc_admin_ids",
    "is_apc_admin",
    "get_apc_poll_interval_sec",
    "APCBackgroundWorker",
]
