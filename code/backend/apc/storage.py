"""SQLite persistence helpers for APC shadow-mode evaluations and virtual trades."""
from __future__ import annotations

from dataclasses import fields, replace
from decimal import Decimal
import json
import math
import sqlite3
import statistics
import time
from typing import Any, Mapping, Optional, Sequence

from backend import db
from .lifecycle import (
    APCCandidateRecord,
    CANDIDATE_POLICY_VERSION,
    CandidateState,
    EXECUTION_POLICY_VERSION,
    FILL_MODEL_VERSION,
    RISK_MODEL_VERSION,
    TERMINAL_CANDIDATE_STATES,
)

APC_STRATEGY_VERSION = "1.2.4"
APC_PAUSED_SETTING_KEY = "apc_paused"


def _now_ts() -> int:
    return int(time.time())


def _normalize_strategy_version(strategy_version: Any) -> Optional[str]:
    if strategy_version is None:
        return None
    text = str(strategy_version).strip()
    if not text or text.lower() == "all":
        return None
    return text


def _sql_real(value: Any) -> Any:
    if isinstance(value, Decimal):
        return float(value)
    return value


def save_market_event(
    event_id: str,
    exchange: str,
    symbol: str,
    event_type: str,
    direction: str,
    event_ts: int,
    received_ts: int,
    *,
    market: str = "linear_perpetual",
    source: str = "radar",
    raw_payload_json: Optional[str] = None,
    created_at: Optional[int] = None,
) -> bool:
    """Insert a market event idempotently; return True only for a new event_id."""
    created = _now_ts() if created_at is None else int(created_at)
    with db.connect() as conn:
        cursor = conn.execute(
            """
            INSERT OR IGNORE INTO apc_market_events (
                event_id, exchange, symbol, market, event_type, direction,
                event_ts, received_ts, source, raw_payload_json, created_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                str(event_id),
                str(exchange),
                str(symbol),
                str(market),
                str(event_type),
                str(direction),
                int(event_ts),
                int(received_ts),
                str(source),
                raw_payload_json,
                created,
            ),
        )
        return cursor.rowcount > 0


def has_evaluated_impulse(impulse_key: str) -> bool:
    """Return True when an evaluation row already exists for this impulse_key."""
    with db.connect() as conn:
        row = conn.execute(
            "SELECT 1 FROM apc_evaluations WHERE impulse_key = ? LIMIT 1",
            (str(impulse_key),),
        ).fetchone()
    return row is not None


def save_evaluation(
    event_id: str,
    exchange: str,
    symbol: str,
    eval_ts: int,
    status: str,
    *,
    impulse_key: Optional[str] = None,
    impulse_close_ts: Optional[int] = None,
    signal_id: Optional[str] = None,
    strategy_version: str = APC_STRATEGY_VERSION,
    config_hash: Optional[str] = None,
    side: Optional[str] = None,
    rejection_reason: Optional[str] = None,
    atr: Optional[float] = None,
    atr_pct: Optional[float] = None,
    rvol: Optional[float] = None,
    impulse_atr: Optional[float] = None,
    pullback_ratio: Optional[float] = None,
    pullback_candles: Optional[int] = None,
    spread_pct: Optional[float] = None,
    cost_ticks: Optional[int] = None,
    tick_size: Optional[str] = None,
    oi_change_pct: Optional[float] = None,
    funding_rate_pct: Optional[float] = None,
    score: Optional[int] = None,
    grade: Optional[str] = None,
    data_coverage: Optional[float] = None,
    entry_price: Optional[float] = None,
    stop_loss_price: Optional[float] = None,
    take_profit_price: Optional[float] = None,
    net_rr: Optional[float] = None,
    stop_pct: Optional[float] = None,
    total_friction_ticks: Optional[int] = None,
    cost_stop_ticks: Optional[int] = None,
    cost_tp_ticks: Optional[int] = None,
    tp1_price: Optional[float] = None,
    tp2_price: Optional[float] = None,
    sl_stage1_price: Optional[float] = None,
    be_trigger_price: Optional[float] = None,
    lot_split_degraded: Optional[bool] = None,
    lot_step_distortion: Optional[bool] = None,
    signal_model_version: Optional[str] = None,
    primary_engine_reason: Optional[str] = None,
    reference_exchange: Optional[str] = None,
    reference_symbol: Optional[str] = None,
    price_scale: Optional[Any] = None,
    ref_bid: Optional[Any] = None,
    ref_ask: Optional[Any] = None,
    ref_mid: Optional[Any] = None,
    ref_quote_ts_ms: Optional[int] = None,
    ref_received_ts_ms: Optional[int] = None,
    ref_quote_age_ms: Optional[int] = None,
    ref_rtt_ms: Optional[int] = None,
    ref_ts_source: Optional[str] = None,
    ref_ts_reliability: Optional[str] = None,
    exec_bid: Optional[Any] = None,
    exec_ask: Optional[Any] = None,
    exec_mid: Optional[Any] = None,
    exec_quote_ts_ms: Optional[int] = None,
    exec_received_ts_ms: Optional[int] = None,
    exec_quote_age_ms: Optional[int] = None,
    exec_rtt_ms: Optional[int] = None,
    exec_ts_source: Optional[str] = None,
    exec_ts_reliability: Optional[str] = None,
    quote_time_skew_ms: Optional[int] = None,
    signed_basis_pct: Optional[Any] = None,
    abs_basis_pct: Optional[Any] = None,
    basis_threshold_pct: Optional[Any] = None,
    spread_pct_raw: Optional[Any] = None,
    spread_ticks: Optional[int] = None,
    candidate_id: Optional[str] = None,
    profile_id: Optional[str] = None,
    snapshot_id: Optional[str] = None,
    candidate_policy_version: Optional[str] = None,
    execution_policy_version: Optional[str] = None,
    fill_model_version: Optional[str] = None,
    risk_model_version: Optional[str] = None,
    build_commit: Optional[str] = None,
    structural_signal: Optional[bool] = None,
    executable_signal: Optional[bool] = None,
    execution_attempt_no: Optional[int] = None,
    all_reject_reasons_json: Optional[Any] = None,
    checks_json: Optional[Any] = None,
    data_coverage_json: Optional[Any] = None,
    failed_checks_count: Optional[int] = None,
    evaluation_latency_ms: Optional[int] = None,
    event_age_sec: Optional[int] = None,
    confirmation_age_sec: Optional[int] = None,
    body_ratio: Optional[float] = None,
    structural_stop_pct: Optional[float] = None,
    effective_min_stop_pct: Optional[float] = None,
    friction_pct: Optional[float] = None,
    stop_to_friction_ratio: Optional[float] = None,
    net_risk_pct: Optional[float] = None,
    tp1_distance_pct: Optional[float] = None,
    tp2_distance_pct: Optional[float] = None,
    tp1_atr_multiple: Optional[float] = None,
    tp2_atr_multiple: Optional[float] = None,
    pullback_k_evaluated: Optional[Any] = None,
    effective_min_stop_ticks: Optional[int] = None,
    min_stop_by_config_ticks: Optional[int] = None,
    min_stop_by_friction_ticks: Optional[int] = None,
    stop_cost_share_pct: Optional[float] = None,
    effective_max_stop_pct: Optional[float] = None,
    max_stop_by_target_pct: Optional[float] = None,
    feasible_stop_width_ticks: Optional[int] = None,
    economic_feasibility: Optional[bool] = None,
) -> int:
    """Persist one APC evaluation and return its row id."""
    with db.connect() as conn:
        cursor = conn.execute(
            """
            INSERT INTO apc_evaluations (
                event_id, impulse_key, impulse_close_ts, signal_id,
                strategy_version, config_hash, exchange, symbol, side, eval_ts,
                status, rejection_reason, atr, atr_pct, rvol, impulse_atr,
                pullback_ratio, pullback_candles, spread_pct, cost_ticks,
                tick_size, oi_change_pct, funding_rate_pct, score, grade,
                data_coverage, entry_price, stop_loss_price, take_profit_price,
                net_rr, stop_pct, total_friction_ticks, cost_stop_ticks,
                cost_tp_ticks, tp1_price, tp2_price, sl_stage1_price,
                be_trigger_price, lot_split_degraded, lot_step_distortion,
                signal_model_version, primary_engine_reason,
                reference_exchange, reference_symbol, price_scale,
                ref_bid, ref_ask, ref_mid, ref_quote_ts_ms, ref_received_ts_ms,
                ref_quote_age_ms, ref_rtt_ms, ref_ts_source, ref_ts_reliability,
                exec_bid, exec_ask, exec_mid, exec_quote_ts_ms, exec_received_ts_ms,
                exec_quote_age_ms, exec_rtt_ms, exec_ts_source, exec_ts_reliability,
                quote_time_skew_ms, signed_basis_pct, abs_basis_pct,
                basis_threshold_pct, spread_pct_raw, spread_ticks,
                candidate_id, profile_id, snapshot_id,
                candidate_policy_version, execution_policy_version,
                fill_model_version, risk_model_version, build_commit,
                structural_signal, executable_signal, execution_attempt_no,
                all_reject_reasons_json, checks_json, data_coverage_json,
                failed_checks_count, evaluation_latency_ms, event_age_sec,
                confirmation_age_sec, body_ratio, structural_stop_pct,
                effective_min_stop_pct, friction_pct, stop_to_friction_ratio,
                net_risk_pct, tp1_distance_pct, tp2_distance_pct,
                tp1_atr_multiple, tp2_atr_multiple, pullback_k_evaluated,
                effective_min_stop_ticks, min_stop_by_config_ticks,
                min_stop_by_friction_ticks, stop_cost_share_pct,
                effective_max_stop_pct, max_stop_by_target_pct,
                feasible_stop_width_ticks, economic_feasibility
            )
            VALUES (
                ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                ?, ?, ?, ?, ?, ?, ?, ?, ?,
                ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                ?, ?, ?, ?, ?, ?, ?, ?
            )
            """,
            (
                str(event_id),
                impulse_key,
                impulse_close_ts,
                signal_id,
                strategy_version,
                config_hash,
                str(exchange),
                str(symbol),
                side,
                int(eval_ts),
                str(status),
                rejection_reason,
                _sql_real(atr),
                _sql_real(atr_pct),
                _sql_real(rvol),
                _sql_real(impulse_atr),
                _sql_real(pullback_ratio),
                pullback_candles,
                _sql_real(spread_pct),
                cost_ticks,
                tick_size,
                _sql_real(oi_change_pct),
                _sql_real(funding_rate_pct),
                score,
                grade,
                _sql_real(data_coverage),
                _sql_real(entry_price),
                _sql_real(stop_loss_price),
                _sql_real(take_profit_price),
                _sql_real(net_rr),
                _sql_real(stop_pct),
                total_friction_ticks,
                cost_stop_ticks,
                cost_tp_ticks,
                _sql_real(tp1_price),
                _sql_real(tp2_price),
                _sql_real(sl_stage1_price),
                _sql_real(be_trigger_price),
                int(bool(lot_split_degraded)) if lot_split_degraded is not None else 0,
                int(bool(lot_step_distortion)) if lot_step_distortion is not None else 0,
                signal_model_version,
                primary_engine_reason,
                reference_exchange,
                reference_symbol,
                _sql_real(price_scale),
                _sql_real(ref_bid),
                _sql_real(ref_ask),
                _sql_real(ref_mid),
                ref_quote_ts_ms,
                ref_received_ts_ms,
                ref_quote_age_ms,
                ref_rtt_ms,
                ref_ts_source,
                ref_ts_reliability,
                _sql_real(exec_bid),
                _sql_real(exec_ask),
                _sql_real(exec_mid),
                exec_quote_ts_ms,
                exec_received_ts_ms,
                exec_quote_age_ms,
                exec_rtt_ms,
                exec_ts_source,
                exec_ts_reliability,
                quote_time_skew_ms,
                _sql_real(signed_basis_pct),
                _sql_real(abs_basis_pct),
                _sql_real(basis_threshold_pct),
                _sql_real(spread_pct_raw),
                spread_ticks,
                candidate_id,
                profile_id,
                snapshot_id,
                candidate_policy_version,
                execution_policy_version,
                fill_model_version,
                risk_model_version,
                build_commit,
                int(bool(structural_signal)) if structural_signal is not None else None,
                int(bool(executable_signal)) if executable_signal is not None else None,
                execution_attempt_no,
                _json_text(all_reject_reasons_json, "[]"),
                _json_text(checks_json, "{}"),
                _json_text(data_coverage_json, "{}"),
                failed_checks_count,
                evaluation_latency_ms,
                event_age_sec,
                confirmation_age_sec,
                _sql_real(body_ratio),
                _sql_real(structural_stop_pct),
                _sql_real(effective_min_stop_pct),
                _sql_real(friction_pct),
                _sql_real(stop_to_friction_ratio),
                _sql_real(net_risk_pct),
                _sql_real(tp1_distance_pct),
                _sql_real(tp2_distance_pct),
                _sql_real(tp1_atr_multiple),
                _sql_real(tp2_atr_multiple),
                (
                    _json_text(pullback_k_evaluated, "[]")
                    if isinstance(pullback_k_evaluated, (list, tuple, dict))
                    else (
                        str(pullback_k_evaluated)
                        if pullback_k_evaluated is not None
                        else None
                    )
                ),
                (
                    int(effective_min_stop_ticks)
                    if effective_min_stop_ticks is not None
                    else None
                ),
                (
                    int(min_stop_by_config_ticks)
                    if min_stop_by_config_ticks is not None
                    else None
                ),
                (
                    int(min_stop_by_friction_ticks)
                    if min_stop_by_friction_ticks is not None
                    else None
                ),
                _sql_real(stop_cost_share_pct),
                _sql_real(effective_max_stop_pct),
                _sql_real(max_stop_by_target_pct),
                (
                    int(feasible_stop_width_ticks)
                    if feasible_stop_width_ticks is not None
                    else None
                ),
                (
                    int(bool(economic_feasibility))
                    if economic_feasibility is not None
                    else None
                ),
            ),
        )
        return int(cursor.lastrowid)


def mark_evaluation_expired(signal_id: str) -> None:
    """Mark an issued signal evaluation as EXPIRED after its entry TTL elapsed."""
    with db.connect() as conn:
        conn.execute(
            """
            UPDATE apc_evaluations
            SET status = 'EXPIRED', rejection_reason = 'SIGNAL_EXPIRED'
            WHERE signal_id = ? AND status = 'SIGNAL'
            """,
            (str(signal_id),),
        )


def open_virtual_trade(
    signal_id: str,
    event_id: str,
    exchange: str,
    symbol: str,
    side: str,
    tick_size: str,
    entry_ticks: int,
    stop_loss_ticks: int,
    take_profit_ticks: int,
    signal_ts: int,
    entry_ts: int,
    planned_entry: float,
    actual_entry: float,
    stop_loss: float,
    take_profit: float,
    quantity: float,
    notional_usd: float,
    *,
    fee_bps_per_side: float = 5.0,
    initial_risk_usd: Optional[float] = None,
    status: str = "ACTIVE",
    mae_pct: float = 0.0,
    mfe_pct: float = 0.0,
    tp1_ticks: Optional[int] = None,
    be_stop_ticks: Optional[int] = None,
    tp1_price: Optional[float] = None,
    be_stop_price: Optional[float] = None,
    tp1_fraction: float = 0.6,
    strategy_version: str = APC_STRATEGY_VERSION,
    score: Optional[int] = None,
    grade: Optional[str] = None,
    stop_pct: Optional[float] = None,
    risk_pct: Optional[float] = None,
    pullback_candles: Optional[int] = None,
    exit_stage: str = "STAGE_0_INIT",
    current_sl: Optional[int] = None,
    sl_armed_ts: Optional[int] = None,
    sl_stage1: Optional[int] = None,
    be_trigger: Optional[int] = None,
    tp2: Optional[int] = None,
    qty_step: Optional[float] = None,
    tp1_steps: int = 0,
    tp2_steps: int = 0,
    runner_steps: int = 0,
    remaining_steps: Optional[int] = None,
    tp1_exit_price: Optional[float] = None,
    tp1_exit_ts: Optional[int] = None,
    tp2_exit_price: Optional[float] = None,
    tp2_exit_ts: Optional[int] = None,
    realized_gross_pnl_usd: float = 0.0,
    realized_commission_usd: float = 0.0,
    lot_split_degraded: bool = False,
    lot_step_distortion: bool = False,
    last_trail_candle_ts: Optional[int] = None,
    atr_ticks: Optional[int] = None,
) -> int:
    """Open a virtual shadow trade and return its row id."""
    if initial_risk_usd is None:
        initial_risk_usd = abs(float(actual_entry) - float(stop_loss)) * float(quantity)
    if current_sl is None:
        current_sl = int(stop_loss_ticks)
    if sl_armed_ts is None:
        sl_armed_ts = int(entry_ts)
    if tp2 is None:
        tp2 = int(take_profit_ticks)
    if remaining_steps is None:
        remaining_steps = int(tp1_steps) + int(tp2_steps) + int(runner_steps)
    with db.connect() as conn:
        cursor = conn.execute(
            """
            INSERT INTO apc_virtual_trades (
                signal_id, event_id, exchange, symbol, side, tick_size,
                entry_ticks, stop_loss_ticks, take_profit_ticks,
                tp1_ticks, be_stop_ticks, tp1_price, be_stop_price, tp1_fraction,
                signal_ts, entry_ts, planned_entry, actual_entry, stop_loss,
                take_profit, quantity, notional_usd, fee_bps_per_side,
                initial_risk_usd, mae_pct, mfe_pct, status,
                strategy_version, score, grade, stop_pct, risk_pct,
                pullback_candles, exit_stage, current_sl, sl_armed_ts, sl_stage1,
                be_trigger, tp2, qty_step, tp1_steps, tp2_steps, runner_steps,
                remaining_steps, tp1_exit_price, tp1_exit_ts, tp2_exit_price,
                tp2_exit_ts, realized_gross_pnl_usd, realized_commission_usd,
                lot_split_degraded, lot_step_distortion, last_trail_candle_ts,
                atr_ticks
            )
            VALUES (
                ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
            )
            """,
            (
                str(signal_id),
                str(event_id),
                str(exchange),
                str(symbol),
                str(side),
                str(tick_size),
                int(entry_ticks),
                int(stop_loss_ticks),
                int(take_profit_ticks),
                int(tp1_ticks) if tp1_ticks is not None else None,
                int(be_stop_ticks) if be_stop_ticks is not None else None,
                float(tp1_price) if tp1_price is not None else None,
                float(be_stop_price) if be_stop_price is not None else None,
                float(tp1_fraction),
                int(signal_ts),
                int(entry_ts),
                float(planned_entry),
                float(actual_entry),
                float(stop_loss),
                float(take_profit),
                float(quantity),
                float(notional_usd),
                float(fee_bps_per_side),
                float(initial_risk_usd),
                float(mae_pct),
                float(mfe_pct),
                str(status),
                str(strategy_version),
                int(score) if score is not None else None,
                grade,
                float(stop_pct) if stop_pct is not None else None,
                float(risk_pct) if risk_pct is not None else None,
                int(pullback_candles) if pullback_candles is not None else None,
                str(exit_stage),
                int(current_sl),
                int(sl_armed_ts),
                int(sl_stage1) if sl_stage1 is not None else None,
                int(be_trigger) if be_trigger is not None else None,
                int(tp2),
                float(qty_step) if qty_step is not None else None,
                int(tp1_steps),
                int(tp2_steps),
                int(runner_steps),
                int(remaining_steps),
                float(tp1_exit_price) if tp1_exit_price is not None else None,
                int(tp1_exit_ts) if tp1_exit_ts is not None else None,
                float(tp2_exit_price) if tp2_exit_price is not None else None,
                int(tp2_exit_ts) if tp2_exit_ts is not None else None,
                float(realized_gross_pnl_usd),
                float(realized_commission_usd),
                int(bool(lot_split_degraded)),
                int(bool(lot_step_distortion)),
                int(last_trail_candle_ts) if last_trail_candle_ts is not None else None,
                int(atr_ticks) if atr_ticks is not None else None,
            ),
        )
        return int(cursor.lastrowid)


def update_trade_excursions(signal_id: str, mae_pct: float, mfe_pct: float) -> None:
    """Update max adverse / favourable excursion percentages for a virtual trade."""
    with db.connect() as conn:
        conn.execute(
            """
            UPDATE apc_virtual_trades
            SET mae_pct = ?, mfe_pct = ?
            WHERE signal_id = ?
            """,
            (float(mae_pct), float(mfe_pct), str(signal_id)),
        )


def mark_trade_tp1_hit(
    signal_id: str,
    *,
    tp1_exit_ts: int,
    tp1_exit_ticks: int,
    tp1_exit_price: float,
    tp1_hit: bool = True,
    exit_stage: Optional[str] = None,
    current_sl: Optional[int] = None,
    sl_armed_ts: Optional[int] = None,
    remaining_steps: Optional[int] = None,
    realized_gross_pnl_usd: Optional[float] = None,
    realized_commission_usd: Optional[float] = None,
) -> None:
    """Record the partial TP1 fill and move the remaining position to Stage1."""
    sets = [
        "tp1_hit = 1",
        "tp1_exit_ts = ?",
        "tp1_exit_ticks = ?",
        "tp1_exit_price = ?",
    ]
    params: list[Any] = [
        int(tp1_exit_ts),
        int(tp1_exit_ticks),
        float(tp1_exit_price),
    ]
    if exit_stage is not None:
        sets.append("exit_stage = ?")
        params.append(str(exit_stage))
    if current_sl is not None:
        sets.append("current_sl = ?")
        params.append(int(current_sl))
    if sl_armed_ts is not None:
        sets.append("sl_armed_ts = ?")
        params.append(int(sl_armed_ts))
    if remaining_steps is not None:
        sets.append("remaining_steps = ?")
        params.append(int(remaining_steps))
    if realized_gross_pnl_usd is not None:
        sets.append("realized_gross_pnl_usd = ?")
        params.append(float(realized_gross_pnl_usd))
    if realized_commission_usd is not None:
        sets.append("realized_commission_usd = ?")
        params.append(float(realized_commission_usd))
    params.append(str(signal_id))
    with db.connect() as conn:
        conn.execute(
            "UPDATE apc_virtual_trades SET " + ", ".join(sets) + " WHERE signal_id = ?",
            tuple(params),
        )


def mark_trade_tp2_hit(
    signal_id: str,
    *,
    tp2_exit_ts: int,
    tp2_exit_ticks: int,
    tp2_exit_price: float,
    exit_stage: Optional[str] = None,
    current_sl: Optional[int] = None,
    sl_armed_ts: Optional[int] = None,
    remaining_steps: Optional[int] = None,
    realized_gross_pnl_usd: Optional[float] = None,
    realized_commission_usd: Optional[float] = None,
    last_trail_candle_ts: Optional[int] = None,
) -> None:
    """Record the TP2 partial fill for the 3-stage position manager."""
    sets = [
        "tp2_exit_ts = ?",
        "tp2_exit_ticks = ?",
        "tp2_exit_price = ?",
    ]
    params: list[Any] = [
        int(tp2_exit_ts),
        int(tp2_exit_ticks),
        float(tp2_exit_price),
    ]
    if exit_stage is not None:
        sets.append("exit_stage = ?")
        params.append(str(exit_stage))
    if current_sl is not None:
        sets.append("current_sl = ?")
        params.append(int(current_sl))
    if sl_armed_ts is not None:
        sets.append("sl_armed_ts = ?")
        params.append(int(sl_armed_ts))
    if remaining_steps is not None:
        sets.append("remaining_steps = ?")
        params.append(int(remaining_steps))
    if realized_gross_pnl_usd is not None:
        sets.append("realized_gross_pnl_usd = ?")
        params.append(float(realized_gross_pnl_usd))
    if realized_commission_usd is not None:
        sets.append("realized_commission_usd = ?")
        params.append(float(realized_commission_usd))
    if last_trail_candle_ts is not None:
        sets.append("last_trail_candle_ts = ?")
        params.append(int(last_trail_candle_ts))
    params.append(str(signal_id))
    with db.connect() as conn:
        conn.execute(
            "UPDATE apc_virtual_trades SET " + ", ".join(sets) + " WHERE signal_id = ?",
            tuple(params),
        )


def update_trade_stop(
    signal_id: str,
    *,
    current_sl: int,
    sl_armed_ts: int,
    exit_stage: Optional[str] = None,
    last_trail_candle_ts: Optional[int] = None,
) -> None:
    """Atomically persist a monotonic stop update and its arming timestamp."""
    sets = ["current_sl = ?", "sl_armed_ts = ?"]
    params: list[Any] = [int(current_sl), int(sl_armed_ts)]
    if exit_stage is not None:
        sets.append("exit_stage = ?")
        params.append(str(exit_stage))
    if last_trail_candle_ts is not None:
        sets.append("last_trail_candle_ts = ?")
        params.append(int(last_trail_candle_ts))
    params.append(str(signal_id))
    with db.connect() as conn:
        conn.execute(
            "UPDATE apc_virtual_trades SET " + ", ".join(sets) + " WHERE signal_id = ?",
            tuple(params),
        )


def close_virtual_trade(
    signal_id: str,
    *,
    exit_ts: int,
    exit_ticks: int,
    actual_exit: float,
    gross_pnl_usd: float,
    commission_usd: float,
    net_pnl_usd: float,
    result_r: float,
    mae_pct: float,
    mfe_pct: float,
    exit_reason: str,
    remaining_steps: int = 0,
    exit_stage: Optional[str] = None,
    current_sl: Optional[int] = None,
    sl_armed_ts: Optional[int] = None,
    realized_gross_pnl_usd: Optional[float] = None,
    realized_commission_usd: Optional[float] = None,
    tp1_hit: Optional[bool] = None,
    tp1_exit_ticks: Optional[int] = None,
    tp1_exit_price: Optional[float] = None,
    tp1_exit_ts: Optional[int] = None,
    tp2_exit_price: Optional[float] = None,
    tp2_exit_ticks: Optional[int] = None,
    tp2_exit_ts: Optional[int] = None,
    last_trail_candle_ts: Optional[int] = None,
) -> None:
    """Close an open virtual trade, recording fills, costs and duration."""
    sets = [
        "status = 'CLOSED'",
        "exit_ts = ?",
        "exit_ticks = ?",
        "actual_exit = ?",
        "gross_pnl_usd = ?",
        "commission_usd = ?",
        "net_pnl_usd = ?",
        "result_r = ?",
        "mae_pct = ?",
        "mfe_pct = ?",
        "exit_reason = ?",
        "duration_sec = MAX(0, ? - entry_ts)",
        "remaining_steps = ?",
    ]
    params: list[Any] = [
        int(exit_ts),
        int(exit_ticks),
        float(actual_exit),
        float(gross_pnl_usd),
        float(commission_usd),
        float(net_pnl_usd),
        float(result_r),
        float(mae_pct),
        float(mfe_pct),
        str(exit_reason),
        int(exit_ts),
        int(remaining_steps),
    ]
    for name, value, caster in (
        ("exit_stage", exit_stage, str),
        ("current_sl", current_sl, int),
        ("sl_armed_ts", sl_armed_ts, int),
        ("realized_gross_pnl_usd", realized_gross_pnl_usd, float),
        ("realized_commission_usd", realized_commission_usd, float),
        ("tp1_exit_ticks", tp1_exit_ticks, int),
        ("tp1_exit_price", tp1_exit_price, float),
        ("tp1_exit_ts", tp1_exit_ts, int),
        ("tp2_exit_price", tp2_exit_price, float),
        ("tp2_exit_ticks", tp2_exit_ticks, int),
        ("tp2_exit_ts", tp2_exit_ts, int),
        ("last_trail_candle_ts", last_trail_candle_ts, int),
    ):
        if value is not None:
            sets.append(f"{name} = ?")
            params.append(caster(value))
    if tp1_hit is not None:
        sets.append("tp1_hit = ?")
        params.append(1 if tp1_hit else 0)
    params.append(str(signal_id))
    with db.connect() as conn:
        conn.execute(
            "UPDATE apc_virtual_trades SET " + ", ".join(sets) + " WHERE signal_id = ?",
            tuple(params),
        )


def get_open_virtual_trades() -> list[dict[str, Any]]:
    """Return all currently ACTIVE virtual trades."""
    with db.connect() as conn:
        rows = conn.execute(
            """
            SELECT * FROM apc_virtual_trades
            WHERE status = 'ACTIVE'
            ORDER BY entry_ts ASC, id ASC
            """
        ).fetchall()
    return [dict(row) for row in rows]


def get_unnotified_open_trades(
    *,
    strategy_version: Optional[str] = None,
) -> list[dict[str, Any]]:
    """Return ACTIVE trades whose entry notification has not been delivered yet."""
    sql = (
        "SELECT * FROM apc_virtual_trades "
        "WHERE status = 'ACTIVE' AND COALESCE(entry_notified, 1) = 0"
    )
    params: list[Any] = []
    version = _normalize_strategy_version(strategy_version)
    if version is not None:
        sql += " AND strategy_version = ?"
        params.append(version)
    sql += " ORDER BY id ASC"
    with db.connect() as conn:
        rows = conn.execute(sql, tuple(params)).fetchall()
    return [dict(row) for row in rows]


def mark_trade_entry_notified(trade_id: int) -> bool:
    """Idempotently mark a trade entry notification as delivered."""
    with db.connect() as conn:
        cursor = conn.execute(
            "UPDATE apc_virtual_trades SET entry_notified = 1 "
            "WHERE id = ? AND COALESCE(entry_notified, 1) = 0",
            (int(trade_id),),
        )
        return bool(cursor.rowcount > 0)


def record_trade_data_gap(
    trade_id: int,
    gap_sec: int,
    *,
    increment_count: bool = True,
) -> None:
    """Record a market-data outage or recovered full gap duration (RULE 12)."""
    gap = max(0, int(gap_sec))
    inc = 1 if increment_count else 0
    with db.connect() as conn:
        conn.execute(
            """
            UPDATE apc_virtual_trades
            SET data_gap_count = COALESCE(data_gap_count, 0) + ?,
                max_data_gap_sec = MAX(COALESCE(max_data_gap_sec, 0), ?),
                trajectory_incomplete = 1
            WHERE id = ?
            """,
            (inc, gap, int(trade_id)),
        )


def has_signal_for_impulse(
    symbol: str,
    impulse_close_ts: int,
    *,
    strategy_version: str = APC_STRATEGY_VERSION,
    profile_id: str = "BASELINE",
) -> bool:
    """Return True when this impulse already produced a SIGNAL/trade."""
    profile = str(profile_id or "BASELINE")
    with db.connect() as conn:
        trade = conn.execute(
            """
            SELECT 1 FROM apc_virtual_trades
            WHERE strategy_version = ?
              AND COALESCE(profile_id, 'BASELINE') = ?
              AND symbol = ? AND impulse_close_ts = ?
            LIMIT 1
            """,
            (str(strategy_version), profile, str(symbol), int(impulse_close_ts)),
        ).fetchone()
        if trade is not None:
            return True
        evaluation = conn.execute(
            """
            SELECT 1 FROM apc_evaluations
            WHERE strategy_version = ?
              AND COALESCE(profile_id, 'BASELINE') = ?
              AND symbol = ? AND impulse_close_ts = ?
              AND status = 'SIGNAL'
            LIMIT 1
            """,
            (str(strategy_version), profile, str(symbol), int(impulse_close_ts)),
        ).fetchone()
    return evaluation is not None


def get_recent_closed_trades(
    limit: int = 10,
    symbol: Optional[str] = None,
) -> list[dict[str, Any]]:
    """Return the most recent CLOSED virtual trades, optionally for one symbol."""
    lim = max(1, int(limit))
    sql = "SELECT * FROM apc_virtual_trades WHERE status = 'CLOSED'"
    params: list[Any] = []
    if symbol is not None:
        sql += " AND symbol = ?"
        params.append(str(symbol))
    sql += " ORDER BY exit_ts DESC, id DESC LIMIT ?"
    params.append(lim)
    with db.connect() as conn:
        rows = conn.execute(sql, tuple(params)).fetchall()
    return [dict(row) for row in rows]


def get_recent_evaluations(limit: int = 5) -> list[dict[str, Any]]:
    """Return the most recent APC evaluations by eval_ts DESC, id DESC."""
    lim = max(1, int(limit))
    with db.connect() as conn:
        rows = conn.execute(
            """
            SELECT * FROM apc_evaluations
            ORDER BY eval_ts DESC, id DESC
            LIMIT ?
            """,
            (lim,),
        ).fetchall()
    return [dict(row) for row in rows]


def get_apc_summary(
    since_ts: Optional[int] = None,
    *,
    strategy_version: Optional[str] = None,
) -> dict[str, Any]:
    """Aggregate APC shadow-mode statistics, optionally since a Unix timestamp.

    When ``strategy_version`` is provided, evaluations and virtual trades are
    filtered by that version. Market events have no version column, so they are
    counted through events linked to evaluations of the selected version.
    """
    since = int(since_ts) if since_ts is not None else None
    version = _normalize_strategy_version(strategy_version)
    event_sql = "SELECT COUNT(*) FROM apc_market_events"
    event_params: list[Any] = []
    if version is not None:
        event_sql += (
            " WHERE event_id IN ("
            "SELECT DISTINCT event_id FROM apc_evaluations WHERE strategy_version = ?"
            ")"
        )
        event_params.append(version)
        if since is not None:
            event_sql += " AND event_ts >= ?"
            event_params.append(since)
    elif since is not None:
        event_sql += " WHERE event_ts >= ?"
        event_params.append(since)

    eval_filters: list[str] = []
    eval_params: list[Any] = []
    if since is not None:
        eval_filters.append("eval_ts >= ?")
        eval_params.append(since)
    if version is not None:
        eval_filters.append("strategy_version = ?")
        eval_params.append(version)
    eval_where = (" WHERE " + " AND ".join(eval_filters)) if eval_filters else ""

    top_filters = ["status = 'REJECTED'", "rejection_reason IS NOT NULL"]
    top_params: list[Any] = []
    if since is not None:
        top_filters.append("eval_ts >= ?")
        top_params.append(since)
    if version is not None:
        top_filters.append("strategy_version = ?")
        top_params.append(version)

    closed_filters = ["status = 'CLOSED'"]
    closed_params: list[Any] = []
    if since is not None:
        closed_filters.append("exit_ts >= ?")
        closed_params.append(since)
    if version is not None:
        closed_filters.append("strategy_version = ?")
        closed_params.append(version)

    open_filters = ["status = 'ACTIVE'"]
    open_params: list[Any] = []
    if version is not None:
        open_filters.append("strategy_version = ?")
        open_params.append(version)

    with db.connect() as conn:
        total_events = conn.execute(event_sql, tuple(event_params)).fetchone()[0]
        status_rows = conn.execute(
            "SELECT status, COUNT(*) AS cnt FROM apc_evaluations"
            + eval_where
            + " GROUP BY status",
            tuple(eval_params),
        ).fetchall()
        status_counts = {str(row["status"]): int(row["cnt"]) for row in status_rows}

        top_rows = conn.execute(
            "SELECT rejection_reason, COUNT(*) AS cnt FROM apc_evaluations"
            + " WHERE "
            + " AND ".join(top_filters)
            + " GROUP BY rejection_reason ORDER BY cnt DESC, rejection_reason ASC LIMIT 5",
            tuple(top_params),
        ).fetchall()

        open_trades = conn.execute(
            "SELECT COUNT(*) FROM apc_virtual_trades WHERE "
            + " AND ".join(open_filters),
            tuple(open_params),
        ).fetchone()[0]

        closed_row = conn.execute(
            """
            SELECT
                COUNT(*) AS closed_count,
                COALESCE(SUM(CASE WHEN net_pnl_usd > 0 THEN 1 ELSE 0 END), 0) AS wins,
                COALESCE(SUM(CASE WHEN net_pnl_usd <= 0 THEN 1 ELSE 0 END), 0) AS losses,
                COALESCE(SUM(CASE WHEN exit_reason = 'TIMEOUT' THEN 1 ELSE 0 END), 0) AS timeouts,
                COALESCE(SUM(CASE WHEN exit_reason = 'BREAKEVEN_STOP' THEN 1 ELSE 0 END), 0) AS breakeven_exits,
                COALESCE(SUM(CASE WHEN exit_reason = 'STAGE1_STOP' THEN 1 ELSE 0 END), 0) AS stage1_exits,
                COALESCE(SUM(CASE WHEN exit_reason = 'RUNNER_TRAIL_STOP' THEN 1 ELSE 0 END), 0) AS runner_trail_exits,
                COALESCE(SUM(CASE WHEN tp2_exit_ts IS NOT NULL OR exit_reason IN ('TAKE_PROFIT', 'TP2') THEN 1 ELSE 0 END), 0) AS tp2_hits,
                COALESCE(SUM(CASE WHEN exit_reason IN ('STOP_LOSS', 'INITIAL_SL') THEN 1 ELSE 0 END), 0) AS sl_exits,
                COALESCE(SUM(COALESCE(lot_step_distortion, 0)), 0) AS lot_distortion_trades,
                COALESCE(SUM(COALESCE(lot_split_degraded, 0)), 0) AS lot_degraded_trades,
                COALESCE(SUM(gross_pnl_usd), 0.0) AS gross_pnl,
                COALESCE(SUM(commission_usd), 0.0) AS commission,
                COALESCE(SUM(net_pnl_usd), 0.0) AS net_pnl,
                COALESCE(SUM(CASE WHEN net_pnl_usd > 0 THEN net_pnl_usd ELSE 0 END), 0.0) AS pos_net,
                COALESCE(SUM(CASE WHEN net_pnl_usd < 0 THEN net_pnl_usd ELSE 0 END), 0.0) AS neg_net,
                AVG(result_r) AS avg_r,
                AVG(mae_pct) AS avg_mae,
                AVG(mfe_pct) AS avg_mfe
            FROM apc_virtual_trades
            WHERE """
            + " AND ".join(closed_filters),
            tuple(closed_params),
        ).fetchone()

    closed = int(closed_row["closed_count"] or 0)
    wins = int(closed_row["wins"] or 0)
    losses = int(closed_row["losses"] or 0)
    timeouts = int(closed_row["timeouts"] or 0)
    breakeven_exits = int(closed_row["breakeven_exits"] or 0)
    win_rate_pct = round(wins / closed * 100.0, 2) if closed else 0.0
    avg_r = closed_row["avg_r"]
    avg_mae = closed_row["avg_mae"]
    avg_mfe = closed_row["avg_mfe"]
    pos_net = float(closed_row["pos_net"] or 0.0)
    neg_net = float(closed_row["neg_net"] or 0.0)
    profit_factor = (
        round(pos_net / abs(neg_net), 4) if neg_net < 0 else None
    )

    return {
        "total_events": int(total_events),
        "signals_count": int(status_counts.get("SIGNAL", 0)),
        "rejected_count": int(status_counts.get("REJECTED", 0)),
        "expired_count": int(status_counts.get("EXPIRED", 0)),
        "open_trades": int(open_trades),
        "closed_trades": closed,
        "wins": wins,
        "losses": losses,
        "timeouts": timeouts,
        "breakeven_exits": breakeven_exits,
        "stage1_exits": int(closed_row["stage1_exits"] or 0),
        "runner_trail_exits": int(closed_row["runner_trail_exits"] or 0),
        "tp2_hits": int(closed_row["tp2_hits"] or 0),
        "timeout_exits": timeouts,
        "sl_exits": int(closed_row["sl_exits"] or 0),
        "lot_distortion_trades": int(closed_row["lot_distortion_trades"] or 0),
        "lot_degraded_trades": int(closed_row["lot_degraded_trades"] or 0),
        "win_rate_pct": win_rate_pct,
        "expectancy_r": round(float(avg_r), 4) if avg_r is not None else 0.0,
        "profit_factor": profit_factor,
        "gross_pnl_usd": round(float(closed_row["gross_pnl"]), 6),
        "commission_usd": round(float(closed_row["commission"]), 6),
        "net_pnl_usd": round(float(closed_row["net_pnl"]), 6),
        "avg_mae_pct": round(float(avg_mae), 4) if avg_mae is not None else 0.0,
        "avg_mfe_pct": round(float(avg_mfe), 4) if avg_mfe is not None else 0.0,
        "top_rejections": [
            (str(row["rejection_reason"]), int(row["cnt"])) for row in top_rows
        ],
    }


_DIAG_GRADES = ("A+", "A", "B", "C")
_DIAG_STOP_BUCKETS = (
    "<0.45%",
    "0.45-0.90%",
    "0.90-1.80%",
    ">=1.80%",
    "unknown",
)
_DIAG_EXIT_KEYS = (
    "INITIAL_SL",
    "STOP_LOSS",
    "STAGE1_STOP",
    "BREAKEVEN_STOP",
    "TAKE_PROFIT",
    "RUNNER_TRAIL_STOP",
    "TIMEOUT",
)
_DIAG_OUTCOMES = ("SL_LOSS", "TP1_PROTECTED", "TREND_WIN", "TIMEOUT")


def _diag_stop_bucket(stop_pct: Any) -> str:
    if stop_pct is None or isinstance(stop_pct, bool):
        return "unknown"
    try:
        value = float(stop_pct)
    except (TypeError, ValueError):
        return "unknown"
    if not math.isfinite(value):
        return "unknown"
    if value < 0.45:
        return "<0.45%"
    if value < 0.90:
        return "0.45-0.90%"
    if value < 1.80:
        return "0.90-1.80%"
    return ">=1.80%"


def _diag_num(value: Any, default: float = 0.0) -> float:
    if value is None or isinstance(value, bool):
        return default
    try:
        result = float(value)
    except (TypeError, ValueError):
        return default
    return result if math.isfinite(result) else default


def _diag_trade_stats(trades: list[dict[str, Any]]) -> dict[str, Any]:
    count = len(trades)
    wins = sum(1 for t in trades if _diag_num(t.get("net_pnl_usd")) > 0)
    r_values = [
        _diag_num(t.get("result_r"))
        for t in trades
        if t.get("result_r") is not None
    ]
    pos_sum = sum(
        _diag_num(t.get("net_pnl_usd"))
        for t in trades
        if _diag_num(t.get("net_pnl_usd")) > 0
    )
    neg_sum = sum(
        _diag_num(t.get("net_pnl_usd"))
        for t in trades
        if _diag_num(t.get("net_pnl_usd")) < 0
    )
    return {
        "trades_cnt": count,
        "win_rate_pct": round(wins / count * 100.0, 2) if count else 0.0,
        "expectancy_r": (
            round(sum(r_values) / len(r_values), 4) if r_values else 0.0
        ),
        "profit_factor": (
            round(pos_sum / abs(neg_sum), 4) if neg_sum < 0 else None
        ),
        "total_net_pnl_usd": round(
            sum(_diag_num(t.get("net_pnl_usd")) for t in trades), 6
        ),
    }


def _diag_exit_counts(trades: list[dict[str, Any]]) -> dict[str, int]:
    counts = {key: 0 for key in _DIAG_EXIT_KEYS}
    for trade in trades:
        reason = str(trade.get("exit_reason") or "").strip().upper()
        if reason == "TP2":
            reason = "TAKE_PROFIT"
        if reason in ("STOP_LOSS", "INITIAL_SL"):
            counts["INITIAL_SL"] += 1
        if reason == "STOP_LOSS":
            counts["STOP_LOSS"] += 1
        elif reason in counts and reason != "INITIAL_SL":
            counts[reason] += 1
    return counts


def _diag_outcome_group(trade: dict[str, Any]) -> Optional[str]:
    reason = str(trade.get("exit_reason") or "").strip().upper()
    tp1_hit = bool(trade.get("tp1_hit"))
    if reason == "TIMEOUT":
        return "TIMEOUT"
    if reason in ("TAKE_PROFIT", "TP2", "RUNNER_TRAIL_STOP"):
        return "TREND_WIN"
    if reason in ("STAGE1_STOP", "BREAKEVEN_STOP"):
        return "TP1_PROTECTED"
    if reason in ("STOP_LOSS", "INITIAL_SL"):
        return "TP1_PROTECTED" if tp1_hit else "SL_LOSS"
    return None


def _diag_excursion_stats(trades: list[dict[str, Any]]) -> dict[str, Any]:
    mfe_values = [
        _diag_num(t.get("mfe_pct"))
        for t in trades
        if t.get("mfe_pct") is not None
    ]
    mae_values = [
        _diag_num(t.get("mae_pct"))
        for t in trades
        if t.get("mae_pct") is not None
    ]
    mfe_r_values: list[float] = []
    for trade in trades:
        stop_pct = _diag_num(trade.get("stop_pct"))
        if stop_pct > 0 and trade.get("mfe_pct") is not None:
            mfe_r_values.append(_diag_num(trade.get("mfe_pct")) / stop_pct)
    return {
        "trades_cnt": len(trades),
        "avg_mfe_pct": round(sum(mfe_values) / len(mfe_values), 4) if mfe_values else 0.0,
        "median_mfe_pct": (
            round(statistics.median(mfe_values), 4) if mfe_values else 0.0
        ),
        "avg_mae_pct": round(sum(mae_values) / len(mae_values), 4) if mae_values else 0.0,
        "median_mae_pct": (
            round(statistics.median(mae_values), 4) if mae_values else 0.0
        ),
        "median_mfe_r": (
            round(statistics.median(mfe_r_values), 4) if mfe_r_values else None
        ),
    }


def get_apc_diagnostics(
    *,
    since_ts: Optional[int] = None,
    strategy_version: Optional[str] = APC_STRATEGY_VERSION,
    db_path: Optional[str] = None,
) -> dict[str, Any]:
    """Return deterministic v1.2.1 diagnostic slices for shadow-mode trades."""
    since = int(since_ts) if since_ts is not None else None
    version = _normalize_strategy_version(strategy_version)

    closed_filters = ["status = 'CLOSED'"]
    closed_params: list[Any] = []
    if since is not None:
        closed_filters.append("exit_ts >= ?")
        closed_params.append(since)
    if version is not None:
        closed_filters.append("strategy_version = ?")
        closed_params.append(version)
    closed_where = " WHERE " + " AND ".join(closed_filters)

    eval_filters: list[str] = []
    eval_params: list[Any] = []
    if since is not None:
        eval_filters.append("eval_ts >= ?")
        eval_params.append(since)
    if version is not None:
        eval_filters.append("strategy_version = ?")
        eval_params.append(version)
    eval_where = (" WHERE " + " AND ".join(eval_filters)) if eval_filters else ""

    matrix_filters = list(closed_filters)
    matrix_params = list(closed_params)
    with db.connect(db_path) as conn:
        eval_rows = conn.execute(
            "SELECT grade, status FROM apc_evaluations" + eval_where,
            tuple(eval_params),
        ).fetchall()
        closed_rows = conn.execute(
            "SELECT * FROM apc_virtual_trades"
            + closed_where
            + " ORDER BY exit_ts ASC, id ASC",
            tuple(closed_params),
        ).fetchall()
        matrix_rows = conn.execute(
            """
            SELECT
                COALESCE(NULLIF(TRIM(grade), ''), 'C') AS grade,
                CASE
                    WHEN stop_pct IS NULL THEN 'unknown'
                    WHEN stop_pct < 0.45 THEN '<0.45%'
                    WHEN stop_pct < 0.90 THEN '0.45-0.90%'
                    WHEN stop_pct < 1.80 THEN '0.90-1.80%'
                    ELSE '>=1.80%'
                END AS stop_bucket,
                COUNT(*) AS cnt
            FROM apc_virtual_trades
            """
            + closed_where
            + " GROUP BY grade, stop_bucket",
            tuple(closed_params),
        ).fetchall()

    trades = [dict(row) for row in closed_rows]

    # a) Grade slices.
    evaluated_counts = {grade: 0 for grade in _DIAG_GRADES}
    rejected_c = 0
    for row in eval_rows:
        grade = str(row["grade"] or "").strip().upper()
        if grade not in evaluated_counts:
            continue
        status = str(row["status"] or "").strip().upper()
        if grade == "C":
            evaluated_counts[grade] += 1
            if status == "REJECTED":
                rejected_c += 1
        elif status in ("SIGNAL", "EXPIRED"):
            evaluated_counts[grade] += 1

    trades_by_grade: dict[str, list[dict[str, Any]]] = {
        grade: [] for grade in _DIAG_GRADES
    }
    for trade in trades:
        grade = str(trade.get("grade") or "").strip().upper()
        if grade in trades_by_grade:
            trades_by_grade[grade].append(trade)

    by_grade: dict[str, dict[str, Any]] = {}
    for grade in _DIAG_GRADES:
        stats = _diag_trade_stats(trades_by_grade[grade])
        by_grade[grade] = {
            "evaluated_signals_or_c": int(evaluated_counts.get(grade, 0)),
            "rejected_grade_c": int(rejected_c if grade == "C" else 0),
            **stats,
        }

    # b) Stop-width buckets and grade x stop matrix.
    trades_by_bucket: dict[str, list[dict[str, Any]]] = {
        bucket: [] for bucket in _DIAG_STOP_BUCKETS
    }
    for trade in trades:
        bucket = _diag_stop_bucket(trade.get("stop_pct"))
        trades_by_bucket[bucket].append(trade)

    by_stop_bucket: dict[str, dict[str, Any]] = {}
    for bucket in _DIAG_STOP_BUCKETS:
        group = trades_by_bucket[bucket]
        stats = _diag_trade_stats(group)
        mfe_values = [
            _diag_num(t.get("mfe_pct"))
            for t in group
            if t.get("mfe_pct") is not None
        ]
        mae_values = [
            _diag_num(t.get("mae_pct"))
            for t in group
            if t.get("mae_pct") is not None
        ]
        by_stop_bucket[bucket] = {
            "trades_cnt": stats["trades_cnt"],
            "win_rate_pct": stats["win_rate_pct"],
            "expectancy_r": stats["expectancy_r"],
            "total_net_pnl_usd": stats["total_net_pnl_usd"],
            "avg_mfe_pct": (
                round(sum(mfe_values) / len(mfe_values), 4) if mfe_values else 0.0
            ),
            "avg_mae_pct": (
                round(sum(mae_values) / len(mae_values), 4) if mae_values else 0.0
            ),
            "timeouts_cnt": sum(
                1
                for t in group
                if str(t.get("exit_reason") or "").strip().upper() == "TIMEOUT"
            ),
        }

    grade_stop_matrix: dict[str, dict[str, int]] = {
        grade: {bucket: 0 for bucket in _DIAG_STOP_BUCKETS}
        for grade in _DIAG_GRADES
    }
    for row in matrix_rows:
        grade = str(row["grade"] or "").strip().upper()
        bucket = str(row["stop_bucket"] or "unknown")
        if grade not in grade_stop_matrix:
            grade_stop_matrix[grade] = {
                b: 0 for b in _DIAG_STOP_BUCKETS
            }
        if bucket not in grade_stop_matrix[grade]:
            grade_stop_matrix[grade][bucket] = 0
        grade_stop_matrix[grade][bucket] = int(row["cnt"] or 0)

    # c) Pullback length k and exit breakdown.
    trades_by_k: dict[str, list[dict[str, Any]]] = {
        str(k): [] for k in (1, 2, 3)
    }
    for trade in trades:
        raw_k = trade.get("pullback_candles")
        try:
            k_value = int(raw_k)
        except (TypeError, ValueError):
            continue
        key = str(k_value)
        if key in trades_by_k:
            trades_by_k[key].append(trade)

    by_pullback_k: dict[str, dict[str, Any]] = {}
    for key, group in trades_by_k.items():
        stats = _diag_trade_stats(group)
        exit_counts = _diag_exit_counts(group)
        by_pullback_k[key] = {
            "trades_cnt": stats["trades_cnt"],
            "win_rate_pct": stats["win_rate_pct"],
            "expectancy_r": stats["expectancy_r"],
            "exits": exit_counts,
            **exit_counts,
        }
    for k_value in (1, 2, 3):
        by_pullback_k[k_value] = by_pullback_k[str(k_value)]

    overall_exits = _diag_exit_counts(trades)
    timeout_share_pct = (
        round(
            sum(
                1
                for t in trades
                if str(t.get("exit_reason") or "").strip().upper() == "TIMEOUT"
            )
            / len(trades)
            * 100.0,
            2,
        )
        if trades
        else 0.0
    )
    exit_breakdown: dict[str, Any] = {
        **overall_exits,
        "counts": overall_exits,
        "by_pullback_k": {
            str(k): dict(by_pullback_k[str(k)]["exits"])
            for k in (1, 2, 3)
        },
        "timeout_share_pct": timeout_share_pct,
    }

    # d) Excursions by outcome group.
    grouped_outcomes: dict[str, list[dict[str, Any]]] = {
        outcome: [] for outcome in _DIAG_OUTCOMES
    }
    for trade in trades:
        outcome = _diag_outcome_group(trade)
        if outcome is not None:
            grouped_outcomes[outcome].append(trade)
    excursion_by_outcome = {
        outcome: _diag_excursion_stats(group)
        for outcome, group in grouped_outcomes.items()
    }

    # e) Live readiness.
    overall_stats = _diag_trade_stats(trades)
    max_losing_streak = 0
    current_streak = 0
    for trade in trades:
        if _diag_num(trade.get("net_pnl_usd")) <= 0:
            current_streak += 1
            if current_streak > max_losing_streak:
                max_losing_streak = current_streak
        else:
            current_streak = 0
    by_result_r = sorted(
        trades,
        key=lambda t: _diag_num(t.get("result_r")),
        reverse=True,
    )
    remaining_ex_top2 = by_result_r[2:]
    net_r_ex_top2 = round(
        sum(_diag_num(t.get("result_r")) for t in remaining_ex_top2), 4
    )
    net_pnl_ex_top2_usd = round(
        sum(_diag_num(t.get("net_pnl_usd")) for t in remaining_ex_top2), 6
    )
    trades_cnt = int(overall_stats["trades_cnt"])
    expectancy_r = float(overall_stats["expectancy_r"])
    profit_factor = overall_stats["profit_factor"]
    ready_for_live = bool(
        trades_cnt >= 150
        and expectancy_r >= 0.18
        and profit_factor is not None
        and float(profit_factor) >= 1.35
        and timeout_share_pct <= 20.0
        and net_r_ex_top2 > 0
    )
    live_readiness = {
        "trades_cnt": trades_cnt,
        "min_trades_target": 150,
        "expectancy_r": expectancy_r,
        "profit_factor": profit_factor,
        "timeout_share_pct": timeout_share_pct,
        "max_losing_streak": int(max_losing_streak),
        "net_r_ex_top2": net_r_ex_top2,
        "net_pnl_ex_top2_usd": net_pnl_ex_top2_usd,
        "ready_for_live": ready_for_live,
    }

    return {
        "strategy_version": version,
        "since_ts": since,
        "by_grade": by_grade,
        "by_stop_bucket": by_stop_bucket,
        "grade_stop_matrix": grade_stop_matrix,
        "by_pullback_k": by_pullback_k,
        "exit_breakdown": exit_breakdown,
        "timeout_share_pct": timeout_share_pct,
        "excursion_by_outcome": excursion_by_outcome,
        "live_readiness": live_readiness,
    }

# ---------------------------------------------------------------------------
# APC v1.2.3 candidate lifecycle, snapshots and execution attempts
# ---------------------------------------------------------------------------

_CANDIDATE_FIELD_NAMES = [f.name for f in fields(APCCandidateRecord)]
_TERMINAL_STATE_VALUES = tuple(sorted(s.value for s in TERMINAL_CANDIDATE_STATES))


def _row_to_candidate(row: sqlite3.Row) -> APCCandidateRecord:
    keys = set(row.keys())
    values = {
        name: row[name]
        for name in _CANDIDATE_FIELD_NAMES
        if name in keys
    }
    return APCCandidateRecord(**values)


def upsert_candidate(record: APCCandidateRecord) -> None:
    """Insert or update one persistent candidate row."""
    columns = ", ".join(_CANDIDATE_FIELD_NAMES)
    placeholders = ", ".join("?" for _ in _CANDIDATE_FIELD_NAMES)
    updates = ", ".join(
        f"{name} = excluded.{name}"
        for name in _CANDIDATE_FIELD_NAMES
        if name != "candidate_id"
    )
    values = [
        _sql_real(getattr(record, name)) for name in _CANDIDATE_FIELD_NAMES
    ]
    with db.connect() as conn:
        conn.execute(
            f"""
            INSERT INTO apc_candidates ({columns})
            VALUES ({placeholders})
            ON CONFLICT(candidate_id) DO UPDATE SET {updates}
            """,
            values,
        )


def get_candidate(candidate_id: str) -> Optional[APCCandidateRecord]:
    with db.connect() as conn:
        row = conn.execute(
            "SELECT * FROM apc_candidates WHERE candidate_id = ?",
            (str(candidate_id),),
        ).fetchone()
    return _row_to_candidate(row) if row is not None else None


def _select_active_candidates(
    conn: sqlite3.Connection,
    *,
    strategy_version: Optional[str] = None,
    symbol: Optional[str] = None,
) -> list[APCCandidateRecord]:
    placeholders = ", ".join("?" for _ in _TERMINAL_STATE_VALUES)
    clauses = [f"state NOT IN ({placeholders})"]
    params: list[Any] = list(_TERMINAL_STATE_VALUES)
    version = _normalize_strategy_version(strategy_version)
    if version is not None:
        clauses.append("strategy_version = ?")
        params.append(version)
    if symbol is not None:
        clauses.append("symbol = ?")
        params.append(str(symbol))
    sql = (
        "SELECT * FROM apc_candidates WHERE "
        + " AND ".join(clauses)
        + " ORDER BY next_evaluation_ts ASC, created_ts ASC, candidate_id ASC"
    )
    rows = conn.execute(sql, params).fetchall()
    return [_row_to_candidate(row) for row in rows]


def get_active_candidates(
    *,
    strategy_version: Optional[str] = None,
    symbol: Optional[str] = None,
) -> list[APCCandidateRecord]:
    with db.connect() as conn:
        return _select_active_candidates(
            conn, strategy_version=strategy_version, symbol=symbol
        )


def merge_event_into_active_candidate(
    symbol: str,
    direction: str,
    event_id: str,
    now_ts: int,
    *,
    strategy_version: str,
) -> Optional[APCCandidateRecord]:
    """Merge a duplicate event into an active candidate without extending TTL."""
    now = int(now_ts)
    with db.connect() as conn:
        placeholders = ", ".join("?" for _ in _TERMINAL_STATE_VALUES)
        row = conn.execute(
            f"""
            SELECT * FROM apc_candidates
            WHERE strategy_version = ? AND symbol = ? AND direction = ?
              AND expires_ts > ? AND state NOT IN ({placeholders})
            ORDER BY created_ts DESC, candidate_id ASC
            LIMIT 1
            """,
            (
                str(strategy_version),
                str(symbol),
                str(direction),
                now,
                *_TERMINAL_STATE_VALUES,
            ),
        ).fetchone()
        if row is None:
            return None
        record = _row_to_candidate(row)
        try:
            events = json.loads(record.source_events_json or "[]")
        except (TypeError, ValueError):
            events = []
        if not isinstance(events, list):
            events = []
        if str(event_id) not in [str(item) for item in events]:
            events.append(str(event_id))
        new_json = json.dumps(
            events, sort_keys=True, separators=(",", ":"), ensure_ascii=False
        )
        updated = replace(record, source_events_json=new_json, updated_ts=now)
        conn.execute(
            "UPDATE apc_candidates SET source_events_json = ?, updated_ts = ? "
            "WHERE candidate_id = ?",
            (new_json, now, record.candidate_id),
        )
    return updated


def recover_candidates_after_restart(
    now_ts: int,
    *,
    strategy_version: str,
    confirmation_entry_ttl_sec: int = 30,
) -> dict:
    """Restore live candidates after downtime and expire stale confirmation windows."""
    now = int(now_ts)
    ttl = int(confirmation_entry_ttl_sec)
    restored: list[APCCandidateRecord] = []
    expired: list[APCCandidateRecord] = []
    signal_expired: list[APCCandidateRecord] = []
    with db.connect() as conn:
        records = _select_active_candidates(
            conn, strategy_version=strategy_version
        )
        for record in records:
            updated = record
            if now > int(record.expires_ts):
                updated = replace(
                    record,
                    state=CandidateState.EXPIRED.value,
                    final_reject_reason="EXPIRED_DURING_DOWNTIME",
                    last_reject_reason="EXPIRED_DURING_DOWNTIME",
                    updated_ts=now,
                )
                expired.append(updated)
            elif (
                str(record.state)
                in (
                    CandidateState.SETUP_READY.value,
                    CandidateState.EXECUTION_PENDING.value,
                )
                and record.setup_confirmation_close_ts is not None
                and now > int(record.setup_confirmation_close_ts) + ttl
            ):
                updated = replace(
                    record,
                    state=CandidateState.SIGNAL_EXPIRED.value,
                    final_reject_reason="CONFIRMATION_TTL_EXPIRED_ON_RESTART",
                    last_reject_reason="CONFIRMATION_TTL_EXPIRED_ON_RESTART",
                    updated_ts=now,
                )
                signal_expired.append(updated)
            else:
                restored.append(updated)
            if updated is not record:
                conn.execute(
                    """
                    UPDATE apc_candidates
                    SET state = ?, final_reject_reason = ?, last_reject_reason = ?,
                        updated_ts = ?
                    WHERE candidate_id = ?
                    """,
                    (
                        updated.state,
                        updated.final_reject_reason,
                        updated.last_reject_reason,
                        updated.updated_ts,
                        record.candidate_id,
                    ),
                )
    return {
        "restored": restored,
        "expired": expired,
        "signal_expired": signal_expired,
    }


def _json_text(value: Any, default: str) -> str:
    if value is None:
        return default
    if isinstance(value, str):
        return value
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str
    )


def save_market_snapshot(
    snapshot_id: str,
    symbol: str = "",
    *,
    created_ts: Optional[int] = None,
    decision_ts_ms: Optional[int] = None,
    reference_exchange: Optional[str] = None,
    reference_symbol: Optional[str] = None,
    price_scale: Optional[Any] = None,
    last_candle_close_ts: Optional[int] = None,
    candles_count: int = 0,
    candles_json: Any = "[]",
    venue_quotes_json: Any = "{}",
    context_json: Any = "{}",
) -> str:
    """Store an immutable market snapshot idempotently (INSERT OR IGNORE)."""
    created = _now_ts() if created_ts is None else int(created_ts)
    decision_ms = (
        int(decision_ts_ms) if decision_ts_ms is not None else created * 1000
    )
    with db.connect() as conn:
        conn.execute(
            """
            INSERT OR IGNORE INTO apc_market_snapshots (
                snapshot_id, created_ts, decision_ts_ms, symbol,
                reference_exchange, reference_symbol, price_scale,
                last_candle_close_ts, candles_count, candles_json,
                venue_quotes_json, context_json
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                str(snapshot_id),
                created,
                decision_ms,
                str(symbol),
                reference_exchange,
                reference_symbol,
                _sql_real(price_scale),
                int(last_candle_close_ts) if last_candle_close_ts is not None else None,
                int(candles_count),
                _json_text(candles_json, "[]"),
                _json_text(venue_quotes_json, "{}"),
                _json_text(context_json, "{}"),
            ),
        )
    return str(snapshot_id)


def get_market_snapshot(snapshot_id: str) -> Optional[dict]:
    with db.connect() as conn:
        row = conn.execute(
            "SELECT * FROM apc_market_snapshots WHERE snapshot_id = ?",
            (str(snapshot_id),),
        ).fetchone()
    return dict(row) if row is not None else None


_ATTEMPT_FIELD_NAMES = (
    "candidate_id",
    "profile_id",
    "snapshot_id",
    "attempt_no",
    "attempt_ts_ms",
    "impulse_close_ts",
    "confirmation_close_ts",
    "pullback_k",
    "venue",
    "eligible",
    "selected",
    "reject_reason",
    "reliability_tier",
    "spread_bps",
    "abs_basis_pct",
    "quote_age_ms",
    "quote_skew_ms",
    "network_rtt_ms",
    "total_cost_bps",
    "friction_to_stop_ratio",
    "entry_price",
    "stop_price",
    "tp1_price",
    "tp2_price",
    "qty",
    "initial_risk_usd",
    "reference_exchange",
    "signed_basis_pct",
    "spread_pct_raw",
)


def save_execution_attempts(attempts: Sequence[Mapping[str, Any]]) -> int:
    if not attempts:
        return 0
    columns = ", ".join(_ATTEMPT_FIELD_NAMES)
    placeholders = ", ".join("?" for _ in _ATTEMPT_FIELD_NAMES)
    sql = f"INSERT INTO apc_execution_attempts ({columns}) VALUES ({placeholders})"
    inserted = 0
    with db.connect() as conn:
        for index, attempt in enumerate(attempts):
            if not isinstance(attempt, Mapping):
                continue
            values = []
            for name in _ATTEMPT_FIELD_NAMES:
                if name == "profile_id":
                    value: Any = attempt.get(name) or "BASELINE"
                elif name == "attempt_no":
                    value = attempt.get(name, index + 1)
                elif name == "attempt_ts_ms":
                    value = attempt.get(name, _now_ts() * 1000)
                elif name == "venue":
                    value = attempt.get(name, "")
                elif name == "eligible":
                    raw = attempt.get(name, 0)
                    value = int(bool(raw))
                elif name == "selected":
                    raw = attempt.get(name, 0)
                    value = int(bool(raw))
                else:
                    value = attempt.get(name)
                if name in ("eligible", "selected"):
                    values.append(value)
                else:
                    values.append(_sql_real(value))
            cursor = conn.execute(sql, values)
            if cursor.rowcount > 0:
                inserted += 1
    return inserted


def get_execution_attempts(candidate_id: str) -> list[dict]:
    with db.connect() as conn:
        rows = conn.execute(
            """
            SELECT * FROM apc_execution_attempts
            WHERE candidate_id = ?
            ORDER BY attempt_no ASC, id ASC
            """,
            (str(candidate_id),),
        ).fetchall()
    return [dict(row) for row in rows]


def _estimate_remaining_open_risk(
    trade: Mapping[str, Any],
    *,
    stop_slip_bps: float = 8.0,
    taker_fee_bps: Optional[float] = None,
) -> float:
    """Conservative remaining unprotected risk to current_sl net of realized PnL."""
    try:
        tick = Decimal(str(trade.get("tick_size") or "0"))
        if tick <= 0:
            tick = Decimal("0.01")
        entry_ticks = Decimal(int(trade.get("entry_ticks") or 0))
        current_sl = Decimal(
            int(trade.get("current_sl") or trade.get("stop_loss_ticks") or 0)
        )
        side = str(trade.get("side") or "").upper()
        if entry_ticks > 0 and current_sl > 0:
            if (side == "LONG" and current_sl >= entry_ticks) or (
                side == "SHORT" and current_sl <= entry_ticks
            ):
                return 0.0
        quantity = Decimal(str(trade.get("quantity") or 0))
        qty_step = Decimal(str(trade.get("qty_step") or 0))
        tp1 = int(trade.get("tp1_steps") or 0)
        tp2 = int(trade.get("tp2_steps") or 0)
        runner = int(trade.get("runner_steps") or 0)
        total = tp1 + tp2 + runner
        raw_remaining = trade.get("remaining_steps")
        remaining = int(raw_remaining) if raw_remaining is not None else total
        if remaining <= 0 and total <= 0:
            remaining = 1
            total = 1
        if remaining <= 0:
            remaining = total
        if qty_step <= 0:
            qty_step = quantity / Decimal(max(1, remaining))
        if entry_ticks <= 0 or current_sl <= 0 or qty_step <= 0:
            return max(0.0, float(trade.get("initial_risk_usd") or 0.0))
        qty = qty_step * Decimal(max(0, remaining))
        entry_price = entry_ticks * tick
        risk_per_unit = abs(entry_ticks - current_sl) * tick
        fee_bps = taker_fee_bps
        if fee_bps is None:
            fee_bps = trade.get("fee_bps_per_side")
        fee_bps = float(fee_bps if fee_bps is not None else 5.0)
        slip_bps = max(0.0, float(stop_slip_bps or 0.0))
        friction_dec = Decimal(
            str((max(0.0, fee_bps) + slip_bps) / 10000.0)
        )
        risk_usd = float(qty * (risk_per_unit + entry_price * friction_dec))
        realized_net = float(trade.get("realized_gross_pnl_usd") or 0.0) - float(
            trade.get("realized_commission_usd") or 0.0
        )
        return max(0.0, risk_usd - realized_net)
    except (ArithmeticError, TypeError, ValueError, AttributeError):
        return max(0.0, float(trade.get("initial_risk_usd") or 0.0))


def open_virtual_trade_atomic(
    signal_id: str,
    event_id: str,
    exchange: str,
    symbol: str,
    side: str,
    tick_size: str,
    entry_ticks: int,
    stop_loss_ticks: int,
    take_profit_ticks: int,
    signal_ts: int,
    entry_ts: int,
    planned_entry: float,
    actual_entry: float,
    stop_loss: float,
    take_profit: float,
    quantity: float,
    notional_usd: float,
    *,
    fee_bps_per_side: float = 5.0,
    initial_risk_usd: Optional[float] = None,
    status: str = "ACTIVE",
    mae_pct: float = 0.0,
    mfe_pct: float = 0.0,
    tp1_ticks: Optional[int] = None,
    be_stop_ticks: Optional[int] = None,
    tp1_price: Optional[float] = None,
    be_stop_price: Optional[float] = None,
    tp1_fraction: float = 0.6,
    strategy_version: str = APC_STRATEGY_VERSION,
    score: Optional[int] = None,
    grade: Optional[str] = None,
    stop_pct: Optional[float] = None,
    risk_pct: Optional[float] = None,
    pullback_candles: Optional[int] = None,
    exit_stage: str = "STAGE_0_INIT",
    current_sl: Optional[int] = None,
    sl_armed_ts: Optional[int] = None,
    sl_stage1: Optional[int] = None,
    be_trigger: Optional[int] = None,
    tp2: Optional[int] = None,
    qty_step: Optional[float] = None,
    tp1_steps: int = 0,
    tp2_steps: int = 0,
    runner_steps: int = 0,
    remaining_steps: Optional[int] = None,
    tp1_exit_price: Optional[float] = None,
    tp1_exit_ts: Optional[int] = None,
    tp2_exit_price: Optional[float] = None,
    tp2_exit_ts: Optional[int] = None,
    realized_gross_pnl_usd: float = 0.0,
    realized_commission_usd: float = 0.0,
    lot_split_degraded: bool = False,
    lot_step_distortion: bool = False,
    last_trail_candle_ts: Optional[int] = None,
    atr_ticks: Optional[int] = None,
    candidate_id: Optional[str] = None,
    profile_id: str = "BASELINE",
    impulse_close_ts: Optional[int] = None,
    confirmation_close_ts: Optional[int] = None,
    candidate_policy_version: Optional[str] = CANDIDATE_POLICY_VERSION,
    execution_policy_version: Optional[str] = EXECUTION_POLICY_VERSION,
    fill_model_version: Optional[str] = FILL_MODEL_VERSION,
    risk_model_version: Optional[str] = RISK_MODEL_VERSION,
    config_hash: Optional[str] = None,
    build_commit: Optional[str] = None,
    max_open_positions: Optional[int] = None,
    max_positions_per_asset: Optional[int] = None,
    day_start_ts: Optional[int] = None,
    max_daily_trades: Optional[int] = None,
    max_daily_loss_usd: Optional[float] = None,
    booked_daily_loss_usd: float = 0.0,
    stop_slip_bps: float = 8.0,
    taker_fee_bps: Optional[float] = None,
    entry_notified: int = 0,
    contract_spec_json: Optional[str] = None,
) -> dict:
    """Atomically validate portfolio invariants and register a virtual trade."""
    if initial_risk_usd is None:
        initial_risk_usd = abs(float(actual_entry) - float(stop_loss)) * float(quantity)
    if current_sl is None:
        current_sl = int(stop_loss_ticks)
    if sl_armed_ts is None:
        sl_armed_ts = int(entry_ts)
    if tp2 is None:
        tp2 = int(take_profit_ticks)
    if remaining_steps is None:
        remaining_steps = int(tp1_steps) + int(tp2_steps) + int(runner_steps)
    profile = str(profile_id or "BASELINE")
    symbol_text = str(symbol)
    with db.connect() as conn:
        conn.execute("BEGIN IMMEDIATE")
        try:
            reject_reason: Optional[str] = None
            if max_open_positions is not None:
                row = conn.execute(
                    "SELECT COUNT(*) FROM apc_virtual_trades "
                    "WHERE COALESCE(profile_id, 'BASELINE') = ? AND status = 'ACTIVE'",
                    (profile,),
                ).fetchone()
                if int(row[0]) >= int(max_open_positions):
                    reject_reason = "MAX_OPEN_POSITIONS"
            if reject_reason is None and max_positions_per_asset is not None:
                row = conn.execute(
                    "SELECT COUNT(*) FROM apc_virtual_trades "
                    "WHERE COALESCE(profile_id, 'BASELINE') = ? AND symbol = ? "
                    "AND status = 'ACTIVE'",
                    (profile, symbol_text),
                ).fetchone()
                if int(row[0]) >= int(max_positions_per_asset):
                    reject_reason = "MAX_ASSET_POSITIONS"
            if reject_reason is None and impulse_close_ts is not None:
                row = conn.execute(
                    "SELECT 1 FROM apc_virtual_trades "
                    "WHERE strategy_version = ? "
                    "AND COALESCE(profile_id, 'BASELINE') = ? "
                    "AND symbol = ? AND impulse_close_ts = ? LIMIT 1",
                    (
                        str(strategy_version),
                        profile,
                        symbol_text,
                        int(impulse_close_ts),
                    ),
                ).fetchone()
                if row is not None:
                    reject_reason = "DUPLICATE_IMPULSE_TRADE"
            if reject_reason is None and day_start_ts is not None:
                day_start = int(day_start_ts)
                day_end = day_start + 86400
                if max_daily_trades is not None:
                    row = conn.execute(
                        "SELECT COUNT(*) FROM apc_virtual_trades "
                        "WHERE COALESCE(profile_id, 'BASELINE') = ? "
                        "AND entry_ts >= ? AND entry_ts < ?",
                        (profile, day_start, day_end),
                    ).fetchone()
                    if int(row[0]) >= int(max_daily_trades):
                        reject_reason = "MAX_DAILY_TRADES"
                if reject_reason is None and max_daily_loss_usd is not None:
                    booked_loss = float(booked_daily_loss_usd or 0.0)
                    if day_start_ts is not None:
                        row = conn.execute(
                            "SELECT COALESCE(SUM(CASE WHEN net_pnl_usd < 0 "
                            "THEN -net_pnl_usd ELSE 0 END), 0) "
                            "FROM apc_virtual_trades "
                            "WHERE COALESCE(profile_id, 'BASELINE') = ? "
                            "AND status = 'CLOSED' "
                            "AND exit_ts >= ? AND exit_ts < ?",
                            (profile, day_start, day_end),
                        ).fetchone()
                        booked_loss = float(row[0] or 0.0)
                    active_rows = conn.execute(
                        "SELECT * FROM apc_virtual_trades "
                        "WHERE COALESCE(profile_id, 'BASELINE') = ? "
                        "AND status = 'ACTIVE'",
                        (profile,),
                    ).fetchall()
                    open_remaining_risk = sum(
                        _estimate_remaining_open_risk(
                            dict(active),
                            stop_slip_bps=stop_slip_bps,
                            taker_fee_bps=taker_fee_bps,
                        )
                        for active in active_rows
                    )
                    if (
                        booked_loss
                        + open_remaining_risk
                        + float(initial_risk_usd)
                        > float(max_daily_loss_usd)
                    ):
                        reject_reason = "DAILY_RISK_BUDGET_EXCEEDED"
            if reject_reason is not None:
                conn.execute("ROLLBACK")
                return {"opened": False, "reject_reason": reject_reason}
            cursor = conn.execute(
                """
                INSERT INTO apc_virtual_trades (
                    signal_id, event_id, exchange, symbol, side, tick_size,
                    entry_ticks, stop_loss_ticks, take_profit_ticks,
                    tp1_ticks, be_stop_ticks, tp1_price, be_stop_price, tp1_fraction,
                    signal_ts, entry_ts, planned_entry, actual_entry, stop_loss,
                    take_profit, quantity, notional_usd, fee_bps_per_side,
                    initial_risk_usd, mae_pct, mfe_pct, status,
                    strategy_version, score, grade, stop_pct, risk_pct,
                    pullback_candles, exit_stage, current_sl, sl_armed_ts, sl_stage1,
                    be_trigger, tp2, qty_step, tp1_steps, tp2_steps, runner_steps,
                    remaining_steps, tp1_exit_price, tp1_exit_ts, tp2_exit_price,
                    tp2_exit_ts, realized_gross_pnl_usd, realized_commission_usd,
                    lot_split_degraded, lot_step_distortion, last_trail_candle_ts,
                    atr_ticks,
                    candidate_id, profile_id, impulse_close_ts, confirmation_close_ts,
                    candidate_policy_version, execution_policy_version,
                    fill_model_version, risk_model_version, config_hash, build_commit,
                    entry_notified, contract_spec_json
                )
                VALUES (
                    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                    ?, ?, ?
                )
                """,
                (
                    str(signal_id),
                    str(event_id),
                    str(exchange),
                    symbol_text,
                    str(side),
                    str(tick_size),
                    int(entry_ticks),
                    int(stop_loss_ticks),
                    int(take_profit_ticks),
                    int(tp1_ticks) if tp1_ticks is not None else None,
                    int(be_stop_ticks) if be_stop_ticks is not None else None,
                    float(tp1_price) if tp1_price is not None else None,
                    float(be_stop_price) if be_stop_price is not None else None,
                    float(tp1_fraction),
                    int(signal_ts),
                    int(entry_ts),
                    float(planned_entry),
                    float(actual_entry),
                    float(stop_loss),
                    float(take_profit),
                    float(quantity),
                    float(notional_usd),
                    float(fee_bps_per_side),
                    float(initial_risk_usd),
                    float(mae_pct),
                    float(mfe_pct),
                    str(status),
                    str(strategy_version),
                    int(score) if score is not None else None,
                    grade,
                    float(stop_pct) if stop_pct is not None else None,
                    float(risk_pct) if risk_pct is not None else None,
                    int(pullback_candles) if pullback_candles is not None else None,
                    str(exit_stage),
                    int(current_sl),
                    int(sl_armed_ts),
                    int(sl_stage1) if sl_stage1 is not None else None,
                    int(be_trigger) if be_trigger is not None else None,
                    int(tp2),
                    float(qty_step) if qty_step is not None else None,
                    int(tp1_steps),
                    int(tp2_steps),
                    int(runner_steps),
                    int(remaining_steps),
                    float(tp1_exit_price) if tp1_exit_price is not None else None,
                    int(tp1_exit_ts) if tp1_exit_ts is not None else None,
                    float(tp2_exit_price) if tp2_exit_price is not None else None,
                    int(tp2_exit_ts) if tp2_exit_ts is not None else None,
                    float(realized_gross_pnl_usd),
                    float(realized_commission_usd),
                    int(bool(lot_split_degraded)),
                    int(bool(lot_step_distortion)),
                    int(last_trail_candle_ts) if last_trail_candle_ts is not None else None,
                    int(atr_ticks) if atr_ticks is not None else None,
                    candidate_id,
                    profile,
                    int(impulse_close_ts) if impulse_close_ts is not None else None,
                    int(confirmation_close_ts)
                    if confirmation_close_ts is not None
                    else None,
                    candidate_policy_version,
                    execution_policy_version,
                    fill_model_version,
                    risk_model_version,
                    config_hash,
                    build_commit,
                    int(bool(entry_notified)),
                    contract_spec_json,
                ),
            )
            conn.execute("COMMIT")
            return {
                "opened": True,
                "trade_id": int(cursor.lastrowid),
                "reject_reason": None,
            }
        except sqlite3.IntegrityError:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            return {"opened": False, "reject_reason": "DUPLICATE_IMPULSE_TRADE"}
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise


def get_execution_attempt_summary(
    candidate_id: str,
    *,
    db_path: Optional[str] = None,
) -> dict[str, Any]:
    """Separate structural setup, retry rounds, venue attempts and unique venues (#111)."""
    cid = str(candidate_id or "").strip()
    if not cid:
        return {
            "candidate_id": cid,
            "STRUCTURAL_SETUP_COUNT": 0,
            "EXECUTION_RETRY_ROUND_COUNT": 0,
            "VENUE_ATTEMPT_COUNT": 0,
            "UNIQUE_EXECUTION_VENUES": 0,
            "venues": [],
            "min_attempt_ts_ms": None,
            "max_attempt_ts_ms": None,
            "confirmation_close_ts": None,
            "max_elapsed_from_confirmation_ms": None,
        }
    with db.connect(db_path) as conn:
        rows = conn.execute(
            """
            SELECT attempt_no, attempt_ts_ms, confirmation_close_ts, venue
            FROM apc_execution_attempts
            WHERE candidate_id = ?
            ORDER BY attempt_ts_ms ASC, id ASC
            """,
            (cid,),
        ).fetchall()
    if not rows:
        return {
            "candidate_id": cid,
            "STRUCTURAL_SETUP_COUNT": 0,
            "EXECUTION_RETRY_ROUND_COUNT": 0,
            "VENUE_ATTEMPT_COUNT": 0,
            "UNIQUE_EXECUTION_VENUES": 0,
            "venues": [],
            "min_attempt_ts_ms": None,
            "max_attempt_ts_ms": None,
            "confirmation_close_ts": None,
            "max_elapsed_from_confirmation_ms": None,
        }
    rounds = {int(r["attempt_no"]) for r in rows}
    venues = sorted({str(r["venue"]).lower() for r in rows if r["venue"]})
    ts_list = [int(r["attempt_ts_ms"]) for r in rows if r["attempt_ts_ms"] is not None]
    conf_ts = next((int(r["confirmation_close_ts"]) for r in rows if r["confirmation_close_ts"] is not None), None)
    max_elapsed = (
        max(ts_list) - (conf_ts * 1000) if (ts_list and conf_ts is not None) else None
    )
    return {
        "candidate_id": cid,
        "STRUCTURAL_SETUP_COUNT": 1,
        "EXECUTION_RETRY_ROUND_COUNT": len(rounds),
        "VENUE_ATTEMPT_COUNT": len(rows),
        "UNIQUE_EXECUTION_VENUES": len(venues),
        "venues": venues,
        "min_attempt_ts_ms": min(ts_list) if ts_list else None,
        "max_attempt_ts_ms": max(ts_list) if ts_list else None,
        "confirmation_close_ts": conf_ts,
        "max_elapsed_from_confirmation_ms": max_elapsed,
    }


# ---------------------------------------------------------------------------
# APC v1.2.4 observability analytics (Step 3.1; commands wired in Step 3.2)
# ---------------------------------------------------------------------------

_FUNNEL_STAGE_COUNTERS = (
    ("impulse_close_seen", "impulse_close_seen"),
    ("atr_pass", "atr_pass"),
    ("rvol_pass", "rvol_pass"),
    ("impulse_atr_pass", "impulse_atr_pass"),
    ("body_ratio_pass", "body_ratio_pass"),
    ("breakout_pass", "breakout_pass"),
    ("pullback_pass", "pullback_pass"),
    ("confirmation_pass", "confirmation_pass"),
    ("structural_setup", "structural_setups"),
    ("spread_pass", "spread_pass"),
    ("basis_pass", "basis_pass"),
    ("friction_pass", "friction_pass"),
    ("target_pass", "target_pass"),
    ("score_pass", "score_pass"),
    ("context_pass", "context_pass"),
    ("risk_pass", "risk_pass"),
    ("executable_signal", "executable_signals"),
    ("trade_opened", "opened_trades"),
)
_NEARMISS_GROUP_PRIORITY = {
    "RISK": 9,
    "CONTEXT": 8,
    "ECONOMICS": 7,
    "EXECUTION": 6,
    "CONFIRMATION": 5,
    "PULLBACK": 4,
    "IMPULSE": 3,
    "EVENT": 2,
    "DATA": 1,
}
_TECHNICAL_API_REASONS = {
    "EXCHANGE_HTTP_ERROR",
    "MISSING_BID_ASK",
    "REFERENCE_CONTINUITY_BROKEN",
    "REFERENCE_UNAVAILABLE",
}
_TECHNICAL_MAPPING_REASONS = {
    "INVALID_SYMBOL_MAPPING",
    "INVALID_PRICE_SCALE",
    "SYMBOL_NOT_FOUND",
    "MISSING_CONTRACT_SPEC",
}
_QUOTE_TECH_REASONS = {
    "STALE_REFERENCE_QUOTE",
    "STALE_EXECUTION_QUOTE",
    "QUOTE_TIME_SKEW",
    "INVALID_REFERENCE_QUOTE",
    "INVALID_EXECUTION_QUOTE",
    "EXCHANGE_HTTP_ERROR",
    "MISSING_BID_ASK",
    "REFERENCE_UNAVAILABLE",
    "REFERENCE_CONTINUITY_BROKEN",
    "INVALID_SYMBOL_MAPPING",
    "INVALID_PRICE_SCALE",
    "SYMBOL_NOT_FOUND",
    "MISSING_CONTRACT_SPEC",
}


def _parse_json_any(raw: Any, default: Any) -> Any:
    if raw is None:
        return default
    if isinstance(raw, (dict, list)):
        return raw
    try:
        return json.loads(str(raw))
    except (TypeError, ValueError):
        return default


def _percentile_sorted(values: Sequence[float], pct: float) -> Optional[float]:
    if not values:
        return None
    ordered = sorted(float(v) for v in values)
    if len(ordered) == 1:
        return ordered[0]
    rank = (len(ordered) - 1) * float(pct) / 100.0
    lower = int(rank)
    upper = min(len(ordered) - 1, lower + 1)
    if lower == upper:
        return ordered[lower]
    return ordered[lower] + (ordered[upper] - ordered[lower]) * (rank - lower)


def _explain_symbol(raw: Any) -> str:
    text = str(raw or "").strip().upper()
    text = text.replace("CMT_", "")
    cleaned = "".join(ch for ch in text if ch.isalnum())
    if not cleaned:
        return ""
    if cleaned.endswith(("USDT", "USDC", "USD")):
        return cleaned
    return f"{cleaned}USDT"


def _has_raw_stage_flag_violation(raw_flags: Mapping[str, Any]) -> bool:
    """Return True if a later funnel stage is True while an earlier stage is False."""
    seen_false = False
    for stage_key, _label in _FUNNEL_STAGE_COUNTERS:
        val = bool(raw_flags.get(stage_key))
        if val and seen_false:
            return True
        if not val:
            seen_false = True
    return False


def get_apc_funnel(
    *,
    since_ts: Optional[int] = None,
    until_ts: Optional[int] = None,
    strategy_version: Optional[str] = APC_STRATEGY_VERSION,
) -> dict[str, Any]:
    """Count monotone unique-candidate funnel stages and separate window activity."""
    since = int(since_ts) if since_ts is not None else None
    until = int(until_ts) if until_ts is not None else None
    version = _normalize_strategy_version(strategy_version)
    with db.connect() as conn:
        event_filters: list[str] = []
        event_params: list[Any] = []
        if since is not None:
            event_filters.append("event_ts >= ?")
            event_params.append(since)
        if until is not None:
            event_filters.append("event_ts < ?")
            event_params.append(until)
        event_where = (" WHERE " + " AND ".join(event_filters)) if event_filters else ""
        event_row = conn.execute(
            "SELECT COUNT(*) AS cnt, COUNT(DISTINCT symbol) AS symbols "
            "FROM apc_market_events" + event_where,
            tuple(event_params),
        ).fetchone()
        cand_filters: list[str] = []
        cand_params: list[Any] = []
        if version is not None:
            cand_filters.append("strategy_version = ?")
            cand_params.append(version)
        if since is not None:
            cand_filters.append("created_ts >= ?")
            cand_params.append(since)
        if until is not None:
            cand_filters.append("created_ts < ?")
            cand_params.append(until)
        cand_where = (" WHERE " + " AND ".join(cand_filters)) if cand_filters else ""
        candidate_rows = conn.execute(
            "SELECT state, stage_flags_json, hypotheses_evaluated_count, "
            "missed_confirmation_count, api_error_count, mapping_error_count "
            "FROM apc_candidates" + cand_where,
            tuple(cand_params),
        ).fetchall()

        eval_filters: list[str] = []
        eval_params: list[Any] = []
        if version is not None:
            eval_filters.append("strategy_version = ?")
            eval_params.append(version)
        if since is not None:
            eval_filters.append("eval_ts >= ?")
            eval_params.append(since)
        if until is not None:
            eval_filters.append("eval_ts < ?")
            eval_params.append(until)
        eval_where = (" WHERE " + " AND ".join(eval_filters)) if eval_filters else ""
        eval_rows = conn.execute(
            "SELECT checks_json, economic_feasibility, config_hash "
            "FROM apc_evaluations" + eval_where,
            tuple(eval_params),
        ).fetchall()
        total_evaluations = len(eval_rows)

        attempt_filters: list[str] = []
        attempt_params: list[Any] = []
        if version is not None:
            attempt_filters.append(
                "EXISTS (SELECT 1 FROM apc_candidates c "
                "WHERE c.candidate_id = a.candidate_id AND c.strategy_version = ?)"
            )
            attempt_params.append(version)
        if since is not None:
            attempt_filters.append("a.attempt_ts_ms >= ?")
            attempt_params.append(since * 1000)
        if until is not None:
            attempt_filters.append("a.attempt_ts_ms < ?")
            attempt_params.append(until * 1000)
        attempt_where = (
            (" WHERE " + " AND ".join(attempt_filters)) if attempt_filters else ""
        )
        execution_attempts = int(
            conn.execute(
                "SELECT COUNT(*) FROM apc_execution_attempts a" + attempt_where,
                tuple(attempt_params),
            ).fetchone()[0]
        )

        trade_filters: list[str] = []
        trade_params: list[Any] = []
        if version is not None:
            trade_filters.append("strategy_version = ?")
            trade_params.append(version)
        if since is not None:
            trade_filters.append("entry_ts >= ?")
            trade_params.append(since)
        if until is not None:
            trade_filters.append("entry_ts < ?")
            trade_params.append(until)
        trade_where = (
            (" WHERE " + " AND ".join(trade_filters)) if trade_filters else ""
        )
        opened_trades = int(
            conn.execute(
                "SELECT COUNT(*) FROM apc_virtual_trades" + trade_where,
                tuple(trade_params),
            ).fetchone()[0]
        )

    from .diagnostics import (
        CHECK_FAIL,
        CHECK_INSUFFICIENT_DATA,
        CHECK_NOT_EVALUATED,
        CHECK_PASS,
        apply_stage_prefix,
        validate_funnel_monotonic,
    )

    stage_counts = {label: 0 for _, label in _FUNNEL_STAGE_COUNTERS}
    active_candidates = 0
    expired_candidates = 0
    signal_expired_candidates = 0
    hypotheses_evaluated = 0
    missed_confirmation_windows = 0
    api_errors = 0
    mapping_errors = 0
    raw_stage_flag_violations = 0
    for row in candidate_rows:
        state = str(row["state"] or "")
        if state not in _TERMINAL_STATE_VALUES:
            active_candidates += 1
        if state == "EXPIRED":
            expired_candidates += 1
        elif state == "SIGNAL_EXPIRED":
            signal_expired_candidates += 1
        raw_flags = _parse_json_any(row["stage_flags_json"], {})
        if isinstance(raw_flags, Mapping):
            if _has_raw_stage_flag_violation(raw_flags):
                raw_stage_flag_violations += 1
            # Enforce prefix monotonicity on every candidate to prevent Frankenstein counts.
            flags = apply_stage_prefix(raw_flags)
            for stage_key, label in _FUNNEL_STAGE_COUNTERS:
                if bool(flags.get(stage_key)):
                    stage_counts[label] += 1
        hypotheses_evaluated += int(row["hypotheses_evaluated_count"] or 0)
        missed_confirmation_windows += int(row["missed_confirmation_count"] or 0)
        api_errors += int(row["api_error_count"] or 0)
        mapping_errors += int(row["mapping_error_count"] or 0)

    sequential_order = ("registered_candidates",) + tuple(
        label for _, label in _FUNNEL_STAGE_COUNTERS
    )
    sequential_funnel = {
        "registered_candidates": len(candidate_rows),
        **stage_counts,
    }
    validate_funnel_monotonic(sequential_funnel, sequential_order)

    independent_raw: dict[str, dict[str, int]] = {}
    no_feasible_stop_interval_count = 0
    config_hashes_set: set[str] = set()
    for erow in eval_rows:
        ch = erow["config_hash"]
        if ch:
            config_hashes_set.add(str(ch))
        if erow["economic_feasibility"] is not None and int(erow["economic_feasibility"]) == 0:
            no_feasible_stop_interval_count += 1
        checks = _parse_json_any(erow["checks_json"], {})
        items = checks.get("items") if isinstance(checks, Mapping) else None
        if not isinstance(items, Mapping):
            continue
        for check_key, check_val in items.items():
            if not isinstance(check_val, Mapping):
                continue
            bucket = independent_raw.setdefault(
                str(check_key),
                {
                    "pass": 0,
                    "fail": 0,
                    "insufficient_data": 0,
                    "not_evaluated": 0,
                },
            )
            st = str(check_val.get("status") or CHECK_NOT_EVALUATED)
            if st == CHECK_PASS:
                bucket["pass"] += 1
            elif st == CHECK_FAIL:
                bucket["fail"] += 1
            elif st == CHECK_INSUFFICIENT_DATA:
                bucket["insufficient_data"] += 1
            else:
                bucket["not_evaluated"] += 1

    independent_check_stats: dict[str, dict[str, Any]] = {}
    for check_key in sorted(independent_raw.keys()):
        bucket = independent_raw[check_key]
        evaluated = bucket["pass"] + bucket["fail"]
        independent_check_stats[check_key] = {
            "evaluated": evaluated,
            "pass": bucket["pass"],
            "fail": bucket["fail"],
            "insufficient_data": bucket["insufficient_data"],
            "not_evaluated": bucket["not_evaluated"],
            "pass_rate_pct": (
                round(bucket["pass"] / evaluated * 100.0, 2)
                if evaluated > 0
                else None
            ),
        }
    config_hashes = sorted(config_hashes_set)

    return {
        "market_events": int(event_row["cnt"] or 0),
        "unique_symbols": int(event_row["symbols"] or 0),
        "registered_candidates": len(candidate_rows),
        **stage_counts,
        "sequential_funnel": sequential_funnel,
        "independent_check_stats": independent_check_stats,
        "no_feasible_stop_interval_count": no_feasible_stop_interval_count,
        "config_hashes": config_hashes,
        "mixed_config_warning": len(config_hashes) > 1,
        "active_candidates": active_candidates,
        "hypotheses_evaluated": hypotheses_evaluated,
        "total_evaluations": total_evaluations,
        "execution_attempts": execution_attempts,
        "opened_virtual_trades": opened_trades,
        "expired_candidates": expired_candidates,
        "signal_expired_candidates": signal_expired_candidates,
        "missed_confirmation_windows": missed_confirmation_windows,
        "api_errors": api_errors,
        "mapping_errors": mapping_errors,
        "raw_stage_flag_violations": raw_stage_flag_violations,
    }


def get_apc_funnel_cohort(
    *,
    start_ts: int,
    end_ts: int,
    strategy_version: Optional[str] = APC_STRATEGY_VERSION,
) -> dict[str, Any]:
    """Cohort funnel strictly for candidates with created_ts in [start_ts, end_ts).

    Separates cohort outcomes from carry-over candidates created before start_ts
    that had activity inside [start_ts, end_ts) so conversion rates never divide
    cross-cohort flows.
    """
    start = int(start_ts)
    end = int(end_ts)
    version = _normalize_strategy_version(strategy_version)

    from .diagnostics import apply_stage_prefix, validate_funnel_monotonic

    with db.connect() as conn:
        cand_filters = ["created_ts >= ?", "created_ts < ?"]
        cand_params: list[Any] = [start, end]
        if version is not None:
            cand_filters.append("strategy_version = ?")
            cand_params.append(version)
        cohort_rows = conn.execute(
            "SELECT candidate_id, state, stage_flags_json, hypotheses_evaluated_count, "
            "execution_attempts, missed_confirmation_count, api_error_count, mapping_error_count "
            "FROM apc_candidates WHERE " + " AND ".join(cand_filters),
            tuple(cand_params),
        ).fetchall()
        cohort_ids = [str(r["candidate_id"]) for r in cohort_rows]

        cohort_trades = 0
        cohort_attempts = 0
        cohort_venues: set[str] = set()
        ver_clause_c = " AND c.strategy_version = ?" if version is not None else ""
        ver_param = [version] if version is not None else []
        if cohort_ids:
            trade_sql = (
                "SELECT COUNT(DISTINCT t.candidate_id) "
                "FROM apc_virtual_trades t "
                "JOIN apc_candidates c ON c.candidate_id = t.candidate_id "
                "WHERE c.created_ts >= ? AND c.created_ts < ?" + ver_clause_c
            )
            trade_params: list[Any] = [start, end, *ver_param]
            if version is not None:
                trade_sql += " AND t.strategy_version = ?"
                trade_params.append(version)
            cohort_trades = int(conn.execute(trade_sql, tuple(trade_params)).fetchone()[0])

            att_rows = conn.execute(
                "SELECT a.venue FROM apc_execution_attempts a "
                "JOIN apc_candidates c ON c.candidate_id = a.candidate_id "
                "WHERE c.created_ts >= ? AND c.created_ts < ?" + ver_clause_c,
                tuple([start, end, *ver_param]),
            ).fetchall()
            cohort_attempts = len(att_rows)
            for ar in att_rows:
                if ar["venue"]:
                    cohort_venues.add(str(ar["venue"]).lower())

        # Carry-over candidates created BEFORE start_ts that remained active or
        # produced evaluations/attempts/trades inside [start, end).
        carryover_ids: set[str] = set()
        for row in conn.execute(
            "SELECT c.candidate_id FROM apc_candidates c "
            "WHERE c.created_ts < ? AND ("
            "  (c.updated_ts >= ? AND c.updated_ts < ?) OR c.state NOT IN ("
            + ", ".join("?" for _ in _TERMINAL_STATE_VALUES)
            + ")"
            ")"
            + ver_clause_c,
            tuple([start, start, end, *_TERMINAL_STATE_VALUES, *ver_param]),
        ).fetchall():
            carryover_ids.add(str(row["candidate_id"]))
        for row in conn.execute(
            "SELECT DISTINCT e.candidate_id FROM apc_evaluations e "
            "JOIN apc_candidates c ON c.candidate_id = e.candidate_id "
            "WHERE c.created_ts < ? AND e.eval_ts >= ? AND e.eval_ts < ?" + ver_clause_c,
            tuple([start, start, end, *ver_param]),
        ).fetchall():
            if row["candidate_id"]:
                carryover_ids.add(str(row["candidate_id"]))
        for row in conn.execute(
            "SELECT DISTINCT a.candidate_id FROM apc_execution_attempts a "
            "JOIN apc_candidates c ON c.candidate_id = a.candidate_id "
            "WHERE c.created_ts < ? AND a.attempt_ts_ms >= ? AND a.attempt_ts_ms < ?"
            + ver_clause_c,
            tuple([start, start * 1000, end * 1000, *ver_param]),
        ).fetchall():
            if row["candidate_id"]:
                carryover_ids.add(str(row["candidate_id"]))

        window_trade_sql = (
            "SELECT candidate_id FROM apc_virtual_trades WHERE entry_ts >= ? AND entry_ts < ?"
        )
        window_trade_params: list[Any] = [start, end]
        if version is not None:
            window_trade_sql += " AND strategy_version = ?"
            window_trade_params.append(version)
        window_trade_rows = conn.execute(
            window_trade_sql, tuple(window_trade_params)
        ).fetchall()
        cohort_id_set = set(cohort_ids)
        window_opened_total = len(window_trade_rows)
        window_opened_from_carryover = sum(
            1
            for r in window_trade_rows
            if r["candidate_id"] is None or str(r["candidate_id"]) not in cohort_id_set
        )
        for r in window_trade_rows:
            cid = r["candidate_id"]
            if cid is not None and str(cid) not in cohort_id_set:
                carryover_ids.add(str(cid))

    stage_counts = {label: 0 for _, label in _FUNNEL_STAGE_COUNTERS}
    unfinished = 0
    rejected = 0
    expired = 0
    signal_expired = 0
    signals = 0
    hypotheses_evaluated = 0
    raw_violations = 0
    for row in cohort_rows:
        state = str(row["state"] or "")
        if state not in _TERMINAL_STATE_VALUES:
            unfinished += 1
        elif state == "REJECTED":
            rejected += 1
        elif state == "EXPIRED":
            expired += 1
        elif state == "SIGNAL_EXPIRED":
            signal_expired += 1
        elif state == "SIGNAL":
            signals += 1
        hypotheses_evaluated += int(row["hypotheses_evaluated_count"] or 0)
        raw_flags = _parse_json_any(row["stage_flags_json"], {})
        if isinstance(raw_flags, Mapping):
            if _has_raw_stage_flag_violation(raw_flags):
                raw_violations += 1
            flags = apply_stage_prefix(raw_flags)
            for stage_key, label in _FUNNEL_STAGE_COUNTERS:
                if bool(flags.get(stage_key)):
                    stage_counts[label] += 1

    sequential_order = ("cohort_candidates",) + tuple(
        label for _, label in _FUNNEL_STAGE_COUNTERS
    )
    sequential_funnel = {"cohort_candidates": len(cohort_rows), **stage_counts}
    validate_funnel_monotonic(sequential_funnel, sequential_order)
    cohort_n = len(cohort_rows)
    # Count trades opened from cohort (from virtual_trades or opened_trades stage)
    opened_from_cohort = max(cohort_trades, int(stage_counts.get("opened_trades", 0)))
    conversion_rate = (
        round(opened_from_cohort / cohort_n, 6) if cohort_n > 0 else None
    )

    return {
        "window_start_ts": start,
        "window_end_ts": end,
        "cohort_candidates": cohort_n,
        "unfinished_candidates": unfinished,
        "rejected_candidates": rejected,
        "expired_candidates": expired,
        "signal_expired_candidates": signal_expired,
        "signal_candidates": signals,
        "opened_trades_from_cohort": opened_from_cohort,
        "cohort_conversion_rate": conversion_rate,
        "cohort_hypotheses_evaluated": hypotheses_evaluated,
        "cohort_execution_attempts": cohort_attempts,
        "cohort_venues_attempted": sorted(cohort_venues),
        "sequential_funnel": sequential_funnel,
        "raw_stage_flag_violations": raw_violations,
        "carryover_candidates_active_in_window": len(carryover_ids),
        "window_opened_trades_total": window_opened_total,
        "window_opened_trades_from_carryover": window_opened_from_carryover,
    }


def get_apc_desync_stats(
    *,
    since_ts: Optional[int] = None,
    strategy_version: Optional[str] = APC_STRATEGY_VERSION,
) -> dict[str, Any]:
    """Cross-exchange signed/abs basis statistics with attempt/eval dedup."""
    since = int(since_ts) if since_ts is not None else None
    version = _normalize_strategy_version(strategy_version)
    samples: list[dict[str, Any]] = []
    seen_keys: set[tuple[Any, ...]] = set()
    with db.connect() as conn:
        attempt_filters: list[str] = []
        attempt_params: list[Any] = []
        if version is not None:
            attempt_filters.append(
                "EXISTS (SELECT 1 FROM apc_candidates c "
                "WHERE c.candidate_id = a.candidate_id AND c.strategy_version = ?)"
            )
            attempt_params.append(version)
        if since is not None:
            attempt_filters.append("a.attempt_ts_ms >= ?")
            attempt_params.append(since * 1000)
        attempt_where = (
            (" WHERE " + " AND ".join(attempt_filters)) if attempt_filters else ""
        )
        attempt_rows = conn.execute(
            "SELECT a.* FROM apc_execution_attempts a"
            + attempt_where
            + " ORDER BY a.id ASC",
            tuple(attempt_params),
        ).fetchall()
        for row in attempt_rows:
            item = dict(row)
            key = None
            if item.get("candidate_id") is not None:
                key = (
                    "attempt",
                    str(item["candidate_id"]),
                    item.get("attempt_no"),
                    str(item.get("venue") or ""),
                )
                if key in seen_keys:
                    continue
                seen_keys.add(key)
            item["_source"] = "attempt"
            samples.append(item)

        eval_filters: list[str] = []
        eval_params: list[Any] = []
        if version is not None:
            eval_filters.append("strategy_version = ?")
            eval_params.append(version)
        if since is not None:
            eval_filters.append("eval_ts >= ?")
            eval_params.append(since)
        eval_where = (" WHERE " + " AND ".join(eval_filters)) if eval_filters else ""
        eval_rows = conn.execute(
            "SELECT * FROM apc_evaluations"
            + eval_where
            + " ORDER BY id ASC",
            tuple(eval_params),
        ).fetchall()
        for row in eval_rows:
            item = dict(row)
            key = None
            if (
                item.get("candidate_id") is not None
                and item.get("execution_attempt_no") is not None
                and item.get("exchange")
            ):
                key = (
                    "attempt",
                    str(item["candidate_id"]),
                    item["execution_attempt_no"],
                    str(item["exchange"]),
                )
            if key is not None:
                if key in seen_keys:
                    continue
                seen_keys.add(key)
            item["venue"] = item.get("exchange")
            item["abs_basis_pct"] = item.get("abs_basis_pct")
            item["_source"] = "evaluation"
            # Only supplement evaluations that actually carry basis data.
            if (
                item.get("signed_basis_pct") is None
                and item.get("abs_basis_pct") is None
            ):
                continue
            samples.append(item)

    grouped: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for item in samples:
        reference = str(item.get("reference_exchange") or "unknown").strip().lower()
        execution = str(item.get("venue") or item.get("exchange") or "unknown").strip().lower()
        grouped.setdefault((reference, execution), []).append(item)

    pairs: list[dict[str, Any]] = []
    by_pair: dict[str, dict[str, Any]] = {}
    for (reference, execution), rows in sorted(grouped.items()):
        signed_values: list[float] = []
        abs_values: list[float] = []
        stale_ref = 0
        stale_exec = 0
        time_skew = 0
        invalid_mapping = 0
        for row in rows:
            signed = row.get("signed_basis_pct")
            abs_val = row.get("abs_basis_pct")
            if signed is not None and not isinstance(signed, bool):
                try:
                    signed_float = float(signed)
                except (TypeError, ValueError):
                    signed_float = None
                if signed_float is not None and math.isfinite(signed_float):
                    signed_values.append(signed_float)
                    abs_values.append(abs(signed_float))
            elif abs_val is not None and not isinstance(abs_val, bool):
                try:
                    abs_float = abs(float(abs_val))
                except (TypeError, ValueError):
                    abs_float = None
                if abs_float is not None and math.isfinite(abs_float):
                    abs_values.append(abs_float)
            reasons = {
                str(row.get("reject_reason") or ""),
                str(row.get("rejection_reason") or ""),
                str(row.get("primary_engine_reason") or ""),
            }
            reasons.discard("")
            if "STALE_REFERENCE_QUOTE" in reasons:
                stale_ref += 1
            if "STALE_EXECUTION_QUOTE" in reasons:
                stale_exec += 1
            if "QUOTE_TIME_SKEW" in reasons:
                time_skew += 1
            if reasons & {
                "INVALID_SYMBOL_MAPPING",
                "INVALID_PRICE_SCALE",
                "SYMBOL_NOT_FOUND",
                "MISSING_CONTRACT_SPEC",
            }:
                invalid_mapping += 1
        sample_count = len(rows)
        abs_sorted = sorted(abs_values)

        def _pct_over(threshold: float) -> Optional[float]:
            if not abs_sorted:
                return None
            return round(
                sum(1 for value in abs_sorted if value > threshold)
                / len(abs_sorted)
                * 100.0,
                4,
            )

        stats = {
            "reference_exchange": reference,
            "execution_exchange": execution,
            "samples": sample_count,
            "median_signed_basis_pct": (
                round(float(statistics.median(signed_values)), 6)
                if signed_values
                else None
            ),
            "median_abs_basis_pct": (
                round(float(statistics.median(abs_sorted)), 6)
                if abs_sorted
                else None
            ),
            "p90_abs_basis_pct": (
                round(float(_percentile_sorted(abs_sorted, 90.0)), 6)
                if abs_sorted
                else None
            ),
            "p95_abs_basis_pct": (
                round(float(_percentile_sorted(abs_sorted, 95.0)), 6)
                if abs_sorted
                else None
            ),
            "max_abs_basis_pct": (
                round(float(abs_sorted[-1]), 6) if abs_sorted else None
            ),
            "pct_gt_008": _pct_over(0.08),
            "pct_gt_012": _pct_over(0.12),
            "pct_gt_020": _pct_over(0.20),
            "stale_ref_quotes": stale_ref,
            "stale_exec_quotes": stale_exec,
            "time_skew_count": time_skew,
            "invalid_mapping_or_scale": invalid_mapping,
        }
        pairs.append(stats)
        by_pair[f"{reference}->{execution}"] = stats

    result: dict[str, Any] = {
        "pairs": pairs,
        "by_pair": by_pair,
        "total_samples": sum(pair["samples"] for pair in pairs),
    }
    for pair_key, pair_stats in by_pair.items():
        result[pair_key] = pair_stats
    return result


def get_apc_nearmiss(
    *,
    since_ts: Optional[int] = None,
    limit: int = 15,
    strategy_version: Optional[str] = APC_STRATEGY_VERSION,
    tier: Optional[str] = None,
) -> list[dict[str, Any]]:
    """Find REJECTED evaluations missing exactly one atomic check, tiered by completeness."""
    from .diagnostics import (
        NEARMISS_DATA_INCOMPLETE,
        NEARMISS_PARTIAL,
        NEARMISS_TRUE,
        classify_nearmiss_tier,
    )

    since = int(since_ts) if since_ts is not None else None
    version = _normalize_strategy_version(strategy_version)
    limit = max(1, int(limit))
    tier_filter = str(tier).strip().upper() if tier is not None else None
    tier_rank = {
        NEARMISS_TRUE: 3,
        NEARMISS_PARTIAL: 2,
        NEARMISS_DATA_INCOMPLETE: 1,
    }
    filters = ["e.status = 'REJECTED'", "e.failed_checks_count = 1"]
    params: list[Any] = []
    if since is not None:
        filters.append("e.eval_ts >= ?")
        params.append(since)
    if version is not None:
        filters.append("e.strategy_version = ?")
        params.append(version)
    where = " WHERE " + " AND ".join(filters)
    with db.connect() as conn:
        rows = conn.execute(
            "SELECT e.*, c.stage_flags_json AS candidate_stage_flags_json "
            "FROM apc_evaluations e "
            "LEFT JOIN apc_candidates c ON c.candidate_id = e.candidate_id"
            + where,
            tuple(params),
        ).fetchall()
    results: list[dict[str, Any]] = []
    for row in rows:
        item = dict(row)
        checks = _parse_json_any(item.get("checks_json"), {})
        items = checks.get("items") if isinstance(checks, Mapping) else None
        if not isinstance(items, Mapping):
            items = checks if isinstance(checks, Mapping) else {}
        failed = [
            (str(key), value)
            for key, value in items.items()
            if isinstance(value, Mapping) and value.get("status") == "FAIL"
        ]
        if len(failed) != 1:
            continue
        check_key, check = failed[0]
        group = str(check.get("group") or "")
        nm_info = classify_nearmiss_tier(checks)
        nm_tier = nm_info["nearmiss_tier"] or NEARMISS_PARTIAL
        if tier_filter is not None and nm_tier != tier_filter:
            continue
        stage_flags = _parse_json_any(item.get("candidate_stage_flags_json"), {})
        stage_progress = -1
        if isinstance(stage_flags, Mapping):
            for index, key in enumerate(
                (
                    "impulse_close_seen",
                    "atr_pass",
                    "rvol_pass",
                    "impulse_atr_pass",
                    "body_ratio_pass",
                    "breakout_pass",
                    "pullback_pass",
                    "confirmation_pass",
                    "structural_setup",
                    "spread_pass",
                    "basis_pass",
                    "friction_pass",
                    "target_pass",
                    "score_pass",
                    "context_pass",
                    "risk_pass",
                    "executable_signal",
                    "trade_opened",
                )
            ):
                if bool(stage_flags.get(key)):
                    stage_progress = index
        results.append(
            {
                "id": item.get("id"),
                "event_id": item.get("event_id"),
                "candidate_id": item.get("candidate_id"),
                "symbol": item.get("symbol"),
                "exchange": item.get("exchange"),
                "execution_exchange": item.get("exchange"),
                "reference_exchange": item.get("reference_exchange"),
                "exchanges": {
                    "reference_exchange": item.get("reference_exchange"),
                    "execution_exchange": item.get("exchange"),
                },
                "eval_ts": item.get("eval_ts"),
                "time": item.get("eval_ts"),
                "stage": group,
                "group": group,
                "check_key": check_key,
                "value": check.get("value"),
                "threshold": check.get("threshold"),
                "reason": check.get("reason") or item.get("rejection_reason"),
                "score": item.get("score"),
                "structural_signal": bool(item.get("structural_signal")),
                "executable_signal": bool(item.get("executable_signal")),
                "all_reject_reasons": _parse_json_any(
                    item.get("all_reject_reasons_json"), []
                ),
                "nearmiss_tier": nm_tier,
                "nearmiss_scope": nm_info["nearmiss_scope"],
                "unverified_checks": nm_info["unverified_checks"],
                "_tier_rank": tier_rank.get(nm_tier, 0),
                "_stage_progress": stage_progress,
                "_group_priority": _NEARMISS_GROUP_PRIORITY.get(group, 0),
                "_score": int(item.get("score") or 0),
                "_eval_ts": int(item.get("eval_ts") or 0),
                "_id": int(item.get("id") or 0),
            }
        )
    results.sort(
        key=lambda row: (
            row["_tier_rank"],
            row["_stage_progress"],
            row["_group_priority"],
            row["_score"],
            row["_eval_ts"],
            row["_id"],
        ),
        reverse=True,
    )
    cleaned: list[dict[str, Any]] = []
    for row in results[:limit]:
        cleaned.append(
            {key: value for key, value in row.items() if not key.startswith("_")}
        )
    return cleaned


def get_apc_symbol_explain(
    symbol: str,
    *,
    strategy_version: Optional[str] = None,
) -> Optional[dict[str, Any]]:
    """Return the full explain card for the latest evaluation of a symbol."""
    normalized = _explain_symbol(symbol)
    if not normalized:
        return None
    raw_clean = "".join(ch for ch in str(symbol or "").strip().upper() if ch.isalnum())
    version = _normalize_strategy_version(strategy_version)
    filters = [
        "UPPER(REPLACE(REPLACE(REPLACE(symbol, 'CMT_', ''), '-', ''), '_', '')) "
        "IN (?, ?)"
    ]
    params: list[Any] = [normalized, raw_clean or normalized]
    if version is not None:
        filters.append("strategy_version = ?")
        params.append(version)
    where = " WHERE " + " AND ".join(filters)
    with db.connect() as conn:
        row = conn.execute(
            "SELECT * FROM apc_evaluations"
            + where
            + " ORDER BY eval_ts DESC, id DESC LIMIT 1",
            tuple(params),
        ).fetchone()
        if row is None:
            return None
        evaluation = dict(row)
        candidate_row = None
        candidate_id = evaluation.get("candidate_id")
        if candidate_id is not None:
            candidate_row = conn.execute(
                "SELECT * FROM apc_candidates WHERE candidate_id = ?",
                (str(candidate_id),),
            ).fetchone()
        if candidate_row is None:
            candidate_row = conn.execute(
                "SELECT * FROM apc_candidates WHERE "
                "UPPER(REPLACE(REPLACE(REPLACE(symbol, 'CMT_', ''), '-', ''), '_', '')) "
                "IN (?, ?) ORDER BY updated_ts DESC, id DESC LIMIT 1",
                (normalized, raw_clean or normalized),
            ).fetchone()
        candidate = dict(candidate_row) if candidate_row is not None else None
        attempts: list[dict[str, Any]] = []
        if candidate_id is not None:
            attempt_rows = conn.execute(
                "SELECT * FROM apc_execution_attempts WHERE candidate_id = ? "
                "ORDER BY attempt_no ASC, id ASC",
                (str(candidate_id),),
            ).fetchall()
            attempts = [dict(item) for item in attempt_rows]
        elif candidate is not None:
            attempt_rows = conn.execute(
                "SELECT * FROM apc_execution_attempts WHERE candidate_id = ? "
                "ORDER BY attempt_no ASC, id ASC",
                (str(candidate["candidate_id"]),),
            ).fetchall()
            attempts = [dict(item) for item in attempt_rows]

    checks = _parse_json_any(evaluation.get("checks_json"), {})
    if not isinstance(checks, dict):
        checks = {}
    reasons = _parse_json_any(evaluation.get("all_reject_reasons_json"), [])
    if not isinstance(reasons, list):
        reasons = []
    coverage = _parse_json_any(evaluation.get("data_coverage_json"), {})
    if not isinstance(coverage, dict):
        coverage = {}
    evaluation["checks"] = checks
    evaluation["all_reject_reasons"] = reasons
    evaluation["data_coverage"] = coverage
    if candidate is not None:
        candidate["stage_flags"] = _parse_json_any(
            candidate.get("stage_flags_json"), {}
        )
    from .diagnostics import classify_nearmiss_tier
    from .economics import NO_FEASIBLE_STOP_INTERVAL

    nm_info = classify_nearmiss_tier(checks)
    raw_feas = evaluation.get("economic_feasibility")
    econ_feas: Optional[bool] = (
        bool(int(raw_feas)) if raw_feas is not None else None
    )
    meta_block = checks.get("meta") if isinstance(checks.get("meta"), Mapping) else {}
    diag_codes = list(meta_block.get("diagnostic_codes") or [])
    if econ_feas is False and NO_FEASIBLE_STOP_INTERVAL not in diag_codes:
        diag_codes.append(NO_FEASIBLE_STOP_INTERVAL)
    ref_age = evaluation.get("ref_quote_age_ms")
    exec_age = evaluation.get("exec_quote_age_ms")
    quote_age = exec_age if exec_age is not None else ref_age
    return {
        "symbol": normalized,
        "evaluation": evaluation,
        "candidate": candidate,
        "execution_attempts": attempts,
        "attempts": attempts,
        "checks": checks,
        "all_reject_reasons": reasons,
        "failed_checks_count": int(evaluation.get("failed_checks_count") or 0),
        "nearmiss_tier": nm_info["nearmiss_tier"],
        "nearmiss_scope": nm_info["nearmiss_scope"],
        "unverified_checks": nm_info["unverified_checks"],
        "data_coverage": coverage,
        "basis_pct": evaluation.get("abs_basis_pct"),
        "abs_basis_pct": evaluation.get("abs_basis_pct"),
        "signed_basis_pct": evaluation.get("signed_basis_pct"),
        "quote_age_ms": quote_age,
        "ref_quote_age_ms": ref_age,
        "exec_quote_age_ms": exec_age,
        "quote_time_skew_ms": evaluation.get("quote_time_skew_ms"),
        "score": evaluation.get("score"),
        "structural_signal": bool(evaluation.get("structural_signal")),
        "executable_signal": bool(evaluation.get("executable_signal")),
        "effective_min_stop_ticks": evaluation.get("effective_min_stop_ticks"),
        "min_stop_by_config_ticks": evaluation.get("min_stop_by_config_ticks"),
        "min_stop_by_friction_ticks": evaluation.get("min_stop_by_friction_ticks"),
        "stop_cost_share_pct": evaluation.get("stop_cost_share_pct"),
        "effective_max_stop_pct": evaluation.get("effective_max_stop_pct"),
        "max_stop_by_target_pct": evaluation.get("max_stop_by_target_pct"),
        "feasible_stop_width_ticks": evaluation.get("feasible_stop_width_ticks"),
        "economic_feasibility": econ_feas,
        "diagnostic_codes": diag_codes,
        "eval_ts": evaluation.get("eval_ts"),
    }


def get_apc_system_health(
    *,
    now_ts: Optional[int] = None,
    strategy_version: Optional[str] = APC_STRATEGY_VERSION,
) -> dict[str, Any]:
    """SQLite/readiness health plus 24h latency and freshness gauges."""
    now = int(now_ts) if now_ts is not None else _now_ts()
    since = now - 86400
    version = _normalize_strategy_version(strategy_version)
    empty = {
        "sqlite_ok": False,
        "ref_quote_age_p95_ms": None,
        "exec_quote_age_p95_ms": None,
        "quote_skew_p95_ms": None,
        "eval_latency_p95_ms": None,
        "active_candidates": 0,
        "expired_candidates": 0,
        "missed_confirmations": 0,
        "last_event_ts": None,
        "last_evaluation_ts": None,
        "last_structural_setup_ts": None,
        "seconds_since_last_event": None,
        "seconds_since_last_evaluation": None,
        "seconds_since_last_structural_setup": None,
    }
    try:
        with db.connect() as conn:
            eval_filters = ["eval_ts >= ?"]
            eval_params: list[Any] = [since]
            if version is not None:
                eval_filters.append("strategy_version = ?")
                eval_params.append(version)
            eval_where = " WHERE " + " AND ".join(eval_filters)
            eval_rows = conn.execute(
                "SELECT ref_quote_age_ms, exec_quote_age_ms, quote_time_skew_ms, "
                "evaluation_latency_ms FROM apc_evaluations" + eval_where,
                tuple(eval_params),
            ).fetchall()
            ref_ages = [
                float(row["ref_quote_age_ms"])
                for row in eval_rows
                if row["ref_quote_age_ms"] is not None
            ]
            exec_ages = [
                float(row["exec_quote_age_ms"])
                for row in eval_rows
                if row["exec_quote_age_ms"] is not None
            ]
            skews = [
                abs(float(row["quote_time_skew_ms"]))
                for row in eval_rows
                if row["quote_time_skew_ms"] is not None
            ]
            latencies = [
                float(row["evaluation_latency_ms"])
                for row in eval_rows
                if row["evaluation_latency_ms"] is not None
            ]

            cand_filters: list[str] = []
            cand_params: list[Any] = []
            if version is not None:
                cand_filters.append("strategy_version = ?")
                cand_params.append(version)
            cand_where = (
                (" WHERE " + " AND ".join(cand_filters)) if cand_filters else ""
            )
            terminal_ph = ", ".join("?" for _ in _TERMINAL_STATE_VALUES)
            active_row = conn.execute(
                "SELECT COUNT(*) FROM apc_candidates"
                + (cand_where + " AND " if cand_where else " WHERE ")
                + f"state NOT IN ({terminal_ph})",
                tuple(cand_params) + _TERMINAL_STATE_VALUES,
            ).fetchone()
            expired_filters = cand_filters + [
                "state IN ('EXPIRED', 'SIGNAL_EXPIRED')",
                "updated_ts >= ?",
            ]
            expired_params = list(cand_params) + [since]
            expired_row = conn.execute(
                "SELECT COUNT(*) FROM apc_candidates WHERE "
                + " AND ".join(expired_filters),
                tuple(expired_params),
            ).fetchone()
            missed_filters = list(cand_filters) + ["updated_ts >= ?"]
            missed_params = list(cand_params) + [since]
            missed_row = conn.execute(
                "SELECT COALESCE(SUM(missed_confirmation_count), 0) "
                "FROM apc_candidates WHERE "
                + " AND ".join(missed_filters),
                tuple(missed_params),
            ).fetchone()

            last_event_row = conn.execute(
                "SELECT MAX(event_ts) FROM apc_market_events"
            ).fetchone()
            last_event_ts = (
                int(last_event_row[0])
                if last_event_row is not None and last_event_row[0] is not None
                else None
            )
            eval_ts_filters = []
            eval_ts_params: list[Any] = []
            if version is not None:
                eval_ts_filters.append("strategy_version = ?")
                eval_ts_params.append(version)
            eval_ts_where = (
                (" WHERE " + " AND ".join(eval_ts_filters)) if eval_ts_filters else ""
            )
            last_eval_row = conn.execute(
                "SELECT MAX(eval_ts) FROM apc_evaluations" + eval_ts_where,
                tuple(eval_ts_params),
            ).fetchone()
            last_evaluation_ts = (
                int(last_eval_row[0])
                if last_eval_row is not None and last_eval_row[0] is not None
                else None
            )
            structural_filters = ["structural_signal = 1"]
            structural_params: list[Any] = []
            if version is not None:
                structural_filters.append("strategy_version = ?")
                structural_params.append(version)
            structural_row = conn.execute(
                "SELECT MAX(eval_ts) FROM apc_evaluations WHERE "
                + " AND ".join(structural_filters),
                tuple(structural_params),
            ).fetchone()
            last_structural_ts = (
                int(structural_row[0])
                if structural_row is not None and structural_row[0] is not None
                else None
            )
            if last_structural_ts is None:
                setup_filters = list(cand_filters) + [
                    "setup_confirmation_close_ts IS NOT NULL"
                ]
                setup_row = conn.execute(
                    "SELECT MAX(setup_confirmation_close_ts) FROM apc_candidates"
                    + (
                        " WHERE " + " AND ".join(setup_filters)
                        if setup_filters
                        else ""
                    ),
                    tuple(cand_params),
                ).fetchone()
                if setup_row is not None and setup_row[0] is not None:
                    last_structural_ts = int(setup_row[0])
    except sqlite3.Error:
        return empty

    def _since(ts: Optional[int]) -> Optional[int]:
        if ts is None:
            return None
        return max(0, int(now) - int(ts))

    return {
        "sqlite_ok": True,
        "ref_quote_age_p95_ms": (
            round(float(_percentile_sorted(ref_ages, 95.0)), 4)
            if ref_ages
            else None
        ),
        "exec_quote_age_p95_ms": (
            round(float(_percentile_sorted(exec_ages, 95.0)), 4)
            if exec_ages
            else None
        ),
        "quote_skew_p95_ms": (
            round(float(_percentile_sorted(skews, 95.0)), 4) if skews else None
        ),
        "eval_latency_p95_ms": (
            round(float(_percentile_sorted(latencies, 95.0)), 4)
            if latencies
            else None
        ),
        "active_candidates": int(active_row[0] or 0),
        "expired_candidates": int(expired_row[0] or 0),
        "missed_confirmations": int(missed_row[0] or 0),
        "last_event_ts": last_event_ts,
        "last_evaluation_ts": last_evaluation_ts,
        "last_structural_setup_ts": last_structural_ts,
        "seconds_since_last_event": _since(last_event_ts),
        "seconds_since_last_evaluation": _since(last_evaluation_ts),
        "seconds_since_last_structural_setup": _since(last_structural_ts),
    }


def get_apc_profiles_summary(
    *,
    since_ts: Optional[int] = None,
    strategy_version: Optional[str] = APC_STRATEGY_VERSION,
) -> list[dict[str, Any]]:
    """Per-profile evaluation/trade summary ready for /apc_profiles."""
    since = int(since_ts) if since_ts is not None else None
    version = _normalize_strategy_version(strategy_version)
    eval_filters: list[str] = []
    eval_params: list[Any] = []
    if version is not None:
        eval_filters.append("strategy_version = ?")
        eval_params.append(version)
    if since is not None:
        eval_filters.append("eval_ts >= ?")
        eval_params.append(since)
    eval_where = (" WHERE " + " AND ".join(eval_filters)) if eval_filters else ""
    trade_filters: list[str] = []
    trade_params: list[Any] = []
    if version is not None:
        trade_filters.append("strategy_version = ?")
        trade_params.append(version)
    if since is not None:
        trade_filters.append("entry_ts >= ?")
        trade_params.append(since)
    trade_where = (
        (" WHERE " + " AND ".join(trade_filters)) if trade_filters else ""
    )
    profiles: dict[str, dict[str, Any]] = {}
    with db.connect() as conn:
        eval_rows = conn.execute(
            "SELECT COALESCE(NULLIF(TRIM(profile_id), ''), 'BASELINE') AS profile_id, "
            "COUNT(*) AS evaluations, "
            "COALESCE(SUM(CASE WHEN structural_signal = 1 THEN 1 ELSE 0 END), 0) AS structural_signals, "
            "COALESCE(SUM(CASE WHEN executable_signal = 1 THEN 1 ELSE 0 END), 0) AS executable_signals, "
            "MAX(eval_ts) AS last_eval_ts "
            "FROM apc_evaluations"
            + eval_where
            + " GROUP BY COALESCE(NULLIF(TRIM(profile_id), ''), 'BASELINE')",
            tuple(eval_params),
        ).fetchall()
        for row in eval_rows:
            profile_id = str(row["profile_id"] or "BASELINE")
            entry = profiles.setdefault(
                profile_id,
                {
                    "profile_id": profile_id,
                    "evaluations": 0,
                    "structural_signals": 0,
                    "executable_signals": 0,
                    "trades": 0,
                    "_closed": [],
                    "config_hash": None,
                    "_last_ts": None,
                },
            )
            entry["evaluations"] = int(row["evaluations"] or 0)
            entry["structural_signals"] = int(row["structural_signals"] or 0)
            entry["executable_signals"] = int(row["executable_signals"] or 0)
            if row["last_eval_ts"] is not None:
                entry["_last_ts"] = int(row["last_eval_ts"])
            hash_row = conn.execute(
                "SELECT config_hash FROM apc_evaluations "
                "WHERE COALESCE(NULLIF(TRIM(profile_id), ''), 'BASELINE') = ? "
                "AND config_hash IS NOT NULL"
                + (" AND strategy_version = ?" if version is not None else "")
                + " ORDER BY eval_ts DESC, id DESC LIMIT 1",
                tuple([profile_id] + ([version] if version is not None else [])),
            ).fetchone()
            if hash_row is not None and hash_row["config_hash"]:
                entry["config_hash"] = str(hash_row["config_hash"])
        trade_rows = conn.execute(
            "SELECT COALESCE(NULLIF(TRIM(profile_id), ''), 'BASELINE') AS profile_id, "
            "status, net_pnl_usd, result_r, exit_ts, id, config_hash "
            "FROM apc_virtual_trades"
            + trade_where
            + " ORDER BY COALESCE(exit_ts, entry_ts) ASC, id ASC",
            tuple(trade_params),
        ).fetchall()
        for row in trade_rows:
            profile_id = str(row["profile_id"] or "BASELINE")
            entry = profiles.setdefault(
                profile_id,
                {
                    "profile_id": profile_id,
                    "evaluations": 0,
                    "structural_signals": 0,
                    "executable_signals": 0,
                    "trades": 0,
                    "_closed": [],
                    "config_hash": None,
                    "_last_ts": None,
                },
            )
            entry["trades"] += 1
            if str(row["status"] or "") == "CLOSED":
                entry["_closed"].append(dict(row))
            if entry["config_hash"] is None and row["config_hash"]:
                entry["config_hash"] = str(row["config_hash"])

    result: list[dict[str, Any]] = []
    for profile_id in sorted(profiles.keys()):
        entry = profiles[profile_id]
        closed = entry.pop("_closed")
        entry.pop("_last_ts", None)
        closed_count = len(closed)
        wins = sum(
            1 for trade in closed if float(trade.get("net_pnl_usd") or 0.0) > 0
        )
        r_values = [
            float(trade.get("result_r"))
            for trade in closed
            if trade.get("result_r") is not None
        ]
        net_values = [float(trade.get("net_pnl_usd") or 0.0) for trade in closed]
        positive = sum(value for value in net_values if value > 0)
        negative = sum(value for value in net_values if value < 0)
        cumulative = 0.0
        peak = 0.0
        max_drawdown = 0.0
        for trade in closed:
            value = float(trade.get("result_r") or 0.0)
            cumulative += value
            if cumulative > peak:
                peak = cumulative
            drawdown = peak - cumulative
            if drawdown > max_drawdown:
                max_drawdown = drawdown
        entry.update(
            {
                "win_rate_pct": (
                    round(wins / closed_count * 100.0, 2)
                    if closed_count
                    else 0.0
                ),
                "expectancy_r": (
                    round(sum(r_values) / len(r_values), 4) if r_values else 0.0
                ),
                "profit_factor": (
                    round(positive / abs(negative), 4) if negative < 0 else None
                ),
                "net_pnl_usd": round(sum(net_values), 6),
                "max_drawdown_r": round(max_drawdown, 4),
            }
        )
        result.append(entry)
    return result


def is_apc_paused() -> bool:
    """Return True when APC shadow trading is paused via system_settings."""
    with db.connect() as conn:
        row = conn.execute(
            "SELECT value FROM system_settings WHERE key = ?",
            (APC_PAUSED_SETTING_KEY,),
        ).fetchone()
    return bool(row is not None and str(row["value"]) == "1")


def set_apc_paused(paused: bool) -> None:
    """Persist the APC paused flag ('1' or '0') in system_settings."""
    value = "1" if paused else "0"
    now = db.utc_now_iso()
    with db.connect() as conn:
        conn.execute(
            """
            INSERT INTO system_settings (key, value, updated_at)
            VALUES (?, ?, ?)
            ON CONFLICT(key) DO UPDATE SET
                value = excluded.value,
                updated_at = excluded.updated_at
            """,
            (APC_PAUSED_SETTING_KEY, value, now),
        )


__all__ = [
    "APC_STRATEGY_VERSION",
    "APC_PAUSED_SETTING_KEY",
    "save_market_event",
    "has_evaluated_impulse",
    "has_signal_for_impulse",
    "get_unnotified_open_trades",
    "mark_trade_entry_notified",
    "record_trade_data_gap",
    "save_evaluation",
    "mark_evaluation_expired",
    "open_virtual_trade",
    "update_trade_excursions",
    "mark_trade_tp1_hit",
    "mark_trade_tp2_hit",
    "update_trade_stop",
    "close_virtual_trade",
    "get_open_virtual_trades",
    "get_unnotified_open_trades",
    "get_recent_closed_trades",
    "get_recent_evaluations",
    "get_apc_summary",
    "get_apc_diagnostics",
    "get_apc_funnel",
    "get_apc_funnel_cohort",
    "get_apc_desync_stats",
    "get_apc_nearmiss",
    "get_apc_symbol_explain",
    "get_apc_system_health",
    "get_apc_profiles_summary",
    "is_apc_paused",
    "set_apc_paused",
]
