"""Multi-Strategy Comparison, Equal-Risk Common Benchmark, Regimes & Cards (v1.2.5.4).

RULE 24 / #184-#185: Strictly isolated SQL queries — APC stats NEVER include VEB/LSR,
and VEB book stats NEVER include LSR.
RULE 26 / #173: Separates NATIVE_STRATEGY_OUTCOME from COMMON_EQUAL_RISK_OUTCOME
(Risk 0.20%, TP +1.00R, SL -1.00R, Timeout 20m, Partial/Runner/BE OFF).
RULE 30: Never promotes a winner automatically; marks LIVE: DISABLED and honest
sample adequacy (INSUFFICIENT / PRELIMINARY / ADEQUATE).
"""

from __future__ import annotations

import json
import statistics
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Mapping, Optional, Sequence

from backend import db
from .types import StrategyId


def _sample_adequacy(closed_count: int) -> str:
    if closed_count < 30:
        return "INSUFFICIENT"
    if closed_count < 150:
        return "PRELIMINARY"
    return "ADEQUATE"


def _compute_trade_stats(trades: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    n = len(trades)
    if n == 0:
        return {
            "closed": 0,
            "win_rate_pct": None,
            "expectancy_r": None,
            "median_r": None,
            "total_r": 0.0,
            "profit_factor": None,
            "avg_win_r": None,
            "avg_loss_r": None,
            "payoff_ratio": None,
            "net_pnl_usd": 0.0,
            "max_drawdown_r": 0.0,
            "median_mfe_r": None,
            "median_mae_r": None,
            "timeout_rate_pct": None,
            "fee_share_pct": None,
            "net_r_ex_top2": 0.0,
            "net_r_ex_best_symbol": 0.0,
            "net_r_ex_best_day": 0.0,
            "longest_losing_streak": 0,
            "sample_adequacy": "INSUFFICIENT",
        }

    r_vals = [float(t.get("result_r") or 0.0) for t in trades]
    pnl_vals = [float(t.get("net_pnl_usd") or 0.0) for t in trades]
    gross_vals = [float(t.get("gross_pnl_usd") or 0.0) for t in trades]
    fee_vals = [float(t.get("fees_usd", t.get("commission_usd")) or 0.0) for t in trades]
    mfes = [float(t["mfe_r"]) for t in trades if t.get("mfe_r") is not None]
    maes = [float(t["mae_r"]) for t in trades if t.get("mae_r") is not None]

    wins = [r for r in r_vals if r > 0]
    losses = [r for r in r_vals if r <= 0]
    pos_pnl = sum(p for p in pnl_vals if p > 0)
    neg_pnl = sum(p for p in pnl_vals if p < 0)
    pf = round(pos_pnl / abs(neg_pnl), 4) if neg_pnl < 0 else None

    avg_win = sum(wins) / len(wins) if wins else None
    avg_loss = sum(losses) / len(losses) if losses else None
    payoff = round(avg_win / abs(avg_loss), 4) if (avg_win is not None and avg_loss is not None and avg_loss < 0) else None

    cum = 0.0
    peak = 0.0
    max_dd = 0.0
    streak = 0
    max_streak = 0
    for r in r_vals:
        cum += r
        if cum > peak:
            peak = cum
        max_dd = max(max_dd, peak - cum)
        if r <= 0:
            streak += 1
            max_streak = max(max_streak, streak)
        else:
            streak = 0

    timeouts = sum(1 for t in trades if str(t.get("exit_reason") or "").upper() == "TIMEOUT")
    total_gross_abs = sum(abs(g) for g in gross_vals)
    fee_share = round((sum(fee_vals) / total_gross_abs) * 100.0, 2) if total_gross_abs > 0 else None

    sorted_r = sorted(r_vals, reverse=True)
    net_r_ex_top2 = round(sum(sorted_r[2:]), 4) if len(sorted_r) > 2 else 0.0

    by_sym: dict[str, float] = {}
    by_day: dict[int, float] = {}
    for t, r in zip(trades, r_vals):
        sym = str(t.get("symbol") or "UNKNOWN")
        by_sym[sym] = by_sym.get(sym, 0.0) + r
        ts_val = t.get("exit_ts_ms")
        if ts_val is not None:
            day = int(ts_val) // 86_400_000
        elif t.get("exit_ts") is not None:
            day = int(t["exit_ts"]) // 86_400
        else:
            day = 0
        by_day[day] = by_day.get(day, 0.0) + r

    best_sym_r = max(by_sym.values()) if by_sym else 0.0
    best_day_r = max(by_day.values()) if by_day else 0.0

    return {
        "closed": n,
        "win_rate_pct": round((len(wins) / n) * 100.0, 2),
        "expectancy_r": round(sum(r_vals) / n, 4),
        "median_r": round(statistics.median(r_vals), 4),
        "total_r": round(sum(r_vals), 4),
        "profit_factor": pf,
        "avg_win_r": round(avg_win, 4) if avg_win is not None else None,
        "avg_loss_r": round(avg_loss, 4) if avg_loss is not None else None,
        "payoff_ratio": payoff,
        "net_pnl_usd": round(sum(pnl_vals), 4),
        "max_drawdown_r": round(max_dd, 4),
        "median_mfe_r": round(statistics.median(mfes), 4) if mfes else None,
        "median_mae_r": round(statistics.median(maes), 4) if maes else None,
        "timeout_rate_pct": round((timeouts / n) * 100.0, 2),
        "fee_share_pct": fee_share,
        "net_r_ex_top2": net_r_ex_top2,
        "net_r_ex_best_symbol": round(sum(r_vals) - max(0.0, best_sym_r), 4),
        "net_r_ex_best_day": round(sum(r_vals) - max(0.0, best_day_r), 4),
        "longest_losing_streak": max_streak,
        "sample_adequacy": _sample_adequacy(n),
    }


def compute_native_strategy_summary(
    strategy_id: StrategyId,
    *,
    since_ts_ms: Optional[int] = None,
    db_path: Optional[str] = None,
) -> dict[str, Any]:
    """Strictly isolated SQL query for APC (apc_virtual_trades) vs VEB/LSR (apc_research_*)."""
    with db.connect(db_path) as conn:
        if strategy_id == StrategyId.APC:
            since_sec = int(since_ts_ms) // 1000 if since_ts_ms is not None else None
            t_where = "WHERE status = 'CLOSED'"
            t_params: list[Any] = []
            if since_sec is not None:
                t_where += " AND exit_ts >= ?"
                t_params.append(since_sec)
            closed = [
                dict(r)
                for r in conn.execute(
                    f"SELECT * FROM apc_virtual_trades {t_where} ORDER BY exit_ts ASC",
                    tuple(t_params),
                ).fetchall()
            ]
            o_where = "WHERE entry_ts >= ?" if since_sec is not None else ""
            o_params = (since_sec,) if since_sec is not None else ()
            opened_n = int(
                conn.execute(
                    f"SELECT COUNT(*) FROM apc_virtual_trades {o_where}",
                    o_params,
                ).fetchone()[0]
            )
            sig_where = "WHERE structural_signal = 1" + (" AND eval_ts >= ?" if since_sec is not None else "")
            signals_n = int(
                conn.execute(
                    f"SELECT COUNT(*) FROM apc_evaluations {sig_where}",
                    o_params,
                ).fetchone()[0]
            )
            stats = _compute_trade_stats(closed)
            return {
                "strategy_id": "APC",
                "book_id": "APC_BASELINE",
                "signals": signals_n,
                "opened": opened_n,
                **stats,
            }

        # VEB or LSR: strictly isolated to apc_research_positions & apc_research_signals (#184-#185).
        sid = strategy_id.value
        p_clauses = ["strategy_id = ?", "status = 'CLOSED'"]
        p_params: list[Any] = [sid]
        if since_ts_ms is not None:
            p_clauses.append("exit_ts_ms >= ?")
            p_params.append(int(since_ts_ms))
        closed = [
            dict(r)
            for r in conn.execute(
                "SELECT * FROM apc_research_positions WHERE "
                + " AND ".join(p_clauses)
                + " ORDER BY exit_ts_ms ASC",
                tuple(p_params),
            ).fetchall()
        ]
        s_clauses = ["strategy_id = ?"]
        s_params: list[Any] = [sid]
        if since_ts_ms is not None:
            s_clauses.append("decision_ts_ms >= ?")
            s_params.append(int(since_ts_ms))
        signals_n = int(
            conn.execute(
                "SELECT COUNT(*) FROM apc_research_signals WHERE " + " AND ".join(s_clauses),
                tuple(s_params),
            ).fetchone()[0]
        )
        opened_n = int(
            conn.execute(
                "SELECT COUNT(*) FROM apc_research_signals WHERE position_opened = 1 AND "
                + " AND ".join(s_clauses),
                tuple(s_params),
            ).fetchone()[0]
        )
        book_row = conn.execute(
            "SELECT equity_usd, max_drawdown_pct FROM apc_research_books WHERE strategy_id = ? LIMIT 1",
            (sid,),
        ).fetchone()
        stats = _compute_trade_stats(closed)
        return {
            "strategy_id": sid,
            "book_id": f"{sid}_NATIVE",
            "signals": signals_n,
            "opened": opened_n,
            "equity_usd": float(book_row["equity_usd"]) if book_row else 1000.0,
            "book_max_drawdown_pct": float(book_row["max_drawdown_pct"]) if book_row else 0.0,
            **stats,
        }


def evaluate_common_equal_risk_benchmark(
    outcomes: Sequence[Mapping[str, Any]],
) -> dict[str, dict[str, Any]]:
    """Evaluate Common Equal-Risk Benchmark (+1R TP, -1R SL, 20m timeout, no partials/BE/runner).

    Completely independent from Native books (#173, RULE 26). Each item provides:
    ``strategy_id`` ('APC'/'VEB'/'LSR'), ``hit_1r_first`` (bool), ``hit_sl_first`` (bool),
    optional ``timeout_r`` (float), ``mfe_r``, ``mae_r``, ``fee_r``.
    """
    grouped: dict[str, list[dict[str, Any]]] = {"APC": [], "VEB": [], "LSR": []}
    for item in outcomes:
        sid = str(item.get("strategy_id") or "").upper()
        if sid not in grouped:
            continue
        if bool(item.get("hit_sl_first")):
            res_r = -1.0
            reason = "STOP_LOSS"
        elif bool(item.get("hit_1r_first")):
            res_r = 1.0
            reason = "TP1"
        else:
            res_r = float(item.get("timeout_r") or 0.0)
            reason = "TIMEOUT"
        grouped[sid].append(
            {
                "result_r": res_r,
                "net_pnl_usd": res_r * 2.0,  # 0.20% of $1000 = $2.00 risk unit
                "gross_pnl_usd": res_r * 2.0 + float(item.get("fee_usd") or 0.0),
                "fees_usd": float(item.get("fee_usd") or 0.0),
                "mfe_r": item.get("mfe_r"),
                "mae_r": item.get("mae_r"),
                "exit_reason": reason,
                "symbol": item.get("symbol", "UNKNOWN"),
                "exit_ts_ms": item.get("exit_ts_ms", 0),
            }
        )
    return {
        sid: {
            "benchmark": "COMMON_EQUAL_RISK_OUTCOME",
            "spec": "Risk=0.20%, TP=+1.00R, SL=-1.00R, Timeout=20m, Partial/Runner/BE=OFF",
            **_compute_trade_stats(rows),
        }
        for sid, rows in grouped.items()
    }


def get_multi_strategy_overview(
    *,
    since_ts_ms: Optional[int] = None,
    db_path: Optional[str] = None,
) -> dict[str, Any]:
    return {
        "live_enabled": False,
        "edge_status": "NOT_VALIDATED",
        "strategies": {
            sid.value: compute_native_strategy_summary(sid, since_ts_ms=since_ts_ms, db_path=db_path)
            for sid in (StrategyId.APC, StrategyId.VEB, StrategyId.LSR)
        },
    }


def get_strategy_funnel_detail(
    strategy_id: StrategyId,
    *,
    since_ts_ms: Optional[int] = None,
    db_path: Optional[str] = None,
) -> dict[str, Any]:
    sid = strategy_id.value
    with db.connect(db_path) as conn:
        e_where = "WHERE strategy_id = ?"
        e_params: list[Any] = [sid]
        if since_ts_ms is not None:
            e_where += " AND window_bucket_ts >= ?"
            e_params.append(int(since_ts_ms) // 1000)
        eval_rows = conn.execute(
            f"SELECT status, reject_reason, SUM(eval_count) AS cnt FROM apc_research_evaluations {e_where} GROUP BY status, reject_reason",
            tuple(e_params),
        ).fetchall()
        s_where = "WHERE strategy_id = ?"
        s_params: list[Any] = [sid]
        if since_ts_ms is not None:
            s_where += " AND decision_ts_ms >= ?"
            s_params.append(int(since_ts_ms))
        sig_row = conn.execute(
            f"""
            SELECT
                COUNT(*) AS structural_signals,
                COALESCE(SUM(execution_eligible), 0) AS executable_signals,
                COALESCE(SUM(position_opened), 0) AS opened_positions
            FROM apc_research_signals {s_where}
            """,
            tuple(s_params),
        ).fetchone()
        uni_symbols = int(
            conn.execute(
                f"SELECT COUNT(DISTINCT symbol) FROM apc_research_evaluations {e_where}",
                tuple(e_params),
            ).fetchone()[0]
        )

    total_evals = sum(int(r["cnt"] or 0) for r in eval_rows)
    rejects: dict[str, int] = {}
    for r in eval_rows:
        rr = str(r["reject_reason"] or "")
        if rr:
            rejects[rr] = rejects.get(rr, 0) + int(r["cnt"] or 0)
    top_rejects = sorted(rejects.items(), key=lambda x: -x[1])[:8]

    return {
        "strategy_id": sid,
        "universe_symbols": uni_symbols,
        "candle_evaluations": total_evals,
        "structural_signals": int(sig_row["structural_signals"] or 0),
        "executable_signals": int(sig_row["executable_signals"] or 0),
        "opened_positions": int(sig_row["opened_positions"] or 0),
        "top_rejections": top_rejects,
    }


def get_all_open_shadow_positions(*, db_path: Optional[str] = None) -> dict[str, Any]:
    with db.connect(db_path) as conn:
        apc_open = [
            dict(r)
            for r in conn.execute(
                "SELECT id, symbol, side, exchange, actual_entry, entry_ts FROM apc_virtual_trades WHERE status = 'ACTIVE' ORDER BY entry_ts ASC"
            ).fetchall()
        ]
        res_open = [
            dict(r)
            for r in conn.execute(
                "SELECT * FROM apc_research_positions WHERE status = 'OPEN' ORDER BY strategy_id ASC, entry_ts_ms ASC"
            ).fetchall()
        ]
    veb_open = [r for r in res_open if r["strategy_id"] == "VEB"]
    lsr_open = [r for r in res_open if r["strategy_id"] == "LSR"]
    return {
        "APC": apc_open,
        "VEB": veb_open,
        "LSR": lsr_open,
        "total_open": len(apc_open) + len(veb_open) + len(lsr_open),
    }


def get_regime_breakdown(
    *,
    since_ts_ms: Optional[int] = None,
    db_path: Optional[str] = None,
) -> dict[str, dict[str, dict[str, Any]]]:
    """Performance per strategy split by TREND_UP / TREND_DOWN / RANGE (never naming winners on tiny N)."""
    regimes = ("TREND_UP", "TREND_DOWN", "RANGE", "MIXED")
    out: dict[str, dict[str, dict[str, Any]]] = {
        rg: {
            sid: {"closed": 0, "total_r": 0.0, "status": "INSUFFICIENT_DATA"}
            for sid in ("APC", "VEB", "LSR")
        }
        for rg in regimes
    }
    with db.connect(db_path) as conn:
        clauses = ["status = 'CLOSED'"]
        params: list[Any] = []
        if since_ts_ms is not None:
            clauses.append("exit_ts_ms >= ?")
            params.append(int(since_ts_ms))
        rows = conn.execute(
            "SELECT strategy_id, market_regime, result_r FROM apc_research_positions WHERE "
            + " AND ".join(clauses),
            tuple(params),
        ).fetchall()
    for r in rows:
        rg = str(r["market_regime"] or "").upper()
        sid = str(r["strategy_id"] or "").upper()
        if rg in out and sid in out[rg]:
            cell = out[rg][sid]
            cell["closed"] += 1
            cell["total_r"] = round(cell["total_r"] + float(r["result_r"] or 0.0), 4)
            cell["status"] = _sample_adequacy(cell["closed"])
    return out


def get_missed_opportunities_report(
    *,
    since_ts_ms: Optional[int] = None,
    strategy_id: Optional[StrategyId] = None,
    db_path: Optional[str] = None,
) -> dict[str, Any]:
    """Counterfactual report for rejected structural signals (/apc_missed, Audit §5)."""
    clauses = ["position_opened = 0"]
    params: list[Any] = []
    if since_ts_ms is not None:
        clauses.append("decision_ts_ms >= ?")
        params.append(int(since_ts_ms))
    if strategy_id is not None:
        clauses.append("strategy_id = ?")
        params.append(strategy_id.value)

    with db.connect(db_path) as conn:
        rows = [
            dict(r)
            for r in conn.execute(
                "SELECT strategy_id, reject_reason, counterfactual_tracked FROM apc_research_signals WHERE "
                + " AND ".join(clauses),
                tuple(params),
            ).fetchall()
        ]

    by_strat: dict[str, dict[str, Any]] = {}
    for r in rows:
        sid = str(r["strategy_id"])
        item = by_strat.setdefault(
            sid,
            {"rejected_signals": 0, "tracked": 0, "reject_reasons": {}},
        )
        item["rejected_signals"] += 1
        if r.get("counterfactual_tracked"):
            item["tracked"] += 1
        rr = str(r.get("reject_reason") or "UNKNOWN")
        item["reject_reasons"][rr] = item["reject_reasons"].get(rr, 0) + 1

    for sid, item in by_strat.items():
        item["top_rejections"] = sorted(item["reject_reasons"].items(), key=lambda x: -x[1])[:5]

    return {"strategies": by_strat, "total_missed": len(rows)}


# Visually distinct Telegram notifications for VEB / LSR (Audit §22, zero loss filtering).


def format_veb_open_card(position: Mapping[str, Any], features: Mapping[str, Any]) -> str:
    return "\n".join(
        [
            "🟢 VEB | SHADOW OPEN",
            f"📌 {position.get('direction')} · {position.get('symbol')} ({position.get('execution_exchange')})",
            "Причина: Пробой после сжатия",
            f"Compression: {features.get('compression_ratio', '—')} · RVOL: {features.get('breakout_rvol', '—')}",
            f"Body: {features.get('breakout_body_ratio', '—')} · Range: {features.get('range_width_pct', '—')}%",
            f"Entry ticks: {position.get('entry_ticks')} · SL: {position.get('stop_ticks')} · TP1: {position.get('tp1_ticks')} · TP2: {position.get('tp2_ticks')}",
            f"Risk: ${float(position.get('actual_risk_usd') or 0.0):.2f} · Timeout: {int(position.get('max_holding_sec') or 1200) // 60}m",
            "🧪 RESEARCH ONLY",
        ]
    )


def format_lsr_open_card(position: Mapping[str, Any], features: Mapping[str, Any]) -> str:
    return "\n".join(
        [
            "🟠 LSR | SHADOW OPEN",
            f"📌 {position.get('direction')} · {position.get('symbol')} ({position.get('execution_exchange')})",
            "Причина: Ложный пробой экстремума",
            f"Sweep: {features.get('sweep_distance_atr', '—')} ATR · Reclaim: {features.get('reclaim_distance_atr', '—')} ATR",
            f"Wick: {features.get('rejection_wick_ratio', '—')} · RVOL: {features.get('sweep_rvol', '—')}",
            f"Entry ticks: {position.get('entry_ticks')} · SL: {position.get('stop_ticks')} · TP1: {position.get('tp1_ticks')} · TP2: {position.get('tp2_ticks')}",
            f"Risk: ${float(position.get('actual_risk_usd') or 0.0):.2f} · Timeout: {int(position.get('max_holding_sec') or 900) // 60}m",
            "🧪 RESEARCH ONLY",
        ]
    )


def format_research_close_card(position: Mapping[str, Any], *, balance_usd: float) -> str:
    sid = str(position.get("strategy_id") or "VEB").upper()
    icon = "🟢" if sid == "VEB" else "🟠"
    res_r = float(position.get("result_r") or 0.0)
    net = float(position.get("net_pnl_usd") or 0.0)
    gross = float(position.get("gross_pnl_usd") or 0.0)
    fees = float(position.get("fees_usd") or 0.0)
    dur = int(position.get("duration_sec") or 0)
    return "\n".join(
        [
            f"{icon} {sid} | SHADOW CLOSED",
            f"{position.get('symbol')} {position.get('direction')}",
            f"Result: {res_r:+.2f}R · Net PnL: {net:+.2f} USDT",
            f"Gross: {gross:+.2f} · Fees: -{fees:.2f} · Funding: {float(position.get('funding_usd') or 0.0):+.2f}",
            f"MFE: +{float(position.get('mfe_r') or 0.0):.2f}R · MAE: -{float(position.get('mae_r') or 0.0):.2f}R",
            f"Duration: {dur // 60:02d}m {dur % 60:02d}s · Exit: {position.get('exit_reason')}",
            f"Balance: ${balance_usd:.2f} · 🧪 RESEARCH ONLY",
        ]
    )


__all__ = [
    "compute_native_strategy_summary",
    "evaluate_common_equal_risk_benchmark",
    "get_multi_strategy_overview",
    "get_strategy_funnel_detail",
    "get_all_open_shadow_positions",
    "get_regime_breakdown",
    "get_missed_opportunities_report",
    "format_veb_open_card",
    "format_lsr_open_card",
    "format_research_close_card",
]
