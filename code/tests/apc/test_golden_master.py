"""Golden Master Regression Tests for APC v1.2.4 (SIGNAL_MODEL_VERSION = 1.2.1).

CRITICAL RULE (APC_MASTER_ROADMAP_v2.md / Part 2 Section 14):
Never automatically regenerate ``tests/apc/golden/*.json`` expected values after
editing ``backend/apc/engine.py``. Any expected-value change requires explicit
engineering justification and human approval of the BASELINE change.
"""
from __future__ import annotations

from decimal import Decimal
import json
from pathlib import Path
from typing import Any

import pytest

from backend.apc import (
    Candle,
    Config,
    Event,
    ExitStage,
    ExitState,
    Quote,
    TS_RELIABLE,
    TS_SOURCE_EXCHANGE_EVENT,
    VenueQuoteSnapshot,
    advance_exit_stage,
    analyze,
    build_trade_plan,
    evaluate_synchronized_quotes,
)

GOLDEN_DIR = Path(__file__).parent / "golden"


def _expand_candles(spec: dict[str, Any]) -> list[Candle]:
    candles: list[Candle] = []
    hist = spec.get("history")
    if isinstance(hist, dict):
        count = int(hist["count"])
        start_ts = int(hist["start_ts"])
        step_sec = int(hist.get("step_sec", 60))
        for i in range(count):
            candles.append(
                Candle(
                    ts=start_ts + i * step_sec,
                    open=int(hist["open"]),
                    high=int(hist["high"]),
                    low=int(hist["low"]),
                    close=int(hist["close"]),
                    volume=float(hist["volume"]),
                )
            )
    for row in spec.get("tail", ()):
        candles.append(
            Candle(
                ts=int(row["ts"]),
                open=int(row["open"]),
                high=int(row["high"]),
                low=int(row["low"]),
                close=int(row["close"]),
                volume=float(row["volume"]),
            )
        )
    return candles


def run_apc_case(case_input: dict[str, Any]) -> dict[str, Any]:
    kind = str(case_input["kind"])
    if kind == "analyze":
        candles = _expand_candles(case_input["candles"])
        q_raw = case_input["quote"]
        quote = Quote(ts=int(q_raw["ts"]), bid=int(q_raw["bid"]), ask=int(q_raw["ask"]))
        e_raw = case_input["event"]
        event = Event(
            event_id=str(e_raw["event_id"]),
            exchange=str(e_raw.get("exchange", "bingx")),
            symbol=str(e_raw.get("symbol", "SOLUSDT")),
            ts=int(e_raw["ts"]),
            received_ts=int(e_raw["received_ts"]),
            direction=str(e_raw["direction"]),
        )
        cfg = Config(**dict(case_input.get("config") or {}))
        extra = case_input.get("extra_features")
        decision = analyze(
            event,
            candles,
            quote,
            int(case_input["now"]),
            config=cfg,
            extra_features=extra,
        )
        out: dict[str, Any] = {
            "status": decision.status,
            "reason": decision.reason,
        }
        if decision.signal is not None:
            sig = decision.signal
            out.update(
                {
                    "direction": sig.side,
                    "pullback_candles": sig.pullback_candles,
                    "entry": sig.entry,
                    "stop_loss": sig.stop_loss,
                    "tp1": sig.tp1,
                    "tp2": sig.tp2,
                    "sl_stage1": sig.sl_stage1,
                    "be_trigger": sig.be_trigger,
                    "be_stop": sig.be_stop,
                    "score": sig.score,
                    "grade": sig.grade,
                    "total_friction_ticks": sig.total_friction_ticks,
                    "cost_stop_ticks": sig.cost_stop_ticks,
                    "cost_tp_ticks": sig.cost_tp_ticks,
                }
            )
        elif decision.metrics is not None:
            out.update(
                {
                    "score": decision.metrics.score,
                    "grade": decision.metrics.grade,
                    "pullback_candles": decision.metrics.pullback_candles,
                }
            )
        return out

    if kind == "sync_quote":
        r = case_input["ref_quote"]
        e = case_input["exec_quote"]
        ref_snap = VenueQuoteSnapshot(
            venue=str(r["venue"]),
            symbol=str(r["symbol"]),
            api_symbol=str(r["api_symbol"]),
            bid_raw=Decimal(str(r["bid"])),
            ask_raw=Decimal(str(r["ask"])),
            mid_raw=(Decimal(str(r["bid"])) + Decimal(str(r["ask"]))) / Decimal("2"),
            spread_pct_raw=Decimal(str(r.get("spread_pct", "0.01"))),
            bid_ticks=int(r["bid_ticks"]),
            ask_ticks=int(r["ask_ticks"]),
            spread_ticks=int(r["ask_ticks"]) - int(r["bid_ticks"]),
            exchange_event_ts_ms=int(r["ts_ms"]),
            request_sent_ts_ms=int(r["ts_ms"]),
            response_received_ts_ms=int(r["ts_ms"]),
            network_rtt_ms=5,
            quote_age_ms=int(r.get("age_ms", 10)),
            clock_offset_ms=0,
            timestamp_source=TS_SOURCE_EXCHANGE_EVENT,
            timestamp_reliability=TS_RELIABLE,
        )
        exec_snap = VenueQuoteSnapshot(
            venue=str(e["venue"]),
            symbol=str(e["symbol"]),
            api_symbol=str(e["api_symbol"]),
            bid_raw=Decimal(str(e["bid"])),
            ask_raw=Decimal(str(e["ask"])),
            mid_raw=(Decimal(str(e["bid"])) + Decimal(str(e["ask"]))) / Decimal("2"),
            spread_pct_raw=Decimal(str(e.get("spread_pct", "0.01"))),
            bid_ticks=int(e["bid_ticks"]),
            ask_ticks=int(e["ask_ticks"]),
            spread_ticks=int(e["ask_ticks"]) - int(e["bid_ticks"]),
            exchange_event_ts_ms=int(e["ts_ms"]),
            request_sent_ts_ms=int(e["ts_ms"]),
            response_received_ts_ms=int(e["ts_ms"]),
            network_rtt_ms=5,
            quote_age_ms=int(e.get("age_ms", 10)),
            clock_offset_ms=0,
            timestamp_source=TS_SOURCE_EXCHANGE_EVENT,
            timestamp_reliability=TS_RELIABLE,
        )
        res = evaluate_synchronized_quotes(
            ref_snap,
            exec_snap,
            reference_exchange=str(r["venue"]),
            reference_symbol=str(r["symbol"]),
            execution_exchange=str(e["venue"]),
            execution_symbol=str(e["symbol"]),
            price_scale=Decimal(str(case_input.get("price_scale", "1"))),
            max_ref_age_ms=int(case_input.get("max_ref_age_ms", 2000)),
            max_exec_age_ms=int(case_input.get("max_exec_age_ms", 1500)),
            max_skew_ms=int(case_input.get("max_skew_ms", 1000)),
            basis_threshold_pct=Decimal(str(case_input.get("max_venue_desync_pct", "0.08"))),
        )
        return {
            "status": res.status,
            "reject_reason": res.reject_reason,
            "abs_basis_pct": str(res.abs_basis_pct.quantize(Decimal("0.0001")))
            if res.abs_basis_pct is not None
            else None,
        }

    if kind == "exit_stage":
        state = ExitState(
            stage=ExitStage(str(case_input["initial_stage"])),
            sl_ticks=int(case_input["initial_sl_ticks"]),
            sl_active_since_ms=int(case_input["initial_ts_ms"]),
        )
        for step in case_input["steps"]:
            kwargs: dict[str, Any] = {
                "side": str(case_input["side"]),
                "event": str(step["event"]),
                "event_ts_ms": int(step["event_ts_ms"]),
                "entry_ticks": int(case_input["entry_ticks"]),
                "d_ticks": int(case_input["d_ticks"]),
                "cost_stop_ticks": int(case_input["cost_stop_ticks"]),
            }
            for opt in (
                "stage1_sl_retain_d_ratio",
                "trail_buffer_ticks",
                "runner_steps",
                "current_bid_ticks",
                "current_ask_ticks",
            ):
                if opt in step:
                    kwargs[opt] = step[opt]
            for ck in ("c_prev1", "c_prev2"):
                if ck in step and step[ck] is not None:
                    cd = step[ck]
                    kwargs[ck] = Candle(
                        ts=int(cd["ts"]),
                        open=int(cd["open"]),
                        high=int(cd["high"]),
                        low=int(cd["low"]),
                        close=int(cd["close"]),
                        volume=float(cd["volume"]),
                    )
            state = advance_exit_stage(state, **kwargs)
        return {
            "stage": state.stage.value,
            "sl_ticks": state.sl_ticks,
            "sl_active_since_ms": state.sl_active_since_ms,
        }

    if kind == "trade_plan":
        cfg = Config(**dict(case_input.get("config") or {}))
        plan = build_trade_plan(
            grade=str(case_input["grade"]),
            equity_usd=float(case_input["equity_usd"]),
            entry_ticks=int(case_input["entry_ticks"]),
            stop_ticks=int(case_input["stop_ticks"]),
            cost_stop_ticks=int(case_input["cost_stop_ticks"]),
            tick_size=float(case_input["tick_size"]),
            qty_step=float(case_input["qty_step"]),
            min_qty=float(case_input["min_qty"]),
            max_leverage=float(case_input.get("max_leverage", 3.0)),
            config=cfg,
        )
        return {
            "total_steps": plan.total_steps,
            "tp1_steps": plan.tp1_steps,
            "tp2_steps": plan.tp2_steps,
            "runner_steps": plan.runner_steps,
            "lot_split_degraded": plan.lot_split_degraded,
            "lot_step_distortion": plan.lot_step_distortion,
            "steps_conserved": (plan.tp1_steps + plan.tp2_steps + plan.runner_steps == plan.total_steps),
        }

    raise ValueError(f"Unsupported golden case kind: {kind!r}")


def _golden_paths() -> list[Path]:
    return sorted(GOLDEN_DIR.glob("*.json"))


def test_golden_suite_completeness():
    paths = _golden_paths()
    assert len(paths) >= 15, f"Expected >= 15 golden master cases, found {len(paths)}"


@pytest.mark.parametrize(
    "case_path",
    _golden_paths(),
    ids=lambda p: p.stem,
)
def test_golden_trading_decision(case_path: Path):
    case = json.loads(case_path.read_text(encoding="utf-8"))
    actual = run_apc_case(case["input"])
    expected = case["expected"]

    for field, expected_value in expected.items():
        assert field in actual, f"{case['case_id']}: missing field {field!r}"
        assert actual[field] == expected_value, (
            f"{case['case_id']}: {field} changed from {expected_value!r} to {actual[field]!r}"
        )
