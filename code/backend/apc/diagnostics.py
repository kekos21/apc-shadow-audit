"""Pure deterministic full rejection diagnostics for APC (v1.2.4).

The module never performs network requests and never reads future data
(RULE 08, RULE 14, RULE 15). It works only with an immutable snapshot of
market/candle/quote/context data captured at ``decision_ts``.
"""
from __future__ import annotations

from dataclasses import replace
from decimal import Decimal
import json
import math
import statistics
from typing import Any, Mapping, Optional, Sequence

from .economics import (
    NO_FEASIBLE_STOP_INTERVAL,
    calculate_friction_metrics,
    calculate_stop_feasibility,
    floor_int,
)
from .engine import (
    Candle,
    Config,
    EvalMetrics,
    Quote,
    calculate_score,
    ceil_bps_ticks,
    check_confirmation_candle,
    compute_entry_and_friction,
    normalize_direction,
    price_to_ticks,
)
from .lifecycle import infer_reference_tick_size
from .market_data import RawCandle, quantize_raw_candles

CHECK_PASS = "PASS"
CHECK_FAIL = "FAIL"
CHECK_NOT_EVALUATED = "NOT_EVALUATED"
CHECK_INSUFFICIENT_DATA = "INSUFFICIENT_DATA"

NEARMISS_TRUE = "TRUE_NEAR_MISS"
NEARMISS_PARTIAL = "PARTIAL_NEAR_MISS"
NEARMISS_DATA_INCOMPLETE = "DATA_INCOMPLETE"

_OPTIONAL_LAZY_CONTEXT_CHECKS = frozenset({"funding", "btc_adverse", "htf_wall"})

# Mandatory atomic checks required before a single-failure evaluation can be
# promoted to TRUE_NEAR_MISS / FULL_MODEL. Indexed by signal model version
# (and optional stage subset for stage-scoped diagnostics).
MANDATORY_CHECKS_BY_VERSION: dict[str, tuple[str, ...]] = {
    "1.2.1": (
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
    ),
}

MANDATORY_CHECKS_BY_STAGE: dict[str, tuple[str, ...]] = {
    "STRUCTURAL": (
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
    ),
    "FULL": MANDATORY_CHECKS_BY_VERSION["1.2.1"],
}

CHECK_GROUPS = (
    "DATA",
    "EVENT",
    "IMPULSE",
    "PULLBACK",
    "CONFIRMATION",
    "EXECUTION",
    "ECONOMICS",
    "CONTEXT",
    "RISK",
)

FUNNEL_STAGE_KEYS = (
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

_TECHNICAL_DATA_REASONS = frozenset(
    {
        "NOT_ENOUGH_CANDLES",
        "CANDLE_GAP",
        "EXCHANGE_HTTP_ERROR",
        "MISSING_BID_ASK",
        "REFERENCE_CONTINUITY_BROKEN",
        "REFERENCE_UNAVAILABLE",
        "MISSING_CONTRACT_SPEC",
        "INVALID_SYMBOL_MAPPING",
        "INVALID_PRICE_SCALE",
        "SYMBOL_NOT_FOUND",
        "INSUFFICIENT_DATA",
    }
)

_GROUP_FAIL_PRIORITY = {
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


def _get(obj: Any, key: str, default: Any = None) -> Any:
    if isinstance(obj, Mapping):
        return obj.get(key, default)
    return getattr(obj, key, default)


def _finite(value: Any) -> Optional[float]:
    if value is None or isinstance(value, bool):
        return None
    try:
        result = float(value)
    except (TypeError, ValueError):
        return None
    return result if math.isfinite(result) else None


def _round(value: Optional[float], digits: int = 6) -> Optional[float]:
    if value is None:
        return None
    return round(float(value), digits)


def _item(
    group: str,
    status: str,
    *,
    value: Any = None,
    threshold: Optional[str] = None,
    reason: Optional[str] = None,
) -> dict[str, Any]:
    return {
        "group": group,
        "status": status,
        "value": value,
        "threshold": threshold,
        "reason": reason,
    }


def _merge_group_status(group: str, items: Sequence[dict[str, Any]]) -> str:
    statuses = [str(item.get("status")) for item in items]
    if not statuses:
        return CHECK_NOT_EVALUATED
    if CHECK_FAIL in statuses:
        return CHECK_FAIL
    if group in ("DATA", "EXECUTION"):
        if CHECK_INSUFFICIENT_DATA in statuses:
            return CHECK_INSUFFICIENT_DATA
        if CHECK_PASS in statuses:
            return CHECK_PASS
        return CHECK_NOT_EVALUATED
    if group == "CONTEXT":
        # Optional context filters (funding, BTC 5m, HTF) may be unavailable;
        # they must never mark CONTEXT as failed or insufficient if an
        # available context filter passed (RULE 14).
        if CHECK_PASS in statuses:
            return CHECK_PASS
        if CHECK_INSUFFICIENT_DATA in statuses:
            return CHECK_INSUFFICIENT_DATA
        return CHECK_NOT_EVALUATED
    if CHECK_INSUFFICIENT_DATA in statuses and CHECK_PASS not in statuses:
        return CHECK_INSUFFICIENT_DATA
    if CHECK_PASS in statuses:
        return CHECK_PASS
    return CHECK_NOT_EVALUATED


def _raw_candles_from_any(candles: Any) -> tuple[list[RawCandle], bool]:
    """Normalize candle objects/mappings to RawCandle; return (list, quantized_flag)."""
    out: list[RawCandle] = []
    quantized_input = False
    if candles is None:
        return out, quantized_input
    if isinstance(candles, (str, bytes, Mapping)):
        try:
            if isinstance(candles, str):
                candles = json.loads(candles)
        except Exception:
            return out, quantized_input
    if not isinstance(candles, (list, tuple)):
        return out, quantized_input
    for item in candles:
        ts = _get(item, "ts", None)
        if ts is None:
            ts = _get(item, "t", None)
        if ts is None:
            continue
        try:
            ts_int = int(ts)
        except (TypeError, ValueError):
            continue
        if isinstance(item, RawCandle):
            out.append(item)
            continue
        if isinstance(item, Candle):
            quantized_input = True
            from decimal import Decimal as _Dec

            out.append(
                RawCandle(
                    ts=ts_int,
                    open=_Dec(int(item.open)),
                    high=_Dec(int(item.high)),
                    low=_Dec(int(item.low)),
                    close=_Dec(int(item.close)),
                    volume=float(item.volume),
                )
            )
            continue
        if isinstance(item, Mapping):
            o = item.get("open", item.get("o"))
            h = item.get("high", item.get("h"))
            l = item.get("low", item.get("l"))
            c = item.get("close", item.get("c"))
            if o is None or h is None or l is None or c is None:
                o, h, l, c = (
                    item.get("open_raw"),
                    item.get("high_raw"),
                    item.get("low_raw"),
                    item.get("close_raw"),
                )
            try:
                out.append(
                    RawCandle(
                        ts=ts_int,
                        open=Decimal(str(o)),
                        high=Decimal(str(h)),
                        low=Decimal(str(l)),
                        close=Decimal(str(c)),
                        volume=float(item.get("volume", item.get("v", 0.0)) or 0.0),
                    )
                )
            except Exception:
                continue
            continue
        # Generic object with OHLC attributes.
        try:
            o = getattr(item, "open")
            h = getattr(item, "high")
            l = getattr(item, "low")
            c = getattr(item, "close")
            out.append(
                RawCandle(
                    ts=ts_int,
                    open=Decimal(str(o)),
                    high=Decimal(str(h)),
                    low=Decimal(str(l)),
                    close=Decimal(str(c)),
                    volume=float(getattr(item, "volume", 0.0) or 0.0),
                )
            )
        except Exception:
            continue
    return out, quantized_input


def _config_from_snapshot(snapshot: Mapping[str, Any]) -> Config:
    cfg = _get(snapshot, "config", None)
    if cfg is None:
        cfg = _get(snapshot, "engine_config", None)
    if isinstance(cfg, Config):
        return cfg
    if isinstance(cfg, Mapping):
        names = set(Config.__dataclass_fields__.keys())
        kwargs = {k: v for k, v in cfg.items() if k in names}
        try:
            return Config(**kwargs)
        except Exception:
            return Config()
    return Config()


def _runner_param(runner_cfg: Any, snapshot: Mapping[str, Any], name: str, default: Any) -> Any:
    if runner_cfg is not None:
        value = _get(runner_cfg, name, None)
        if value is not None:
            return value
    value = _get(snapshot, name, None)
    if value is not None:
        return value
    return default


def _decision_sec_from_snapshot(snapshot: Mapping[str, Any]) -> Optional[int]:
    for key in ("decision_sec", "decision_now_sec", "now_sec"):
        value = _get(snapshot, key, None)
        if value is not None:
            try:
                return int(value)
            except (TypeError, ValueError):
                pass
    for key in ("decision_ts_ms", "now_ms"):
        value = _get(snapshot, key, None)
        if value is not None:
            try:
                return int(value) // 1000
            except (TypeError, ValueError):
                pass
    value = _get(snapshot, "decision_ts", None)
    if value is not None:
        try:
            raw = int(value)
            return raw // 1000 if abs(raw) >= 10**11 else raw
        except (TypeError, ValueError):
            pass
    return None


def _normalize_k_list(value: Any) -> list[int]:
    if value is None:
        return []
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except (TypeError, ValueError):
            try:
                value = [int(value)]
            except (TypeError, ValueError):
                return []
    if not isinstance(value, (list, tuple, set)):
        try:
            return [int(value)]
        except (TypeError, ValueError):
            return []
    result: set[int] = set()
    for item in value:
        try:
            result.add(int(item))
        except (TypeError, ValueError):
            continue
    return sorted(result)


def _extract_sync(snapshot: Mapping[str, Any]) -> Any:
    sync = _get(snapshot, "sync_quote", None)
    if sync is None:
        sync = _get(snapshot, "sync_result", None)
    if sync is None:
        sync = _get(snapshot, "synchronized_quote", None)
    if sync is not None:
        return sync
    quotes = _get(snapshot, "quotes", None)
    venue = _get(snapshot, "execution_venue", None)
    if venue is None:
        venue = _get(snapshot, "venue", None)
    if isinstance(quotes, Mapping):
        if venue is not None and venue in quotes:
            return quotes[venue]
        for value in quotes.values():
            if not isinstance(value, BaseException):
                return value
    return None


def _extract_exec_quote(snapshot: Mapping[str, Any], sync: Any) -> Any:
    exec_quote = _get(snapshot, "exec_quote", None)
    if exec_quote is None and sync is not None:
        exec_quote = _get(sync, "exec_quote", None)
    if exec_quote is None:
        exec_quote = _get(snapshot, "quote", None)
    return exec_quote


def _extract_meta(snapshot: Mapping[str, Any]) -> Any:
    meta = _get(snapshot, "exec_meta", None)
    if meta is None:
        meta = _get(snapshot, "meta", None)
    if meta is None:
        meta = _get(snapshot, "contract_meta", None)
    return meta


def _sync_value(sync: Any, name: str, default: Any = None) -> Any:
    if sync is None:
        return default
    return _get(sync, name, default)


def _decimal_or_none(value: Any) -> Optional[Decimal]:
    if value is None or isinstance(value, bool):
        return None
    try:
        result = Decimal(str(value))
    except Exception:
        return None
    return result if result.is_finite() else None


def _quote_raw_ticks(
    exec_quote: Any,
    meta: Any,
    snapshot: Mapping[str, Any],
) -> tuple[Optional[int], Optional[int], Optional[Decimal]]:
    """Return (bid_ticks, ask_ticks, tick_size) for the execution quote."""
    tick = _get(meta, "tick_size", None) if meta is not None else None
    if tick is None:
        tick = _get(snapshot, "tick_size", None)
    if tick is None and exec_quote is not None:
        tick = _get(exec_quote, "tick_size", None)
    tick_dec = _decimal_or_none(tick)
    bid_ticks = _get(exec_quote, "bid_ticks", None) if exec_quote is not None else None
    ask_ticks = _get(exec_quote, "ask_ticks", None) if exec_quote is not None else None
    if bid_ticks is None:
        bid_ticks = _get(snapshot, "bid_ticks", None)
    if ask_ticks is None:
        ask_ticks = _get(snapshot, "ask_ticks", None)
    if bid_ticks is not None and ask_ticks is not None:
        try:
            return int(bid_ticks), int(ask_ticks), tick_dec or Decimal("1")
        except (TypeError, ValueError):
            pass
    bid_raw = _get(exec_quote, "bid_raw", None) if exec_quote is not None else None
    ask_raw = _get(exec_quote, "ask_raw", None) if exec_quote is not None else None
    bid_int = _get(exec_quote, "bid", None) if exec_quote is not None else None
    ask_int = _get(exec_quote, "ask", None) if exec_quote is not None else None
    if bid_raw is None and ask_raw is None and bid_int is not None and ask_int is not None:
        try:
            return int(bid_int), int(ask_int), tick_dec or Decimal("1")
        except (TypeError, ValueError):
            pass
    if bid_raw is None:
        bid_raw = bid_int if bid_int is not None else _get(snapshot, "bid", None)
    if ask_raw is None:
        ask_raw = ask_int if ask_int is not None else _get(snapshot, "ask", None)
    if bid_raw is None or ask_raw is None or tick_dec is None or tick_dec <= 0:
        return None, None, tick_dec
    try:
        return (
            int(price_to_ticks(Decimal(str(bid_raw)), tick_dec)),
            int(price_to_ticks(Decimal(str(ask_raw)), tick_dec)),
            tick_dec,
        )
    except Exception:
        return None, None, tick_dec


def _spread_pct_value(sync: Any, exec_quote: Any, snapshot: Mapping[str, Any]) -> Optional[Decimal]:
    for source in (sync, exec_quote, snapshot):
        if source is None:
            continue
        value = _get(source, "spread_pct_raw", None)
        dec = _decimal_or_none(value)
        if dec is not None:
            return dec
    return None


def _compute_basis_fallback(
    exec_quote: Any,
    ref_quote: Any,
    meta: Any,
    sync: Any,
    snapshot: Mapping[str, Any],
) -> Optional[Decimal]:
    abs_basis = _decimal_or_none(_sync_value(sync, "abs_basis_pct"))
    if abs_basis is not None:
        return abs(abs_basis)
    return _decimal_or_none(_get(snapshot, "abs_basis_pct", None))


def hypothesis_stage_depth(
    stage_results: Mapping[str, Any],
    stage_order: Sequence[str] = FUNNEL_STAGE_KEYS,
) -> int:
    """Return length of the continuous valid prefix on a single hypothesis."""
    depth = 0
    for key in stage_order:
        raw = stage_results.get(key, False)
        if isinstance(raw, str):
            passed = raw == CHECK_PASS
        else:
            passed = bool(raw)
        if not passed:
            break
        depth += 1
    return depth


def aggregate_candidate_funnel(
    hypotheses: Sequence[Mapping[str, Any]],
    stage_order: Sequence[str] = FUNNEL_STAGE_KEYS,
) -> dict[str, bool]:
    """Aggregate multiple hypotheses by max continuous prefix depth (no Frankenstein)."""
    best_depth = max(
        (hypothesis_stage_depth(h, stage_order) for h in hypotheses if isinstance(h, Mapping)),
        default=0,
    )
    return {
        key: idx < best_depth
        for idx, key in enumerate(stage_order)
    }


def validate_funnel_monotonic(
    counts: Mapping[str, int],
    stage_order: Sequence[str] = FUNNEL_STAGE_KEYS,
) -> None:
    """Verify every stage count is non-negative and monotonically non-increasing."""
    previous: Optional[int] = None
    for stage in stage_order:
        if stage not in counts:
            continue
        current = int(counts[stage])
        if current < 0:
            raise ValueError(f"NEGATIVE_FUNNEL_COUNT:{stage}")
        if previous is not None and current > previous:
            raise ValueError(f"NON_MONOTONIC_FUNNEL:{stage}")
        previous = current


def classify_nearmiss_tier(
    checks: Mapping[str, Any],
    *,
    model_version: Optional[str] = None,
    stage: Optional[str] = None,
) -> dict[str, Any]:
    """Classify a single-failure evaluation into TRUE / PARTIAL / DATA_INCOMPLETE.

    ``TRUE_NEAR_MISS`` is granted only when exactly one atomic check failed AND
    every other mandatory check for the applicable model version and stage is
    present, was actually evaluated, and passed (optional lazy context checks
    such as ``htf_wall`` or optional ``funding`` / ``btc_adverse`` are listed
    explicitly in ``unverified_checks`` rather than silently treated as passed).
    Missing mandatory keys are never silently treated as ``PASS``.
    """
    items = checks.get("items") if isinstance(checks, Mapping) else None
    groups = checks.get("groups") if isinstance(checks, Mapping) else None
    if not isinstance(items, Mapping):
        items = checks if isinstance(checks, Mapping) else {}
    if not isinstance(groups, Mapping):
        groups = {}

    failed = [
        str(k)
        for k, v in items.items()
        if isinstance(v, Mapping) and v.get("status") == CHECK_FAIL
    ]
    if len(failed) != 1:
        return {
            "nearmiss_tier": None,
            "nearmiss_scope": None,
            "unverified_checks": [],
        }

    failed_key = failed[0]
    ver_key = str(model_version or "1.2.1")
    stage_key = str(stage or "FULL").upper()
    if stage is not None and stage_key in MANDATORY_CHECKS_BY_STAGE:
        mandatory_keys = MANDATORY_CHECKS_BY_STAGE[stage_key]
    else:
        mandatory_keys = MANDATORY_CHECKS_BY_VERSION.get(
            ver_key, MANDATORY_CHECKS_BY_VERSION["1.2.1"]
        )

    has_required_insufficient = False
    has_required_not_evaluated = False
    missing_mandatory: list[str] = []
    unverified_set: set[str] = set()

    # 1) Verify every mandatory check for the applicable version/stage is present
    #    and actually evaluated (a missing key is NEVER equal to PASS).
    for req_key in mandatory_keys:
        if req_key == failed_key:
            continue
        val = items.get(req_key)
        if not isinstance(val, Mapping):
            missing_mandatory.append(req_key)
            unverified_set.add(req_key)
            has_required_not_evaluated = True
            continue
        status = str(val.get("status") or CHECK_NOT_EVALUATED)
        if status == CHECK_INSUFFICIENT_DATA:
            unverified_set.add(req_key)
            has_required_insufficient = True
        elif status != CHECK_PASS:
            unverified_set.add(req_key)
            has_required_not_evaluated = True

    # 2) Inspect any additional keys present in items (including optional lazy
    #    context checks and extra custom checks from legacy/extended payloads).
    mandatory_set = set(mandatory_keys)
    for key, val in items.items():
        key_str = str(key)
        if key_str == failed_key or key_str in mandatory_set or not isinstance(val, Mapping):
            continue
        status = str(val.get("status") or CHECK_NOT_EVALUATED)
        is_optional = key_str in _OPTIONAL_LAZY_CONTEXT_CHECKS
        if status in (CHECK_NOT_EVALUATED, CHECK_INSUFFICIENT_DATA):
            unverified_set.add(key_str)
        if is_optional:
            continue
        if status == CHECK_INSUFFICIENT_DATA:
            has_required_insufficient = True
        elif status != CHECK_PASS:
            has_required_not_evaluated = True

    if str(groups.get("CONTEXT") or "") == CHECK_INSUFFICIENT_DATA:
        has_required_insufficient = True

    unverified = sorted(unverified_set)
    if has_required_insufficient:
        tier = NEARMISS_DATA_INCOMPLETE
        scope = "DATA_INCOMPLETE"
    elif has_required_not_evaluated:
        tier = NEARMISS_PARTIAL
        scope = "INCOMPLETE_SCHEMA" if missing_mandatory else "PARTIAL_PIPELINE"
    else:
        tier = NEARMISS_TRUE
        scope = "FULL_MODEL" if not unverified else "CORE_AND_EXECUTION_VERIFIED"

    return {
        "nearmiss_tier": tier,
        "nearmiss_scope": scope,
        "unverified_checks": unverified,
    }


def merge_stage_flags(
    existing_flags: Mapping[str, bool],
    new_flags: Mapping[str, bool],
) -> dict[str, bool]:
    """Monotone logical OR of candidate funnel stage flags (RULE 14/PHASE 3)."""
    merged: dict[str, bool] = {str(k): bool(v) for k, v in (existing_flags or {}).items()}
    for key, value in (new_flags or {}).items():
        merged[str(key)] = bool(merged.get(str(key))) or bool(value)
    return merged


def apply_stage_prefix(stage_results: Mapping[str, bool]) -> dict[str, bool]:
    """Enforce the monotone ladder on one evaluation/hypothesis."""
    depth = hypothesis_stage_depth(stage_results, FUNNEL_STAGE_KEYS)
    return {key: idx < depth for idx, key in enumerate(FUNNEL_STAGE_KEYS)}


def update_candidate_stage_flags(
    existing_flags: Any,
    new_stage_results: Any,
) -> dict[str, bool]:
    """Apply prefix chain to each hypothesis and aggregate by max prefix depth."""
    if not isinstance(existing_flags, Mapping) and hasattr(
        existing_flags, "stage_flags_json"
    ):
        try:
            existing_flags = json.loads(
                getattr(existing_flags, "stage_flags_json") or "{}"
            )
        except (TypeError, ValueError):
            existing_flags = {}
    if not isinstance(existing_flags, Mapping):
        existing_flags = {}
    if isinstance(new_stage_results, Mapping) and "stage_flags" in new_stage_results and isinstance(new_stage_results.get("stage_flags"), Mapping):
        new_stage_results = new_stage_results["stage_flags"]
    if not isinstance(new_stage_results, Mapping):
        new_stage_results = {}
    return aggregate_candidate_funnel(
        (existing_flags, new_stage_results),
        FUNNEL_STAGE_KEYS,
    )


def _select_raw_window(
    raw_by_ts: Mapping[int, RawCandle],
    impulse_close_ts: int,
    k: Optional[int],
) -> tuple[list[RawCandle], Optional[RawCandle], list[RawCandle], Optional[RawCandle]]:
    history = [
        raw_by_ts[ts]
        for ts in (impulse_close_ts - 60 * i for i in range(21, 0, -1))
        if ts in raw_by_ts
    ]
    impulse = raw_by_ts.get(impulse_close_ts)
    pullback: list[RawCandle] = []
    confirmation: Optional[RawCandle] = None
    if k is not None and k >= 1:
        for index in range(1, k + 1):
            ts = impulse_close_ts + 60 * index
            if ts in raw_by_ts:
                pullback.append(raw_by_ts[ts])
        c_ts = impulse_close_ts + 60 * (k + 1)
        confirmation = raw_by_ts.get(c_ts)
    return history, impulse, pullback, confirmation


def _item_order(item_key: str) -> int:
    return 0


def _nearmiss_group_priority(group: str) -> int:
    return _GROUP_FAIL_PRIORITY.get(str(group), 0)


def build_diagnostic_report(frozen_snapshot: Mapping[str, Any]) -> dict[str, Any]:
    """Build the complete 9-group diagnostics report from an immutable snapshot."""
    snapshot: Mapping[str, Any] = frozen_snapshot if isinstance(frozen_snapshot, Mapping) else {}
    cfg = _config_from_snapshot(snapshot)
    runner_cfg = _get(snapshot, "runner_config", None)
    if runner_cfg is None:
        runner_cfg = _get(snapshot, "runner", None)
    decision_sec = _decision_sec_from_snapshot(snapshot)
    if decision_sec is None:
        decision_sec = 0

    event = _get(snapshot, "event", None)
    context = _get(snapshot, "context", None)
    context = dict(context) if isinstance(context, Mapping) else {}
    portfolio = _get(snapshot, "portfolio", None)
    portfolio = dict(portfolio) if isinstance(portfolio, Mapping) else {}

    symbol = str(_get(snapshot, "symbol", "") or _get(context, "symbol", "") or "")
    direction_raw = _get(snapshot, "direction", None)
    if direction_raw is None and event is not None:
        direction_raw = _get(event, "direction", None)
    if direction_raw is None:
        direction_raw = _get(context, "direction", None)
    direction = normalize_direction(direction_raw)
    side = direction if direction in ("LONG", "SHORT") else None

    # ------------------------------------------------------------------
    # 1. DATA group
    # ------------------------------------------------------------------
    raw_all, quantized_input = _raw_candles_from_any(
        _get(snapshot, "candles", None)
        if _get(snapshot, "candles", None) is not None
        else _get(snapshot, "raw_candles", None)
    )
    by_ts: dict[int, RawCandle] = {}
    for raw in raw_all:
        if raw.ts <= decision_sec:
            by_ts[int(raw.ts)] = raw
    raw_sorted = [by_ts[ts] for ts in sorted(by_ts.keys())]
    closed_count = len(raw_sorted)

    data_items: dict[str, dict[str, Any]] = {}
    if closed_count >= 24:
        data_items["candles_data"] = _item(
            "DATA", CHECK_PASS, value=closed_count, threshold=">= 24", reason=None
        )
    else:
        data_items["candles_data"] = _item(
            "DATA",
            CHECK_INSUFFICIENT_DATA,
            value=closed_count,
            threshold=">= 24",
            reason="NOT_ENOUGH_CANDLES",
        )

    mapping_reason = _get(snapshot, "mapping_error_reason", None) or _get(
        context, "mapping_error_reason", None
    )
    if mapping_reason is None:
        mapping_valid = _get(snapshot, "symbol_mapping_valid", None)
        if mapping_valid is False:
            mapping_reason = "INVALID_SYMBOL_MAPPING"
    if mapping_reason is not None:
        data_items["symbol_mapping"] = _item(
            "DATA",
            CHECK_INSUFFICIENT_DATA,
            value=0.0,
            threshold="valid",
            reason=str(mapping_reason),
        )
    else:
        data_items["symbol_mapping"] = _item(
            "DATA", CHECK_PASS, value=1.0, threshold="valid", reason=None
        )

    # ------------------------------------------------------------------
    # 2. EVENT group (separates registration age from candidate TTL — RULE 06)
    # ------------------------------------------------------------------
    candidate = _get(snapshot, "candidate", None)
    event_ts_val = None
    if event is not None:
        for key in ("event_market_ts", "event_ts", "ts"):
            event_ts_val = _get(event, key, None)
            if event_ts_val is not None:
                break
    if event_ts_val is None:
        for key in ("event_market_ts", "event_ts", "event_ts_sec"):
            event_ts_val = _get(snapshot, key, None)
            if event_ts_val is not None:
                break
    max_event_age = int(
        _runner_param(runner_cfg, snapshot, "max_event_age_for_registration_sec", 180)
    )
    candidate_ttl_sec = int(
        _runner_param(runner_cfg, snapshot, "candidate_ttl_sec", 420)
    )
    if event_ts_val is None:
        event_items = {
            "event_validity": _item(
                "EVENT",
                CHECK_INSUFFICIENT_DATA,
                value=None,
                threshold=f"<= {max_event_age}s",
                reason="INVALID_EVENT_TIME",
            )
        }
        event_age_sec: Optional[int] = None
    else:
        try:
            event_ts_int = int(event_ts_val)
            event_age_sec = max(0, int(decision_sec) - event_ts_int)
            cand_created = _get(candidate, "created_ts", None) if candidate is not None else None
            cand_expires = _get(candidate, "expires_ts", None) if candidate is not None else None
            if cand_created is not None and int(cand_created) > 0:
                reg_age_sec = max(0, int(cand_created) - event_ts_int)
                ttl_expired = bool(
                    cand_expires is not None
                    and int(cand_expires) > 0
                    and int(decision_sec) > int(cand_expires)
                )
                if event_ts_int > decision_sec or reg_age_sec > max_event_age:
                    event_items = {
                        "event_validity": _item(
                            "EVENT",
                            CHECK_FAIL,
                            value=reg_age_sec,
                            threshold=f"reg<={max_event_age}s ttl<={candidate_ttl_sec}s",
                            reason="INVALID_EVENT_TIME",
                        )
                    }
                elif ttl_expired:
                    event_items = {
                        "event_validity": _item(
                            "EVENT",
                            CHECK_FAIL,
                            value=event_age_sec,
                            threshold=f"reg<={max_event_age}s ttl<={candidate_ttl_sec}s",
                            reason="CANDIDATE_TTL_EXPIRED",
                        )
                    }
                else:
                    event_items = {
                        "event_validity": _item(
                            "EVENT",
                            CHECK_PASS,
                            value=reg_age_sec,
                            threshold=f"reg<={max_event_age}s ttl<={candidate_ttl_sec}s",
                            reason=None,
                        )
                    }
            elif event_ts_int > decision_sec or event_age_sec > max_event_age:
                event_items = {
                    "event_validity": _item(
                        "EVENT",
                        CHECK_FAIL,
                        value=event_age_sec,
                        threshold=f"<= {max_event_age}s",
                        reason="INVALID_EVENT_TIME",
                    )
                }
            else:
                event_items = {
                    "event_validity": _item(
                        "EVENT",
                        CHECK_PASS,
                        value=event_age_sec,
                        threshold=f"<= {max_event_age}s",
                        reason=None,
                    )
                }
        except (TypeError, ValueError):
            event_age_sec = None
            event_items = {
                "event_validity": _item(
                    "EVENT",
                    CHECK_INSUFFICIENT_DATA,
                    value=None,
                    threshold=f"<= {max_event_age}s",
                    reason="INVALID_EVENT_TIME",
                )
            }

    # ------------------------------------------------------------------
    # 3. Structural window and impulse
    # ------------------------------------------------------------------
    impulse_close_raw = _get(snapshot, "impulse_close_ts", None)
    if impulse_close_raw is None:
        impulse_close_raw = _get(candidate, "impulse_close_ts", None)
    if impulse_close_raw is None:
        impulse_ts: Optional[int] = (
            int(raw_sorted[-1].ts) if raw_sorted else None
        )
    else:
        try:
            impulse_ts = int(impulse_close_raw)
        except (TypeError, ValueError):
            impulse_ts = None

    k_raw = _get(snapshot, "pullback_k", None)
    if k_raw is None:
        k_raw = _get(snapshot, "k", None)
    if k_raw is None and candidate is not None:
        k_raw = _get(candidate, "active_pullback_k", None)
    k_val: Optional[int] = None
    if k_raw is not None:
        try:
            k_val = int(k_raw)
        except (TypeError, ValueError):
            k_val = None
    if k_val is None:
        inferred = _get(snapshot, "evaluated_k", None)
        if inferred is None and candidate is not None:
            inferred = _get(candidate, "evaluated_k_json", None)
        ks = _normalize_k_list(inferred)
        if ks:
            k_val = max(ks)
        elif impulse_ts is not None:
            k_val = 1

    evaluated_ks = _normalize_k_list(
        _get(snapshot, "evaluated_k", None)
        if _get(snapshot, "evaluated_k", None) is not None
        else (
            _get(candidate, "evaluated_k_json", None)
            if candidate is not None
            else None
        )
    )
    if k_val is not None and (impulse_ts is not None) and impulse_ts + 60 <= decision_sec:
        if k_val not in evaluated_ks and decision_sec >= impulse_ts + 60 * (k_val + 1):
            evaluated_ks = sorted(set(evaluated_ks + [k_val]))

    selected_window: list[RawCandle] = []
    history_raw: list[RawCandle] = []
    impulse_raw: Optional[RawCandle] = None
    pullback_raw: list[RawCandle] = []
    confirmation_raw: Optional[RawCandle] = None
    if impulse_ts is not None:
        history_raw, impulse_raw, pullback_raw, confirmation_raw = _select_raw_window(
            by_ts, impulse_ts, k_val
        )
        expected_hist = [impulse_ts - 60 * i for i in range(21, 0, -1)]
        selected_ts = [ts for ts in expected_hist if ts in by_ts]
        if impulse_raw is not None:
            selected_ts.append(impulse_ts)
        for index in range(1, (k_val or 0) + 1):
            ts = impulse_ts + 60 * index
            if ts in by_ts:
                selected_ts.append(ts)
        if k_val is not None:
            c_ts = impulse_ts + 60 * (k_val + 1)
            if c_ts in by_ts:
                selected_ts.append(c_ts)
        selected_window = [by_ts[ts] for ts in sorted(set(selected_ts))]

    # Determine a shared tick scale for quantization (prefer execution meta).
    meta = _extract_meta(snapshot)
    sync = _extract_sync(snapshot)
    exec_quote = _extract_exec_quote(snapshot, sync)
    bid_ticks, ask_ticks, tick_dec = _quote_raw_ticks(exec_quote, meta, snapshot)
    if quantized_input:
        tick_use = Decimal("1")
    elif tick_dec is not None and tick_dec > 0:
        tick_use = tick_dec
    elif selected_window:
        tick_use = infer_reference_tick_size(selected_window)
    else:
        tick_use = Decimal("1e-8")
    if selected_window and not quantized_input:
        quantized_selected = quantize_raw_candles(selected_window, tick_use, Decimal("1"))
        q_by_ts = {int(c.ts): c for c in quantized_selected}
    else:
        q_by_ts = {}
        for raw in selected_window:
            q_by_ts[int(raw.ts)] = Candle(
                ts=int(raw.ts),
                open=int(raw.open),
                high=int(raw.high),
                low=int(raw.low),
                close=int(raw.close),
                volume=float(raw.volume),
            )
    history = [
        q_by_ts[ts]
        for ts in (impulse_ts - 60 * i for i in range(21, 0, -1))
        if impulse_ts is not None and ts in q_by_ts
    ] if impulse_ts is not None else []
    impulse = q_by_ts.get(impulse_ts) if impulse_ts is not None else None
    pullback = [
        q_by_ts[impulse_ts + 60 * index]
        for index in range(1, (k_val or 0) + 1)
        if impulse_ts is not None and (impulse_ts + 60 * index) in q_by_ts
    ]
    c_ts_val = (
        impulse_ts + 60 * (k_val + 1)
        if impulse_ts is not None and k_val is not None and k_val >= 1
        else None
    )
    confirmation_candle = q_by_ts.get(c_ts_val) if c_ts_val is not None else None

    impulse_items: dict[str, dict[str, Any]] = {}
    atr: Optional[float] = None
    atr_pct: Optional[float] = None
    rvol: Optional[float] = None
    impulse_atr_val: Optional[float] = None
    body_ratio_val: Optional[float] = None
    pullback_ratio_val: Optional[float] = None
    base_volume: Optional[float] = None
    score_result = None
    structural_setup = False
    confirmation_sl_ticks: Optional[int] = None
    impulse_passed = False
    impulse_side: Optional[str] = None

    def _fill_impulse_not_evaluated(status: str, reason: Optional[str]) -> None:
        nonlocal impulse_passed
        impulse_passed = False
        for name, threshold in (
            ("atr", f"{cfg.min_atr_pct:.2f}..{cfg.max_atr_pct:.2f}%"),
            ("rvol", f">= {cfg.min_rvol:.2f}"),
            (
                "impulse_atr",
                f"{cfg.min_impulse_atr:.2f}..{cfg.max_impulse_atr:.2f}",
            ),
            ("body_ratio", f">= {cfg.min_body_ratio:.2f}"),
            ("breakout", "20-bar"),
        ):
            impulse_items[name] = _item(
                "IMPULSE", status, value=None, threshold=threshold, reason=reason
            )

    if impulse_ts is None:
        _fill_impulse_not_evaluated(CHECK_NOT_EVALUATED, None)
        impulse_items["direction_conflict"] = _item(
            "IMPULSE",
            CHECK_NOT_EVALUATED,
            value=None,
            threshold="match",
            reason=None,
        )
    elif impulse_ts > decision_sec:
        # Impulse minute is not closed yet at decision time.
        _fill_impulse_not_evaluated(CHECK_NOT_EVALUATED, None)
        impulse_items["direction_conflict"] = _item(
            "IMPULSE", CHECK_NOT_EVALUATED, value=None, threshold="match", reason=None
        )
    elif impulse is None or len(history) < 21:
        reason = (
            "NOT_ENOUGH_CANDLES"
            if closed_count < 24
            else "CANDLE_GAP"
        )
        _fill_impulse_not_evaluated(CHECK_INSUFFICIENT_DATA, reason)
        impulse_items["direction_conflict"] = _item(
            "IMPULSE",
            CHECK_INSUFFICIENT_DATA,
            value=None,
            threshold="match",
            reason=reason,
        )
    else:
        # All five impulse metrics are independent and computed together.
        try:
            from .engine import calculate_atr

            atr = calculate_atr(history)
        except Exception:
            atr = None
        if atr is not None and math.isfinite(atr) and atr > 0:
            atr_pct = atr / history[-1].close * 100.0
            ok_atr = cfg.min_atr_pct <= atr_pct <= cfg.max_atr_pct
            impulse_items["atr"] = _item(
                "IMPULSE",
                CHECK_PASS if ok_atr else CHECK_FAIL,
                value=_round(atr_pct),
                threshold=f"{cfg.min_atr_pct:.2f}..{cfg.max_atr_pct:.2f}%",
                reason=None if ok_atr else "ATR_OUT_OF_RANGE",
            )
        else:
            impulse_items["atr"] = _item(
                "IMPULSE",
                CHECK_FAIL,
                value=None,
                threshold=f"{cfg.min_atr_pct:.2f}..{cfg.max_atr_pct:.2f}%",
                reason="INVALID_ATR",
            )

        try:
            base_volume = statistics.median([c.volume for c in history[-20:]])
        except Exception:
            base_volume = None
        if base_volume is not None and math.isfinite(base_volume) and base_volume > 0:
            rvol = float(impulse.volume) / base_volume
            ok_rvol = rvol >= cfg.min_rvol
            impulse_items["rvol"] = _item(
                "IMPULSE",
                CHECK_PASS if ok_rvol else CHECK_FAIL,
                value=_round(rvol),
                threshold=f">= {cfg.min_rvol:.2f}",
                reason=None if ok_rvol else "LOW_RELATIVE_VOLUME",
            )
        else:
            impulse_items["rvol"] = _item(
                "IMPULSE",
                CHECK_FAIL,
                value=None,
                threshold=f">= {cfg.min_rvol:.2f}",
                reason="INVALID_BASE_VOLUME",
            )

        body = abs(impulse.close - impulse.open)
        rng = impulse.high - impulse.low
        if rng > 0:
            body_ratio_val = body / rng
            ok_body = body > 0 and body_ratio_val >= cfg.min_body_ratio
            impulse_items["body_ratio"] = _item(
                "IMPULSE",
                CHECK_PASS if ok_body else CHECK_FAIL,
                value=_round(body_ratio_val),
                threshold=f">= {cfg.min_body_ratio:.2f}",
                reason=(
                    None
                    if ok_body
                    else ("INVALID_IMPULSE" if body <= 0 else "WEAK_IMPULSE_BODY")
                ),
            )
        else:
            body_ratio_val = 0.0 if body <= 0 else None
            impulse_items["body_ratio"] = _item(
                "IMPULSE",
                CHECK_FAIL,
                value=_round(body_ratio_val),
                threshold=f">= {cfg.min_body_ratio:.2f}",
                reason="INVALID_IMPULSE",
            )

        if atr is not None and atr > 0:
            impulse_atr_val = body / atr
            ok_imp_atr = (
                cfg.min_impulse_atr <= impulse_atr_val <= cfg.max_impulse_atr
            ) and body > 0 and rng > 0
            impulse_items["impulse_atr"] = _item(
                "IMPULSE",
                CHECK_PASS if ok_imp_atr else CHECK_FAIL,
                value=_round(impulse_atr_val),
                threshold=f"{cfg.min_impulse_atr:.2f}..{cfg.max_impulse_atr:.2f}",
                reason=(
                    None
                    if ok_imp_atr
                    else (
                        "INVALID_IMPULSE"
                        if body <= 0 or rng <= 0
                        else "IMPULSE_OUT_OF_RANGE"
                    )
                ),
            )
        else:
            impulse_items["impulse_atr"] = _item(
                "IMPULSE",
                CHECK_FAIL,
                value=None,
                threshold=f"{cfg.min_impulse_atr:.2f}..{cfg.max_impulse_atr:.2f}",
                reason="INVALID_ATR",
            )

        if body > 0:
            if impulse.close > impulse.open:
                impulse_side = "LONG"
            elif impulse.close < impulse.open:
                impulse_side = "SHORT"
        if impulse_side == "LONG":
            breakout_ok = impulse.close > max(c.high for c in history[-20:])
        elif impulse_side == "SHORT":
            breakout_ok = impulse.close < min(c.low for c in history[-20:])
        else:
            breakout_ok = False
        impulse_items["breakout"] = _item(
            "IMPULSE",
            CHECK_PASS if breakout_ok else CHECK_FAIL,
            value=1 if breakout_ok else 0,
            threshold="20-bar",
            reason=(
                None
                if breakout_ok
                else ("INVALID_IMPULSE" if impulse_side is None else "NO_BREAKOUT")
            ),
        )
        if impulse_side is None or direction == "UNKNOWN":
            conflict_status = CHECK_PASS if impulse_side is not None or direction == "UNKNOWN" else CHECK_NOT_EVALUATED
            conflict_reason = None
            conflict_value = 0 if conflict_status == CHECK_PASS else None
        elif direction in ("LONG", "SHORT") and direction != impulse_side:
            conflict_status = CHECK_FAIL
            conflict_reason = "DIRECTION_CONFLICT"
            conflict_value = 1
        else:
            conflict_status = CHECK_PASS
            conflict_reason = None
            conflict_value = 0
        impulse_items["direction_conflict"] = _item(
            "IMPULSE",
            conflict_status,
            value=conflict_value,
            threshold="match",
            reason=conflict_reason,
        )
        if impulse_items["direction_conflict"]["status"] != CHECK_PASS:
            impulse_passed = False
        else:
            impulse_passed = all(
                item["status"] == CHECK_PASS for item in impulse_items.values()
            )
        if impulse_side is not None and side is None:
            side = impulse_side

    # ------------------------------------------------------------------
    # 4. PULLBACK group
    # ------------------------------------------------------------------
    if not impulse_passed:
        pullback_item = _item(
            "PULLBACK",
            CHECK_NOT_EVALUATED,
            value=None,
            threshold=f"{cfg.min_pullback_ratio:.2f}..{cfg.max_pullback_ratio:.2f}",
            reason=None,
        )
    elif impulse_ts is None or k_val is None or k_val < 1:
        pullback_item = _item(
            "PULLBACK",
            CHECK_NOT_EVALUATED,
            value=None,
            threshold=f"{cfg.min_pullback_ratio:.2f}..{cfg.max_pullback_ratio:.2f}",
            reason=None,
        )
    elif decision_sec < impulse_ts + 60:
        pullback_item = _item(
            "PULLBACK",
            CHECK_NOT_EVALUATED,
            value=None,
            threshold=f"{cfg.min_pullback_ratio:.2f}..{cfg.max_pullback_ratio:.2f}",
            reason=None,
        )
    elif len(pullback) < k_val:
        required_ts = impulse_ts + 60 * k_val
        reason = "CANDLE_GAP" if decision_sec >= required_ts else None
        pullback_item = _item(
            "PULLBACK",
            CHECK_INSUFFICIENT_DATA if reason else CHECK_NOT_EVALUATED,
            value=None,
            threshold=f"{cfg.min_pullback_ratio:.2f}..{cfg.max_pullback_ratio:.2f}",
            reason=reason or "NOT_ENOUGH_CANDLES" if reason else None,
        )
    else:
        impulse_c = impulse
        assert impulse_c is not None
        body = abs(impulse_c.close - impulse_c.open)
        last_pb = pullback[-1]
        if side == "LONG":
            pb_low = min(p.low for p in pullback)
            valid_pullback = (
                all(p.close > impulse_c.open for p in pullback)
                and last_pb.close < impulse_c.close
                and (k_val > 1 or last_pb.close < last_pb.open)
            )
            pullback_ratio_val = (
                (impulse_c.close - pb_low) / body if body > 0 else None
            )
        else:
            pb_high = max(p.high for p in pullback)
            valid_pullback = (
                all(p.close < impulse_c.open for p in pullback)
                and last_pb.close > impulse_c.close
                and (k_val > 1 or last_pb.close > last_pb.open)
            )
            pullback_ratio_val = (
                (pb_high - impulse_c.close) / body if body > 0 else None
            )
        pb_status = CHECK_PASS
        pb_reason: Optional[str] = None
        if not valid_pullback or pullback_ratio_val is None:
            pb_status = CHECK_FAIL
            pb_reason = "INVALID_PULLBACK"
        elif not (
            cfg.min_pullback_ratio <= pullback_ratio_val <= cfg.max_pullback_ratio
        ):
            pb_status = CHECK_FAIL
            pb_reason = "PULLBACK_OUT_OF_RANGE"
        else:
            volumes = [p.volume for p in pullback]
            if (
                statistics.mean(volumes)
                > impulse_c.volume * cfg.max_pullback_volume_ratio
                or max(volumes) > impulse_c.volume
            ):
                pb_status = CHECK_FAIL
                pb_reason = "EXCESS_PULLBACK_VOLUME"
        pullback_item = _item(
            "PULLBACK",
            pb_status,
            value=_round(pullback_ratio_val),
            threshold=f"{cfg.min_pullback_ratio:.2f}..{cfg.max_pullback_ratio:.2f}",
            reason=pb_reason,
        )

    # ------------------------------------------------------------------
    # 5. CONFIRMATION group
    # ------------------------------------------------------------------
    confirmation_age_sec: Optional[int] = None
    if c_ts_val is not None and decision_sec >= c_ts_val:
        confirmation_age_sec = max(0, int(decision_sec) - int(c_ts_val))
    if (
        not impulse_passed
        or pullback_item["status"] != CHECK_PASS
        or c_ts_val is None
        or decision_sec < c_ts_val
    ):
        confirmation_item = _item(
            "CONFIRMATION",
            CHECK_NOT_EVALUATED,
            value=None,
            threshold=f"rvol>={cfg.min_confirmation_volume:.2f} & reclaim",
            reason=None,
        )
    elif confirmation_candle is None:
        confirmation_item = _item(
            "CONFIRMATION",
            CHECK_INSUFFICIENT_DATA,
            value=None,
            threshold=f"rvol>={cfg.min_confirmation_volume:.2f} & reclaim",
            reason="CANDLE_GAP",
        )
    else:
        c_vol_ratio = (
            float(confirmation_candle.volume) / base_volume
            if base_volume is not None and base_volume > 0
            else None
        )
        volume_ok = (
            base_volume is not None
            and base_volume > 0
            and confirmation_candle.volume >= base_volume * cfg.min_confirmation_volume
        )
        atr_ticks = max(1, int(round(atr or 0)))
        sl_buffer_ticks = max(1, int(round(atr_ticks * cfg.stop_buffer_atr)))
        pattern_ok = False
        pattern_result: dict[str, Any] = {}
        if impulse is not None and side in ("LONG", "SHORT") and k_val is not None:
            pattern_result = check_confirmation_candle(
                side,
                impulse,
                pullback,
                confirmation_candle,
                atr_ticks,
                sl_buffer_ticks,
                min_clv=cfg.confirm_min_clv,
            )
            pattern_ok = bool(pattern_result.get("ok"))
            if pattern_ok:
                confirmation_sl_ticks = int(pattern_result.get("sl_ticks") or 0)
        if volume_ok and pattern_ok:
            confirmation_item = _item(
                "CONFIRMATION",
                CHECK_PASS,
                value=_round(c_vol_ratio),
                threshold=f"rvol>={cfg.min_confirmation_volume:.2f} & reclaim",
                reason=None,
            )
        else:
            confirmation_item = _item(
                "CONFIRMATION",
                CHECK_FAIL,
                value=_round(c_vol_ratio),
                threshold=f"rvol>={cfg.min_confirmation_volume:.2f} & reclaim",
                reason=(
                    "LOW_CONFIRMATION_VOLUME"
                    if not volume_ok
                    else "NO_CONFIRMATION"
                ),
            )
    structural_setup = (
        impulse_passed
        and pullback_item["status"] == CHECK_PASS
        and confirmation_item["status"] == CHECK_PASS
        and confirmation_sl_ticks is not None
    )

    # ------------------------------------------------------------------
    # Score is independent of execution and computed as soon as impulse +
    # pullback are available.
    # ------------------------------------------------------------------
    score_value: Optional[int] = None
    grade_value: Optional[str] = None
    extra_features = _get(snapshot, "extra_features", None)
    if extra_features is None:
        extra_features = _get(context, "extra_features", None)
    if (
        impulse_passed
        and pullback_item["status"] == CHECK_PASS
        and rvol is not None
        and impulse_atr_val is not None
        and pullback_ratio_val is not None
    ):
        try:
            score_result = calculate_score(
                float(rvol),
                float(impulse_atr_val),
                float(pullback_ratio_val),
                extra_features if isinstance(extra_features, Mapping) else None,
            )
            score_value = int(score_result.score)
            grade_value = str(score_result.grade)
        except Exception:
            score_result = None

    # ------------------------------------------------------------------
    # 6. EXECUTION group
    # ------------------------------------------------------------------
    max_skew_ms = int(
        _runner_param(runner_cfg, snapshot, "max_quote_skew_ms", 1000)
    )
    max_desync_pct = Decimal(
        str(_runner_param(runner_cfg, snapshot, "max_venue_desync_pct", 0.08))
    )
    sync_status = _sync_value(sync, "status", None) if sync is not None else None
    sync_reject = _sync_value(sync, "reject_reason", None) if sync is not None else None
    sync_reason = str(sync_reject or (sync_status if sync_status and sync_status != "OK" else "") or "")
    reference_exchange = (
        _sync_value(sync, "reference_exchange", None)
        if sync is not None
        else None
    ) or _get(snapshot, "reference_exchange", None)
    has_sync = sync is not None
    has_exec_quote = exec_quote is not None and (
        bid_ticks is not None and ask_ticks is not None
        or _get(exec_quote, "bid_raw", None) is not None
    )
    skew_ms = (
        _sync_value(sync, "quote_time_skew_ms", None) if sync is not None else None
    )
    if skew_ms is None:
        skew_ms = _get(snapshot, "quote_time_skew_ms", None)
    if not has_sync and not has_exec_quote:
        exec_status_all = CHECK_NOT_EVALUATED
        quote_sync_item = _item(
            "EXECUTION", exec_status_all, value=None, threshold=f"skew<={max_skew_ms}ms"
        )
        spread_item = _item(
            "EXECUTION",
            exec_status_all,
            value=None,
            threshold=f"<= {cfg.max_spread_pct:.4f}%",
        )
        basis_item = _item(
            "EXECUTION",
            exec_status_all,
            value=None,
            threshold=f"<= {max_desync_pct:.4f}%",
        )
    else:
        if skew_ms is not None:
            try:
                skew_value = abs(int(skew_ms))
            except (TypeError, ValueError):
                skew_value = None
            if skew_value is not None:
                ok_skew = skew_value <= max_skew_ms
                quote_sync_item = _item(
                    "EXECUTION",
                    CHECK_PASS if ok_skew else CHECK_FAIL,
                    value=skew_value,
                    threshold=f"skew<={max_skew_ms}ms",
                    reason=None if ok_skew else "QUOTE_TIME_SKEW",
                )
            else:
                quote_sync_item = _item(
                    "EXECUTION",
                    CHECK_INSUFFICIENT_DATA,
                    value=None,
                    threshold=f"skew<={max_skew_ms}ms",
                    reason="INVALID_QUOTE_TIME",
                )
        elif sync_reason == "QUOTE_TIME_SKEW":
            quote_sync_item = _item(
                "EXECUTION",
                CHECK_FAIL,
                value=None,
                threshold=f"skew<={max_skew_ms}ms",
                reason="QUOTE_TIME_SKEW",
            )
        elif sync_reason in (
            "STALE_REFERENCE_QUOTE",
            "STALE_EXECUTION_QUOTE",
            "INVALID_REFERENCE_QUOTE",
            "INVALID_EXECUTION_QUOTE",
            "EXCHANGE_HTTP_ERROR",
            "MISSING_BID_ASK",
            "REFERENCE_UNAVAILABLE",
            "REFERENCE_CONTINUITY_BROKEN",
            "INVALID_SYMBOL_MAPPING",
            "INVALID_PRICE_SCALE",
        ):
            quote_sync_item = _item(
                "EXECUTION",
                CHECK_INSUFFICIENT_DATA,
                value=None,
                threshold=f"skew<={max_skew_ms}ms",
                reason=sync_reason,
            )
        else:
            quote_sync_item = _item(
                "EXECUTION",
                CHECK_NOT_EVALUATED,
                value=None,
                threshold=f"skew<={max_skew_ms}ms",
            )

        spread_dec = _spread_pct_value(sync, exec_quote, snapshot)
        if spread_dec is None and has_exec_quote and bid_ticks is not None and ask_ticks is not None:
            if bid_ticks > 0 and ask_ticks >= bid_ticks and (bid_ticks + ask_ticks) > 0:
                spread_dec = (
                    (Decimal(ask_ticks) - Decimal(bid_ticks))
                    * Decimal("200")
                    / (Decimal(ask_ticks) + Decimal(bid_ticks))
                )
        if spread_dec is not None:
            spread_value = float(spread_dec)
            ok_spread = spread_dec <= Decimal(str(cfg.max_spread_pct))
            spread_item = _item(
                "EXECUTION",
                CHECK_PASS if ok_spread else CHECK_FAIL,
                value=_round(spread_value),
                threshold=f"<= {cfg.max_spread_pct:.4f}%",
                reason=None if ok_spread else "SPREAD_TOO_HIGH",
            )
        elif sync_reason in _TECHNICAL_DATA_REASONS or sync_reason.startswith("INVALID_"):
            spread_item = _item(
                "EXECUTION",
                CHECK_INSUFFICIENT_DATA,
                value=None,
                threshold=f"<= {cfg.max_spread_pct:.4f}%",
                reason=sync_reason,
            )
        elif has_exec_quote:
            spread_item = _item(
                "EXECUTION",
                CHECK_INSUFFICIENT_DATA,
                value=None,
                threshold=f"<= {cfg.max_spread_pct:.4f}%",
                reason="MISSING_BID_ASK",
            )
        else:
            spread_item = _item(
                "EXECUTION",
                CHECK_NOT_EVALUATED,
                value=None,
                threshold=f"<= {cfg.max_spread_pct:.4f}%",
            )

        abs_basis = _compute_basis_fallback(exec_quote, None, meta, sync, snapshot)
        # Support explicit absolute-basis fields in the snapshot too.
        if abs_basis is None:
            raw_basis = _get(snapshot, "abs_basis_pct", None)
            dec_basis = _decimal_or_none(raw_basis)
            if dec_basis is not None:
                abs_basis = abs(dec_basis)
        if abs_basis is not None:
            basis_value = float(abs_basis)
            ok_basis = abs_basis <= max_desync_pct
            basis_item = _item(
                "EXECUTION",
                CHECK_PASS if ok_basis else CHECK_FAIL,
                value=_round(basis_value),
                threshold=f"<= {max_desync_pct:.4f}%",
                reason=None if ok_basis else "VENUE_PRICE_DESYNC",
            )
        elif sync_reason in _TECHNICAL_DATA_REASONS or sync_reason.startswith("INVALID_"):
            basis_item = _item(
                "EXECUTION",
                CHECK_INSUFFICIENT_DATA,
                value=None,
                threshold=f"<= {max_desync_pct:.4f}%",
                reason=sync_reason,
            )
        elif reference_exchange and sync is not None and sync_reject:
            basis_item = _item(
                "EXECUTION",
                CHECK_INSUFFICIENT_DATA,
                value=None,
                threshold=f"<= {max_desync_pct:.4f}%",
                reason=str(sync_reject),
            )
        elif (
            has_sync
            and not (sync is not None and _sync_value(sync, "reference_exchange", None))
            and not sync_reason
        ):
            # Single-venue quote without a reference feed: cross-exchange
            # basis is not applicable, so it must not block the funnel ladder.
            basis_item = _item(
                "EXECUTION",
                CHECK_PASS,
                value=None,
                threshold=f"<= {max_desync_pct:.4f}%",
                reason=None,
            )
        else:
            basis_item = _item(
                "EXECUTION",
                CHECK_NOT_EVALUATED,
                value=None,
                threshold=f"<= {max_desync_pct:.4f}%",
            )

    # Economics computations are shared with execution entry_deviation and
    # position_size. They must run even when spread/basis failed.
    economics_metrics: dict[str, Optional[float]] = {
        "structural_stop_pct": None,
        "effective_min_stop_pct": None,
        "friction_pct": None,
        "stop_to_friction_ratio": None,
        "net_risk_pct": None,
        "tp1_distance_pct": None,
        "tp2_distance_pct": None,
        "tp1_atr_multiple": None,
        "tp2_atr_multiple": None,
        "stop_cost_share_pct": None,
        "effective_max_stop_pct": None,
        "max_stop_by_target_pct": None,
    }
    effective_min_stop_ticks: Optional[int] = None
    min_stop_by_config_ticks: Optional[int] = None
    min_stop_by_friction_ticks: Optional[int] = None
    feasible_stop_width_ticks: Optional[int] = None
    economic_feasibility: Optional[bool] = None
    diagnostic_codes: list[str] = []
    entry_ticks: Optional[int] = None
    stop_ticks: Optional[int] = None
    stop_loss_ticks: Optional[int] = None
    cost_stop_ticks = 0
    cost_tp_ticks = 0
    total_friction_ticks = 0
    tp1_dist_ticks: Optional[int] = None
    tp2_dist_ticks: Optional[int] = None
    friction_ok = False
    stop_side_valid = False
    economics_ready = False
    if (
        structural_setup
        and side in ("LONG", "SHORT")
        and confirmation_sl_ticks is not None
        and bid_ticks is not None
        and ask_ticks is not None
        and bid_ticks > 0
        and ask_ticks >= bid_ticks
    ):
        spread_dec_for_friction = _spread_pct_value(sync, exec_quote, snapshot)
        if spread_dec_for_friction is None:
            if ask_ticks == bid_ticks:
                spread_dec_for_friction = Decimal("0")
            else:
                spread_dec_for_friction = (
                    (Decimal(ask_ticks) - Decimal(bid_ticks))
                    * Decimal("200")
                    / (Decimal(ask_ticks) + Decimal(bid_ticks))
                )
        try:
            friction = compute_entry_and_friction(
                side,
                int(bid_ticks),
                int(ask_ticks),
                # Loosen spread here: spread has its own check and must not
                # stop economic metrics from being computed.
                1.0e9,
                float(cfg.taker_fee_bps),
                float(cfg.maker_fee_bps),
                float(cfg.entry_slip_bps),
                float(cfg.stop_slip_bps),
                spread_pct_raw=spread_dec_for_friction,
            )
        except Exception:
            friction = {}
        if friction.get("ok"):
            entry_ticks = int(friction["entry_ticks"])
            cost_stop_ticks = int(friction["cost_stop_ticks"])
            cost_tp_ticks = int(friction["cost_tp_ticks"])
            total_friction_ticks = int(friction["total_friction_ticks"])
            entry_slip_ticks = int(friction.get("entry_slip_ticks", 0))
            stop_loss_ticks = int(confirmation_sl_ticks)
            stop_ticks = abs(entry_ticks - stop_loss_ticks)
            if side == "LONG":
                stop_side_valid = stop_loss_ticks < entry_ticks
            else:
                stop_side_valid = stop_loss_ticks > entry_ticks
            if entry_ticks > 0:
                stop_pct = stop_ticks / entry_ticks * 100.0
                friction_pct = total_friction_ticks / entry_ticks * 100.0
                fm = None
                if stop_ticks > 0:
                    try:
                        fm = calculate_friction_metrics(
                            entry_ticks=entry_ticks,
                            bid_ticks=int(bid_ticks),
                            ask_ticks=int(ask_ticks),
                            entry_slip_ticks=entry_slip_ticks,
                            structural_stop_ticks=stop_ticks,
                            min_stop_pct=cfg.min_stop_pct,
                            friction_ratio=cfg.min_stop_to_friction_ratio,
                            taker_fee_bps=cfg.taker_fee_bps,
                            maker_fee_bps=cfg.maker_fee_bps,
                            stop_slip_bps=cfg.stop_slip_bps,
                            allow_zero_spread=True,
                        )
                    except ValueError:
                        fm = None
                if fm is not None:
                    effective_min_stop_ticks = int(fm.effective_min_stop_ticks)
                    min_stop_by_config_ticks = int(fm.min_stop_config_ticks)
                    min_stop_by_friction_ticks = int(fm.min_stop_friction_ticks)
                    effective_min_stop = float(fm.effective_min_stop_pct)
                    stop_to_friction_val = (
                        float(fm.actual_stop_to_friction)
                        if fm.actual_stop_to_friction is not None
                        else None
                    )
                    stop_cost_share_val = float(fm.stop_cost_share_pct)
                else:
                    effective_min_stop = max(
                        float(cfg.min_stop_pct),
                        float(cfg.min_stop_to_friction_ratio) * friction_pct,
                    )
                    stop_to_friction_val = (
                        stop_ticks / total_friction_ticks
                        if total_friction_ticks > 0
                        else None
                    )
                    stop_cost_share_val = (
                        cost_stop_ticks / (stop_ticks + cost_stop_ticks) * 100.0
                        if (stop_ticks + cost_stop_ticks) > 0
                        else None
                    )
                max_reachable_for_feas = max(
                    int(math.ceil(5.5 * max(1, int(round(atr or 0))))),
                    int(
                        math.ceil(
                            1.65
                            * max(
                                0,
                                (impulse.high - impulse.low)
                                if impulse is not None
                                else 0,
                            )
                        )
                    ),
                )
                eff_max_stop_pct_val: Optional[float] = None
                max_stop_by_target_pct_val: Optional[float] = None
                if effective_min_stop_ticks is not None:
                    cfg_max_stop_ticks = floor_int(
                        Decimal(int(entry_ticks))
                        * Decimal(str(cfg.max_stop_pct))
                        / Decimal("100")
                    )
                    try:
                        feas = calculate_stop_feasibility(
                            effective_min_stop_ticks=effective_min_stop_ticks,
                            configured_max_stop_ticks=max(0, cfg_max_stop_ticks),
                            max_reachable_tp_ticks=max_reachable_for_feas,
                            stop_cost_ticks=cost_stop_ticks,
                            tp_cost_ticks=cost_tp_ticks,
                            tp2_r=cfg.tp2_r,
                            entry_ticks=entry_ticks,
                        )
                        economic_feasibility = bool(feas.feasible)
                        feasible_stop_width_ticks = int(feas.feasible_width_ticks)
                        eff_max_stop_pct_val = (
                            float(feas.effective_max_stop_pct)
                            if feas.effective_max_stop_pct is not None
                            else None
                        )
                        max_stop_by_target_pct_val = (
                            float(feas.max_stop_by_target_pct)
                            if feas.max_stop_by_target_pct is not None
                            else None
                        )
                        if not feas.feasible:
                            diagnostic_codes.append(NO_FEASIBLE_STOP_INTERVAL)
                    except ValueError:
                        economic_feasibility = None
                net_risk_ticks = stop_ticks + cost_stop_ticks
                ne_tp1 = int(math.ceil(float(cfg.tp1_r) * net_risk_ticks)) + cost_tp_ticks
                ne_tp2 = int(math.ceil(float(cfg.tp2_r) * net_risk_ticks)) + cost_tp_ticks
                tp1_dist_ticks = ne_tp1
                tp2_dist_ticks = ne_tp2
                atr_ticks_for_mult = max(1, int(round(atr or 0)))
                economics_metrics = {
                    "structural_stop_pct": _round(stop_pct),
                    "effective_min_stop_pct": _round(effective_min_stop),
                    "friction_pct": _round(friction_pct),
                    "stop_to_friction_ratio": _round(stop_to_friction_val),
                    "net_risk_pct": _round(
                        (stop_ticks + cost_stop_ticks) / entry_ticks * 100.0
                    ),
                    "tp1_distance_pct": _round(ne_tp1 / entry_ticks * 100.0),
                    "tp2_distance_pct": _round(ne_tp2 / entry_ticks * 100.0),
                    "tp1_atr_multiple": _round(ne_tp1 / atr_ticks_for_mult),
                    "tp2_atr_multiple": _round(ne_tp2 / atr_ticks_for_mult),
                    "stop_cost_share_pct": _round(stop_cost_share_val),
                    "effective_max_stop_pct": _round(eff_max_stop_pct_val),
                    "max_stop_by_target_pct": _round(max_stop_by_target_pct_val),
                }
                economics_ready = True
                friction_threshold = float(cfg.min_stop_to_friction_ratio)
                friction_pass = (
                    total_friction_ticks <= 0
                    or stop_ticks
                    >= int(math.ceil(friction_threshold * total_friction_ticks))
                )
                friction_ok = friction_pass

    if structural_setup and entry_ticks is not None and confirmation_candle is not None:
        dev = abs(entry_ticks - confirmation_candle.close) / max(
            1, confirmation_candle.close
        ) * 100.0
        ok_dev = dev <= float(cfg.max_entry_deviation_pct)
        entry_deviation_item = _item(
            "EXECUTION",
            CHECK_PASS if ok_dev else CHECK_FAIL,
            value=_round(dev),
            threshold=f"<= {cfg.max_entry_deviation_pct:.2f}%",
            reason=None if ok_dev else "ENTRY_TOO_FAR",
        )
    elif structural_setup and has_sync and exec_quote is None:
        entry_deviation_item = _item(
            "EXECUTION",
            CHECK_INSUFFICIENT_DATA,
            value=None,
            threshold=f"<= {cfg.max_entry_deviation_pct:.2f}%",
            reason=sync_reason or "MISSING_BID_ASK",
        )
    else:
        entry_deviation_item = _item(
            "EXECUTION",
            CHECK_NOT_EVALUATED,
            value=None,
            threshold=f"<= {cfg.max_entry_deviation_pct:.2f}%",
        )

    # Position-size check (needs contract metadata and a structural setup).
    if not structural_setup:
        position_size_item = _item(
            "EXECUTION",
            CHECK_NOT_EVALUATED,
            value=None,
            threshold=">= min_qty",
        )
    elif meta is None:
        position_size_item = _item(
            "EXECUTION",
            CHECK_INSUFFICIENT_DATA,
            value=None,
            threshold=">= min_qty",
            reason="MISSING_CONTRACT_SPEC",
        )
    elif entry_ticks is None or stop_ticks is None or score_result is None:
        position_size_item = _item(
            "EXECUTION",
            CHECK_NOT_EVALUATED,
            value=None,
            threshold=">= min_qty",
        )
    else:
        try:
            equity = float(
                _get(snapshot, "available_venue_equity_usd", None)
                or _runner_param(runner_cfg, snapshot, "paper_equity_usd", 1000.0)
            )
            max_lev = float(
                _runner_param(runner_cfg, snapshot, "max_leverage", 3.0)
            )
            from .engine import build_trade_plan

            plan = build_trade_plan(
                grade=score_result.grade,
                equity_usd=equity,
                entry_ticks=int(entry_ticks),
                stop_ticks=int(stop_ticks),
                cost_stop_ticks=int(cost_stop_ticks),
                tick_size=float(_get(meta, "tick_size", Decimal("0.01")) or 0.01),
                qty_step=float(_get(meta, "qty_step", Decimal("0.0001")) or 0.0001),
                min_qty=float(_get(meta, "min_qty", Decimal("0.0001")) or 0.0001),
                max_leverage=max_lev,
                config=cfg,
            )
            # Note: score_result is populated below for the score item.
            qty = float(plan.total_steps)
            min_qty = float(_get(meta, "min_qty", Decimal("0.0001")) or 0.0001)
            min_notional = float(
                _get(meta, "min_notional", Decimal("0")) or 0.0
            )
            qty_unit = float(_get(meta, "qty_step", Decimal("0.0001")) or 0.0001)
            qty_actual = qty * qty_unit
            notional_actual = qty_actual * float(
                Decimal(int(entry_ticks))
                * Decimal(str(_get(meta, "tick_size", Decimal("0.01"))))
            )
            ok_size = (
                qty > 0
                and qty_actual >= min_qty
                and notional_actual >= min_notional
            )
            position_size_item = _item(
                "EXECUTION",
                CHECK_PASS if ok_size else CHECK_FAIL,
                value=_round(qty_actual),
                threshold=">= min_qty",
                reason=None if ok_size else "INVALID_POSITION_SIZE",
            )
        except Exception:
            position_size_item = _item(
                "EXECUTION",
                CHECK_NOT_EVALUATED,
                value=None,
                threshold=">= min_qty",
            )

    execution_items = {
        "quote_sync": quote_sync_item,
        "spread": spread_item,
        "basis": basis_item,
        "entry_deviation": entry_deviation_item,
        "position_size": position_size_item,
    }

    # ------------------------------------------------------------------
    # 7. ECONOMICS group
    # ------------------------------------------------------------------
    if score_value is not None:
        min_score = int(cfg.min_execution_score)
        score_pass = score_value >= min_score
        score_item = _item(
            "ECONOMICS",
            CHECK_PASS if score_pass else CHECK_FAIL,
            value=score_value,
            threshold=f">= {min_score}",
            reason=None if score_pass else "SCORE_BELOW_MIN_EXECUTION",
        )
    else:
        score_pass = False
        score_item = _item(
            "ECONOMICS",
            CHECK_NOT_EVALUATED,
            value=None,
            threshold=f">= {cfg.min_execution_score}",
        )

    if economics_ready and stop_ticks is not None and entry_ticks is not None:
        stop_pct_val = economics_metrics["structural_stop_pct"]
        stop_in_range = (
            stop_side_valid
            and stop_pct_val is not None
            and cfg.min_stop_pct <= stop_pct_val <= cfg.max_stop_pct
        )
        stop_range_item = _item(
            "ECONOMICS",
            CHECK_PASS if stop_in_range else CHECK_FAIL,
            value=stop_pct_val,
            threshold=f"{cfg.min_stop_pct:.2f}..{cfg.max_stop_pct:.2f}%",
            reason=(
                None
                if stop_in_range
                else ("INVALID_STOP" if not stop_side_valid else "STOP_OUT_OF_RANGE")
            ),
        )
        friction_item = _item(
            "ECONOMICS",
            CHECK_PASS if friction_ok else CHECK_FAIL,
            value=economics_metrics["stop_to_friction_ratio"],
            threshold=f">= {float(cfg.min_stop_to_friction_ratio):.2f}x",
            reason=None if friction_ok else "STOP_DOMINATED_BY_FRICTION",
        )
        max_reachable = max(
            int(math.ceil(5.5 * max(1, int(round(atr or 0))))),
            int(
                math.ceil(
                    1.65 * max(0, (impulse.high - impulse.low) if impulse is not None else 0)
                )
            ),
        )
        target_ok = (
            tp2_dist_ticks is not None and tp2_dist_ticks <= max_reachable
        )
        target_item = _item(
            "ECONOMICS",
            CHECK_PASS if target_ok else CHECK_FAIL,
            value=economics_metrics["tp2_atr_multiple"],
            threshold="reachable",
            reason=None if target_ok else "TARGET_TOO_FAR",
        )
    else:
        stop_range_item = _item(
            "ECONOMICS",
            CHECK_NOT_EVALUATED,
            value=None,
            threshold=f"{cfg.min_stop_pct:.2f}..{cfg.max_stop_pct:.2f}%",
        )
        friction_item = _item(
            "ECONOMICS",
            CHECK_NOT_EVALUATED,
            value=None,
            threshold=f">= {float(cfg.min_stop_to_friction_ratio):.2f}x",
        )
        target_item = _item(
            "ECONOMICS",
            CHECK_NOT_EVALUATED,
            value=None,
            threshold="reachable",
        )

    economics_items = {
        "stop_range": stop_range_item,
        "friction": friction_item,
        "target": target_item,
        "score": score_item,
    }

    # ------------------------------------------------------------------
    # 8. CONTEXT group
    # ------------------------------------------------------------------
    context_items: dict[str, dict[str, Any]] = {}
    min_vol = float(
        _runner_param(runner_cfg, snapshot, "min_vol_24h_usd", 15_000_000.0)
    )
    vol_24h = _first_present(
        _get(snapshot, "vol_24h_usd", None),
        _get(context, "vol_24h_usd", None),
    )
    vol_float = _finite(vol_24h)
    if vol_float is None:
        context_items["liquidity_24h"] = _item(
            "CONTEXT",
            CHECK_INSUFFICIENT_DATA,
            value=None,
            threshold=f">= {int(min_vol)}",
        )
    else:
        ok_liq = min_vol <= 0 or vol_float >= min_vol
        context_items["liquidity_24h"] = _item(
            "CONTEXT",
            CHECK_PASS if ok_liq else CHECK_FAIL,
            value=vol_float,
            threshold=f">= {int(min_vol)}",
            reason=None if ok_liq else "LOW_LIQUIDITY_24H",
        )

    btc_shock_active = _get(context, "btc_shock_active", None)
    if btc_shock_active is None:
        btc_shock_active = _get(snapshot, "btc_shock_active", None)
    if btc_shock_active is None:
        btc_shock_until = _get(context, "btc_shock_until", None)
        if btc_shock_until is None:
            btc_shock_until = _get(snapshot, "btc_shock_until", None)
        if btc_shock_until is not None:
            try:
                btc_shock_active = int(btc_shock_until) > int(decision_sec)
            except (TypeError, ValueError):
                btc_shock_active = None
    if btc_shock_active is None:
        context_items["btc_shock"] = _item(
            "CONTEXT",
            CHECK_INSUFFICIENT_DATA,
            value=None,
            threshold="inactive",
        )
    else:
        shock_fail = bool(btc_shock_active) and symbol.upper() != "BTCUSDT"
        context_items["btc_shock"] = _item(
            "CONTEXT",
            CHECK_FAIL if shock_fail else CHECK_PASS,
            value=1 if shock_fail else 0,
            threshold="inactive",
            reason="BTC_VOLATILITY_SHOCK" if shock_fail else None,
        )

    max_abs_funding = float(
        _runner_param(runner_cfg, snapshot, "max_abs_funding_pct", 0.05)
    )
    funding = _first_present(
        _get(snapshot, "funding_rate_pct", None),
        _get(context, "funding_rate_pct", None),
    )
    funding_float = _finite(funding)
    if funding_float is None:
        context_items["funding"] = _item(
            "CONTEXT",
            CHECK_INSUFFICIENT_DATA,
            value=None,
            threshold=f"|fr| < {max_abs_funding:.2f}%",
        )
    else:
        funding_fail = bool(
            (side == "LONG" and funding_float >= max_abs_funding)
            or (side == "SHORT" and funding_float <= -max_abs_funding)
        )
        context_items["funding"] = _item(
            "CONTEXT",
            CHECK_FAIL if funding_fail else CHECK_PASS,
            value=_round(funding_float),
            threshold=f"|fr| < {max_abs_funding:.2f}%",
            reason="FUNDING_OVERHEATED" if funding_fail else None,
        )

    max_btc_adverse = float(
        _runner_param(runner_cfg, snapshot, "btc_max_adverse_5m_pct", 0.35)
    )
    btc_change = _first_present(
        _get(context, "btc_change_5m", None),
        _get(snapshot, "btc_change_5m", None),
    )
    btc_change_float = _finite(btc_change)
    if btc_change_float is None:
        context_items["btc_adverse"] = _item(
            "CONTEXT",
            CHECK_INSUFFICIENT_DATA,
            value=None,
            threshold=f"< {max_btc_adverse:.2f}%",
        )
    else:
        btc_fail = bool(
            symbol.upper() != "BTCUSDT"
            and (
                (side == "LONG" and btc_change_float <= -max_btc_adverse)
                or (side == "SHORT" and btc_change_float >= max_btc_adverse)
            )
        )
        context_items["btc_adverse"] = _item(
            "CONTEXT",
            CHECK_FAIL if btc_fail else CHECK_PASS,
            value=_round(btc_change_float),
            threshold=f"< {max_btc_adverse:.2f}%",
            reason="BTC_ADVERSE_MOVE" if btc_fail else None,
        )

    htf_ratio = float(
        _runner_param(runner_cfg, snapshot, "htf_wall_tp1_ratio", 0.85)
    )
    htf_reason = _get(context, "htf_wall_reason", None) or _get(
        snapshot, "htf_wall_reason", None
    )
    htf_wall = _get(context, "htf_wall", None)
    if htf_wall is None:
        htf_wall = _get(snapshot, "htf_wall", None)
    htf_checked = _get(context, "htf_wall_checked", None)
    if htf_checked is None:
        htf_checked = _get(snapshot, "htf_wall_checked", None)
    if htf_reason:
        context_items["htf_wall"] = _item(
            "CONTEXT",
            CHECK_FAIL,
            value=None,
            threshold=f">= {htf_ratio:.2f} TP1",
            reason=str(htf_reason),
        )
    elif htf_wall is True:
        context_items["htf_wall"] = _item(
            "CONTEXT",
            CHECK_FAIL,
            value=None,
            threshold=f">= {htf_ratio:.2f} TP1",
            reason="HTF_WALL_AHEAD",
        )
    elif htf_wall is False or htf_checked:
        context_items["htf_wall"] = _item(
            "CONTEXT",
            CHECK_PASS,
            value=0,
            threshold=f">= {htf_ratio:.2f} TP1",
            reason=None,
        )
    else:
        context_items["htf_wall"] = _item(
            "CONTEXT",
            CHECK_NOT_EVALUATED,
            value=None,
            threshold=f">= {htf_ratio:.2f} TP1",
        )

    # ------------------------------------------------------------------
    # 9. RISK group
    # ------------------------------------------------------------------
    risk_reason = _first_present(
        _get(portfolio, "risk_reason", None),
        _get(snapshot, "risk_reason", None),
        _get(context, "risk_reason", None),
    )
    risk_ok = _first_present(
        _get(portfolio, "risk_ok", None),
        _get(snapshot, "risk_ok", None),
        _get(context, "risk_ok", None),
    )
    if risk_reason is not None:
        risk_item = _item(
            "RISK",
            CHECK_FAIL,
            value=0,
            threshold="within limits",
            reason=str(risk_reason),
        )
    elif isinstance(risk_ok, bool):
        risk_item = _item(
            "RISK",
            CHECK_PASS if risk_ok else CHECK_FAIL,
            value=0,
            threshold="within limits",
            reason=None if risk_ok else "PORTFOLIO_RISK",
        )
    elif any(
        key in portfolio
        for key in (
            "open_positions",
            "max_open_positions",
            "daily_trades",
            "max_daily_trades",
            "same_asset_positions",
            "max_positions_per_asset",
            "paused",
            "symbol_cooldown_active",
            "loss_streak_cooldown_active",
        )
    ):
        reason = None
        if portfolio.get("paused"):
            reason = "APC_PAUSED"
        elif portfolio.get("loss_streak_cooldown_active"):
            reason = "LOSS_STREAK_COOLDOWN"
        elif portfolio.get("symbol_cooldown_active"):
            reason = "SYMBOL_COOLDOWN"
        else:
            try:
                if (
                    portfolio.get("max_open_positions") is not None
                    and int(portfolio.get("open_positions", 0))
                    >= int(portfolio.get("max_open_positions"))
                ):
                    reason = "MAX_OPEN_POSITIONS"
                elif (
                    portfolio.get("max_positions_per_asset") is not None
                    and int(portfolio.get("same_asset_positions", 0))
                    >= int(portfolio.get("max_positions_per_asset"))
                ):
                    reason = "MAX_ASSET_POSITIONS"
                elif (
                    portfolio.get("max_daily_trades") is not None
                    and int(portfolio.get("daily_trades", 0))
                    >= int(portfolio.get("max_daily_trades"))
                ):
                    reason = "MAX_DAILY_TRADES"
                elif (
                    portfolio.get("max_daily_loss_usd") is not None
                    and float(portfolio.get("daily_pnl_usd", 0.0))
                    <= -abs(float(portfolio.get("max_daily_loss_usd")))
                ):
                    reason = "MAX_DAILY_LOSS"
            except (TypeError, ValueError):
                reason = None
        risk_item = _item(
            "RISK",
            CHECK_FAIL if reason else CHECK_PASS,
            value=int(portfolio.get("open_positions", 0) or 0) if reason is None else 0,
            threshold="within limits",
            reason=reason,
        )
    else:
        risk_item = _item(
            "RISK",
            CHECK_NOT_EVALUATED,
            value=None,
            threshold="within limits",
        )
    risk_items = {"portfolio_risk": risk_item}

    # ------------------------------------------------------------------
    # Assemble checks / groups / reasons / coverage / stage flags
    # ------------------------------------------------------------------
    items: dict[str, dict[str, Any]] = {}
    items.update(data_items)
    items.update(event_items)
    items.update(impulse_items)
    items["pullback"] = pullback_item
    items["confirmation"] = confirmation_item
    items.update(execution_items)
    items.update(economics_items)
    items.update(context_items)
    items.update(risk_items)

    by_group: dict[str, dict[str, dict[str, Any]]] = {g: {} for g in CHECK_GROUPS}
    for key, item in items.items():
        group = str(item.get("group"))
        if group in by_group:
            by_group[group][key] = item
    groups = {
        group: _merge_group_status(group, list(by_group[group].values()))
        for group in CHECK_GROUPS
    }

    primary_reason = _first_present(
        _get(snapshot, "primary_reject_reason", None),
        _get(snapshot, "rejection_reason", None),
        _get(snapshot, "reason", None),
    )
    reasons: list[str] = []
    if primary_reason:
        reasons.append(str(primary_reason))
    for group in CHECK_GROUPS:
        for item in by_group[group].values():
            if item.get("status") == CHECK_FAIL:
                code = item.get("reason")
                if code is not None and str(code) not in reasons:
                    reasons.append(str(code))
    failed_checks_count = sum(
        1 for item in items.values() if item.get("status") == CHECK_FAIL
    )

    data_coverage = {
        "candles": bool(closed_count >= 24),
        "reference_quote": bool(
            _get(snapshot, "reference_quote", None) not in (None, False)
            or (
                sync is not None
                and (
                    _get(sync, "ref_quote", None) is not None
                    or _get(sync, "ref_mid_scaled", None) is not None
                )
            )
            or reference_exchange
        ),
        "execution_quote": bool(has_exec_quote),
        "oi": bool(
            _first_present(
                _get(snapshot, "oi_change_pct", None),
                _get(context, "oi_change_pct", None),
            )
            is not None
        ),
        "funding": funding_float is not None,
        "taker_context": bool(
            _first_present(
                _get(context, "taker_confirmed", None),
                _get(snapshot, "taker_confirmed", None),
            )
            is not None
        ),
        "cross_exchange": bool(
            _first_present(
                _get(context, "cross_exchange_confirmed", None),
                _get(snapshot, "cross_exchange_confirmed", None),
            )
            is not None
            or (reference_exchange and _compute_basis_fallback(exec_quote, None, meta, sync, snapshot) is not None)
        ),
        "btc_5m": btc_change_float is not None,
        "htf_1h": bool(
            _get(context, "htf_1h_available", None)
            or _get(context, "htf_1h", None) is not None
            or htf_checked
            or htf_wall is not None
            or htf_reason
        ),
        "score_coverage": (
            float(score_result.data_coverage)
            if score_result is not None
            else (
                float(_get(snapshot.get("metrics") if isinstance(snapshot, Mapping) else None, "data_coverage", 0.0) or 0.0)
                if _get(snapshot, "metrics", None) is not None
                else 0.0
            )
        ),
    }

    stage_results: dict[str, bool] = {
        "impulse_close_seen": bool(
            impulse_ts is not None
            and impulse_ts <= decision_sec
            and impulse_ts in by_ts
        ),
        "atr_pass": impulse_items.get("atr", {}).get("status") == CHECK_PASS,
        "rvol_pass": impulse_items.get("rvol", {}).get("status") == CHECK_PASS,
        "impulse_atr_pass": impulse_items.get("impulse_atr", {}).get("status")
        == CHECK_PASS,
        "body_ratio_pass": impulse_items.get("body_ratio", {}).get("status")
        == CHECK_PASS,
        "breakout_pass": impulse_items.get("breakout", {}).get("status") == CHECK_PASS,
        "pullback_pass": pullback_item.get("status") == CHECK_PASS,
        "confirmation_pass": confirmation_item.get("status") == CHECK_PASS,
        "structural_setup": bool(structural_setup),
        "spread_pass": spread_item.get("status") == CHECK_PASS,
        "basis_pass": basis_item.get("status") == CHECK_PASS,
        "friction_pass": economics_items["friction"].get("status") == CHECK_PASS,
        "target_pass": economics_items["target"].get("status") == CHECK_PASS,
        "score_pass": economics_items["score"].get("status") == CHECK_PASS,
        "context_pass": groups["CONTEXT"] == CHECK_PASS,
        "risk_pass": groups["RISK"] == CHECK_PASS,
        "executable_signal": bool(
            _get(snapshot, "executable_signal", False)
            or _get(snapshot, "status", None) == "SIGNAL"
        ),
        "trade_opened": bool(
            _get(snapshot, "trade_opened", False)
            or _get(context, "trade_opened", False)
        ),
    }
    stage_flags = apply_stage_prefix(stage_results)
    checks_core = {"groups": groups, "items": items}
    nearmiss_info = classify_nearmiss_tier(checks_core)
    checks = {
        "groups": groups,
        "items": items,
        "meta": {
            "nearmiss": nearmiss_info,
            "effective_min_stop_ticks": effective_min_stop_ticks,
            "min_stop_by_config_ticks": min_stop_by_config_ticks,
            "min_stop_by_friction_ticks": min_stop_by_friction_ticks,
            "stop_cost_share_pct": economics_metrics["stop_cost_share_pct"],
            "effective_max_stop_pct": economics_metrics["effective_max_stop_pct"],
            "max_stop_by_target_pct": economics_metrics["max_stop_by_target_pct"],
            "feasible_stop_width_ticks": feasible_stop_width_ticks,
            "economic_feasibility": economic_feasibility,
            "diagnostic_codes": diagnostic_codes,
        },
    }
    return {
        "checks": checks,
        "groups": groups,
        "items": items,
        "all_reject_reasons": reasons,
        "failed_checks_count": failed_checks_count,
        "nearmiss_tier": nearmiss_info["nearmiss_tier"],
        "nearmiss_scope": nearmiss_info["nearmiss_scope"],
        "unverified_checks": nearmiss_info["unverified_checks"],
        "data_coverage": data_coverage,
        "event_age_sec": event_age_sec,
        "confirmation_age_sec": confirmation_age_sec,
        "body_ratio": _round(body_ratio_val),
        "structural_stop_pct": economics_metrics["structural_stop_pct"],
        "effective_min_stop_pct": economics_metrics["effective_min_stop_pct"],
        "effective_min_stop_ticks": effective_min_stop_ticks,
        "min_stop_by_config_ticks": min_stop_by_config_ticks,
        "min_stop_by_friction_ticks": min_stop_by_friction_ticks,
        "stop_cost_share_pct": economics_metrics["stop_cost_share_pct"],
        "effective_max_stop_pct": economics_metrics["effective_max_stop_pct"],
        "max_stop_by_target_pct": economics_metrics["max_stop_by_target_pct"],
        "feasible_stop_width_ticks": feasible_stop_width_ticks,
        "economic_feasibility": economic_feasibility,
        "diagnostic_codes": diagnostic_codes,
        "friction_pct": economics_metrics["friction_pct"],
        "stop_to_friction_ratio": economics_metrics["stop_to_friction_ratio"],
        "net_risk_pct": economics_metrics["net_risk_pct"],
        "tp1_distance_pct": economics_metrics["tp1_distance_pct"],
        "tp2_distance_pct": economics_metrics["tp2_distance_pct"],
        "tp1_atr_multiple": economics_metrics["tp1_atr_multiple"],
        "tp2_atr_multiple": economics_metrics["tp2_atr_multiple"],
        "pullback_k": k_val,
        "pullback_k_evaluated": sorted(set(evaluated_ks)),
        "stage_results": stage_results,
        "stage_flags": stage_flags,
        "structural_setup": bool(structural_setup),
        "impulse_passed": bool(impulse_passed),
        "score": score_value,
        "grade": grade_value,
        "atr": _round(atr),
        "atr_pct": _round(atr_pct),
        "rvol": _round(rvol),
        "impulse_atr": _round(impulse_atr_val),
        "pullback_ratio": _round(pullback_ratio_val),
        "needs_more_data": groups["DATA"] == CHECK_INSUFFICIENT_DATA,
    }


def _first_present(*values: Any) -> Any:
    for value in values:
        if value is not None:
            return value
    return None


def _exact_percentile(values: Sequence[float], pct: float) -> Optional[float]:
    """Compute exact interpolated percentile directly on raw observations."""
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
    weight = rank - lower
    return ordered[lower] + (ordered[upper] - ordered[lower]) * weight


def _summarize_latency_series(
    values: Sequence[float],
    *,
    over_threshold_ms: Optional[float] = None,
) -> dict[str, Any]:
    raw = [float(v) for v in values if v is not None]
    out: dict[str, Any] = {
        "n": len(raw),
        "p50": round(_exact_percentile(raw, 50.0), 3) if raw else None,
        "p95": round(_exact_percentile(raw, 95.0), 3) if raw else None,
        "p99": round(_exact_percentile(raw, 99.0), 3) if raw else None,
        "max": round(max(raw), 3) if raw else None,
    }
    if over_threshold_ms is not None:
        out["over_10s_count"] = sum(1 for v in raw if v > float(over_threshold_ms))
    return out


def aggregate_monitoring_journal(
    events: Sequence[Mapping[str, Any]],
    *,
    window_start_ms: Optional[int] = None,
    window_end_ms: Optional[int] = None,
    sla_p95_ms: float = 2500.0,
    sla_p99_ms: float = 4000.0,
    sla_max_gap_ms: float = 10000.0,
) -> dict[str, Any]:
    """Aggregate anonymized position-monitoring & step-latency journal events.

    Never averages percentiles across positions/exchanges; computes exact
    percentiles on pooled raw intervals and reports breakdowns per position
    and per exchange separately from RTT and step latency.
    """
    filtered: list[Mapping[str, Any]] = []
    for ev in events:
        if not isinstance(ev, Mapping):
            continue
        ts_val = ev.get("ts_ms")
        if ts_val is not None:
            ts_int = int(ts_val)
            if window_start_ms is not None and ts_int < int(window_start_ms):
                continue
            if window_end_ms is not None and ts_int >= int(window_end_ms):
                continue
        filtered.append(ev)

    pooled_intervals: list[float] = []
    pooled_rtts: list[float] = []
    step_latencies: list[float] = []
    total_attempts = 0
    valid_observations = 0

    pos_buckets: dict[Any, dict[str, Any]] = {}
    ex_buckets: dict[str, dict[str, Any]] = {}
    closed_trade_ids: set[Any] = set()

    for ev in filtered:
        ev_type = str(ev.get("event_type") or "")
        if ev_type == "step_latency":
            step_val = ev.get("step_latency_ms")
            if step_val is not None:
                step_latencies.append(float(step_val))
            continue
        if ev_type == "trade_exit_audit":
            if ev.get("trade_id") is not None:
                closed_trade_ids.add(ev.get("trade_id"))
            continue
        if ev_type != "position_poll":
            continue
        trade_id = ev.get("trade_id")
        exchange = str(ev.get("exchange") or "unknown").lower()
        quote_status = str(ev.get("quote_status") or "")
        total_attempts += 1
        is_valid = quote_status == "VALID"
        if is_valid:
            valid_observations += 1

        pb = pos_buckets.setdefault(
            trade_id,
            {
                "exchange": exchange,
                "intervals": [],
                "rtts": [],
                "attempts": 0,
                "valid_count": 0,
                "error_count": 0,
                "episodes": set(),
                "first_interval_ms": None,
                "last_valid_ts_ms": None,
                "open_tail_ms": 0,
                "max_gap_ms": 0,
            },
        )
        pb["attempts"] += 1
        if is_valid:
            pb["valid_count"] += 1
            if ev.get("ts_ms") is not None:
                ts_int = int(ev["ts_ms"])
                if pb["last_valid_ts_ms"] is None or ts_int > pb["last_valid_ts_ms"]:
                    pb["last_valid_ts_ms"] = ts_int
        else:
            pb["error_count"] += 1
        if ev.get("episode_id") is not None:
            pb["episodes"].add(ev["episode_id"])

        eb = ex_buckets.setdefault(
            exchange,
            {"intervals": [], "rtts": [], "attempts": 0, "valid_count": 0, "error_count": 0},
        )
        eb["attempts"] += 1
        if is_valid:
            eb["valid_count"] += 1
        else:
            eb["error_count"] += 1

        rtt_val = ev.get("rtt_ms")
        if rtt_val is not None:
            rtt_f = float(rtt_val)
            pooled_rtts.append(rtt_f)
            pb["rtts"].append(rtt_f)
            eb["rtts"].append(rtt_f)

        interval_val = ev.get("valid_interval_ms")
        if interval_val is not None:
            int_f = float(interval_val)
            pooled_intervals.append(int_f)
            pb["intervals"].append(int_f)
            eb["intervals"].append(int_f)
            if pb["first_interval_ms"] is None and ev.get("is_first_interval"):
                pb["first_interval_ms"] = int_f
        gap_val = ev.get("gap_ms")
        if gap_val is not None:
            pb["max_gap_ms"] = max(pb["max_gap_ms"], float(gap_val))

    if window_end_ms is not None:
        end_ms = int(window_end_ms)
        for tid, pb in pos_buckets.items():
            if tid in closed_trade_ids:
                pb["open_tail_ms"] = 0
                continue
            if pb["last_valid_ts_ms"] is not None:
                tail = max(0, end_ms - int(pb["last_valid_ts_ms"]))
                pb["open_tail_ms"] = tail
                pb["max_gap_ms"] = max(pb["max_gap_ms"], float(tail))

    observed_positions = len(pos_buckets)
    interval_summary = _summarize_latency_series(
        pooled_intervals, over_threshold_ms=sla_max_gap_ms
    )
    rtt_summary = _summarize_latency_series(pooled_rtts)
    step_summary = _summarize_latency_series(step_latencies)
    coverage = (
        round(valid_observations / total_attempts, 6) if total_attempts > 0 else None
    )

    by_position: dict[Any, dict[str, Any]] = {}
    open_tail_breaches = 0
    for tid, pb in pos_buckets.items():
        pos_int = _summarize_latency_series(
            pb["intervals"], over_threshold_ms=sla_max_gap_ms
        )
        if pb["open_tail_ms"] > sla_max_gap_ms:
            open_tail_breaches += 1
        by_position[tid] = {
            "exchange": pb["exchange"],
            **pos_int,
            "attempts": pb["attempts"],
            "valid_count": pb["valid_count"],
            "error_count": pb["error_count"],
            "episode_count": len(pb["episodes"]),
            "first_interval_ms": pb["first_interval_ms"],
            "open_tail_ms": pb["open_tail_ms"],
            "max_gap_ms": max(float(pb["max_gap_ms"]), float(pos_int["max"] or 0.0)),
            "rtt_ms": _summarize_latency_series(pb["rtts"]),
        }

    by_exchange: dict[str, dict[str, Any]] = {}
    for ex, eb in sorted(ex_buckets.items()):
        by_exchange[ex] = {
            **_summarize_latency_series(
                eb["intervals"], over_threshold_ms=sla_max_gap_ms
            ),
            "attempts": eb["attempts"],
            "valid_count": eb["valid_count"],
            "error_count": eb["error_count"],
            "rtt_ms": _summarize_latency_series(eb["rtts"]),
        }

    sla_breaches: list[str] = []
    bottleneck: Optional[str] = None
    if observed_positions == 0 or interval_summary["n"] == 0:
        status = "MARKET_VALIDATION_NOT_OBSERVED"
    else:
        if interval_summary["p95"] is not None and interval_summary["p95"] > sla_p95_ms:
            sla_breaches.append(
                f"p95_interval_ms={interval_summary['p95']} > {sla_p95_ms}"
            )
        if interval_summary["p99"] is not None and interval_summary["p99"] > sla_p99_ms:
            sla_breaches.append(
                f"p99_interval_ms={interval_summary['p99']} > {sla_p99_ms}"
            )
        if int(interval_summary.get("over_10s_count") or 0) > 0:
            sla_breaches.append(
                f"gaps_over_10s={interval_summary['over_10s_count']} > 0"
            )
        if open_tail_breaches > 0:
            sla_breaches.append(f"open_tails_over_10s={open_tail_breaches} > 0")
        status = "FAIL" if sla_breaches else "PASS"
        if sla_breaches:
            worst_ex = max(
                by_exchange.items(),
                key=lambda kv: float(kv[1].get("max") or 0.0),
                default=(None, {}),
            )
            step_max = float(step_summary.get("max") or 0.0)
            rtt_max = float(rtt_summary.get("max") or 0.0)
            if step_max >= rtt_max and step_max > sla_p95_ms:
                bottleneck = f"step_latency_blocking(max={step_max}ms)"
            elif worst_ex[0] is not None:
                bottleneck = f"exchange:{worst_ex[0]}(max_interval={worst_ex[1].get('max')}ms)"

    return {
        "status": status,
        "observed_positions": observed_positions,
        "total_attempts": total_attempts,
        "valid_observations": valid_observations,
        "total_intervals": interval_summary["n"],
        "coverage": coverage,
        "interval_ms": interval_summary,
        "by_position": by_position,
        "by_exchange": by_exchange,
        "rtt_ms": rtt_summary,
        "step_latency_ms": step_summary,
        "sla_breaches": sla_breaches,
        "bottleneck": bottleneck,
    }


__all__ = [
    "CHECK_PASS",
    "CHECK_FAIL",
    "CHECK_NOT_EVALUATED",
    "CHECK_INSUFFICIENT_DATA",
    "CHECK_GROUPS",
    "FUNNEL_STAGE_KEYS",
    "MANDATORY_CHECKS_BY_VERSION",
    "MANDATORY_CHECKS_BY_STAGE",
    "NEARMISS_TRUE",
    "NEARMISS_PARTIAL",
    "NEARMISS_DATA_INCOMPLETE",
    "hypothesis_stage_depth",
    "aggregate_candidate_funnel",
    "aggregate_monitoring_journal",
    "validate_funnel_monotonic",
    "classify_nearmiss_tier",
    "merge_stage_flags",
    "apply_stage_prefix",
    "update_candidate_stage_flags",
    "build_diagnostic_report",
]
