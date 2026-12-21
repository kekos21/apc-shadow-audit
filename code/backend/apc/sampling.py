"""Causal ROOT_OPPORTUNITY, independent cohort sampling & IPW estimators (v1.2.5).

Eliminates:
- P0.1 Look-ahead bias: independent causal cohorts (`ROOT_RANDOM`, `E0_IMPULSE`,
  `E1_PULLBACK`, `E2_STRUCTURAL`, `BASELINE_OPENED`) where each cohort starts
  strictly at its own causal arrival time without retroactive E0/E1 selection.
- P0.2 Capacity bias: explicit separation of `sampling_selected`,
  `capacity_admitted`, `tracking_started`, `tracking_completed`, and
  `outcome_observed`, with honest capacity-loss thresholds and IPW preconditions.
- SQLite signed-int64 overflow: stores unsigned 64-bit hashes as 16-char hex
  `TEXT` (`random_uint64_hex`) and compares probabilities via exact integer
  rational arithmetic (`random_uint64 * denominator < numerator * (1 << 64)`).
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from enum import Enum
from hashlib import sha256
from typing import Any, Mapping, Optional, Sequence


class SamplingCohort(str, Enum):
    ROOT_RANDOM = "ROOT_RANDOM"
    E0_IMPULSE = "E0_IMPULSE"
    E1_PULLBACK = "E1_PULLBACK"
    E2_STRUCTURAL = "E2_STRUCTURAL"
    BASELINE_OPENED = "BASELINE_OPENED"


class StopModelVersion(str, Enum):
    E0_STRUCTURAL_IMPULSE_V1 = "E0_STRUCTURAL_IMPULSE_V1"
    E0_ATR_075_V1 = "E0_ATR_075_V1"
    E0_ATR_100_V1 = "E0_ATR_100_V1"
    E0_ATR_150_V1 = "E0_ATR_150_V1"
    E1_FIRST_PULLBACK_V1 = "E1_FIRST_PULLBACK_V1"
    E2_BASELINE_STRUCTURAL_V1 = "E2_BASELINE_STRUCTURAL_V1"


CAPACITY_STATUS_OK = "OK_CHECK_RESIDUAL"
CAPACITY_STATUS_WARNING = "SAMPLING_BIAS_WARNING"
CAPACITY_STATUS_CRITICAL = "REPRESENTATIVENESS_NOT_ESTABLISHED"


def _length_prefixed_sha256(parts: Sequence[str]) -> bytes:
    payload = "".join(f"{len(part)}:{part}" for part in parts).encode("utf-8")
    return sha256(payload).digest()


def build_root_opportunity_id(
    *,
    primary_event_id: str,
    symbol: str,
    direction: str,
    registered_market_ts_ms: int,
) -> str:
    """Deterministic, idempotent ROOT_OPPORTUNITY identifier."""
    parts = (
        "ROOT",
        str(primary_event_id).strip(),
        str(symbol).strip().upper(),
        str(direction).strip().upper(),
        str(int(registered_market_ts_ms)),
    )
    return f"root:{_length_prefixed_sha256(parts).hex()[:24]}"


def build_impulse_hypothesis_id(
    *,
    root_opportunity_id: str,
    impulse_open_ts: int,
    impulse_close_ts: int,
    direction: str,
    reference_exchange: Optional[str] = None,
) -> str:
    """Deterministic IMPULSE_HYPOTHESIS identifier so distinct I of one root never merge."""
    parts = (
        "IMPULSE",
        str(root_opportunity_id).strip(),
        str(int(impulse_open_ts)),
        str(int(impulse_close_ts)),
        str(direction).strip().upper(),
        str(reference_exchange or "").strip().lower(),
    )
    return f"imp:{_length_prefixed_sha256(parts).hex()[:24]}"


def build_anchor_id(
    *,
    root_opportunity_id: str,
    impulse_hypothesis_id: str,
    anchor_type: str,
    anchor_market_ts_ms: int,
    stop_model_version: str = "",
) -> str:
    """Deterministic, immutable ENTRY_ANCHOR identifier (idempotent across restarts/retries)."""
    parts = (
        "ANCHOR",
        str(root_opportunity_id).strip(),
        str(impulse_hypothesis_id).strip(),
        str(anchor_type).strip().upper(),
        str(int(anchor_market_ts_ms)),
        str(stop_model_version).strip(),
    )
    return f"anc:{_length_prefixed_sha256(parts).hex()[:24]}"


def build_sampling_decision_id(
    *,
    sampling_unit_id: str,
    cohort: SamplingCohort,
    sampling_version: str,
) -> str:
    parts = (
        "SAMPLE_DECISION",
        str(sampling_unit_id).strip(),
        cohort.value,
        str(sampling_version).strip(),
    )
    return f"sd:{_length_prefixed_sha256(parts).hex()[:24]}"


def format_uint64_hex(value: int) -> str:
    """Encode an unsigned 64-bit integer safely as 16-char lowercase hex for SQLite TEXT."""
    if type(value) is not int or not (0 <= value < (1 << 64)):
        raise ValueError(f"Expected unsigned 64-bit integer, got {value!r}")
    return f"{value:016x}"


def parse_uint64_hex(hex_text: str) -> int:
    """Decode a 16-char hex TEXT field back into the exact unsigned 64-bit integer."""
    cleaned = str(hex_text or "").strip().lower()
    if len(cleaned) != 16:
        raise ValueError(f"Expected 16-char hex string, got {hex_text!r}")
    val = int(cleaned, 16)
    if not (0 <= val < (1 << 64)):
        raise ValueError(f"Decoded value out of uint64 range: {val}")
    return val


@dataclass(frozen=True, slots=True)
class SamplingDecision:
    root_opportunity_id: str
    anchor_id: str
    cohort: SamplingCohort
    sampling_version: str
    decision_ts_ms: int
    probability: Decimal
    random_uint64: int
    selected: bool

    @property
    def random_uint64_hex(self) -> str:
        return format_uint64_hex(self.random_uint64)

    @property
    def decision_id(self) -> str:
        return build_sampling_decision_id(
            sampling_unit_id=self.anchor_id,
            cohort=self.cohort,
            sampling_version=self.sampling_version,
        )


def make_sampling_decision(
    *,
    root_opportunity_id: str,
    anchor_id: str,
    cohort: SamplingCohort,
    sampling_version: str,
    decision_ts_ms: int,
    probability: Decimal,
) -> SamplingDecision:
    """Deterministic causal SHA-256 sampling using exact integer rational comparison.

    Does not use float arithmetic and is invariant to future candles/prices/P/C.
    """
    if not root_opportunity_id:
        raise ValueError("Missing root_opportunity_id")
    if not anchor_id:
        raise ValueError("Missing anchor_id")
    if not sampling_version:
        raise ValueError("Missing sampling_version")
    if int(decision_ts_ms) <= 0:
        raise ValueError("Invalid decision timestamp")
    prob = probability if isinstance(probability, Decimal) else Decimal(str(probability))
    if not prob.is_finite():
        raise ValueError("Non-finite probability")
    if not Decimal("0") < prob <= Decimal("1"):
        raise ValueError("Probability must be in (0, 1]")

    parts = (
        str(sampling_version),
        str(root_opportunity_id),
        str(anchor_id),
        cohort.value,
    )
    digest = _length_prefixed_sha256(parts)
    random_uint64 = int.from_bytes(digest[:8], byteorder="big", signed=False)

    numerator, denominator = prob.as_integer_ratio()
    selected = random_uint64 * denominator < numerator * (1 << 64)

    return SamplingDecision(
        root_opportunity_id=str(root_opportunity_id),
        anchor_id=str(anchor_id),
        cohort=cohort,
        sampling_version=str(sampling_version),
        decision_ts_ms=int(decision_ts_ms),
        probability=prob,
        random_uint64=random_uint64,
        selected=selected,
    )


@dataclass(frozen=True, slots=True)
class EntryAnchorSpec:
    anchor_id: str
    root_opportunity_id: str
    impulse_hypothesis_id: str
    anchor_type: str  # E0 | E1 | E2 | E3 | E4
    direction: str  # LONG | SHORT
    market_ts_ms: int
    available_ts_ms: int
    decision_ts_ms: int
    decision_sequence_id: int
    entry_eligible_ts_ms: int
    entry_quote_market_ts_ms: Optional[int]
    entry_quote_available_ts_ms: Optional[int]
    simulated_fill_ts_ms: Optional[int]
    reference_exchange: Optional[str]
    execution_exchange: Optional[str]
    tick_size: Optional[str]
    reference_price_ticks: Optional[int]
    executable_entry_ticks: Optional[int]
    initial_stop_ticks: Optional[int]
    initial_risk_ticks: Optional[int]
    initial_risk_usd: Optional[float]
    config_hash: str
    entry_model_version: str
    stop_model_version: str
    market_data_version: str
    build_commit: str
    run_id: str
    metadata: dict[str, Any] = field(default_factory=dict)


def _ceil_ticks(value: Decimal) -> int:
    if not value.is_finite() or value <= 0:
        raise ValueError(f"Expected positive finite tick distance, got {value!r}")
    from decimal import ROUND_CEILING

    return int(value.to_integral_value(rounding=ROUND_CEILING))


def compute_e0_stop_ticks(
    *,
    direction: str,
    stop_model: StopModelVersion,
    impulse_low_ticks: int,
    impulse_high_ticks: int,
    entry_ticks: Optional[int] = None,
    atr_ticks: Optional[Decimal] = None,
    buffer_ticks: int = 1,
) -> Optional[int]:
    """Compute strictly causal E0 stop using ONLY data available at impulse I close."""
    side = str(direction).strip().upper()
    if side not in ("LONG", "SHORT"):
        raise ValueError(f"Unknown direction: {direction!r}")
    buf = max(0, int(buffer_ticks))
    if stop_model == StopModelVersion.E0_STRUCTURAL_IMPULSE_V1:
        if side == "LONG":
            stop = int(impulse_low_ticks) - buf
        else:
            stop = int(impulse_high_ticks) + buf
        return stop if stop > 0 else None

    atr_multipliers = {
        StopModelVersion.E0_ATR_075_V1: Decimal("0.75"),
        StopModelVersion.E0_ATR_100_V1: Decimal("1.00"),
        StopModelVersion.E0_ATR_150_V1: Decimal("1.50"),
    }
    if stop_model in atr_multipliers:
        if entry_ticks is None or int(entry_ticks) <= 0 or atr_ticks is None:
            return None
        try:
            atr_dec = atr_ticks if isinstance(atr_ticks, Decimal) else Decimal(str(atr_ticks))
        except (InvalidOperation, ValueError, TypeError):
            return None
        if not atr_dec.is_finite() or atr_dec <= 0:
            return None
        dist = _ceil_ticks(atr_dec * atr_multipliers[stop_model])
        stop = int(entry_ticks) - dist if side == "LONG" else int(entry_ticks) + dist
        return stop if stop > 0 else None

    raise ValueError(f"Unsupported E0 stop model: {stop_model}")


def compute_e1_stop_ticks(
    *,
    direction: str,
    first_valid_pullback_low_ticks: int,
    first_valid_pullback_high_ticks: int,
    buffer_ticks: int = 1,
) -> Optional[int]:
    """Compute strictly causal E1 stop using ONLY the first valid closed pullback P."""
    side = str(direction).strip().upper()
    if side not in ("LONG", "SHORT"):
        raise ValueError(f"Unknown direction: {direction!r}")
    buf = max(0, int(buffer_ticks))
    stop = (
        int(first_valid_pullback_low_ticks) - buf
        if side == "LONG"
        else int(first_valid_pullback_high_ticks) + buf
    )
    return stop if stop > 0 else None


def _compute_risk_ticks(
    direction: str,
    entry_ticks: Optional[int],
    stop_ticks: Optional[int],
) -> Optional[int]:
    if entry_ticks is None or stop_ticks is None:
        return None
    if int(entry_ticks) <= 0 or int(stop_ticks) <= 0:
        return None
    diff = (
        int(entry_ticks) - int(stop_ticks)
        if str(direction).upper() == "LONG"
        else int(stop_ticks) - int(entry_ticks)
    )
    return diff if diff > 0 else None


def build_causal_entry_anchor(
    *,
    root_opportunity_id: str,
    impulse_hypothesis_id: str,
    anchor_type: str,
    direction: str,
    anchor_market_ts_ms: int,
    anchor_available_ts_ms: int,
    decision_ts_ms: int,
    decision_sequence_id: int,
    entry_eligible_ts_ms: Optional[int] = None,
    reference_price_ticks: Optional[int] = None,
    executable_quote_ticks: Optional[int] = None,
    entry_quote_market_ts_ms: Optional[int] = None,
    entry_quote_available_ts_ms: Optional[int] = None,
    simulated_fill_ts_ms: Optional[int] = None,
    initial_stop_ticks: Optional[int] = None,
    initial_risk_usd: Optional[float] = None,
    reference_exchange: Optional[str] = None,
    execution_exchange: Optional[str] = None,
    tick_size: Optional[str] = None,
    config_hash: str = "",
    entry_model_version: str = "v1.2.5",
    stop_model_version: str = StopModelVersion.E0_STRUCTURAL_IMPULSE_V1.value,
    market_data_version: str = "v1.2.5",
    build_commit: str = "UNKNOWN",
    run_id: str = "local",
    metadata: Optional[Mapping[str, Any]] = None,
) -> EntryAnchorSpec:
    """Construct a causally verified EntryAnchorSpec for E0/E1/E2/E3/E4.

    Enforces:
    - ``anchor_available_ts_ms <= decision_ts_ms``
    - ``entry_eligible_ts_ms >= decision_ts_ms``
    - ``executable_entry_ticks`` is ONLY populated when a causal execution quote
      was actually observed at or after ``entry_eligible_ts_ms``; otherwise it
      remains ``None`` (never substituted with candle close!).
    """
    atype = str(anchor_type).strip().upper()
    if atype not in ("E0", "E1", "E2", "E3", "E4"):
        raise ValueError(f"Unsupported anchor_type: {anchor_type!r}")
    side = str(direction).strip().upper()
    if side not in ("LONG", "SHORT"):
        raise ValueError(f"Unsupported direction: {direction!r}")
    a_mkt = int(anchor_market_ts_ms)
    a_avail = int(anchor_available_ts_ms)
    d_ts = int(decision_ts_ms)
    if a_avail > d_ts:
        raise ValueError(
            f"Causality violation: available_ts_ms ({a_avail}) > decision_ts_ms ({d_ts})"
        )
    eligible_ts = int(entry_eligible_ts_ms) if entry_eligible_ts_ms is not None else d_ts
    if eligible_ts < d_ts:
        raise ValueError(
            f"Causality violation: entry_eligible_ts_ms ({eligible_ts}) < decision_ts_ms ({d_ts})"
        )

    # Executable entry is valid ONLY if backed by a causal quote at/after entry_eligible_ts_ms.
    exec_ticks: Optional[int] = None
    q_mkt: Optional[int] = None
    q_avail: Optional[int] = None
    if (
        executable_quote_ticks is not None
        and int(executable_quote_ticks) > 0
        and entry_quote_available_ts_ms is not None
        and int(entry_quote_available_ts_ms) >= eligible_ts
    ):
        exec_ticks = int(executable_quote_ticks)
        q_avail = int(entry_quote_available_ts_ms)
        q_mkt = (
            int(entry_quote_market_ts_ms)
            if entry_quote_market_ts_ms is not None
            else None
        )

    risk_base_entry = exec_ticks if exec_ticks is not None else reference_price_ticks
    risk_ticks = _compute_risk_ticks(side, risk_base_entry, initial_stop_ticks)
    eff_risk_usd = (
        float(initial_risk_usd)
        if risk_ticks is not None and initial_risk_usd is not None and float(initial_risk_usd) > 0
        else None
    )

    anchor_id = build_anchor_id(
        root_opportunity_id=root_opportunity_id,
        impulse_hypothesis_id=impulse_hypothesis_id,
        anchor_type=atype,
        anchor_market_ts_ms=a_mkt,
        stop_model_version=stop_model_version,
    )
    return EntryAnchorSpec(
        anchor_id=anchor_id,
        root_opportunity_id=str(root_opportunity_id),
        impulse_hypothesis_id=str(impulse_hypothesis_id),
        anchor_type=atype,
        direction=side,
        market_ts_ms=a_mkt,
        available_ts_ms=a_avail,
        decision_ts_ms=d_ts,
        decision_sequence_id=int(decision_sequence_id),
        entry_eligible_ts_ms=eligible_ts,
        entry_quote_market_ts_ms=q_mkt,
        entry_quote_available_ts_ms=q_avail,
        simulated_fill_ts_ms=int(simulated_fill_ts_ms) if simulated_fill_ts_ms is not None else None,
        reference_exchange=str(reference_exchange).lower() if reference_exchange else None,
        execution_exchange=str(execution_exchange).lower() if execution_exchange else None,
        tick_size=str(tick_size) if tick_size is not None else None,
        reference_price_ticks=int(reference_price_ticks) if reference_price_ticks is not None else None,
        executable_entry_ticks=exec_ticks,
        initial_stop_ticks=int(initial_stop_ticks) if initial_stop_ticks is not None else None,
        initial_risk_ticks=risk_ticks,
        initial_risk_usd=eff_risk_usd,
        config_hash=str(config_hash or ""),
        entry_model_version=str(entry_model_version),
        stop_model_version=str(stop_model_version),
        market_data_version=str(market_data_version),
        build_commit=str(build_commit or "UNKNOWN"),
        run_id=str(run_id or "local"),
        metadata=dict(metadata or {}),
    )


@dataclass(frozen=True, slots=True)
class CapacityLossReport:
    total_decisions: int
    selected_count: int
    admitted_count: int
    capacity_rejected_count: int
    capacity_loss_pct: float
    status: str  # OK_CHECK_RESIDUAL | SAMPLING_BIAS_WARNING | REPRESENTATIVENESS_NOT_ESTABLISHED
    breakdowns: dict[str, dict[str, dict[str, Any]]]


def evaluate_capacity_loss(
    records: Sequence[Mapping[str, Any]],
    *,
    warning_pct: Decimal = Decimal("5.0"),
    critical_pct: Decimal = Decimal("15.0"),
) -> CapacityLossReport:
    """Compute honest capacity loss overall and across mandatory diagnostic slices."""
    total = len(records)
    selected = 0
    admitted = 0
    rejected = 0
    slice_keys = (
        "cohort",
        "symbol",
        "direction",
        "trigger_source",
        "btc_regime",
        "volatility_bucket",
        "hour_utc",
    )
    breakdowns: dict[str, dict[str, dict[str, Any]]] = {k: {} for k in slice_keys}

    for rec in records:
        is_sel = bool(rec.get("selected"))
        if not is_sel:
            continue
        selected += 1
        cap = rec.get("capacity_admitted")
        is_adm = bool(cap == 1 or cap is True)
        if is_adm:
            admitted += 1
        elif cap is not None:
            rejected += 1

        for key in slice_keys:
            raw_val = rec.get(key)
            if raw_val is None and key == "hour_utc":
                ts_ms = rec.get("decision_ts_ms")
                if ts_ms is not None:
                    raw_val = f"{(int(ts_ms) // 3_600_000) % 24:02d}"
            label = str(raw_val) if raw_val not in (None, "") else "UNKNOWN"
            bucket = breakdowns[key].setdefault(
                label, {"selected": 0, "admitted": 0, "rejected": 0, "loss_pct": 0.0}
            )
            bucket["selected"] += 1
            if is_adm:
                bucket["admitted"] += 1
            elif cap is not None:
                bucket["rejected"] += 1

    for key in slice_keys:
        for bucket in breakdowns[key].values():
            sel_n = bucket["selected"]
            bucket["loss_pct"] = (
                round((bucket["rejected"] / sel_n) * 100.0, 2) if sel_n > 0 else 0.0
            )

    loss_pct = round((rejected / selected) * 100.0, 2) if selected > 0 else 0.0
    loss_dec = Decimal(str(loss_pct))
    if loss_dec > critical_pct:
        status = CAPACITY_STATUS_CRITICAL
    elif loss_dec >= warning_pct:
        status = CAPACITY_STATUS_WARNING
    else:
        status = CAPACITY_STATUS_OK

    return CapacityLossReport(
        total_decisions=total,
        selected_count=selected,
        admitted_count=admitted,
        capacity_rejected_count=rejected,
        capacity_loss_pct=loss_pct,
        status=status,
        breakdowns=breakdowns,
    )


def compute_ipw_metrics(
    records: Sequence[Mapping[str, Any]],
    *,
    outcome_key: str = "outcome_r",
    warning_pct: Decimal = Decimal("5.0"),
    critical_pct: Decimal = Decimal("15.0"),
) -> dict[str, Any]:
    """Compute Inverse-Probability-Weighted expectancy with strict honesty guards.

    Never pretends IPW compensates for zero capacity admission or critical capacity loss.
    """
    cap_report = evaluate_capacity_loss(
        records, warning_pct=warning_pct, critical_pct=critical_pct
    )
    weights: list[float] = []
    outcomes: list[float] = []
    excluded_capacity_rejected = 0
    excluded_missing_outcome = 0
    by_cohort: dict[str, dict[str, Any]] = {}

    for rec in records:
        if not bool(rec.get("selected")):
            continue
        cap = rec.get("capacity_admitted")
        if cap is not None and not bool(cap == 1 or cap is True):
            excluded_capacity_rejected += 1
            continue
        raw_prob = rec.get("probability_decimal", rec.get("sampling_probability"))
        if raw_prob is None:
            continue
        try:
            p = float(Decimal(str(raw_prob)))
        except (InvalidOperation, ValueError, TypeError):
            continue
        if p <= 0.0 or p > 1.0:
            continue
        raw_out = rec.get(outcome_key)
        if raw_out is None:
            excluded_missing_outcome += 1
            continue
        try:
            y = float(raw_out)
        except (TypeError, ValueError):
            excluded_missing_outcome += 1
            continue
        if not math.isfinite(y):
            excluded_missing_outcome += 1
            continue

        w = 1.0 / p
        weights.append(w)
        outcomes.append(y)
        cohort = str(rec.get("cohort") or "UNKNOWN")
        c_row = by_cohort.setdefault(cohort, {"n": 0, "sum_w": 0.0, "sum_wy": 0.0})
        c_row["n"] += 1
        c_row["sum_w"] += w
        c_row["sum_wy"] += w * y

    zero_admission = cap_report.selected_count > 0 and cap_report.admitted_count == 0
    ipw_valid = (
        len(weights) > 0
        and not zero_admission
        and cap_report.status != CAPACITY_STATUS_CRITICAL
    )

    if not weights or zero_admission:
        return {
            "ipw_valid": False,
            "representativeness_status": (
                CAPACITY_STATUS_CRITICAL if zero_admission else cap_report.status
            ),
            "unweighted_n": 0,
            "effective_sample_size": 0.0,
            "weighted_expectancy": None,
            "unweighted_expectancy": None,
            "capacity_loss_pct": cap_report.capacity_loss_pct,
            "excluded_capacity_rejected": excluded_capacity_rejected,
            "excluded_missing_outcome": excluded_missing_outcome,
            "by_cohort": {},
        }

    sum_w = sum(weights)
    sum_w2 = sum(w * w for w in weights)
    sum_wy = sum(w * y for w, y in zip(weights, outcomes))
    n_eff = (sum_w * sum_w) / sum_w2 if sum_w2 > 0 else 0.0
    hajek = sum_wy / sum_w if sum_w > 0 else None
    unweighted_mean = sum(outcomes) / len(outcomes)

    cohort_summary: dict[str, dict[str, Any]] = {}
    for cohort, agg in by_cohort.items():
        cohort_summary[cohort] = {
            "n": agg["n"],
            "weighted_expectancy": (
                round(agg["sum_wy"] / agg["sum_w"], 6) if agg["sum_w"] > 0 else None
            ),
        }

    return {
        "ipw_valid": ipw_valid,
        "representativeness_status": cap_report.status,
        "unweighted_n": len(weights),
        "effective_sample_size": round(n_eff, 4),
        "weighted_expectancy": round(hajek, 6) if hajek is not None else None,
        "unweighted_expectancy": round(unweighted_mean, 6),
        "capacity_loss_pct": cap_report.capacity_loss_pct,
        "excluded_capacity_rejected": excluded_capacity_rejected,
        "excluded_missing_outcome": excluded_missing_outcome,
        "by_cohort": cohort_summary,
    }


__all__ = [
    "SamplingCohort",
    "StopModelVersion",
    "CAPACITY_STATUS_OK",
    "CAPACITY_STATUS_WARNING",
    "CAPACITY_STATUS_CRITICAL",
    "SamplingDecision",
    "EntryAnchorSpec",
    "CapacityLossReport",
    "build_root_opportunity_id",
    "build_impulse_hypothesis_id",
    "build_anchor_id",
    "build_sampling_decision_id",
    "format_uint64_hex",
    "parse_uint64_hex",
    "make_sampling_decision",
    "compute_e0_stop_ticks",
    "compute_e1_stop_ticks",
    "build_causal_entry_anchor",
    "evaluate_capacity_loss",
    "compute_ipw_metrics",
]
