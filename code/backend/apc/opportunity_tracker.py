"""Opportunity / Counterfactual Tracker coordinator and Gate 3.5A report (v1.2.5).

Design guarantees:
- Disabled by default (``APC_OPPORTUNITY_TRACKER_ENABLED = False``): when off,
  adds ZERO network requests and ZERO SQLite writes (#133).
- When enabled, runs strictly at Priority 6 with bounded queue/concurrency and
  never alters ``BASELINE`` decisions, ``open_virtual_trade_atomic``, or Golden
  Master outputs (#132, #134, #135).
- Separates ``sampling_selected`` from ``capacity_admitted`` and preserves cheap
  ``apc_root_opportunities`` + ``apc_sampling_decisions`` even on capacity cap (#116-#117).
- Implements the 6-level Gate 3.5A evidence ladder and strict ``NO_GO`` guards.
"""

from __future__ import annotations

import json
import os
import sqlite3
import statistics
import threading
import time
import uuid
from collections import deque
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from typing import Any, Callable, Mapping, Optional, Sequence

from backend import db
from backend.apc.barrier_tracker import (
    BARRIER_GRID_R,
    ActiveTrajectory,
    BarrierEvidence,
    BarrierMetricFamily,
    BarrierOrder,
    MarketStreamCollector,
    MarketStreamKey,
    TrajectoryKind,
    TrajectoryObservation,
    barrier_probability_bounds,
    build_trajectory_id,
)
from backend.apc.causal_store import CausalMarketDataStore
from backend.apc.sampling import (
    CAPACITY_STATUS_CRITICAL,
    CAPACITY_STATUS_OK,
    CAPACITY_STATUS_WARNING,
    EntryAnchorSpec,
    SamplingCohort,
    SamplingDecision,
    build_root_opportunity_id,
    evaluate_capacity_loss,
    make_sampling_decision,
)


def _env_bool(name: str, default: bool) -> bool:
    raw = str(os.getenv(name, "") or "").strip().lower()
    if not raw:
        return default
    return raw in ("1", "true", "yes", "on")


def _env_int(name: str, default: int) -> int:
    raw = str(os.getenv(name, "") or "").strip()
    if not raw:
        return default
    try:
        return int(float(raw))
    except ValueError:
        return default


def _env_decimal(name: str, default: str) -> Decimal:
    raw = str(os.getenv(name, "") or "").strip()
    if not raw:
        return Decimal(default)
    try:
        val = Decimal(raw)
        return val if val.is_finite() else Decimal(default)
    except InvalidOperation:
        return Decimal(default)


# Liquidity rejection audit statuses (#109).
LIQUIDITY_OK = "LIQUIDITY_OK"
LIQUIDITY_BELOW_THRESHOLD = "LIQUIDITY_BELOW_THRESHOLD"
LIQUIDITY_DATA_MISSING = "LIQUIDITY_DATA_MISSING"
LIQUIDITY_DATA_STALE = "LIQUIDITY_DATA_STALE"
LIQUIDITY_UNIT_INVALID = "LIQUIDITY_UNIT_INVALID"
LIQUIDITY_MAPPING_UNVERIFIED = "LIQUIDITY_MAPPING_UNVERIFIED"


def build_liquidity_rejection_audit(
    *,
    candidate_id: Optional[str],
    symbol: str,
    trigger_source: str,
    effective_threshold_usdt: float,
    scanner_exchange: Optional[str] = None,
    scanner_volume_24h_usdt: Optional[float] = None,
    scanner_threshold_usdt: Optional[float] = None,
    reference_exchange: Optional[str] = None,
    reference_volume_24h_usdt: Optional[float] = None,
    execution_exchange: Optional[str] = None,
    execution_volume_24h_usdt: Optional[float] = None,
    volume_raw: Optional[float] = None,
    volume_unit: str = "USDT",
    contract_multiplier: Optional[float] = None,
    volume_available_ts_ms: Optional[int] = None,
    volume_age_ms: Optional[int] = None,
    max_volume_age_ms: int = 300_000,
    mapping_verified: bool = True,
) -> dict[str, Any]:
    """Classify liquidity status honestly: missing/stale/invalid volume is NEVER zero liquidity."""
    unit_norm = str(volume_unit or "").strip().upper()
    valid_units = {"USDT", "USD", "QUOTE_USDT", "QUOTE"}
    measured = (
        execution_volume_24h_usdt
        if execution_volume_24h_usdt is not None
        else (
            reference_volume_24h_usdt
            if reference_volume_24h_usdt is not None
            else scanner_volume_24h_usdt
        )
    )
    if not mapping_verified:
        status = LIQUIDITY_MAPPING_UNVERIFIED
    elif unit_norm not in valid_units:
        status = LIQUIDITY_UNIT_INVALID
    elif measured is None:
        status = LIQUIDITY_DATA_MISSING
    elif volume_age_ms is not None and int(volume_age_ms) > int(max_volume_age_ms):
        status = LIQUIDITY_DATA_STALE
    elif float(measured) < 0.0:
        status = LIQUIDITY_UNIT_INVALID
    elif float(measured) < float(effective_threshold_usdt):
        status = LIQUIDITY_BELOW_THRESHOLD
    else:
        status = LIQUIDITY_OK

    return {
        "candidate_id": candidate_id,
        "symbol": str(symbol or "").strip().upper(),
        "trigger_source": str(trigger_source or "unknown"),
        "scanner_exchange": scanner_exchange,
        "scanner_volume_24h_usdt": scanner_volume_24h_usdt,
        "scanner_threshold_usdt": scanner_threshold_usdt,
        "reference_exchange": reference_exchange,
        "reference_volume_24h_usdt": reference_volume_24h_usdt,
        "execution_exchange": execution_exchange,
        "execution_volume_24h_usdt": execution_volume_24h_usdt,
        "volume_raw": volume_raw if volume_raw is not None else measured,
        "volume_unit": unit_norm or "UNKNOWN",
        "contract_multiplier": contract_multiplier,
        "volume_available_ts_ms": volume_available_ts_ms,
        "volume_age_ms": volume_age_ms,
        "effective_threshold_usdt": float(effective_threshold_usdt),
        "liquidity_status": status,
    }


@dataclass(frozen=True)
class OpportunityTrackerConfig:
    enabled: bool = False
    horizon_sec: int = 3600
    sample_interval_ms: int = 5000
    max_active_trajectories: int = 8
    sampling_version: str = "1.0.0"
    root_sample_probability: Decimal = Decimal("0.10")
    e0_sample_probability: Decimal = Decimal("0.50")
    e1_sample_probability: Decimal = Decimal("1.00")
    e2_sample_probability: Decimal = Decimal("1.00")
    capacity_warning_pct: Decimal = Decimal("5.0")
    capacity_critical_pct: Decimal = Decimal("15.0")
    write_batch_size: int = 100
    write_flush_interval_ms: int = 1000
    max_queue_size: int = 5000

    @classmethod
    def from_env(cls) -> "OpportunityTrackerConfig":
        return cls(
            enabled=_env_bool("APC_OPPORTUNITY_TRACKER_ENABLED", False),
            horizon_sec=max(60, _env_int("APC_RESEARCH_HORIZON_SEC", 3600)),
            sample_interval_ms=max(1000, _env_int("APC_RESEARCH_SAMPLE_INTERVAL_MS", 5000)),
            max_active_trajectories=max(1, _env_int("APC_RESEARCH_MAX_ACTIVE_TRAJECTORIES", 8)),
            sampling_version=str(os.getenv("APC_RESEARCH_SAMPLING_VERSION", "1.0.0") or "1.0.0"),
            root_sample_probability=_env_decimal("APC_RESEARCH_ROOT_SAMPLE_PROBABILITY", "0.10"),
            e0_sample_probability=_env_decimal("APC_RESEARCH_E0_SAMPLE_PROBABILITY", "0.50"),
            e1_sample_probability=_env_decimal("APC_RESEARCH_E1_SAMPLE_PROBABILITY", "1.00"),
            e2_sample_probability=_env_decimal("APC_RESEARCH_E2_SAMPLE_PROBABILITY", "1.00"),
            capacity_warning_pct=_env_decimal("APC_RESEARCH_CAPACITY_WARNING_PCT", "5.0"),
            capacity_critical_pct=_env_decimal("APC_RESEARCH_CAPACITY_CRITICAL_PCT", "15.0"),
            write_batch_size=max(1, _env_int("APC_RESEARCH_WRITE_BATCH_SIZE", 100)),
            write_flush_interval_ms=max(100, _env_int("APC_RESEARCH_WRITE_FLUSH_INTERVAL_MS", 1000)),
            max_queue_size=max(10, _env_int("APC_RESEARCH_MAX_QUEUE_SIZE", 5000)),
        )

    def probability_for_cohort(self, cohort: SamplingCohort) -> Decimal:
        if cohort == SamplingCohort.ROOT_RANDOM:
            return self.root_sample_probability
        if cohort == SamplingCohort.E0_IMPULSE:
            return self.e0_sample_probability
        if cohort == SamplingCohort.E1_PULLBACK:
            return self.e1_sample_probability
        return self.e2_sample_probability


# Gate 3.5A 6-level evidence ladder (Audit §15).
LEVEL_DIRECTIONAL_CONTINUATION = "DIRECTIONAL_CONTINUATION_OBSERVED"
LEVEL_DIRECTIONAL_EDGE_CANDIDATE = "DIRECTIONAL_EDGE_CANDIDATE"
LEVEL_THEORETICAL_ECONOMIC_CANDIDATE = "THEORETICAL_ECONOMIC_EDGE_CANDIDATE"
LEVEL_EXECUTABLE_EDGE_CANDIDATE = "EXECUTABLE_EDGE_CANDIDATE"
LEVEL_EXECUTABLE_EDGE_VALIDATED = "EXECUTABLE_EDGE_VALIDATED"
LEVEL_FORWARD_EDGE_VALIDATED = "FORWARD_EDGE_VALIDATED"

VERDICT_PROMISING = "PROMISING"
VERDICT_INCONCLUSIVE = "INCONCLUSIVE"
VERDICT_DATA_INADEQUATE = "DATA_COLLECTION_INADEQUATE"
VERDICT_PIVOT_REQUIRED = "PIVOT_REQUIRED"
VERDICT_NO_GO = "NO_GO"


def evaluate_gate35a_viability(
    *,
    effective_sample_size: float,
    unique_roots: int,
    unique_trading_days: int,
    capacity_loss_pct: float,
    incomplete_pct: float,
    ambiguous_pct: float,
    executable_coverage_pct: float,
    directional_continuation_r: Optional[float],
    directional_vs_control_r: Optional[float] = None,
    theoretical_net_r: Optional[float] = None,
    executable_net_r: Optional[float] = None,
    min_effective_sample: float = 100.0,
    min_trading_days: int = 7,
    max_capacity_loss_pct: float = 15.0,
    max_incomplete_pct: float = 20.0,
    max_ambiguous_pct: float = 25.0,
) -> dict[str, Any]:
    """Evaluate Gate 3.5A Preliminary Economic Viability with strict NO_GO guardrails.

    NEVER outputs ``NO_GO`` when data quality/coverage/sample size is inadequate;
    outputs ``INCONCLUSIVE`` or ``DATA_COLLECTION_INADEQUATE`` instead.
    """
    inadequate_reasons: list[str] = []
    if float(capacity_loss_pct) > float(max_capacity_loss_pct):
        inadequate_reasons.append(f"capacity_loss_pct={capacity_loss_pct:.2f}% > {max_capacity_loss_pct}%")
    if float(incomplete_pct) > float(max_incomplete_pct):
        inadequate_reasons.append(f"incomplete_pct={incomplete_pct:.2f}% > {max_incomplete_pct}%")
    if float(ambiguous_pct) > float(max_ambiguous_pct):
        inadequate_reasons.append(f"ambiguous_pct={ambiguous_pct:.2f}% > {max_ambiguous_pct}%")

    insufficient_reasons: list[str] = []
    if float(effective_sample_size) < float(min_effective_sample):
        insufficient_reasons.append(
            f"n_eff={effective_sample_size:.1f} < {min_effective_sample:.1f}"
        )
    if int(unique_trading_days) < int(min_trading_days):
        insufficient_reasons.append(
            f"unique_trading_days={unique_trading_days} < {min_trading_days}"
        )
    if float(executable_coverage_pct) <= 0.0:
        insufficient_reasons.append("executable_coverage_pct=0.0%")

    levels: dict[str, str] = {
        LEVEL_DIRECTIONAL_CONTINUATION: (
            "OBSERVED"
            if directional_continuation_r is not None and directional_continuation_r > 0
            else "NOT_OBSERVED"
        ),
        LEVEL_DIRECTIONAL_EDGE_CANDIDATE: (
            "CANDIDATE"
            if directional_vs_control_r is not None and directional_vs_control_r > 0
            else "NOT_ESTABLISHED"
        ),
        LEVEL_THEORETICAL_ECONOMIC_CANDIDATE: (
            "CANDIDATE"
            if theoretical_net_r is not None and theoretical_net_r > 0
            else "NOT_ESTABLISHED"
        ),
        LEVEL_EXECUTABLE_EDGE_CANDIDATE: (
            "CANDIDATE"
            if executable_net_r is not None
            and executable_net_r > 0
            and float(executable_coverage_pct) >= 50.0
            else "NOT_ESTABLISHED"
        ),
        LEVEL_EXECUTABLE_EDGE_VALIDATED: "DEFERRED_TO_V1_3_1_PLUS",
        LEVEL_FORWARD_EDGE_VALIDATED: "DEFERRED_TO_V1_4_0",
    }

    if inadequate_reasons:
        verdict = VERDICT_DATA_INADEQUATE
        reason = "; ".join(inadequate_reasons)
    elif insufficient_reasons:
        verdict = VERDICT_INCONCLUSIVE
        reason = "; ".join(insufficient_reasons)
    elif theoretical_net_r is not None and theoretical_net_r > 0:
        verdict = VERDICT_PROMISING
        reason = "Positive theoretical net expectancy on adequate sample (not proof of LIVE profitability)."
    elif directional_continuation_r is not None and directional_continuation_r > 0:
        verdict = VERDICT_PIVOT_REQUIRED
        reason = "Directional continuation observed, but theoretical net expectancy <= 0 after costs/timing."
    else:
        verdict = VERDICT_NO_GO
        reason = "Adequate multi-day sample with valid coverage shows no directional continuation for this hypothesis."

    return {
        "verdict": verdict,
        "reason": reason,
        "live_decision_allowed": False,
        "unique_roots": int(unique_roots),
        "effective_sample_size": round(float(effective_sample_size), 2),
        "unique_trading_days": int(unique_trading_days),
        "capacity_loss_pct": round(float(capacity_loss_pct), 2),
        "incomplete_pct": round(float(incomplete_pct), 2),
        "ambiguous_pct": round(float(ambiguous_pct), 2),
        "executable_coverage_pct": round(float(executable_coverage_pct), 2),
        "evidence_levels": levels,
        "inadequate_reasons": inadequate_reasons,
        "insufficient_reasons": insufficient_reasons,
    }


def _json_dumps(obj: Any) -> str:
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


class OpportunityTracker:
    """Low-priority coordinator for ROOT_OPPORTUNITY, sampling, streams and barriers."""

    def __init__(
        self,
        *,
        config: Optional[OpportunityTrackerConfig] = None,
        db_path: Optional[str] = None,
        run_id: Optional[str] = None,
        config_hash: str = "",
        build_commit: str = "UNKNOWN",
        strategy_version: str = "1.2.5",
        causal_store: Optional[CausalMarketDataStore] = None,
        quota_allocator: Optional[Any] = None,
    ) -> None:
        self.config = config or OpportunityTrackerConfig.from_env()
        self._db_path = db_path
        self._run_id = str(run_id).strip() if run_id else uuid.uuid4().hex[:12]
        self._config_hash = str(config_hash or "")
        self._build_commit = str(build_commit or "UNKNOWN")
        self._strategy_version = str(strategy_version or "1.2.5")
        self._quota_allocator = quota_allocator

        self.causal_store = causal_store or CausalMarketDataStore(
            db_path=db_path,
            run_id=self._run_id,
            config_hash=self._config_hash,
            build_commit=self._build_commit,
            max_queue_size=self.config.max_queue_size,
            write_batch_size=self.config.write_batch_size,
            flush_interval_ms=self.config.write_flush_interval_ms,
        )
        self.stream_collector = MarketStreamCollector()
        self._lock = threading.RLock()
        self._active_trajectories: dict[str, ActiveTrajectory] = {}
        self._seen_anchor_dedup_keys: set[tuple[str, str, int, str]] = set()
        self._pending_point_rows: deque[tuple[Any, ...]] = deque()
        self._queue_dropped: int = 0
        self._errors: int = 0
        self._db_writes: int = 0
        self._network_polls: int = 0

    @property
    def enabled(self) -> bool:
        return bool(self.config.enabled)

    @property
    def active_trajectory_count(self) -> int:
        with self._lock:
            return len(self._active_trajectories)

    @property
    def queue_dropped(self) -> int:
        with self._lock:
            return int(self._queue_dropped) + int(self.causal_store.queue_dropped)

    def get_runtime_stats(self) -> dict[str, Any]:
        with self._lock:
            return {
                "enabled": self.enabled,
                "active_trajectories": len(self._active_trajectories),
                "active_streams": self.stream_collector.active_stream_count,
                "max_active_trajectories": int(self.config.max_active_trajectories),
                "pending_point_rows": len(self._pending_point_rows),
                "queue_dropped": self.queue_dropped,
                "errors": int(self._errors),
                "db_writes": int(self._db_writes),
                "network_polls": int(self._network_polls),
                "causal_store": self.causal_store.get_stats(),
            }

    def register_root_opportunity(
        self,
        *,
        primary_event_id: str,
        symbol: str,
        direction: str,
        registered_market_ts_ms: int,
        registered_available_ts_ms: int,
        primary_trigger_source: str,
        all_trigger_sources: Optional[Sequence[str]] = None,
        context_sources: Optional[Sequence[str]] = None,
        candidate_id: Optional[str] = None,
        reference_exchange: Optional[str] = None,
        baseline_outcome: Optional[str] = None,
        baseline_reject_reason: Optional[str] = None,
        baseline_stage_reached: Optional[str] = None,
        metadata: Optional[Mapping[str, Any]] = None,
    ) -> Optional[str]:
        """Register ROOT_OPPORTUNITY BEFORE BASELINE filters (#61). No-op when disabled (#133)."""
        if not self.enabled:
            return None
        root_id = build_root_opportunity_id(
            primary_event_id=primary_event_id,
            symbol=symbol,
            direction=direction,
            registered_market_ts_ms=registered_market_ts_ms,
        )
        seq_id = self.causal_store.reserve_decision_sequence_id(
            decision_ts_ms=registered_available_ts_ms,
            symbol=symbol,
        )
        triggers = list(dict.fromkeys(all_trigger_sources or [primary_trigger_source]))
        contexts = list(dict.fromkeys(context_sources or []))
        try:
            with db.connect(self._db_path) as conn:
                conn.execute(
                    """
                    INSERT OR IGNORE INTO apc_root_opportunities (
                        root_opportunity_id, candidate_id, primary_event_id,
                        symbol, direction, reference_exchange,
                        registered_market_ts_ms, registered_available_ts_ms,
                        registered_sequence_id, primary_trigger_source,
                        all_trigger_sources_json, context_sources_json,
                        baseline_outcome, baseline_reject_reason, baseline_stage_reached,
                        config_hash, build_commit, run_id, strategy_version, metadata_json
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        root_id,
                        candidate_id,
                        str(primary_event_id),
                        str(symbol).strip().upper(),
                        str(direction).strip().upper(),
                        str(reference_exchange).lower() if reference_exchange else None,
                        int(registered_market_ts_ms),
                        int(registered_available_ts_ms),
                        int(seq_id),
                        str(primary_trigger_source),
                        _json_dumps(triggers),
                        _json_dumps(contexts),
                        baseline_outcome,
                        baseline_reject_reason,
                        baseline_stage_reached,
                        self._config_hash,
                        self._build_commit,
                        self._run_id,
                        self._strategy_version,
                        _json_dumps(dict(metadata or {})),
                    ),
                )
            with self._lock:
                self._db_writes += 1
        except sqlite3.Error:
            with self._lock:
                self._errors += 1
        return root_id

    def update_root_baseline_outcome(
        self,
        root_opportunity_id: str,
        *,
        baseline_outcome: Optional[str] = None,
        baseline_reject_reason: Optional[str] = None,
        baseline_stage_reached: Optional[str] = None,
    ) -> None:
        if not self.enabled or not root_opportunity_id:
            return
        try:
            with db.connect(self._db_path) as conn:
                conn.execute(
                    """
                    UPDATE apc_root_opportunities
                    SET baseline_outcome = COALESCE(?, baseline_outcome),
                        baseline_reject_reason = COALESCE(?, baseline_reject_reason),
                        baseline_stage_reached = COALESCE(?, baseline_stage_reached)
                    WHERE root_opportunity_id = ?
                    """,
                    (
                        baseline_outcome,
                        baseline_reject_reason,
                        baseline_stage_reached,
                        str(root_opportunity_id),
                    ),
                )
            with self._lock:
                self._db_writes += 1
        except sqlite3.Error:
            with self._lock:
                self._errors += 1

    def register_anchor_and_sample(
        self,
        *,
        anchor: EntryAnchorSpec,
        cohort: SamplingCohort,
        symbol: str,
        candidate_id: Optional[str] = None,
        reference_entry_price: Optional[float] = None,
        executable_entry_price: Optional[float] = None,
        structural_stop_price: Optional[float] = None,
        trajectory_kind: TrajectoryKind = TrajectoryKind.REFERENCE_TRAJECTORY,
        stream_key: Optional[MarketStreamKey] = None,
        fee_bps_roundtrip: float = 10.0,
        strategy_id: str = "APC",
    ) -> Optional[dict[str, Any]]:
        """Idempotently persist anchor, run causal sampling, enforce capacity, start trajectory.

        Returns None when disabled (#133). Never raises into the trading engine.
        """
        if not self.enabled:
            return None

        prob = self.config.probability_for_cohort(cohort)
        decision = make_sampling_decision(
            root_opportunity_id=anchor.root_opportunity_id,
            anchor_id=anchor.anchor_id,
            cohort=cohort,
            sampling_version=self.config.sampling_version,
            decision_ts_ms=anchor.decision_ts_ms,
            probability=prob,
        )

        # Idempotent anchor insert (#118).
        try:
            with db.connect(self._db_path) as conn:
                conn.execute(
                    """
                    INSERT OR IGNORE INTO apc_opportunity_anchors (
                        anchor_id, root_opportunity_id, impulse_hypothesis_id,
                        anchor_type, direction, market_ts_ms, available_ts_ms,
                        decision_ts_ms, decision_sequence_id, entry_eligible_ts_ms,
                        entry_quote_market_ts_ms, entry_quote_available_ts_ms,
                        simulated_fill_ts_ms, reference_exchange, execution_exchange,
                        tick_size, reference_price_ticks, executable_entry_ticks,
                        initial_stop_ticks, initial_risk_ticks, initial_risk_usd,
                        config_hash, entry_model_version, stop_model_version,
                        market_data_version, build_commit, run_id, metadata_json
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        anchor.anchor_id,
                        anchor.root_opportunity_id,
                        anchor.impulse_hypothesis_id,
                        anchor.anchor_type,
                        anchor.direction,
                        anchor.market_ts_ms,
                        anchor.available_ts_ms,
                        anchor.decision_ts_ms,
                        anchor.decision_sequence_id,
                        anchor.entry_eligible_ts_ms,
                        anchor.entry_quote_market_ts_ms,
                        anchor.entry_quote_available_ts_ms,
                        anchor.simulated_fill_ts_ms,
                        anchor.reference_exchange,
                        anchor.execution_exchange,
                        anchor.tick_size,
                        anchor.reference_price_ticks,
                        anchor.executable_entry_ticks,
                        anchor.initial_stop_ticks,
                        anchor.initial_risk_ticks,
                        anchor.initial_risk_usd,
                        anchor.config_hash or self._config_hash,
                        anchor.entry_model_version,
                        anchor.stop_model_version,
                        anchor.market_data_version,
                        anchor.build_commit or self._build_commit,
                        anchor.run_id or self._run_id,
                        _json_dumps(anchor.metadata),
                    ),
                )
            with self._lock:
                self._db_writes += 1
        except sqlite3.Error:
            with self._lock:
                self._errors += 1

        capacity_admitted: Optional[int] = None
        capacity_reason: Optional[str] = None
        started_ts_ms: Optional[int] = None
        trajectory: Optional[ActiveTrajectory] = None

        with self._lock:
            active_traj_n = len(self._active_trajectories)
            active_stream_n = self.stream_collector.active_stream_count
            if decision.selected:
                traj_id = build_trajectory_id(
                    anchor_id=anchor.anchor_id,
                    trajectory_kind=trajectory_kind,
                    execution_venue=anchor.execution_exchange,
                )
                dedup_key = (
                    str(symbol).strip().upper(),
                    str(anchor.direction).strip().upper(),
                    int(anchor.market_ts_ms),
                    str(anchor.anchor_type).strip().upper(),
                )
                is_late_e0_e1 = (
                    anchor.anchor_type in ("E0", "E1")
                    and (int(anchor.decision_ts_ms) - int(anchor.market_ts_ms)) > 15_000
                )
                if traj_id in self._active_trajectories:
                    capacity_admitted = 1
                    started_ts_ms = self._active_trajectories[traj_id].started_ts_ms
                    trajectory = self._active_trajectories[traj_id]
                elif dedup_key in self._seen_anchor_dedup_keys:
                    capacity_admitted = 0
                    capacity_reason = "DUPLICATE_IMPULSE_ANCHOR"
                elif is_late_e0_e1:
                    capacity_admitted = 0
                    capacity_reason = "LATE_ANCHOR_EXCEEDED_15S"
                elif active_traj_n >= int(self.config.max_active_trajectories):
                    capacity_admitted = 0
                    capacity_reason = "MAX_ACTIVE_TRAJECTORIES_REACHED"
                else:
                    quota_ok = True
                    quota_reason: Optional[str] = None
                    if self._quota_allocator is not None:
                        try:
                            from backend.apc.research.types import StrategyId

                            sid_enum = StrategyId(str(strategy_id or "APC").strip().upper())
                            quota_ok, quota_reason = self._quota_allocator.try_admit(
                                traj_id, sid_enum
                            )
                        except Exception:
                            quota_ok = True
                    if not quota_ok:
                        capacity_admitted = 0
                        capacity_reason = quota_reason or "STRATEGY_QUOTA_EXCEEDED"
                    else:
                        capacity_admitted = 1
                        started_ts_ms = anchor.entry_eligible_ts_ms
                        tick_dec = Decimal(anchor.tick_size) if anchor.tick_size else None
                        # Executable entry price MUST remain None if no causal exec quote (#62, #124).
                        eff_exec_px = (
                            executable_entry_price
                            if anchor.executable_entry_ticks is not None
                            else None
                        )
                        eff_risk_usd = (
                            anchor.initial_risk_usd
                            if anchor.initial_risk_ticks is not None
                            else None
                        )
                        trajectory = ActiveTrajectory(
                            trajectory_id=traj_id,
                            root_opportunity_id=anchor.root_opportunity_id,
                            anchor_id=anchor.anchor_id,
                            candidate_id=candidate_id,
                            entry_anchor=anchor.anchor_type,
                            trajectory_kind=trajectory_kind,
                            symbol=str(symbol).strip().upper(),
                            direction=anchor.direction,
                            reference_exchange=anchor.reference_exchange,
                            execution_venue=anchor.execution_exchange,
                            stream_key=stream_key,
                            started_ts_ms=started_ts_ms,
                            horizon_end_ts_ms=started_ts_ms + int(self.config.horizon_sec) * 1000,
                            tick_size=tick_dec,
                            reference_entry_price=reference_entry_price,
                            executable_entry_price=eff_exec_px,
                            structural_stop_price=structural_stop_price,
                            stop_model_version=anchor.stop_model_version,
                            initial_risk_usd=eff_risk_usd,
                            fee_bps_roundtrip=float(fee_bps_roundtrip),
                            expected_resolution_ms=int(self.config.sample_interval_ms),
                            config_hash=anchor.config_hash or self._config_hash,
                            build_commit=anchor.build_commit or self._build_commit,
                        )
                        self._active_trajectories[traj_id] = trajectory
                        self._seen_anchor_dedup_keys.add(dedup_key)
                        if stream_key is not None:
                            self.stream_collector.subscribe(stream_key, traj_id)

        # Persist sampling decision separately with random_uint64_hex TEXT (#116, #131).
        try:
            with db.connect(self._db_path) as conn:
                conn.execute(
                    """
                    INSERT OR IGNORE INTO apc_sampling_decisions (
                        decision_id, root_opportunity_id, sampling_unit_id, cohort,
                        sampling_version, decision_ts_ms, probability_decimal,
                        random_uint64_hex, selected, capacity_admitted,
                        capacity_rejection_reason, active_trajectory_count,
                        active_stream_count, tracking_started_ts_ms, outcome_observed
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0)
                    """,
                    (
                        decision.decision_id,
                        decision.root_opportunity_id,
                        decision.anchor_id,
                        decision.cohort.value,
                        decision.sampling_version,
                        decision.decision_ts_ms,
                        str(decision.probability),
                        decision.random_uint64_hex,
                        1 if decision.selected else 0,
                        capacity_admitted,
                        capacity_reason,
                        active_traj_n,
                        active_stream_n,
                        started_ts_ms,
                    ),
                )
                if trajectory is not None:
                    conn.execute(
                        """
                        INSERT OR IGNORE INTO apc_trajectories (
                            trajectory_id, root_opportunity_id, anchor_id, candidate_id,
                            entry_anchor, trajectory_kind, symbol, direction,
                            reference_exchange, execution_venue, stream_key,
                            started_ts_ms, horizon_end_ts_ms, status, tick_size,
                            reference_entry_price, executable_entry_price,
                            structural_stop_price, stop_model_version, initial_risk_usd,
                            fee_bps_roundtrip, trajectory_resolution_ms,
                            config_hash, build_commit
                        )
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            trajectory.trajectory_id,
                            trajectory.root_opportunity_id,
                            trajectory.anchor_id,
                            trajectory.candidate_id,
                            trajectory.entry_anchor,
                            trajectory.trajectory_kind.value,
                            trajectory.symbol,
                            trajectory.direction,
                            trajectory.reference_exchange,
                            trajectory.execution_venue,
                            trajectory.stream_key.as_str() if trajectory.stream_key else None,
                            trajectory.started_ts_ms,
                            trajectory.horizon_end_ts_ms,
                            trajectory.status,
                            str(trajectory.tick_size) if trajectory.tick_size is not None else None,
                            trajectory.reference_entry_price,
                            trajectory.executable_entry_price,
                            trajectory.structural_stop_price,
                            trajectory.stop_model_version,
                            trajectory.initial_risk_usd,
                            trajectory.fee_bps_roundtrip,
                            trajectory.expected_resolution_ms,
                            trajectory.config_hash,
                            trajectory.build_commit,
                        ),
                    )
            with self._lock:
                self._db_writes += 1
        except sqlite3.Error:
            with self._lock:
                self._errors += 1

        return {
            "decision": decision,
            "capacity_admitted": capacity_admitted,
            "capacity_rejection_reason": capacity_reason,
            "trajectory_id": trajectory.trajectory_id if trajectory is not None else None,
        }

    def poll_active_streams(
        self,
        *,
        now_ms: int,
        fetch_fn: Callable[[MarketStreamKey], Optional[TrajectoryObservation]],
    ) -> dict[str, int]:
        """Poll each unique subscribed MarketStreamKey once and fan out to all trajectories (#127)."""
        if not self.enabled:
            return {"streams_polled": 0, "observations_recorded": 0, "completed": 0}
        with self._lock:
            keys = sorted(
                {
                    tr.stream_key
                    for tr in self._active_trajectories.values()
                    if tr.stream_key is not None and tr.status == "ACTIVE"
                },
                key=lambda k: k.as_str(),
            )
        streams_polled = 0
        obs_recorded = 0
        completed = 0

        for key in keys:
            obs = self.stream_collector.poll_stream(
                key,
                fetch_fn,
                now_ms=now_ms,
                reuse_freshness_ms=max(500, int(self.config.sample_interval_ms) // 2),
            )
            streams_polled += 1
            with self._lock:
                self._network_polls += 1
                sub_ids = list(self.stream_collector.subscribers_for(key))
            if obs is None:
                continue
            for tid in sub_ids:
                with self._lock:
                    tr = self._active_trajectories.get(tid)
                if tr is None or tr.status != "ACTIVE":
                    continue
                rec = tr.record_observation(
                    available_ts_ms=obs.available_ts_ms,
                    received_ts_ms=obs.received_ts_ms,
                    exchange_ts_ms=obs.exchange_ts_ms,
                    bid_ticks=obs.bid_ticks,
                    ask_ticks=obs.ask_ticks,
                    reference_mid=obs.reference_mid,
                    source=obs.source,
                    data_quality=obs.data_quality,
                )
                obs_recorded += 1
                self._enqueue_point_row(tr.trajectory_id, rec)
                if int(now_ms) >= int(tr.horizon_end_ts_ms):
                    self.finalize_trajectory(tr.trajectory_id, completed_ts_ms=now_ms)
                    completed += 1

        self.flush_points()
        return {
            "streams_polled": streams_polled,
            "observations_recorded": obs_recorded,
            "completed": completed,
        }

    def _enqueue_point_row(self, trajectory_id: str, obs: TrajectoryObservation) -> bool:
        row = (
            trajectory_id,
            obs.sequence_number,
            obs.exchange_ts_ms,
            obs.received_ts_ms,
            obs.available_ts_ms,
            obs.bid_ticks,
            obs.ask_ticks,
            obs.reference_mid,
            obs.source,
            obs.data_quality,
        )
        with self._lock:
            if len(self._pending_point_rows) >= int(self.config.max_queue_size):
                self._queue_dropped += 1
                return False
            self._pending_point_rows.append(row)
            return True

    def flush_points(self) -> int:
        if not self.enabled:
            return 0
        self.causal_store.flush()
        batch: list[tuple[Any, ...]] = []
        with self._lock:
            while self._pending_point_rows and len(batch) < int(self.config.write_batch_size):
                batch.append(self._pending_point_rows.popleft())
        if not batch:
            return 0
        try:
            with db.connect(self._db_path) as conn:
                conn.executemany(
                    """
                    INSERT OR IGNORE INTO apc_trajectory_points (
                        trajectory_id, sequence_number, exchange_ts_ms,
                        received_ts_ms, available_ts_ms, bid_ticks, ask_ticks,
                        reference_mid, source, data_quality
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    batch,
                )
            with self._lock:
                self._db_writes += 1
            return len(batch)
        except sqlite3.Error:
            with self._lock:
                self._errors += 1
            return 0

    def notify_baseline_trade_closed(
        self,
        *,
        candidate_id: Optional[str],
        closed_ts_ms: int,
    ) -> None:
        """Record BASELINE trade exit on matching active trajectories without stopping them (#72)."""
        if not self.enabled or not candidate_id:
            return
        with self._lock:
            for tr in self._active_trajectories.values():
                if tr.candidate_id == candidate_id:
                    tr.mark_baseline_trade_closed(closed_ts_ms)

    def finalize_orphaned_trajectories(
        self, *, now_ts_ms: Optional[int] = None
    ) -> int:
        """Close DB trajectories left ACTIVE by a prior process restart as TRUNCATED.

        Preserves honest ``timestamp_reliability`` computed directly from persisted
        ``apc_trajectory_points`` rows so post-fix trajectories are not mislabeled
        as ``TIMESTAMP_UNKNOWN`` forever.
        """
        if not self.enabled:
            return 0
        now_ms = int(now_ts_ms) if now_ts_ms is not None else int(time.time() * 1000)
        with self._lock:
            live_ids = set(self._active_trajectories.keys())
        closed = 0
        try:
            with db.connect(self._db_path) as conn:
                active_rows = conn.execute(
                    """
                    SELECT trajectory_id, anchor_id
                    FROM apc_trajectories
                    WHERE status = 'ACTIVE'
                    """
                ).fetchall()
                orphans = [r for r in active_rows if str(r["trajectory_id"]) not in live_ids]
                if not orphans:
                    return 0
                orphan_ids = [str(r["trajectory_id"]) for r in orphans]
                placeholders = ",".join("?" for _ in orphan_ids)
                pt_stats: dict[str, tuple[int, int]] = {}
                for pr in conn.execute(
                    f"""
                    SELECT trajectory_id,
                           COUNT(*) AS n_pts,
                           SUM(CASE WHEN exchange_ts_ms IS NULL OR exchange_ts_ms <= 0 THEN 1 ELSE 0 END) AS missing_ex
                    FROM apc_trajectory_points
                    WHERE trajectory_id IN ({placeholders})
                    GROUP BY trajectory_id
                    """,
                    tuple(orphan_ids),
                ).fetchall():
                    pt_stats[str(pr["trajectory_id"])] = (
                        int(pr["n_pts"] or 0),
                        int(pr["missing_ex"] or 0),
                    )
                for row in orphans:
                    tid = str(row["trajectory_id"])
                    anc_id = str(row["anchor_id"])
                    n_pts, missing_ex = pt_stats.get(tid, (0, 0))
                    ts_rel = (
                        "TIMESTAMP_RELIABLE"
                        if (n_pts > 0 and missing_ex == 0)
                        else "TIMESTAMP_UNKNOWN"
                    )
                    summary = {
                        "trajectory_id": tid,
                        "status": "TRUNCATED",
                        "reason": "PROCESS_RESTART_ORPHAN",
                        "trajectory_complete": False,
                        "timestamp_reliability": ts_rel,
                        "replay_quality": "REPLAY_INSUFFICIENT_DATA",
                        "observations_persisted": n_pts,
                    }
                    conn.execute(
                        """
                        UPDATE apc_trajectories
                        SET completed_ts_ms = ?,
                            status = 'TRUNCATED',
                            trajectory_complete = 0,
                            timestamp_reliability = ?,
                            replay_quality = 'REPLAY_INSUFFICIENT_DATA',
                            summary_json = ?
                        WHERE trajectory_id = ? AND status = 'ACTIVE'
                        """,
                        (now_ms, ts_rel, _json_dumps(summary), tid),
                    )
                    conn.execute(
                        """
                        UPDATE apc_sampling_decisions
                        SET tracking_completed_ts_ms = COALESCE(tracking_completed_ts_ms, ?),
                            outcome_observed = 0
                        WHERE sampling_unit_id = ?
                        """,
                        (now_ms, anc_id),
                    )
                    closed += 1
            with self._lock:
                self._db_writes += 1
        except sqlite3.Error:
            with self._lock:
                self._errors += 1
            return 0
        return closed

    def finalize_trajectory(
        self,
        trajectory_id: str,
        *,
        completed_ts_ms: int,
        truncated: bool = False,
    ) -> Optional[dict[str, Any]]:
        if not self.enabled:
            return None
        with self._lock:
            tr = self._active_trajectories.pop(str(trajectory_id), None)
            if tr is not None and tr.stream_key is not None:
                self.stream_collector.unsubscribe(tr.stream_key, tr.trajectory_id)
            if tr is not None and self._quota_allocator is not None:
                try:
                    self._quota_allocator.release(tr.trajectory_id)
                except Exception:
                    pass
        if tr is None:
            return None
        summary = tr.finalize(completed_ts_ms=completed_ts_ms, truncated=truncated)
        self.flush_points()

        touch_rows = [
            (
                tr.trajectory_id,
                rec.metric_family.value,
                rec.barrier_r,
                rec.first_touch_ts_ms,
                rec.first_touch_seq,
                rec.touch_price,
                rec.elapsed_ms,
                rec.evidence.value,
                rec.barrier_order.value,
                rec.data_quality,
            )
            for rec in tr.barrier_touches.values()
        ]
        candle_rows = [
            (
                tr.trajectory_id,
                c.open_ts,
                c.close_ts,
                c.open_price,
                c.high_price,
                c.low_price,
                c.close_price,
                c.volume,
                c.source,
                c.available_ts_ms,
            )
            for c in tr.candles
        ]
        try:
            with db.connect(self._db_path) as conn:
                conn.execute(
                    """
                    UPDATE apc_trajectories
                    SET completed_ts_ms = ?,
                        status = ?,
                        executable_entry_price = ?,
                        initial_risk_usd = ?,
                        executable_net_r = ?,
                        executable_net_pnl_usd = ?,
                        result_r = ?,
                        trajectory_complete = ?,
                        data_gap_count = ?,
                        max_data_gap_ms = ?,
                        timestamp_reliability = ?,
                        replay_quality = ?,
                        baseline_trade_closed_ts_ms = ?,
                        summary_json = ?
                    WHERE trajectory_id = ?
                    """,
                    (
                        tr.completed_ts_ms,
                        tr.status,
                        summary["executable_entry_price"],
                        summary["initial_risk_usd"],
                        summary["executable_net_r"],
                        summary["executable_net_pnl_usd"],
                        summary["result_r"],
                        1 if summary["trajectory_complete"] else 0,
                        summary["data_gap_count"],
                        summary["max_data_gap_ms"],
                        summary["timestamp_reliability"],
                        summary["replay_quality"],
                        summary["baseline_trade_closed_ts_ms"],
                        _json_dumps(summary),
                        tr.trajectory_id,
                    ),
                )
                if touch_rows:
                    conn.executemany(
                        """
                        INSERT OR REPLACE INTO apc_barrier_touches (
                            trajectory_id, metric_family, barrier_r, first_touch_ts_ms,
                            first_touch_seq, touch_price, elapsed_ms, evidence,
                            barrier_order, data_quality
                        )
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        touch_rows,
                    )
                if candle_rows:
                    conn.executemany(
                        """
                        INSERT OR IGNORE INTO apc_trajectory_candles (
                            trajectory_id, open_ts, close_ts, open_price, high_price,
                            low_price, close_price, volume, source, available_ts_ms
                        )
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        candle_rows,
                    )
                conn.execute(
                    """
                    UPDATE apc_sampling_decisions
                    SET tracking_completed_ts_ms = ?,
                        outcome_observed = ?
                    WHERE sampling_unit_id = ?
                    """,
                    (
                        tr.completed_ts_ms,
                        1 if summary["trajectory_complete"] else 0,
                        tr.anchor_id,
                    ),
                )
            with self._lock:
                self._db_writes += 1
        except sqlite3.Error:
            with self._lock:
                self._errors += 1
        return summary


def get_barriers_report(
    *,
    since_ts_ms: Optional[int] = None,
    anchor_type: Optional[str] = None,
    db_path: Optional[str] = None,
) -> dict[str, Any]:
    """Read-only SQLite report for `/apc_barriers` with exact denominators and DATA QUALITY."""
    since = int(since_ts_ms) if since_ts_ms is not None else None
    atype = str(anchor_type).strip().upper() if anchor_type else None

    with db.connect(db_path) as conn:
        root_sql = "SELECT root_opportunity_id, symbol, registered_available_ts_ms FROM apc_root_opportunities"
        root_params: list[Any] = []
        if since is not None:
            root_sql += " WHERE registered_available_ts_ms >= ?"
            root_params.append(since)
        root_rows = conn.execute(root_sql, tuple(root_params)).fetchall()

        sd_sql = "SELECT * FROM apc_sampling_decisions"
        sd_params: list[Any] = []
        if since is not None:
            sd_sql += " WHERE decision_ts_ms >= ?"
            sd_params.append(since)
        sd_rows = [dict(r) for r in conn.execute(sd_sql, tuple(sd_params)).fetchall()]

        tr_filters: list[str] = []
        tr_params: list[Any] = []
        if since is not None:
            tr_filters.append("started_ts_ms >= ?")
            tr_params.append(since)
        if atype in ("E0", "E1", "E2", "E3", "E4"):
            tr_filters.append("entry_anchor = ?")
            tr_params.append(atype)
        tr_where = (" WHERE " + " AND ".join(tr_filters)) if tr_filters else ""
        tr_rows = [
            dict(r)
            for r in conn.execute("SELECT * FROM apc_trajectories" + tr_where, tuple(tr_params)).fetchall()
        ]
        tr_ids = [r["trajectory_id"] for r in tr_rows]

        touch_rows: list[dict[str, Any]] = []
        active_pt_stats: dict[str, tuple[int, int]] = {}
        if tr_ids:
            bt_sql = (
                "SELECT bt.* FROM apc_barrier_touches bt "
                "JOIN apc_trajectories t ON t.trajectory_id = bt.trajectory_id"
                + tr_where.replace("started_ts_ms", "t.started_ts_ms").replace("entry_anchor", "t.entry_anchor")
            )
            touch_rows = [dict(r) for r in conn.execute(bt_sql, tuple(tr_params)).fetchall()]
            active_ids = [str(r["trajectory_id"]) for r in tr_rows if r.get("status") == "ACTIVE"]
            if active_ids:
                placeholders = ",".join("?" for _ in active_ids)
                for pr in conn.execute(
                    f"""
                    SELECT trajectory_id,
                           COUNT(*) AS n_pts,
                           SUM(CASE WHEN exchange_ts_ms IS NULL OR exchange_ts_ms <= 0 THEN 1 ELSE 0 END) AS missing_ex
                    FROM apc_trajectory_points
                    WHERE trajectory_id IN ({placeholders})
                    GROUP BY trajectory_id
                    """,
                    tuple(active_ids),
                ).fetchall():
                    active_pt_stats[str(pr["trajectory_id"])] = (
                        int(pr["n_pts"] or 0),
                        int(pr["missing_ex"] or 0),
                    )

    cap_report = evaluate_capacity_loss(sd_rows)
    completed = [r for r in tr_rows if r.get("status") == "COMPLETED"]
    active_tr = [r for r in tr_rows if r.get("status") == "ACTIVE"]
    truncated_tr = [r for r in tr_rows if r.get("status") == "TRUNCATED"]
    incomplete_n = sum(1 for r in tr_rows if not bool(r.get("trajectory_complete")))
    incomplete_pct = round((incomplete_n / len(tr_rows)) * 100.0, 2) if tr_rows else 0.0

    ref_valid = sum(1 for r in tr_rows if r.get("reference_entry_price") is not None)
    exec_valid = sum(1 for r in tr_rows if r.get("executable_entry_price") is not None)
    risk_valid = sum(1 for r in tr_rows if r.get("initial_risk_usd") is not None)
    ref_trj_count = sum(1 for r in tr_rows if r.get("trajectory_kind") == "REFERENCE_TRAJECTORY")
    exec_trj_count = sum(1 for r in tr_rows if r.get("trajectory_kind") == "EXECUTION_TRAJECTORY")
    ts_reliable_finalized = sum(
        1
        for r in tr_rows
        if r.get("status") != "ACTIVE" and r.get("timestamp_reliability") == "TIMESTAMP_RELIABLE"
    )
    ts_reliable_active = sum(
        1
        for r in active_tr
        if active_pt_stats.get(str(r["trajectory_id"]), (0, 0))[0] > 0
        and active_pt_stats.get(str(r["trajectory_id"]), (0, 0))[1] == 0
    )
    ts_reliable = ts_reliable_finalized + ts_reliable_active
    total_gaps = sum(int(r.get("data_gap_count") or 0) for r in tr_rows)
    max_gap_ms = max((int(r.get("max_data_gap_ms") or 0) for r in tr_rows), default=0)

    mfes: list[float] = []
    maes: list[float] = []
    replay_counts: dict[str, int] = {}
    for r in tr_rows:
        rq = str(r.get("replay_quality") or "UNKNOWN")
        replay_counts[rq] = replay_counts.get(rq, 0) + 1
        try:
            s = json.loads(r.get("summary_json") or "{}")
            if isinstance(s, dict):
                if s.get("mfe_r") is not None:
                    mfes.append(float(s["mfe_r"]))
                if s.get("mae_r") is not None:
                    maes.append(float(s["mae_r"]))
        except (TypeError, ValueError):
            pass

    barriers_summary: dict[str, dict[str, Any]] = {}
    ambiguous_total = 0
    obs_total = 0
    for b_r in (0.25, 0.50, 0.75, 1.00, 1.50, 2.00, 3.00):
        matching = [
            t
            for t in touch_rows
            if t.get("metric_family") == BarrierMetricFamily.GROSS_PRICE_R.value
            and abs(float(t.get("barrier_r") or 0.0) - b_r) < 1e-9
        ]
        target_first = sum(1 for t in matching if t.get("barrier_order") == BarrierOrder.TARGET_FIRST.value)
        stop_first = sum(1 for t in matching if t.get("barrier_order") == BarrierOrder.STOP_FIRST.value)
        no_target = sum(1 for t in matching if t.get("barrier_order") == BarrierOrder.NEITHER_OBSERVED.value)
        amb = sum(
            1
            for t in matching
            if t.get("barrier_order") in (BarrierOrder.AMBIGUOUS.value, BarrierOrder.BOTH_SAME_OBSERVATION.value)
        )
        insuff = sum(1 for t in matching if t.get("barrier_order") == BarrierOrder.INSUFFICIENT_DATA.value)
        bounds = barrier_probability_bounds(
            confirmed_target_first=target_first,
            confirmed_stop_first=stop_first,
            confirmed_no_target=no_target,
            ambiguous=amb,
            insufficient=insuff,
        )
        denom = len(matching)
        if b_r == 1.00:
            ambiguous_total = amb
            obs_total = denom
        barriers_summary[f"+{b_r:.2f}R"] = {
            "target_first": target_first,
            "denom": denom,
            "hit_pct": round((target_first / denom) * 100.0, 2) if denom > 0 else None,
            "ambiguous": amb,
            "insufficient": insuff,
            "bounds_lower": round(bounds.lower * 100.0, 2) if bounds else None,
            "bounds_upper": round(bounds.upper * 100.0, 2) if bounds else None,
        }

    ambiguous_pct = round((ambiguous_total / obs_total) * 100.0, 2) if obs_total > 0 else 0.0
    unique_symbols = len({str(r["symbol"]) for r in root_rows})
    unique_days = len({int(r["registered_available_ts_ms"]) // 86_400_000 for r in root_rows})
    exec_cov_pct = round((exec_valid / len(tr_rows)) * 100.0, 2) if tr_rows else 0.0

    viability = evaluate_gate35a_viability(
        effective_sample_size=float(len(completed)),
        unique_roots=len(root_rows),
        unique_trading_days=unique_days,
        capacity_loss_pct=cap_report.capacity_loss_pct,
        incomplete_pct=incomplete_pct,
        ambiguous_pct=ambiguous_pct,
        executable_coverage_pct=exec_cov_pct,
        directional_continuation_r=statistics.median(mfes) if mfes else None,
    )

    return {
        "anchor_filter": atype or "ALL",
        "root_opportunities": len(root_rows),
        "unique_symbols": unique_symbols,
        "unique_trading_days": unique_days,
        "sample_selected": cap_report.selected_count,
        "capacity_admitted": cap_report.admitted_count,
        "capacity_rejected": cap_report.capacity_rejected_count,
        "capacity_loss_pct": cap_report.capacity_loss_pct,
        "capacity_status": cap_report.status,
        "trajectories_total": len(tr_rows),
        "trajectories_completed": len(completed),
        "trajectories_active": len(active_tr),
        "trajectories_truncated": len(truncated_tr),
        "incomplete_pct": incomplete_pct,
        "reference_valid": ref_valid,
        "executable_valid": exec_valid,
        "reference_trajectories_count": ref_trj_count,
        "execution_trajectories_count": exec_trj_count,
        "executable_coverage_pct": exec_cov_pct,
        "risk_valid": risk_valid,
        "timestamp_reliable_count": ts_reliable,
        "timestamp_reliable_active": ts_reliable_active,
        "timestamp_reliable_finalized": ts_reliable_finalized,
        "total_data_gaps": total_gaps,
        "max_data_gap_ms": max_gap_ms,
        "ambiguous_pct": ambiguous_pct,
        "median_mfe_r": round(statistics.median(mfes), 4) if mfes else None,
        "median_mae_r": round(statistics.median(maes), 4) if maes else None,
        "replay_quality_counts": replay_counts,
        "barriers": barriers_summary,
        "gate35a": viability,
    }


__all__ = [
    "LIQUIDITY_OK",
    "LIQUIDITY_BELOW_THRESHOLD",
    "LIQUIDITY_DATA_MISSING",
    "LIQUIDITY_DATA_STALE",
    "LIQUIDITY_UNIT_INVALID",
    "LIQUIDITY_MAPPING_UNVERIFIED",
    "build_liquidity_rejection_audit",
    "OpportunityTrackerConfig",
    "LEVEL_DIRECTIONAL_CONTINUATION",
    "LEVEL_DIRECTIONAL_EDGE_CANDIDATE",
    "LEVEL_THEORETICAL_ECONOMIC_CANDIDATE",
    "LEVEL_EXECUTABLE_EDGE_CANDIDATE",
    "LEVEL_EXECUTABLE_EDGE_VALIDATED",
    "LEVEL_FORWARD_EDGE_VALIDATED",
    "VERDICT_PROMISING",
    "VERDICT_INCONCLUSIVE",
    "VERDICT_DATA_INADEQUATE",
    "VERDICT_PIVOT_REQUIRED",
    "VERDICT_NO_GO",
    "evaluate_gate35a_viability",
    "OpportunityTracker",
    "get_barriers_report",
]
