"""Multi-Strategy Signal Router & Fair Trajectory Quota Manager (v1.2.5.3).

Implements:
- P0-1 Fair trajectory quota allocation (`APC: 2`, `VEB: 2`, `LSR: 2`, dynamic: 2),
  never silently evicting an already running trajectory and always recording
  per-strategy rejections (#181, #182, #183).
- RULE 21 / #137-#140: VEB and LSR evaluate shared ResearchSnapshots completely
  independently of APC Radar events or APC filter rejections.
- #174, #175: Fault isolation — an exception inside VEB or LSR handler NEVER
  propagates to APC or open-position monitoring.
- #177, #195: When VEB/LSR flags are False, adds ZERO evaluations, network calls,
  or DB writes.
"""

from __future__ import annotations

import sqlite3
import threading
from dataclasses import dataclass, field
from typing import Any, Callable, Mapping, Optional

from backend import db
from .feature_store import classify_market_regime
from .lsr import LSRConfig, evaluate_lsr
from .shadow_book import (
    ExecutionQuoteInput,
    ShadowBookManager,
    ShadowBookPolicy,
    default_lsr_book_policy,
    default_veb_book_policy,
)
from .types import (
    MultiStrategyFeatureFlags,
    ResearchSnapshot,
    SignalStatus,
    StrategyEvaluation,
    StrategyId,
)
from .veb import VEBConfig, evaluate_veb


@dataclass
class StrategyQuotaAllocator:
    """Fair per-strategy trajectory slot allocator (P0-1, #181-#182)."""

    guaranteed_per_strategy: dict[StrategyId, int] = field(
        default_factory=lambda: {
            StrategyId.APC: 2,
            StrategyId.VEB: 2,
            StrategyId.LSR: 2,
        }
    )
    dynamic_reserve: int = 2

    def __post_init__(self) -> None:
        self._lock = threading.RLock()
        self._active: dict[str, StrategyId] = {}
        self._rejected_counts: dict[StrategyId, int] = {s: 0 for s in StrategyId}

    @property
    def total_capacity(self) -> int:
        return sum(self.guaranteed_per_strategy.values()) + max(0, int(self.dynamic_reserve))

    def active_count(self, strategy_id: Optional[StrategyId] = None) -> int:
        with self._lock:
            if strategy_id is None:
                return len(self._active)
            return sum(1 for s in self._active.values() if s == strategy_id)

    def rejected_counts(self) -> dict[str, int]:
        with self._lock:
            return {s.value: int(n) for s, n in self._rejected_counts.items()}

    def try_admit(self, trajectory_id: str, strategy_id: StrategyId) -> tuple[bool, Optional[str]]:
        """Admit trajectory honoring guaranteed per-strategy quotas without evicting active ones."""
        tid = str(trajectory_id)
        with self._lock:
            if tid in self._active:
                return True, None
            total_active = len(self._active)
            if total_active >= self.total_capacity:
                self._rejected_counts[strategy_id] = self._rejected_counts.get(strategy_id, 0) + 1
                return False, "TOTAL_RESEARCH_CAPACITY_REACHED"

            own_active = sum(1 for s in self._active.values() if s == strategy_id)
            own_guaranteed = int(self.guaranteed_per_strategy.get(strategy_id, 0))
            if own_active < own_guaranteed:
                self._active[tid] = strategy_id
                return True, None

            # Using dynamic reserve: ensure other strategies' remaining guaranteed quotas stay free!
            reserved_for_others = sum(
                max(
                    0,
                    int(self.guaranteed_per_strategy.get(other, 0))
                    - sum(1 for s in self._active.values() if s == other),
                )
                for other in self.guaranteed_per_strategy
                if other != strategy_id
            )
            free_after_guarantees = (self.total_capacity - total_active) - reserved_for_others
            if free_after_guarantees > 0:
                self._active[tid] = strategy_id
                return True, None

            self._rejected_counts[strategy_id] = self._rejected_counts.get(strategy_id, 0) + 1
            return False, "STRATEGY_QUOTA_EXCEEDED_PROTECTING_OTHER_GUARANTEES"

    def release(self, trajectory_id: str) -> None:
        with self._lock:
            self._active.pop(str(trajectory_id), None)


class MultiStrategyRouter:
    """Routes shared causal ResearchSnapshots independently to VEB and LSR with fault isolation."""

    def __init__(
        self,
        *,
        flags: Optional[MultiStrategyFeatureFlags] = None,
        veb_config: VEBConfig = VEBConfig(),
        lsr_config: LSRConfig = LSRConfig(),
        veb_policy: Optional[ShadowBookPolicy] = None,
        lsr_policy: Optional[ShadowBookPolicy] = None,
        book_manager: Optional[ShadowBookManager] = None,
        quota_allocator: Optional[StrategyQuotaAllocator] = None,
        db_path: Optional[str] = None,
        veb_evaluator: Optional[Callable[[ResearchSnapshot, VEBConfig], StrategyEvaluation]] = None,
        lsr_evaluator: Optional[Callable[[ResearchSnapshot, LSRConfig], StrategyEvaluation]] = None,
    ) -> None:
        self.flags = flags or MultiStrategyFeatureFlags.from_env()
        self.veb_config = veb_config
        self.lsr_config = lsr_config
        self.veb_policy = veb_policy or default_veb_book_policy()
        self.lsr_policy = lsr_policy or default_lsr_book_policy()
        self.book_manager = book_manager or ShadowBookManager(db_path=db_path)
        self.quota_allocator = quota_allocator or StrategyQuotaAllocator()
        self._db_path = db_path
        self._veb_eval_fn = veb_evaluator or evaluate_veb
        self._lsr_eval_fn = lsr_evaluator or evaluate_lsr
        self._lock = threading.RLock()
        self._handler_errors: dict[str, int] = {"VEB": 0, "LSR": 0}
        self._evaluations_count: dict[str, int] = {"VEB": 0, "LSR": 0}

    def stats(self) -> dict[str, Any]:
        with self._lock:
            return {
                "flags": {
                    "veb_enabled": self.flags.veb_enabled,
                    "lsr_enabled": self.flags.lsr_enabled,
                    "veb_shadow_trading_enabled": self.flags.veb_shadow_trading_enabled,
                    "lsr_shadow_trading_enabled": self.flags.lsr_shadow_trading_enabled,
                },
                "evaluations_count": dict(self._evaluations_count),
                "handler_errors": dict(self._handler_errors),
                "quota_active_total": self.quota_allocator.active_count(),
                "quota_rejected": self.quota_allocator.rejected_counts(),
            }

    def _record_compact_evaluation(
        self,
        *,
        strategy_id: StrategyId,
        decision_ts_ms: int,
        symbol: str,
        status: SignalStatus,
        reject_reason: Optional[str],
        market_regime: str,
    ) -> None:
        """Store compact aggregated evaluation count in SQLite (NEVER 120-candle JSON)."""
        bucket_ts = (int(decision_ts_ms) // 3_600_000) * 3600  # 1h bucket
        try:
            with db.connect(self._db_path) as conn:
                conn.execute(
                    """
                    INSERT INTO apc_research_evaluations (
                        strategy_id, window_bucket_ts, symbol, status,
                        reject_reason, market_regime, eval_count
                    )
                    VALUES (?, ?, ?, ?, ?, ?, 1)
                    ON CONFLICT(strategy_id, window_bucket_ts, symbol, status, reject_reason, market_regime)
                    DO UPDATE SET eval_count = eval_count + 1
                    """,
                    (
                        strategy_id.value,
                        bucket_ts,
                        str(symbol).upper(),
                        status.value,
                        str(reject_reason or ""),
                        str(market_regime or "UNKNOWN"),
                    ),
                )
        except sqlite3.Error:
            pass

    def evaluate_snapshot(
        self,
        snapshot: ResearchSnapshot,
        *,
        quote_provider: Optional[Callable[[StrategyId, StructuralSignal], Optional[ExecutionQuoteInput]]] = None,
        now_ts_ms: Optional[int] = None,
        only_strategies: Optional[Sequence[StrategyId]] = None,
    ) -> dict[str, Any]:
        """Evaluate enabled VEB/LSR strategies on one shared ResearchSnapshot.

        When both VEB and LSR are disabled, performs ZERO evaluations and ZERO DB writes (#177).
        """
        if not self.flags.veb_enabled and not self.flags.lsr_enabled:
            return {"VEB": None, "LSR": None, "regime": None}

        allowed = frozenset(only_strategies) if only_strategies is not None else None
        eval_now_ms = int(now_ts_ms) if now_ts_ms is not None else int(snapshot.decision_ts_ms)
        regime = classify_market_regime(snapshot.candles, decision_ts_ms=snapshot.decision_ts_ms)
        results: dict[str, Any] = {"VEB": None, "LSR": None, "regime": regime}

        for strat_id, enabled, shadow_on, eval_fn, cfg, policy in (
            (
                StrategyId.VEB,
                self.flags.veb_enabled,
                self.flags.veb_shadow_trading_enabled,
                self._veb_eval_fn,
                self.veb_config,
                self.veb_policy,
            ),
            (
                StrategyId.LSR,
                self.flags.lsr_enabled,
                self.flags.lsr_shadow_trading_enabled,
                self._lsr_eval_fn,
                self.lsr_config,
                self.lsr_policy,
            ),
        ):
            if not enabled or (allowed is not None and strat_id not in allowed):
                continue
            try:
                evaluation = eval_fn(snapshot, cfg)
                with self._lock:
                    self._evaluations_count[strat_id.value] += 1
                self._record_compact_evaluation(
                    strategy_id=strat_id,
                    decision_ts_ms=snapshot.decision_ts_ms,
                    symbol=snapshot.symbol,
                    status=evaluation.status,
                    reject_reason=evaluation.reject_reason,
                    market_regime=regime.direction_regime,
                )
                trade_res = None
                if evaluation.status == SignalStatus.STRUCTURAL_SIGNAL and evaluation.signal is not None:
                    exec_quote = (
                        quote_provider(strat_id, evaluation.signal)
                        if quote_provider is not None
                        else None
                    )
                    trade_res = self.book_manager.attempt_open_position(
                        policy=policy,
                        signal=evaluation.signal,
                        quote=exec_quote,
                        now_ts_ms=eval_now_ms,
                        reference_exchange=snapshot.reference_exchange,
                        signal_available_ts_ms=snapshot.candles[-1].available_ts_ms if snapshot.candles else eval_now_ms,
                        market_regime=regime.direction_regime,
                        shadow_trading_enabled=shadow_on,
                    )
                results[strat_id.value] = {"evaluation": evaluation, "execution": trade_res}
            except Exception as exc:
                # Strict fault isolation (#174, #175): never stop APC or other strategies!
                with self._lock:
                    self._handler_errors[strat_id.value] += 1
                results[strat_id.value] = {"error": f"{type(exc).__name__}: {exc}"}

        return results


__all__ = [
    "StrategyQuotaAllocator",
    "MultiStrategyRouter",
]
