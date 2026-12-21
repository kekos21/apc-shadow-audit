"""Barrier Tracker, shared MarketStreamKey collector & continuation analytics (v1.2.5).

Implements:
- Shared ``MarketStreamKey`` collector so multiple anchors (E0/E1/E2) reuse one
  market stream without duplicate REST calls or timestamp divergence (#127).
- Strict separation of 3 trajectory kinds:
  ``REFERENCE_TRAJECTORY``, ``EXECUTABLE_TRAJECTORY``, ``SIMULATED_TRADE_OUTCOME``
  with explicit NULL contracts when orderbook (#62) or structural stop (#63) is missing.
- 4 barrier metric families over ``-1.00R .. +5.00R`` with chronological touch
  order (#64), honest 5s gap / OHLC ambiguity handling (``BarrierEvidence``,
  ``BarrierOrder``, ``NOT_OBSERVED != CONFIRMED_NOT_HIT``; #128-#130), and
  uncertainty bounds ``BarrierProbabilityBounds``.
- Independence from ``BASELINE`` trade closing (#72, #132) and explicit gap
  completeness tracking (#73).
- ``calculate_move_retention`` and two-study ``Conditional Continuation Analysis``
  (Independent Entry Policies vs Matched Entry Delay Cost).
"""

from __future__ import annotations

import statistics
from dataclasses import dataclass, field
from decimal import Decimal
from enum import Enum
from hashlib import sha256
from typing import Any, Callable, Mapping, Optional, Sequence


class TrajectoryKind(str, Enum):
    REFERENCE_TRAJECTORY = "REFERENCE_TRAJECTORY"
    EXECUTABLE_TRAJECTORY = "EXECUTABLE_TRAJECTORY"
    SIMULATED_TRADE_OUTCOME = "SIMULATED_TRADE_OUTCOME"


class BarrierMetricFamily(str, Enum):
    GROSS_PRICE_R = "GROSS_PRICE_R"
    MARKET_EXIT_NET_R = "MARKET_EXIT_NET_R"
    TP_FILL_NET_R = "TP_FILL_NET_R"
    STOP_TRIGGER_DISTANCE_R = "STOP_TRIGGER_DISTANCE_R"


class BarrierEvidence(str, Enum):
    OBSERVED_QUOTE = "OBSERVED_QUOTE"
    CONFIRMED_TRADE = "CONFIRMED_TRADE"
    INFERRED_FROM_OHLC = "INFERRED_FROM_OHLC"
    AMBIGUOUS_ORDER = "AMBIGUOUS_ORDER"
    DATA_GAP = "DATA_GAP"
    NOT_OBSERVED = "NOT_OBSERVED"
    CONFIRMED_NOT_HIT = "CONFIRMED_NOT_HIT"


class BarrierOrder(str, Enum):
    TARGET_FIRST = "TARGET_FIRST"
    STOP_FIRST = "STOP_FIRST"
    BOTH_SAME_OBSERVATION = "BOTH_SAME_OBSERVATION"
    AMBIGUOUS = "AMBIGUOUS"
    NEITHER_OBSERVED = "NEITHER_OBSERVED"
    INSUFFICIENT_DATA = "INSUFFICIENT_DATA"


REPLAY_EXACT = "REPLAY_EXACT_FOR_RECORDED_EVENTS"
REPLAY_SAMPLED = "REPLAY_SAMPLED"
REPLAY_BAR_APPROXIMATION = "REPLAY_BAR_APPROXIMATION"
REPLAY_INSUFFICIENT_DATA = "REPLAY_INSUFFICIENT_DATA"

BARRIER_GRID_R: tuple[float, ...] = (
    -1.00,
    -0.75,
    -0.50,
    -0.25,
    0.25,
    0.50,
    0.75,
    1.00,
    1.50,
    2.00,
    3.00,
    4.00,
    5.00,
)


@dataclass(frozen=True, slots=True)
class MarketStreamKey:
    exchange: str
    symbol: str
    market_type: str = "PERP"
    data_kind: str = "BEST_QUOTE"
    stream_generation: int = 1

    def as_str(self) -> str:
        return (
            f"{self.exchange.lower()}:{self.symbol.upper()}:"
            f"{self.market_type.upper()}:{self.data_kind.upper()}:g{int(self.stream_generation)}"
        )


@dataclass(frozen=True, slots=True)
class TrajectoryObservation:
    sequence_number: int
    exchange_ts_ms: Optional[int]
    received_ts_ms: int
    available_ts_ms: int
    bid_ticks: Optional[int]
    ask_ticks: Optional[int]
    reference_mid: Optional[float]
    source: str
    data_quality: str = "OK"


@dataclass(frozen=True, slots=True)
class TrajectoryCandle:
    open_ts: int
    close_ts: int
    open_price: float
    high_price: float
    low_price: float
    close_price: float
    volume: float
    source: str
    available_ts_ms: int


@dataclass(frozen=True, slots=True)
class BarrierTouchRecord:
    metric_family: BarrierMetricFamily
    barrier_r: float
    first_touch_ts_ms: Optional[int]
    first_touch_seq: Optional[int]
    touch_price: Optional[float]
    elapsed_ms: Optional[int]
    evidence: BarrierEvidence
    barrier_order: BarrierOrder
    data_quality: str


@dataclass(frozen=True, slots=True)
class BarrierProbabilityBounds:
    lower: float
    upper: float
    total: int
    ambiguous: int
    insufficient: int


def barrier_probability_bounds(
    *,
    confirmed_target_first: int,
    confirmed_stop_first: int,
    confirmed_no_target: int,
    ambiguous: int,
    insufficient: int,
) -> Optional[BarrierProbabilityBounds]:
    """Compute honest [lower, upper] observability bounds over mutually exclusive outcomes."""
    counts = (
        confirmed_target_first,
        confirmed_stop_first,
        confirmed_no_target,
        ambiguous,
        insufficient,
    )
    if any(type(value) is not int or value < 0 for value in counts):
        raise ValueError("Invalid barrier counts")
    total = sum(counts)
    if total == 0:
        return None
    return BarrierProbabilityBounds(
        lower=confirmed_target_first / total,
        upper=(confirmed_target_first + ambiguous + insufficient) / total,
        total=total,
        ambiguous=ambiguous,
        insufficient=insufficient,
    )


def calculate_move_retention(
    *,
    direction: str,
    early_entry_ticks: int,
    late_entry_ticks: int,
    early_extreme_ticks: int,
    late_extreme_ticks: int,
) -> Optional[Decimal]:
    """Compute Move Retention Ratio ``late_mfe / early_mfe`` in Decimal without capping at 1."""
    values = (
        early_entry_ticks,
        late_entry_ticks,
        early_extreme_ticks,
        late_extreme_ticks,
    )
    if any(type(value) is not int or value <= 0 for value in values):
        raise ValueError("Invalid price ticks")

    side = str(direction).strip().upper()
    if side == "LONG":
        early_mfe = max(0, early_extreme_ticks - early_entry_ticks)
        late_mfe = max(0, late_extreme_ticks - late_entry_ticks)
    elif side == "SHORT":
        early_mfe = max(0, early_entry_ticks - early_extreme_ticks)
        late_mfe = max(0, late_entry_ticks - late_extreme_ticks)
    else:
        raise ValueError("Unknown direction")

    if early_mfe == 0:
        return None
    return Decimal(late_mfe) / Decimal(early_mfe)


def build_trajectory_id(
    *,
    anchor_id: str,
    trajectory_kind: TrajectoryKind,
    execution_venue: Optional[str] = None,
) -> str:
    parts = (
        "TRAJ",
        str(anchor_id).strip(),
        trajectory_kind.value,
        str(execution_venue or "").strip().lower(),
    )
    raw = "".join(f"{len(p)}:{p}" for p in parts).encode("utf-8")
    return f"trj:{sha256(raw).hexdigest()[:24]}"


class MarketStreamCollector:
    """Deduplicates network polling across multiple anchors sharing a MarketStreamKey."""

    def __init__(self) -> None:
        self._subscribers: dict[MarketStreamKey, set[str]] = {}
        self._latest_obs: dict[MarketStreamKey, TrajectoryObservation] = {}
        self._poll_counts: dict[MarketStreamKey, int] = {}

    def subscribe(self, key: MarketStreamKey, trajectory_id: str) -> None:
        self._subscribers.setdefault(key, set()).add(str(trajectory_id))

    def unsubscribe(self, key: MarketStreamKey, trajectory_id: str) -> None:
        subs = self._subscribers.get(key)
        if subs is not None:
            subs.discard(str(trajectory_id))
            if not subs:
                self._subscribers.pop(key, None)

    @property
    def active_stream_count(self) -> int:
        return len(self._subscribers)

    def subscribers_for(self, key: MarketStreamKey) -> tuple[str, ...]:
        return tuple(sorted(self._subscribers.get(key, set())))

    def poll_counts(self) -> dict[str, int]:
        return {k.as_str(): v for k, v in self._poll_counts.items()}

    def poll_stream(
        self,
        key: MarketStreamKey,
        fetch_fn: Callable[[MarketStreamKey], Optional[TrajectoryObservation]],
        *,
        now_ms: int,
        reuse_freshness_ms: int = 1000,
    ) -> Optional[TrajectoryObservation]:
        """Poll ``key`` at most once within ``reuse_freshness_ms`` for all subscribers."""
        cached = self._latest_obs.get(key)
        if cached is not None and (int(now_ms) - int(cached.available_ts_ms)) < int(reuse_freshness_ms):
            return cached
        obs = fetch_fn(key)
        self._poll_counts[key] = self._poll_counts.get(key, 0) + 1
        if obs is not None:
            self._latest_obs[key] = obs
        return obs


@dataclass
class ActiveTrajectory:
    trajectory_id: str
    root_opportunity_id: str
    anchor_id: str
    candidate_id: Optional[str]
    entry_anchor: str
    trajectory_kind: TrajectoryKind
    symbol: str
    direction: str
    reference_exchange: Optional[str]
    execution_venue: Optional[str]
    stream_key: Optional[MarketStreamKey]
    started_ts_ms: int
    horizon_end_ts_ms: int
    tick_size: Optional[Decimal]
    reference_entry_price: Optional[float]
    executable_entry_price: Optional[float]
    structural_stop_price: Optional[float]
    stop_model_version: Optional[str]
    initial_risk_usd: Optional[float]
    fee_bps_roundtrip: float = 10.0
    maker_fee_bps: float = 2.0
    expected_resolution_ms: int = 5000
    config_hash: str = ""
    build_commit: str = "UNKNOWN"

    status: str = "ACTIVE"
    completed_ts_ms: Optional[int] = None
    baseline_trade_closed_ts_ms: Optional[int] = None
    observations: list[TrajectoryObservation] = field(default_factory=list)
    candles: list[TrajectoryCandle] = field(default_factory=list)
    data_gap_count: int = 0
    max_data_gap_ms: int = 0
    has_unreliable_timestamps: bool = False
    _last_obs_ts_ms: Optional[int] = None
    _seq: int = 0

    # Barrier tracking state: (family, barrier_r) -> BarrierTouchRecord
    barrier_touches: dict[tuple[BarrierMetricFamily, float], BarrierTouchRecord] = field(
        default_factory=dict
    )
    _stop_first_ts_by_family: dict[BarrierMetricFamily, tuple[int, int]] = field(
        default_factory=dict
    )
    _ambiguous_barriers: set[tuple[BarrierMetricFamily, float]] = field(
        default_factory=set
    )

    def mark_baseline_trade_closed(self, closed_ts_ms: int) -> None:
        """Record BASELINE trade exit WITHOUT stopping this research trajectory (#72, #132)."""
        self.baseline_trade_closed_ts_ms = int(closed_ts_ms)

    def _entry_price_for_kind(self) -> Optional[float]:
        if self.trajectory_kind == TrajectoryKind.REFERENCE_TRAJECTORY:
            return self.reference_entry_price
        return self.executable_entry_price

    def _risk_price_distance(self) -> Optional[float]:
        entry = self._entry_price_for_kind()
        stop = self.structural_stop_price
        if entry is None or stop is None or entry <= 0 or stop <= 0:
            return None
        dist = (entry - stop) if self.direction == "LONG" else (stop - entry)
        return dist if dist > 0 else None

    def _has_valid_stop_and_risk(self) -> bool:
        return self._risk_price_distance() is not None

    def _fee_r_cost(self, bps: float) -> float:
        entry = self._entry_price_for_kind()
        risk = self._risk_price_distance()
        if entry is None or risk is None or risk <= 0:
            return 0.0
        return (entry * (bps / 10_000.0)) / risk

    def _tick_to_price(self, ticks: Optional[int]) -> Optional[float]:
        if ticks is None or int(ticks) <= 0 or self.tick_size is None or self.tick_size <= 0:
            return None
        return float(Decimal(int(ticks)) * self.tick_size)

    def _record_touch(
        self,
        *,
        family: BarrierMetricFamily,
        barrier_r: float,
        ts_ms: int,
        seq: int,
        touch_price: float,
        evidence: BarrierEvidence,
        order: BarrierOrder,
        data_quality: str,
    ) -> None:
        key = (family, barrier_r)
        if key in self.barrier_touches:
            return
        self.barrier_touches[key] = BarrierTouchRecord(
            metric_family=family,
            barrier_r=barrier_r,
            first_touch_ts_ms=int(ts_ms),
            first_touch_seq=int(seq),
            touch_price=float(touch_price),
            elapsed_ms=max(0, int(ts_ms) - int(self.started_ts_ms)),
            evidence=evidence,
            barrier_order=order,
            data_quality=data_quality,
        )

    def record_observation(
        self,
        *,
        available_ts_ms: int,
        received_ts_ms: Optional[int] = None,
        exchange_ts_ms: Optional[int] = None,
        bid_ticks: Optional[int] = None,
        ask_ticks: Optional[int] = None,
        reference_mid: Optional[float] = None,
        source: str = "REST",
        data_quality: str = "OK",
    ) -> TrajectoryObservation:
        """Append one chronological observation and evaluate barrier touches."""
        if self.status != "ACTIVE":
            raise RuntimeError(f"Trajectory {self.trajectory_id} is not ACTIVE ({self.status})")
        a_ts = int(available_ts_ms)
        r_ts = int(received_ts_ms) if received_ts_ms is not None else a_ts
        self._seq += 1
        if exchange_ts_ms is None:
            self.has_unreliable_timestamps = True

        # Gap detection (#73).
        gap_threshold = max(15_000, int(self.expected_resolution_ms) * 2)
        if self._last_obs_ts_ms is not None:
            gap_ms = max(0, a_ts - self._last_obs_ts_ms)
            if gap_ms > gap_threshold:
                self.data_gap_count += 1
                self.max_data_gap_ms = max(self.max_data_gap_ms, gap_ms)
        else:
            initial_gap = max(0, a_ts - self.started_ts_ms)
            if initial_gap > gap_threshold:
                self.data_gap_count += 1
                self.max_data_gap_ms = max(self.max_data_gap_ms, initial_gap)
        self._last_obs_ts_ms = a_ts

        # Validate bid/ask orderbook integrity (#62).
        valid_book = (
            bid_ticks is not None
            and ask_ticks is not None
            and int(bid_ticks) > 0
            and int(ask_ticks) > 0
            and int(ask_ticks) >= int(bid_ticks)
        )
        eff_bid_ticks = int(bid_ticks) if valid_book else None
        eff_ask_ticks = int(ask_ticks) if valid_book else None

        obs = TrajectoryObservation(
            sequence_number=self._seq,
            exchange_ts_ms=int(exchange_ts_ms) if exchange_ts_ms is not None else None,
            received_ts_ms=r_ts,
            available_ts_ms=a_ts,
            bid_ticks=eff_bid_ticks,
            ask_ticks=eff_ask_ticks,
            reference_mid=float(reference_mid) if reference_mid is not None and reference_mid > 0 else None,
            source=str(source),
            data_quality=str(data_quality),
        )
        self.observations.append(obs)
        self._evaluate_observation_barriers(obs)
        return obs

    def _evaluate_observation_barriers(self, obs: TrajectoryObservation) -> None:
        entry = self._entry_price_for_kind()
        risk = self._risk_price_distance()
        if entry is None or risk is None or risk <= 0:
            return

        bid_px = self._tick_to_price(obs.bid_ticks)
        ask_px = self._tick_to_price(obs.ask_ticks)
        ref_px = obs.reference_mid

        # Exit price for executable side: LONG exits at Bid, SHORT exits at Ask.
        if self.direction == "LONG":
            exec_exit_px = bid_px
            gross_px = ref_px if ref_px is not None else (
                (bid_px + ask_px) / 2.0 if bid_px is not None and ask_px is not None else None
            )
            stop_px = bid_px if bid_px is not None else gross_px
        else:
            exec_exit_px = ask_px
            gross_px = ref_px if ref_px is not None else (
                (bid_px + ask_px) / 2.0 if bid_px is not None and ask_px is not None else None
            )
            stop_px = ask_px if ask_px is not None else gross_px

        def _r_from_price(px: Optional[float], fee_bps: float = 0.0) -> Optional[float]:
            if px is None or px <= 0:
                return None
            signed = (px - entry) if self.direction == "LONG" else (entry - px)
            return (signed / risk) - self._fee_r_cost(fee_bps)

        family_prices: list[tuple[BarrierMetricFamily, Optional[float], Optional[float]]] = [
            (BarrierMetricFamily.GROSS_PRICE_R, gross_px, _r_from_price(gross_px, 0.0)),
            (
                BarrierMetricFamily.MARKET_EXIT_NET_R,
                exec_exit_px,
                _r_from_price(exec_exit_px, self.fee_bps_roundtrip),
            ),
            (
                BarrierMetricFamily.TP_FILL_NET_R,
                exec_exit_px,
                _r_from_price(
                    exec_exit_px, (self.fee_bps_roundtrip / 2.0) + self.maker_fee_bps
                ),
            ),
            (
                BarrierMetricFamily.STOP_TRIGGER_DISTANCE_R,
                stop_px,
                _r_from_price(stop_px, 0.0),
            ),
        ]

        for family, px, r_val in family_prices:
            if px is None or r_val is None:
                continue
            # Trigger stop from raw price hitting the stop level (not fee-shifted r_val, P1-6a).
            raw_r = _r_from_price(px, 0.0)
            stop_hit_now = raw_r is not None and raw_r <= -1.0
            if stop_hit_now and family not in self._stop_first_ts_by_family:
                self._stop_first_ts_by_family[family] = (obs.available_ts_ms, obs.sequence_number)

            stop_rec = self._stop_first_ts_by_family.get(family)
            for b_r in BARRIER_GRID_R:
                hit = (r_val >= b_r) if b_r > 0 else (r_val <= b_r)
                if not hit:
                    continue
                if b_r < 0:
                    order = BarrierOrder.STOP_FIRST
                else:
                    if stop_rec is None:
                        order = BarrierOrder.TARGET_FIRST
                    elif stop_rec == (obs.available_ts_ms, obs.sequence_number):
                        order = BarrierOrder.BOTH_SAME_OBSERVATION
                    else:
                        order = BarrierOrder.STOP_FIRST
                self._record_touch(
                    family=family,
                    barrier_r=b_r,
                    ts_ms=obs.available_ts_ms,
                    seq=obs.sequence_number,
                    touch_price=px,
                    evidence=BarrierEvidence.OBSERVED_QUOTE,
                    order=order,
                    data_quality=obs.data_quality,
                )

    def record_closed_candle(self, candle: TrajectoryCandle) -> None:
        """Record a closed 1m candle; mark simultaneous TP/SL inside OHLC as AMBIGUOUS (#128-#129)."""
        if self.status != "ACTIVE":
            return
        if any(c.open_ts == candle.open_ts for c in self.candles):
            return
        self.candles.append(candle)

        entry = self._entry_price_for_kind()
        risk = self._risk_price_distance()
        if entry is None or risk is None or risk <= 0:
            return

        if self.direction == "LONG":
            best_r = (candle.high_price - entry) / risk
            worst_r = (candle.low_price - entry) / risk
            best_px = candle.high_price
            worst_px = candle.low_price
        else:
            best_r = (entry - candle.low_price) / risk
            worst_r = (entry - candle.high_price) / risk
            best_px = candle.low_price
            worst_px = candle.high_price

        family = BarrierMetricFamily.GROSS_PRICE_R
        candle_ts_ms = int(candle.close_ts) * 1000
        stop_hit_bar = worst_r <= -1.0

        for b_r in BARRIER_GRID_R:
            key = (family, b_r)
            if key in self.barrier_touches:
                continue
            if b_r > 0 and best_r >= b_r:
                # If SL was also touched inside the same closed bar and we did not observe
                # a clean chronological quote touch earlier -> strictly AMBIGUOUS (#128, #129)!
                if stop_hit_bar:
                    self._ambiguous_barriers.add(key)
                    self._record_touch(
                        family=family,
                        barrier_r=b_r,
                        ts_ms=candle_ts_ms,
                        seq=self._seq,
                        touch_price=best_px,
                        evidence=BarrierEvidence.AMBIGUOUS_ORDER,
                        order=BarrierOrder.AMBIGUOUS,
                        data_quality="OHLC_AMBIGUOUS",
                    )
                else:
                    stop_rec = self._stop_first_ts_by_family.get(family)
                    order = (
                        BarrierOrder.STOP_FIRST
                        if stop_rec is not None
                        else BarrierOrder.TARGET_FIRST
                    )
                    self._record_touch(
                        family=family,
                        barrier_r=b_r,
                        ts_ms=candle_ts_ms,
                        seq=self._seq,
                        touch_price=best_px,
                        evidence=BarrierEvidence.INFERRED_FROM_OHLC,
                        order=order,
                        data_quality="OHLC_INFERRED",
                    )
            elif b_r < 0 and worst_r <= b_r:
                if b_r == -1.0 and family not in self._stop_first_ts_by_family:
                    self._stop_first_ts_by_family[family] = (candle_ts_ms, self._seq)
                self._record_touch(
                    family=family,
                    barrier_r=b_r,
                    ts_ms=candle_ts_ms,
                    seq=self._seq,
                    touch_price=worst_px,
                    evidence=BarrierEvidence.INFERRED_FROM_OHLC,
                    order=BarrierOrder.STOP_FIRST,
                    data_quality="OHLC_INFERRED",
                )

    def _compute_replay_quality(self) -> str:
        if not self.observations and not self.candles:
            return REPLAY_INSUFFICIENT_DATA
        if not self.observations and self.candles:
            return REPLAY_BAR_APPROXIMATION
        if self.data_gap_count > 0:
            return REPLAY_INSUFFICIENT_DATA if len(self.observations) < 2 else REPLAY_SAMPLED
        if self.expected_resolution_ms <= 1000 and not self.has_unreliable_timestamps:
            return REPLAY_EXACT
        return REPLAY_SAMPLED

    def is_complete(self) -> bool:
        return bool(
            self.status == "COMPLETED"
            and len(self.observations) > 0
            and self.data_gap_count == 0
        )

    def compute_mfe_mae(self) -> dict[str, Optional[float]]:
        """Compute directional MFE/MAE in % and (when stop is valid) in R."""
        entry = self._entry_price_for_kind()
        if entry is None or entry <= 0 or not self.observations:
            return {
                "mfe_pct": None,
                "mae_pct": None,
                "mfe_r": None,
                "mae_r": None,
                "mfe_ticks": None,
                "mae_ticks": None,
                "extreme_favorable_ticks": None,
            }
        prices: list[float] = []
        tick_vals: list[int] = []
        for obs in self.observations:
            if self.trajectory_kind == TrajectoryKind.REFERENCE_TRAJECTORY:
                if obs.reference_mid is not None and obs.reference_mid > 0:
                    prices.append(obs.reference_mid)
                    if self.tick_size is not None and self.tick_size > 0:
                        tick_vals.append(int(round(obs.reference_mid / float(self.tick_size))))
            else:
                px_ticks = obs.bid_ticks if self.direction == "LONG" else obs.ask_ticks
                px = self._tick_to_price(px_ticks)
                if px is not None and px > 0:
                    prices.append(px)
                    if px_ticks is not None:
                        tick_vals.append(int(px_ticks))
        if not prices:
            return {
                "mfe_pct": None,
                "mae_pct": None,
                "mfe_r": None,
                "mae_r": None,
                "mfe_ticks": None,
                "mae_ticks": None,
                "extreme_favorable_ticks": None,
            }

        if self.direction == "LONG":
            fav_px = max(prices)
            adv_px = min(prices)
            mfe_pct = max(0.0, ((fav_px - entry) / entry) * 100.0)
            mae_pct = max(0.0, ((entry - adv_px) / entry) * 100.0)
            fav_ticks = max(tick_vals) if tick_vals else None
        else:
            fav_px = min(prices)
            adv_px = max(prices)
            mfe_pct = max(0.0, ((entry - fav_px) / entry) * 100.0)
            mae_pct = max(0.0, ((adv_px - entry) / entry) * 100.0)
            fav_ticks = min(tick_vals) if tick_vals else None

        risk = self._risk_price_distance()
        mfe_r: Optional[float] = None
        mae_r: Optional[float] = None
        if risk is not None and risk > 0:
            if self.direction == "LONG":
                mfe_r = max(0.0, (fav_px - entry) / risk)
                mae_r = max(0.0, (entry - adv_px) / risk)
            else:
                mfe_r = max(0.0, (entry - fav_px) / risk)
                mae_r = max(0.0, (adv_px - entry) / risk)

        return {
            "mfe_pct": round(mfe_pct, 6),
            "mae_pct": round(mae_pct, 6),
            "mfe_r": round(mfe_r, 6) if mfe_r is not None else None,
            "mae_r": round(mae_r, 6) if mae_r is not None else None,
            "mfe_ticks": None,
            "mae_ticks": None,
            "extreme_favorable_ticks": fav_ticks,
        }

    def finalize(self, *, completed_ts_ms: int, truncated: bool = False) -> dict[str, Any]:
        """Finalize trajectory and compute strict, honest barrier & financial summary."""
        self.completed_ts_ms = int(completed_ts_ms)
        self.status = "TRUNCATED" if truncated else "COMPLETED"
        complete = self.is_complete()
        replay_quality = self._compute_replay_quality()

        # Fill unobserved barriers honestly: NOT_OBSERVED vs CONFIRMED_NOT_HIT (#128, #130).
        entry_ok = self._entry_price_for_kind() is not None
        risk_ok = self._has_valid_stop_and_risk()
        if entry_ok and risk_ok:
            for family in BarrierMetricFamily:
                if (
                    family in (BarrierMetricFamily.MARKET_EXIT_NET_R, BarrierMetricFamily.TP_FILL_NET_R)
                    and self.executable_entry_price is None
                ):
                    continue
                for b_r in BARRIER_GRID_R:
                    key = (family, b_r)
                    if key in self.barrier_touches:
                        continue
                    if not complete or self.data_gap_count > 0:
                        ev = BarrierEvidence.DATA_GAP if self.data_gap_count > 0 else BarrierEvidence.NOT_OBSERVED
                        order = BarrierOrder.INSUFFICIENT_DATA
                    elif self.expected_resolution_ms > 1000:
                        # Discrete 5s sampling cannot prove a barrier was NOT hit between ticks!
                        ev = BarrierEvidence.NOT_OBSERVED
                        order = BarrierOrder.NEITHER_OBSERVED
                    else:
                        ev = BarrierEvidence.CONFIRMED_NOT_HIT
                        order = BarrierOrder.NEITHER_OBSERVED
                    self.barrier_touches[key] = BarrierTouchRecord(
                        metric_family=family,
                        barrier_r=b_r,
                        first_touch_ts_ms=None,
                        first_touch_seq=None,
                        touch_price=None,
                        elapsed_ms=None,
                        evidence=ev,
                        barrier_order=order,
                        data_quality="COMPLETE" if complete else "INCOMPLETE",
                    )

        # Executable & simulated outcome NULL contracts (#62, #63, #130).
        executable_net_r: Optional[float] = None
        executable_net_pnl_usd: Optional[float] = None
        result_r: Optional[float] = None

        if (
            self.executable_entry_price is not None
            and self._has_valid_stop_and_risk()
            and self.initial_risk_usd is not None
            and self.initial_risk_usd > 0
            and complete
        ):
            # Evaluate canonical +2.0R vs -1.0R chronological outcome on MARKET_EXIT_NET_R.
            tp_rec = self.barrier_touches.get((BarrierMetricFamily.MARKET_EXIT_NET_R, 2.0))
            sl_rec = self.barrier_touches.get((BarrierMetricFamily.MARKET_EXIT_NET_R, -1.0))
            tp_hit = (
                tp_rec is not None
                and tp_rec.first_touch_ts_ms is not None
                and tp_rec.barrier_order == BarrierOrder.TARGET_FIRST
            )
            sl_hit = sl_rec is not None and sl_rec.first_touch_ts_ms is not None
            ambiguous_tp = tp_rec is not None and tp_rec.barrier_order in (
                BarrierOrder.AMBIGUOUS,
                BarrierOrder.BOTH_SAME_OBSERVATION,
            )
            if ambiguous_tp:
                executable_net_r = None
            elif tp_hit and (not sl_hit or int(tp_rec.first_touch_ts_ms) < int(sl_rec.first_touch_ts_ms)):
                executable_net_r = 2.0
            elif sl_hit:
                executable_net_r = -1.0
            elif self.observations:
                last = self.observations[-1]
                px_ticks = last.bid_ticks if self.direction == "LONG" else last.ask_ticks
                px = self._tick_to_price(px_ticks)
                risk = self._risk_price_distance()
                if px is not None and risk is not None and risk > 0:
                    signed = (
                        (px - self.executable_entry_price)
                        if self.direction == "LONG"
                        else (self.executable_entry_price - px)
                    )
                    executable_net_r = round(
                        (signed / risk) - self._fee_r_cost(self.fee_bps_roundtrip), 6
                    )

            if executable_net_r is not None:
                result_r = executable_net_r
                executable_net_pnl_usd = round(
                    executable_net_r * float(self.initial_risk_usd), 6
                )

        mfe_mae = self.compute_mfe_mae()
        return {
            "trajectory_id": self.trajectory_id,
            "status": self.status,
            "trajectory_complete": complete,
            "data_gap_count": self.data_gap_count,
            "max_data_gap_ms": self.max_data_gap_ms,
            "replay_quality": replay_quality,
            "timestamp_reliability": (
                "TIMESTAMP_UNKNOWN" if self.has_unreliable_timestamps else "TIMESTAMP_RELIABLE"
            ),
            "executable_entry_price": self.executable_entry_price,
            "initial_risk_usd": self.initial_risk_usd if risk_ok else None,
            "executable_net_r": executable_net_r,
            "executable_net_pnl_usd": executable_net_pnl_usd,
            "result_r": result_r if risk_ok else None,
            "baseline_trade_closed_ts_ms": self.baseline_trade_closed_ts_ms,
            "observations_count": len(self.observations),
            "candles_count": len(self.candles),
            **mfe_mae,
        }


def compute_conditional_continuation(
    records: Sequence[Mapping[str, Any]],
) -> dict[str, Any]:
    """Compute both Study 1 (Independent Entry Policies) and Study 2 (Matched Entry Delay Cost).

    Each record should provide: ``root_opportunity_id``, ``impulse_hypothesis_id``,
    ``anchor_type`` ('E0'/'E1'/'E2'), ``direction``, ``valid_entry`` (bool),
    optional ``mfe_r``, ``mae_r``, ``hit_1r_before_sl`` (bool), ``hit_sl`` (bool),
    ``net_expectancy_r``, ``entry_ticks``, ``extreme_favorable_ticks``,
    ``entry_delay_ms``.
    """

    def _summarize_group(items: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
        valid = [r for r in items if bool(r.get("valid_entry", True))]
        mfes = [float(r["mfe_r"]) for r in valid if r.get("mfe_r") is not None]
        maes = [float(r["mae_r"]) for r in valid if r.get("mae_r") is not None]
        exps = [
            float(r["net_expectancy_r"])
            for r in valid
            if r.get("net_expectancy_r") is not None
        ]
        delays = [
            float(r["entry_delay_ms"])
            for r in valid
            if r.get("entry_delay_ms") is not None
        ]
        hit_1r = [bool(r["hit_1r_before_sl"]) for r in valid if r.get("hit_1r_before_sl") is not None]
        hit_sl = [bool(r["hit_sl"]) for r in valid if r.get("hit_sl") is not None]
        return {
            "opportunities": len(items),
            "valid_entries": len(valid),
            "median_mfe_r": round(statistics.median(mfes), 4) if mfes else None,
            "median_mae_r": round(statistics.median(maes), 4) if maes else None,
            "hit_1r_before_sl_n": sum(1 for x in hit_1r if x),
            "hit_1r_before_sl_denom": len(hit_1r),
            "hit_1r_before_sl_pct": round((sum(1 for x in hit_1r if x) / len(hit_1r)) * 100.0, 2)
            if hit_1r
            else None,
            "stop_prob_pct": round((sum(1 for x in hit_sl if x) / len(hit_sl)) * 100.0, 2)
            if hit_sl
            else None,
            "mean_net_expectancy_r": round(sum(exps) / len(exps), 4) if exps else None,
            "median_entry_delay_ms": round(statistics.median(delays), 1) if delays else None,
        }

    # Study 1: Independent Entry Policies (all causally available anchors per policy).
    by_anchor: dict[str, list[Mapping[str, Any]]] = {"E0": [], "E1": [], "E2": []}
    for rec in records:
        atype = str(rec.get("anchor_type") or "").upper()
        if atype in by_anchor:
            by_anchor[atype].append(rec)
    study_1 = {k: _summarize_group(v) for k, v in by_anchor.items()}

    # Study 2: Matched Entry Delay Cost (same root_opportunity_id + impulse_hypothesis_id).
    grouped: dict[tuple[str, str], dict[str, Mapping[str, Any]]] = {}
    for rec in records:
        root_id = str(rec.get("root_opportunity_id") or "")
        imp_id = str(rec.get("impulse_hypothesis_id") or "")
        atype = str(rec.get("anchor_type") or "").upper()
        if root_id and imp_id and atype in ("E0", "E1", "E2"):
            grouped.setdefault((root_id, imp_id), {})[atype] = rec

    def _matched_pair(early_key: str, late_key: str) -> dict[str, Any]:
        retentions: list[float] = []
        mae_diffs: list[float] = []
        exp_diffs: list[float] = []
        early_sl = 0
        late_sl = 0
        sl_n = 0
        matched_n = 0
        for anchors in grouped.values():
            if early_key not in anchors or late_key not in anchors:
                continue
            e_rec = anchors[early_key]
            l_rec = anchors[late_key]
            matched_n += 1
            if (
                e_rec.get("entry_ticks") is not None
                and l_rec.get("entry_ticks") is not None
                and e_rec.get("extreme_favorable_ticks") is not None
                and l_rec.get("extreme_favorable_ticks") is not None
                and e_rec.get("direction")
            ):
                ret = calculate_move_retention(
                    direction=str(e_rec["direction"]),
                    early_entry_ticks=int(e_rec["entry_ticks"]),
                    late_entry_ticks=int(l_rec["entry_ticks"]),
                    early_extreme_ticks=int(e_rec["extreme_favorable_ticks"]),
                    late_extreme_ticks=int(l_rec["extreme_favorable_ticks"]),
                )
                if ret is not None:
                    retentions.append(float(ret))
            if e_rec.get("mae_r") is not None and l_rec.get("mae_r") is not None:
                mae_diffs.append(float(e_rec["mae_r"]) - float(l_rec["mae_r"]))
            if (
                e_rec.get("net_expectancy_r") is not None
                and l_rec.get("net_expectancy_r") is not None
            ):
                exp_diffs.append(
                    float(l_rec["net_expectancy_r"]) - float(e_rec["net_expectancy_r"])
                )
            if e_rec.get("hit_sl") is not None and l_rec.get("hit_sl") is not None:
                sl_n += 1
                early_sl += 1 if bool(e_rec["hit_sl"]) else 0
                late_sl += 1 if bool(l_rec["hit_sl"]) else 0

        return {
            "matched_pairs": matched_n,
            "median_move_retention": round(statistics.median(retentions), 4)
            if retentions
            else None,
            "median_mae_reduction_r": round(statistics.median(mae_diffs), 4)
            if mae_diffs
            else None,
            "stop_prob_reduction_pct": round(((early_sl - late_sl) / sl_n) * 100.0, 2)
            if sl_n > 0
            else None,
            "mean_net_expectancy_diff_r": round(sum(exp_diffs) / len(exp_diffs), 4)
            if exp_diffs
            else None,
        }

    return {
        "study_1_independent_entry_policies": study_1,
        "study_2_matched_entry_delay_cost": {
            "E1_vs_E0": _matched_pair("E0", "E1"),
            "E2_vs_E0": _matched_pair("E0", "E2"),
            "E2_vs_E1": _matched_pair("E1", "E2"),
        },
    }


__all__ = [
    "TrajectoryKind",
    "BarrierMetricFamily",
    "BarrierEvidence",
    "BarrierOrder",
    "REPLAY_EXACT",
    "REPLAY_SAMPLED",
    "REPLAY_BAR_APPROXIMATION",
    "REPLAY_INSUFFICIENT_DATA",
    "BARRIER_GRID_R",
    "MarketStreamKey",
    "TrajectoryObservation",
    "TrajectoryCandle",
    "BarrierTouchRecord",
    "BarrierProbabilityBounds",
    "barrier_probability_bounds",
    "calculate_move_retention",
    "build_trajectory_id",
    "MarketStreamCollector",
    "ActiveTrajectory",
    "compute_conditional_continuation",
]
