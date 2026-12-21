"""Causal Market Data Store for APC Shadow v1.2.5 (RULE 08, RULE 15, RULE 18).

Implements a bi-temporal append-only event store with:
- Separate ``market_ts_ms``, ``received_ts_ms``, and ``available_ts_ms``.
- A single unified publication ``sequence_id`` assigned strictly at publication
  time in memory (seeded from SQLite MAX(sequence_id)), never dependent on async
  SQLite batch commit order.
- Same-millisecond causal visibility:
      market_ts_ms <= decision_ts_ms
      AND (
          available_ts_ms < decision_ts_ms
          OR (available_ts_ms = decision_ts_ms AND sequence_id <= decision_sequence_id)
      )
- Explicit ``CLOCK_DISCONTINUITY`` detection and ``clock_epoch`` tracking when
  wall clock jumps backward.
- Bounded non-blocking batch write queue that drops research writes under
  extreme overflow (incrementing ``queue_dropped``) rather than stalling the
  trading engine.
"""

from __future__ import annotations

import json
import sqlite3
import threading
import time
import uuid
from collections import deque
from dataclasses import dataclass
from hashlib import sha256
from typing import Any, Iterator, Mapping, Optional

from backend import db

ENTITY_BEST_QUOTE = "BEST_QUOTE"
ENTITY_ORDERBOOK_L2 = "ORDERBOOK_L2"
ENTITY_CANDLE_1M = "CANDLE_1M"
ENTITY_OI = "OI"
ENTITY_FUNDING = "FUNDING"
ENTITY_BTC_CONTEXT = "BTC_CONTEXT"
ENTITY_TG_CONTEXT = "TG_CONTEXT"
ENTITY_HTF_LEVELS = "HTF_LEVELS"
ENTITY_VOLUME_24H = "VOLUME_24H"
ENTITY_DECISION_MARKER = "DECISION_MARKER"
ENTITY_CLOCK_DISCONTINUITY = "CLOCK_DISCONTINUITY"

VALID_ENTITY_TYPES = frozenset(
    {
        ENTITY_BEST_QUOTE,
        ENTITY_ORDERBOOK_L2,
        ENTITY_CANDLE_1M,
        ENTITY_OI,
        ENTITY_FUNDING,
        ENTITY_BTC_CONTEXT,
        ENTITY_TG_CONTEXT,
        ENTITY_HTF_LEVELS,
        ENTITY_VOLUME_24H,
        ENTITY_DECISION_MARKER,
        ENTITY_CLOCK_DISCONTINUITY,
    }
)


@dataclass(frozen=True, slots=True)
class CausalEvent:
    sequence_id: int
    event_id: str
    entity_type: str
    symbol: str
    venue: Optional[str]
    market_ts_ms: int
    received_ts_ms: int
    available_ts_ms: int
    clock_epoch: int
    timestamp_source: str
    timestamp_reliability: str
    run_id: str
    config_hash: Optional[str]
    build_commit: Optional[str]
    payload: dict[str, Any]


def _canonical_json(payload: Mapping[str, Any] | Any) -> str:
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _make_event_id(
    *,
    sequence_id: int,
    entity_type: str,
    symbol: str,
    venue: Optional[str],
    market_ts_ms: int,
    available_ts_ms: int,
    run_id: str,
) -> str:
    parts = (
        str(sequence_id),
        entity_type,
        symbol,
        venue or "",
        str(market_ts_ms),
        str(available_ts_ms),
        run_id,
    )
    raw = "".join(f"{len(p)}:{p}" for p in parts).encode("utf-8")
    return f"ce:{sha256(raw).hexdigest()[:24]}"


class CausalMarketDataStore:
    """Bi-temporal causal store with unified publication ordering and batched SQLite flush."""

    def __init__(
        self,
        *,
        db_path: Optional[str] = None,
        run_id: Optional[str] = None,
        config_hash: str = "",
        build_commit: str = "UNKNOWN",
        max_queue_size: int = 5000,
        write_batch_size: int = 100,
        flush_interval_ms: int = 1000,
        clock_discontinuity_threshold_ms: int = 1000,
    ) -> None:
        self._db_path = db_path
        self._run_id = str(run_id).strip() if run_id else uuid.uuid4().hex[:12]
        self._config_hash = str(config_hash or "")
        self._build_commit = str(build_commit or "UNKNOWN")
        self._max_queue_size = max(1, int(max_queue_size))
        self._write_batch_size = max(1, int(write_batch_size))
        self._flush_interval_ms = max(50, int(flush_interval_ms))
        self._clock_discontinuity_threshold_ms = max(
            1, int(clock_discontinuity_threshold_ms)
        )

        self._lock = threading.RLock()
        self._pending: deque[CausalEvent] = deque()
        self._pending_by_seq: dict[int, CausalEvent] = {}
        self._last_flush_monotonic_ms: int = int(time.monotonic() * 1000)

        self._clock_epoch: int = 0
        self._last_available_ts_ms: Optional[int] = None
        self._last_wall_ms: Optional[int] = None
        self._last_mono_ms: Optional[int] = None
        self._clock_discontinuity_count: int = 0
        self._queue_dropped: int = 0
        self._published_count: int = 0
        self._flushed_count: int = 0

        self._next_seq: int = self._load_initial_sequence_id()

    def _load_initial_sequence_id(self) -> int:
        try:
            with db.connect(self._db_path) as conn:
                row = conn.execute(
                    "SELECT COALESCE(MAX(sequence_id), 0) AS max_seq FROM apc_causal_events"
                ).fetchone()
                return int(row["max_seq"]) if row is not None else 0
        except sqlite3.Error:
            return 0

    @property
    def clock_epoch(self) -> int:
        with self._lock:
            return int(self._clock_epoch)

    @property
    def clock_discontinuity_count(self) -> int:
        with self._lock:
            return int(self._clock_discontinuity_count)

    @property
    def queue_dropped(self) -> int:
        with self._lock:
            return int(self._queue_dropped)

    @property
    def pending_count(self) -> int:
        with self._lock:
            return len(self._pending)

    def current_sequence_id(self) -> int:
        with self._lock:
            return int(self._next_seq)

    def get_stats(self) -> dict[str, int]:
        with self._lock:
            return {
                "current_sequence_id": int(self._next_seq),
                "clock_epoch": int(self._clock_epoch),
                "clock_discontinuity_count": int(self._clock_discontinuity_count),
                "queue_dropped": int(self._queue_dropped),
                "pending_count": len(self._pending),
                "published_count": int(self._published_count),
                "flushed_count": int(self._flushed_count),
            }

    def _detect_clock_discontinuity_locked(
        self,
        available_ts_ms: int,
        *,
        symbol: str,
        venue: Optional[str],
    ) -> Optional[CausalEvent]:
        if self._last_available_ts_ms is None:
            self._last_available_ts_ms = available_ts_ms
            return None
        delta_ms = int(available_ts_ms) - int(self._last_available_ts_ms)
        if delta_ms < -self._clock_discontinuity_threshold_ms:
            prev_ts = self._last_available_ts_ms
            self._clock_epoch += 1
            self._clock_discontinuity_count += 1
            self._last_available_ts_ms = available_ts_ms
            self._next_seq += 1
            seq = self._next_seq
            marker = CausalEvent(
                sequence_id=seq,
                event_id=_make_event_id(
                    sequence_id=seq,
                    entity_type=ENTITY_CLOCK_DISCONTINUITY,
                    symbol=symbol or "__SYSTEM__",
                    venue=venue,
                    market_ts_ms=available_ts_ms,
                    available_ts_ms=available_ts_ms,
                    run_id=self._run_id,
                ),
                entity_type=ENTITY_CLOCK_DISCONTINUITY,
                symbol=symbol or "__SYSTEM__",
                venue=venue,
                market_ts_ms=available_ts_ms,
                received_ts_ms=available_ts_ms,
                available_ts_ms=available_ts_ms,
                clock_epoch=self._clock_epoch,
                timestamp_source="LOCAL_CLOCK",
                timestamp_reliability="CLOCK_DISCONTINUITY",
                run_id=self._run_id,
                config_hash=self._config_hash or None,
                build_commit=self._build_commit or None,
                payload={
                    "previous_available_ts_ms": int(prev_ts),
                    "new_available_ts_ms": int(available_ts_ms),
                    "jump_ms": int(delta_ms),
                    "new_clock_epoch": int(self._clock_epoch),
                },
            )
            self._enqueue_locked(marker)
            return marker
        if available_ts_ms > self._last_available_ts_ms:
            self._last_available_ts_ms = available_ts_ms
        return None

    def _enqueue_locked(self, event: CausalEvent) -> bool:
        if len(self._pending) >= self._max_queue_size:
            self._queue_dropped += 1
            return False
        self._pending.append(event)
        self._pending_by_seq[event.sequence_id] = event
        return True

    def _check_local_wall_clock_discontinuity_locked(
        self,
        *,
        symbol: str,
    ) -> Optional[CausalEvent]:
        """Detect real OS wall-clock backward jumps using wall vs monotonic delta (P0-5)."""
        now_wall = int(time.time() * 1000)
        now_mono = int(time.monotonic() * 1000)
        if self._last_wall_ms is None or self._last_mono_ms is None:
            self._last_wall_ms = now_wall
            self._last_mono_ms = now_mono
            return None
        wall_delta = now_wall - self._last_wall_ms
        mono_delta = now_mono - self._last_mono_ms
        drift_ms = wall_delta - mono_delta
        self._last_wall_ms = now_wall
        self._last_mono_ms = now_mono
        if drift_ms < -self._clock_discontinuity_threshold_ms:
            self._clock_epoch += 1
            self._clock_discontinuity_count += 1
            self._next_seq += 1
            seq = self._next_seq
            marker = CausalEvent(
                sequence_id=seq,
                event_id=_make_event_id(
                    sequence_id=seq,
                    entity_type=ENTITY_CLOCK_DISCONTINUITY,
                    symbol=symbol or "__SYSTEM__",
                    venue=None,
                    market_ts_ms=now_wall,
                    available_ts_ms=now_wall,
                    run_id=self._run_id,
                ),
                entity_type=ENTITY_CLOCK_DISCONTINUITY,
                symbol=symbol or "__SYSTEM__",
                venue=None,
                market_ts_ms=now_wall,
                received_ts_ms=now_wall,
                available_ts_ms=now_wall,
                clock_epoch=self._clock_epoch,
                timestamp_source="LOCAL_CLOCK",
                timestamp_reliability="CLOCK_DISCONTINUITY",
                run_id=self._run_id,
                config_hash=self._config_hash or None,
                build_commit=self._build_commit or None,
                payload={
                    "wall_delta_ms": int(wall_delta),
                    "mono_delta_ms": int(mono_delta),
                    "jump_ms": int(drift_ms),
                    "new_clock_epoch": int(self._clock_epoch),
                },
            )
            self._enqueue_locked(marker)
            return marker
        return None

    def reserve_decision_sequence_id(
        self,
        *,
        decision_ts_ms: int,
        symbol: str = "__DECISION__",
        record_marker: bool = False,
        payload: Optional[Mapping[str, Any]] = None,
    ) -> int:
        """Allocate a sequence_id on the unified timeline for a trading/research decision."""
        ts_ms = int(decision_ts_ms)
        if ts_ms <= 0:
            raise ValueError("decision_ts_ms must be positive")
        with self._lock:
            # Check real OS wall-clock jump (not cross-thread caller timestamps, P0-5).
            self._check_local_wall_clock_discontinuity_locked(symbol=symbol)
            self._next_seq += 1
            seq = self._next_seq
            if record_marker:
                ev = CausalEvent(
                    sequence_id=seq,
                    event_id=_make_event_id(
                        sequence_id=seq,
                        entity_type=ENTITY_DECISION_MARKER,
                        symbol=str(symbol or "__DECISION__").upper(),
                        venue=None,
                        market_ts_ms=ts_ms,
                        available_ts_ms=ts_ms,
                        run_id=self._run_id,
                    ),
                    entity_type=ENTITY_DECISION_MARKER,
                    symbol=str(symbol or "__DECISION__").upper(),
                    venue=None,
                    market_ts_ms=ts_ms,
                    received_ts_ms=ts_ms,
                    available_ts_ms=ts_ms,
                    clock_epoch=self._clock_epoch,
                    timestamp_source="LOCAL_DECISION_CLOCK",
                    timestamp_reliability="TIMESTAMP_RELIABLE",
                    run_id=self._run_id,
                    config_hash=self._config_hash or None,
                    build_commit=self._build_commit or None,
                    payload=dict(payload or {}),
                )
                self._published_count += 1
                self._enqueue_locked(ev)
            return seq

    def publish(
        self,
        *,
        entity_type: str,
        symbol: str,
        market_ts_ms: int,
        available_ts_ms: int,
        received_ts_ms: Optional[int] = None,
        venue: Optional[str] = None,
        payload: Mapping[str, Any],
        timestamp_source: str = "LOCAL_RECEIVE_TIME",
        timestamp_reliability: str = "TIMESTAMP_UNKNOWN",
        event_id: Optional[str] = None,
        auto_flush: bool = False,
    ) -> CausalEvent:
        """Publish a causal market event onto the unified timeline.

        ``sequence_id`` is assigned strictly at publication time, independent of
        later async SQLite flush order.
        """
        etype = str(entity_type or "").strip().upper()
        if etype not in VALID_ENTITY_TYPES:
            raise ValueError(f"Unsupported causal entity_type: {entity_type!r}")
        sym = str(symbol or "").strip().upper()
        if not sym:
            raise ValueError("symbol must be non-empty")
        m_ts = int(market_ts_ms)
        a_ts = int(available_ts_ms)
        r_ts = int(received_ts_ms) if received_ts_ms is not None else a_ts
        if m_ts <= 0 or a_ts <= 0 or r_ts <= 0:
            raise ValueError("Timestamps must be positive epoch milliseconds")

        should_flush = False
        with self._lock:
            self._detect_clock_discontinuity_locked(a_ts, symbol=sym, venue=venue)
            self._next_seq += 1
            seq = self._next_seq
            eid = str(event_id).strip() if event_id else _make_event_id(
                sequence_id=seq,
                entity_type=etype,
                symbol=sym,
                venue=venue,
                market_ts_ms=m_ts,
                available_ts_ms=a_ts,
                run_id=self._run_id,
            )
            event = CausalEvent(
                sequence_id=seq,
                event_id=eid,
                entity_type=etype,
                symbol=sym,
                venue=str(venue).strip().lower() if venue else None,
                market_ts_ms=m_ts,
                received_ts_ms=r_ts,
                available_ts_ms=a_ts,
                clock_epoch=self._clock_epoch,
                timestamp_source=str(timestamp_source or "LOCAL_RECEIVE_TIME"),
                timestamp_reliability=str(timestamp_reliability or "TIMESTAMP_UNKNOWN"),
                run_id=self._run_id,
                config_hash=self._config_hash or None,
                build_commit=self._build_commit or None,
                payload=dict(payload),
            )
            self._published_count += 1
            self._enqueue_locked(event)
            now_mono = int(time.monotonic() * 1000)
            if auto_flush or (
                len(self._pending) >= self._write_batch_size
                or (now_mono - self._last_flush_monotonic_ms) >= self._flush_interval_ms
            ):
                should_flush = auto_flush

        if should_flush:
            self.flush()
        return event

    def flush(self, *, max_items: Optional[int] = None) -> int:
        """Flush buffered causal events to SQLite in a single short batch transaction."""
        batch: list[CausalEvent] = []
        with self._lock:
            limit = len(self._pending) if max_items is None else min(len(self._pending), max(1, int(max_items)))
            for _ in range(limit):
                ev = self._pending.popleft()
                self._pending_by_seq.pop(ev.sequence_id, None)
                batch.append(ev)
        if not batch:
            return 0

        rows = [
            (
                ev.sequence_id,
                ev.event_id,
                ev.entity_type,
                ev.symbol,
                ev.venue,
                ev.market_ts_ms,
                ev.received_ts_ms,
                ev.available_ts_ms,
                ev.clock_epoch,
                ev.timestamp_source,
                ev.timestamp_reliability,
                ev.run_id,
                ev.config_hash,
                ev.build_commit,
                _canonical_json(ev.payload),
            )
            for ev in batch
        ]
        try:
            with db.connect(self._db_path) as conn:
                conn.executemany(
                    """
                    INSERT OR IGNORE INTO apc_causal_events (
                        sequence_id, event_id, entity_type, symbol, venue,
                        market_ts_ms, received_ts_ms, available_ts_ms,
                        clock_epoch, timestamp_source, timestamp_reliability,
                        run_id, config_hash, build_commit, payload_json
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    rows,
                )
        except sqlite3.Error:
            with self._lock:
                # Requeue failed batch up to queue bound without raising into trading engine.
                for ev in reversed(batch):
                    if len(self._pending) < self._max_queue_size:
                        self._pending.appendleft(ev)
                        self._pending_by_seq[ev.sequence_id] = ev
                    else:
                        self._queue_dropped += 1
            return 0

        with self._lock:
            self._flushed_count += len(batch)
            self._last_flush_monotonic_ms = int(time.monotonic() * 1000)
        return len(batch)

    @staticmethod
    def _row_to_event(row: sqlite3.Row) -> CausalEvent:
        try:
            payload = json.loads(row["payload_json"] or "{}")
            if not isinstance(payload, dict):
                payload = {"value": payload}
        except (TypeError, ValueError):
            payload = {}
        return CausalEvent(
            sequence_id=int(row["sequence_id"]),
            event_id=str(row["event_id"]),
            entity_type=str(row["entity_type"]),
            symbol=str(row["symbol"]),
            venue=str(row["venue"]) if row["venue"] is not None else None,
            market_ts_ms=int(row["market_ts_ms"]),
            received_ts_ms=int(row["received_ts_ms"]),
            available_ts_ms=int(row["available_ts_ms"]),
            clock_epoch=int(row["clock_epoch"]),
            timestamp_source=str(row["timestamp_source"]),
            timestamp_reliability=str(row["timestamp_reliability"]),
            run_id=str(row["run_id"]),
            config_hash=str(row["config_hash"]) if row["config_hash"] is not None else None,
            build_commit=str(row["build_commit"]) if row["build_commit"] is not None else None,
            payload=payload,
        )

    def query_as_of(
        self,
        *,
        symbol: str,
        entity_type: str,
        decision_ts_ms: int,
        decision_sequence_id: Optional[int] = None,
        venue: Optional[str] = None,
        clock_epoch: Optional[int] = None,
        limit: int = 100,
    ) -> list[CausalEvent]:
        """Return causally visible events strictly at or before (decision_ts_ms, decision_sequence_id).

        Enforces same-millisecond causality using unified publication sequence_id.
        """
        sym = str(symbol or "").strip().upper()
        etype = str(entity_type or "").strip().upper()
        d_ts = int(decision_ts_ms)
        d_seq = int(decision_sequence_id) if decision_sequence_id is not None else None
        venue_norm = str(venue).strip().lower() if venue else None

        clauses = [
            "symbol = ?",
            "entity_type = ?",
            "market_ts_ms <= ?",
        ]
        params: list[Any] = [sym, etype, d_ts]
        if d_seq is not None:
            clauses.append(
                "(available_ts_ms < ? OR (available_ts_ms = ? AND sequence_id <= ?))"
            )
            params.extend([d_ts, d_ts, d_seq])
        else:
            clauses.append("available_ts_ms <= ?")
            params.append(d_ts)
        if venue_norm is not None:
            clauses.append("venue = ?")
            params.append(venue_norm)
        if clock_epoch is not None:
            clauses.append("clock_epoch = ?")
            params.append(int(clock_epoch))

        sql = (
            "SELECT * FROM apc_causal_events WHERE "
            + " AND ".join(clauses)
            + " ORDER BY market_ts_ms DESC, sequence_id DESC LIMIT ?"
        )
        params.append(max(1, int(limit)))

        results_by_seq: dict[int, CausalEvent] = {}
        with db.connect(self._db_path) as conn:
            for row in conn.execute(sql, tuple(params)).fetchall():
                ev = self._row_to_event(row)
                results_by_seq[ev.sequence_id] = ev

        # Include any in-memory buffered (unflushed) events matching the same causal predicate.
        with self._lock:
            pending_snapshot = list(self._pending)
        for ev in pending_snapshot:
            if ev.symbol != sym or ev.entity_type != etype:
                continue
            if venue_norm is not None and ev.venue != venue_norm:
                continue
            if clock_epoch is not None and ev.clock_epoch != int(clock_epoch):
                continue
            if ev.market_ts_ms > d_ts:
                continue
            if d_seq is not None:
                if not (
                    ev.available_ts_ms < d_ts
                    or (ev.available_ts_ms == d_ts and ev.sequence_id <= d_seq)
                ):
                    continue
            else:
                if ev.available_ts_ms > d_ts:
                    continue
            results_by_seq[ev.sequence_id] = ev

        ordered = sorted(
            results_by_seq.values(),
            key=lambda e: (e.market_ts_ms, e.sequence_id),
            reverse=True,
        )
        return ordered[: max(1, int(limit))]

    def query_latest_as_of(
        self,
        *,
        symbol: str,
        entity_type: str,
        decision_ts_ms: int,
        decision_sequence_id: Optional[int] = None,
        venue: Optional[str] = None,
        clock_epoch: Optional[int] = None,
    ) -> Optional[CausalEvent]:
        rows = self.query_as_of(
            symbol=symbol,
            entity_type=entity_type,
            decision_ts_ms=decision_ts_ms,
            decision_sequence_id=decision_sequence_id,
            venue=venue,
            clock_epoch=clock_epoch,
            limit=1,
        )
        return rows[0] if rows else None

    def iter_causal_events(
        self,
        *,
        start_ts_ms: Optional[int] = None,
        end_ts_ms: Optional[int] = None,
        symbol: Optional[str] = None,
        entity_types: Optional[tuple[str, ...]] = None,
    ) -> Iterator[CausalEvent]:
        """Iterate events strictly in deterministic replay order ``(available_ts_ms ASC, sequence_id ASC)``."""
        self.flush()
        clauses: list[str] = []
        params: list[Any] = []
        if start_ts_ms is not None:
            clauses.append("available_ts_ms >= ?")
            params.append(int(start_ts_ms))
        if end_ts_ms is not None:
            clauses.append("available_ts_ms <= ?")
            params.append(int(end_ts_ms))
        if symbol:
            clauses.append("symbol = ?")
            params.append(str(symbol).strip().upper())
        if entity_types:
            clean_types = [str(t).strip().upper() for t in entity_types if t]
            if clean_types:
                placeholders = ",".join("?" for _ in clean_types)
                clauses.append(f"entity_type IN ({placeholders})")
                params.extend(clean_types)
        where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
        sql = (
            "SELECT * FROM apc_causal_events"
            + where
            + " ORDER BY available_ts_ms ASC, sequence_id ASC"
        )
        with db.connect(self._db_path) as conn:
            rows = conn.execute(sql, tuple(params)).fetchall()
        for row in rows:
            yield self._row_to_event(row)

    def has_clock_discontinuity(
        self,
        *,
        start_ts_ms: Optional[int] = None,
        end_ts_ms: Optional[int] = None,
    ) -> bool:
        """Return True if a CLOCK_DISCONTINUITY marker exists in the given window."""
        self.flush()
        clauses = ["entity_type = ?"]
        params: list[Any] = [ENTITY_CLOCK_DISCONTINUITY]
        if start_ts_ms is not None:
            clauses.append("available_ts_ms >= ?")
            params.append(int(start_ts_ms))
        if end_ts_ms is not None:
            clauses.append("available_ts_ms <= ?")
            params.append(int(end_ts_ms))
        with db.connect(self._db_path) as conn:
            row = conn.execute(
                "SELECT 1 FROM apc_causal_events WHERE " + " AND ".join(clauses) + " LIMIT 1",
                tuple(params),
            ).fetchone()
        return row is not None


__all__ = [
    "ENTITY_BEST_QUOTE",
    "ENTITY_ORDERBOOK_L2",
    "ENTITY_CANDLE_1M",
    "ENTITY_OI",
    "ENTITY_FUNDING",
    "ENTITY_BTC_CONTEXT",
    "ENTITY_TG_CONTEXT",
    "ENTITY_HTF_LEVELS",
    "ENTITY_VOLUME_24H",
    "ENTITY_DECISION_MARKER",
    "ENTITY_CLOCK_DISCONTINUITY",
    "VALID_ENTITY_TYPES",
    "CausalEvent",
    "CausalMarketDataStore",
]
