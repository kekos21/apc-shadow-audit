"""Isolated Shadow Books & Common Execution Adapter for VEB and LSR (v1.2.5.3).

RULE 03 / #180: STRICT SHADOW ONLY — zero imports or call paths to any real
exchange order submission function.
RULE 24 / P0-2: Each strategy has its own isolated SQLite book (`VEB_NATIVE`,
`LSR_NATIVE`) with independent equity, positions, risk reservations, daily loss,
cooldowns, and `UNIQUE(book_id, symbol) WHERE status = 'OPEN'` (#166-#171, #184-#187).
RULE 25: Identical fee, slippage, spread, basis, contract_multiplier, min_notional,
and stop-economics integrity as APC BASELINE.
"""

from __future__ import annotations

import json
import math
import sqlite3
import threading
import uuid
from dataclasses import dataclass
from decimal import Decimal, ROUND_DOWN
from hashlib import sha256
from typing import Any, Mapping, Optional

from backend import db
from .feature_store import D, ceil_ticks
from .lsr import LSRConfig, check_lsr_target_reachability
from .types import (
    DEFAULT_RESEARCH_TIMEFRAME,
    MAX_HOLDING_CAP_SEC,
    Direction,
    StrategyId,
    StructuralSignal,
    default_max_spread_pct,
    scale_bars_seconds,
    timeframe_to_ms,
)
from .veb import VEBConfig, check_veb_pre_entry_invalidation, check_veb_stop_economics


@dataclass(frozen=True, slots=True)
class ShadowBookPolicy:
    book_id: str
    strategy_id: StrategyId
    strategy_version: str
    profile_id: str
    experiment_id: str
    initial_equity_usd: Decimal = D("1000")
    risk_pct: Decimal = D("0.20")
    max_leverage: Decimal = D("3")
    max_open_positions: int = 3
    max_open_risk_pct: Decimal = D("0.60")
    max_directional_risk_pct: Decimal = D("0.60")
    max_daily_loss_pct: Decimal = D("1.50")
    max_positions_per_asset: int = 1
    cooldown_after_close_sec: int = 900
    taker_fee_bps: Decimal = D("5")
    maker_fee_bps: Decimal = D("2")
    stop_slippage_bps: Decimal = D("8")
    entry_slippage_bps: Decimal = D("2")
    max_spread_pct: Decimal = D("0.04")
    max_entry_deviation_pct: Decimal = D("0.20")
    max_basis_pct: Decimal = D("0.08")
    min_stop_to_friction_ratio: Decimal = D("4.0")
    tp1_net_r: Decimal = D("0.90")
    tp1_fraction: Decimal = D("0.50")
    tp2_net_r: Decimal = D("1.80")
    max_holding_sec: int = 1200


def default_veb_book_policy(
    *,
    experiment_id: str = "exp:veb:1.0.0",
    timeframe: str = "1m",
) -> ShadowBookPolicy:
    cfg = VEBConfig.for_timeframe(timeframe)
    iv_ms = timeframe_to_ms(timeframe)
    return ShadowBookPolicy(
        book_id="VEB_NATIVE",
        strategy_id=StrategyId.VEB,
        strategy_version="1.0.0",
        profile_id="VEB_NATIVE",
        experiment_id=experiment_id,
        cooldown_after_close_sec=scale_bars_seconds(15, iv_ms, max_sec=MAX_HOLDING_CAP_SEC),
        max_spread_pct=default_max_spread_pct(timeframe),
        max_entry_deviation_pct=cfg.max_entry_deviation_pct,
        tp1_net_r=cfg.tp1_net_r,
        tp1_fraction=cfg.tp1_fraction,
        tp2_net_r=cfg.tp2_net_r,
        max_holding_sec=scale_bars_seconds(20, iv_ms, max_sec=MAX_HOLDING_CAP_SEC),
    )


def default_lsr_book_policy(
    *,
    experiment_id: str = "exp:lsr:1.0.0",
    timeframe: str = "1m",
) -> ShadowBookPolicy:
    cfg = LSRConfig.for_timeframe(timeframe)
    iv_ms = timeframe_to_ms(timeframe)
    return ShadowBookPolicy(
        book_id="LSR_NATIVE",
        strategy_id=StrategyId.LSR,
        strategy_version="1.0.0",
        profile_id="LSR_NATIVE",
        experiment_id=experiment_id,
        cooldown_after_close_sec=scale_bars_seconds(15, iv_ms, max_sec=MAX_HOLDING_CAP_SEC),
        max_spread_pct=default_max_spread_pct(timeframe),
        max_entry_deviation_pct=cfg.max_entry_deviation_pct,
        tp1_net_r=cfg.tp1_net_r,
        tp1_fraction=cfg.tp1_fraction,
        tp2_net_r=cfg.tp2_net_r,
        max_holding_sec=scale_bars_seconds(15, iv_ms, max_sec=MAX_HOLDING_CAP_SEC),
    )


@dataclass(frozen=True, slots=True)
class ExecutionQuoteInput:
    execution_exchange: str
    bid_ticks: int
    ask_ticks: int
    tick_size: Decimal
    quote_available_ts_ms: int
    max_quote_age_ms: int = 3000
    abs_basis_pct: Optional[Decimal] = None
    qty_step: Decimal = D("1")
    min_qty: Decimal = D("1")
    min_notional_usd: Decimal = D("5")
    contract_multiplier: Decimal = D("1")
    price_scale: Decimal = D("1")
    btc_circuit_breaker_active: bool = False


def build_research_signal_id(
    *,
    book_id: str,
    strategy_id: StrategyId,
    symbol: str,
    signal_candle_ts_ms: int,
    direction: Direction,
) -> str:
    """Deterministic idempotent signal ID so replaying the same closed candle never duplicates (#164)."""
    parts = (
        "RSIG",
        book_id,
        strategy_id.value,
        symbol.upper(),
        str(int(signal_candle_ts_ms)),
        direction.value,
    )
    raw = "".join(f"{len(p)}:{p}" for p in parts).encode("utf-8")
    return f"rsig:{sha256(raw).hexdigest()[:24]}"


class ShadowBookManager:
    """Manages isolated SQLite v17 virtual portfolios for VEB and LSR (zero real orders)."""

    def __init__(
        self,
        *,
        db_path: Optional[str] = None,
        build_commit: str = "UNKNOWN",
        run_id: Optional[str] = None,
    ) -> None:
        self._db_path = db_path
        self._build_commit = str(build_commit or "UNKNOWN")
        self._run_id = str(run_id).strip() if run_id else uuid.uuid4().hex[:12]
        self._lock = threading.RLock()

    def ensure_book(
        self,
        policy: ShadowBookPolicy,
        *,
        config_hash: str,
        now_ts_ms: int,
    ) -> dict[str, Any]:
        with db.connect(self._db_path) as conn:
            conn.execute(
                """
                INSERT OR IGNORE INTO apc_research_books (
                    book_id, strategy_id, strategy_version, profile_id,
                    experiment_id, config_hash, initial_equity_usd, equity_usd,
                    realized_pnl_usd, peak_equity_usd, max_drawdown_pct,
                    daily_day, daily_loss_usd, cooldowns_json,
                    created_ts_ms, updated_ts_ms
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0.0, ?, 0.0, ?, 0.0, '{}', ?, ?)
                """,
                (
                    policy.book_id,
                    policy.strategy_id.value,
                    policy.strategy_version,
                    policy.profile_id,
                    policy.experiment_id,
                    str(config_hash or ""),
                    float(policy.initial_equity_usd),
                    float(policy.initial_equity_usd),
                    float(policy.initial_equity_usd),
                    int(now_ts_ms) // 86_400_000,
                    int(now_ts_ms),
                    int(now_ts_ms),
                ),
            )
            row = conn.execute(
                "SELECT * FROM apc_research_books WHERE book_id = ?",
                (policy.book_id,),
            ).fetchone()
            return dict(row)

    def get_book(self, book_id: str) -> Optional[dict[str, Any]]:
        with db.connect(self._db_path) as conn:
            row = conn.execute(
                "SELECT * FROM apc_research_books WHERE book_id = ?",
                (str(book_id),),
            ).fetchone()
            return dict(row) if row is not None else None

    def get_open_positions(self, book_id: Optional[str] = None) -> list[dict[str, Any]]:
        with db.connect(self._db_path) as conn:
            if book_id is not None:
                rows = conn.execute(
                    "SELECT * FROM apc_research_positions WHERE book_id = ? AND status = 'OPEN' ORDER BY entry_ts_ms ASC",
                    (str(book_id),),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM apc_research_positions WHERE status = 'OPEN' ORDER BY entry_ts_ms ASC"
                ).fetchall()
            return [dict(r) for r in rows]

    def get_closed_positions(
        self,
        book_id: Optional[str] = None,
        *,
        since_ts_ms: Optional[int] = None,
    ) -> list[dict[str, Any]]:
        clauses = ["status = 'CLOSED'"]
        params: list[Any] = []
        if book_id is not None:
            clauses.append("book_id = ?")
            params.append(str(book_id))
        if since_ts_ms is not None:
            clauses.append("exit_ts_ms >= ?")
            params.append(int(since_ts_ms))
        with db.connect(self._db_path) as conn:
            rows = conn.execute(
                "SELECT * FROM apc_research_positions WHERE "
                + " AND ".join(clauses)
                + " ORDER BY exit_ts_ms ASC",
                tuple(params),
            ).fetchall()
            return [dict(r) for r in rows]

    def record_signal(
        self,
        *,
        policy: ShadowBookPolicy,
        signal: StructuralSignal,
        signal_id: str,
        reference_exchange: Optional[str],
        execution_exchange: Optional[str],
        signal_available_ts_ms: int,
        execution_data_available: bool,
        execution_eligible: bool,
        economically_feasible: bool,
        risk_eligible: bool,
        position_opened: bool,
        counterfactual_tracked: bool,
        reject_reason: Optional[str],
        entry_ticks: Optional[int],
        market_regime: str,
        root_opportunity_id: Optional[str] = None,
    ) -> None:
        """Persist EVERY structural signal regardless of whether a trade opened (P0-3, #188)."""
        with db.connect(self._db_path) as conn:
            conn.execute(
                """
                INSERT INTO apc_research_signals (
                    signal_id, strategy_id, strategy_version, book_id, experiment_id,
                    root_opportunity_id, symbol, direction, reference_exchange,
                    execution_exchange, signal_candle_ts_ms, signal_available_ts_ms,
                    decision_ts_ms, expires_ts_ms, structural_signal,
                    execution_data_available, execution_eligible, economically_feasible,
                    risk_eligible, position_opened, counterfactual_tracked,
                    reject_reason, reference_stop_ticks, reference_level_ticks,
                    entry_ticks, market_regime, config_hash, build_commit, run_id,
                    features_json
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(signal_id) DO NOTHING
                """,
                (
                    signal_id,
                    policy.strategy_id.value,
                    policy.strategy_version,
                    policy.book_id,
                    policy.experiment_id,
                    root_opportunity_id,
                    signal.symbol,
                    signal.direction.value,
                    reference_exchange,
                    execution_exchange,
                    signal.signal_candle_ts_ms,
                    int(signal_available_ts_ms),
                    signal.decision_ts_ms,
                    signal.expires_ts_ms,
                    1 if execution_data_available else 0,
                    1 if execution_eligible else 0,
                    1 if economically_feasible else 0,
                    1 if risk_eligible else 0,
                    1 if position_opened else 0,
                    1 if counterfactual_tracked else 0,
                    reject_reason,
                    signal.reference_stop_ticks,
                    signal.reference_level_ticks,
                    entry_ticks,
                    market_regime,
                    signal.config_hash,
                    self._build_commit,
                    self._run_id,
                    json.dumps(signal.features_dict(), ensure_ascii=False, sort_keys=True),
                ),
            )

    def attempt_open_position(
        self,
        *,
        policy: ShadowBookPolicy,
        signal: StructuralSignal,
        quote: Optional[ExecutionQuoteInput],
        now_ts_ms: int,
        reference_exchange: str = "binance",
        signal_available_ts_ms: Optional[int] = None,
        market_regime: str = "UNKNOWN",
        root_opportunity_id: Optional[str] = None,
        shadow_trading_enabled: bool = True,
        counterfactual_tracked: bool = False,
    ) -> dict[str, Any]:
        """Validate execution, economics, and isolated book risk, then open virtual trade."""
        self.ensure_book(policy, config_hash=signal.config_hash, now_ts_ms=now_ts_ms)
        sig_id = build_research_signal_id(
            book_id=policy.book_id,
            strategy_id=policy.strategy_id,
            symbol=signal.symbol,
            signal_candle_ts_ms=signal.signal_candle_ts_ms,
            direction=signal.direction,
        )
        avail_ts = int(signal_available_ts_ms) if signal_available_ts_ms is not None else signal.decision_ts_ms

        # Early idempotency guard (P1-1a): never overwrite or re-reject an already recorded signal.
        with db.connect(self._db_path) as conn:
            existing_pos = conn.execute(
                "SELECT position_id FROM apc_research_positions WHERE signal_id = ?",
                (sig_id,),
            ).fetchone()
            if existing_pos is not None:
                return {
                    "opened": False,
                    "signal_id": sig_id,
                    "reject_reason": "DUPLICATE_SIGNAL_ID",
                    "position_id": str(existing_pos["position_id"]),
                }

        def _reject(
            reason: str,
            *,
            exec_data: bool = False,
            exec_elig: bool = False,
            econ_ok: bool = False,
            risk_ok: bool = False,
            entry_t: Optional[int] = None,
        ) -> dict[str, Any]:
            self.record_signal(
                policy=policy,
                signal=signal,
                signal_id=sig_id,
                reference_exchange=reference_exchange,
                execution_exchange=quote.execution_exchange if quote else None,
                signal_available_ts_ms=avail_ts,
                execution_data_available=exec_data,
                execution_eligible=exec_elig,
                economically_feasible=econ_ok,
                risk_eligible=risk_ok,
                position_opened=False,
                counterfactual_tracked=counterfactual_tracked,
                reject_reason=reason,
                entry_ticks=entry_t,
                market_regime=market_regime,
                root_opportunity_id=root_opportunity_id,
            )
            return {
                "opened": False,
                "signal_id": sig_id,
                "reject_reason": reason,
                "position_id": None,
                "entry_ticks": entry_t,
                "execution_exchange": quote.execution_exchange if quote else None,
            }

        if int(now_ts_ms) >= int(signal.expires_ts_ms):
            return _reject("SIGNAL_EXPIRED")

        if quote is None or quote.bid_ticks <= 0 or quote.ask_ticks < quote.bid_ticks or quote.tick_size <= 0:
            return _reject("EXECUTION_DATA_UNAVAILABLE", exec_data=False)

        if quote.btc_circuit_breaker_active:
            return _reject("BTC_CIRCUIT_BREAKER", exec_data=True)

        if (int(now_ts_ms) - int(quote.quote_available_ts_ms)) > int(quote.max_quote_age_ms):
            return _reject("STALE_EXECUTION_QUOTE", exec_data=True)

        mid_ticks = (D(quote.bid_ticks) + D(quote.ask_ticks)) / D("2")
        spread_pct = ((D(quote.ask_ticks - quote.bid_ticks)) / mid_ticks) * D("100")
        if spread_pct > policy.max_spread_pct:
            return _reject("SPREAD_TOO_HIGH", exec_data=True)

        if quote.abs_basis_pct is not None and quote.abs_basis_pct > policy.max_basis_pct:
            return _reject("VENUE_PRICE_DESYNC", exec_data=True)

        # Strategy-specific pre-entry invalidation (#149 for VEB).
        if policy.strategy_id == StrategyId.VEB:
            inv_reason = check_veb_pre_entry_invalidation(
                signal,
                current_bid_ticks=quote.bid_ticks,
                current_ask_ticks=quote.ask_ticks,
            )
            if inv_reason is not None:
                return _reject(inv_reason, exec_data=True)

        # Causal entry price: LONG pays Ask (+ entry slippage), SHORT receives Bid (- entry slippage).
        slip_ticks = (
            ceil_ticks(D(quote.ask_ticks if signal.direction == Direction.LONG else quote.bid_ticks) * policy.entry_slippage_bps / D("10000"))
            if policy.entry_slippage_bps > 0
            else 0
        )
        entry_ticks = (
            quote.ask_ticks + slip_ticks
            if signal.direction == Direction.LONG
            else max(1, quote.bid_ticks - slip_ticks)
        )

        # Enforce max_entry_deviation_pct against signal candle close when available (v1.2.5.7 #5).
        sig_close_raw = signal.features_dict().get("signal_close_ticks")
        if sig_close_raw is not None and policy.max_entry_deviation_pct > 0:
            try:
                sig_close_t = D(sig_close_raw) * quote.price_scale
                if sig_close_t > 0:
                    dev_pct = (abs(D(entry_ticks) - sig_close_t) / sig_close_t) * D("100")
                    if dev_pct > policy.max_entry_deviation_pct:
                        return _reject(
                            "ENTRY_DEVIATION_TOO_HIGH",
                            exec_data=True,
                            exec_elig=False,
                            entry_t=entry_ticks,
                        )
            except Exception:
                pass

        # Map reference stop into execution price scale.
        stop_ticks = max(1, int(round(float(D(signal.reference_stop_ticks) * quote.price_scale))))
        if (signal.direction == Direction.LONG and stop_ticks >= entry_ticks) or (
            signal.direction == Direction.SHORT and stop_ticks <= entry_ticks
        ):
            return _reject("INVALID_STRUCTURAL_STOP", exec_data=True, exec_elig=True, entry_t=entry_ticks)

        # Common friction & stop economics (RULE 25, #172, #189, P1-4 includes spread).
        ok_stop, stop_reason, d_ticks, stop_cost_ticks = check_veb_stop_economics(
            entry_ticks=entry_ticks,
            stop_ticks=stop_ticks,
            taker_fee_bps=policy.taker_fee_bps,
            stop_slippage_bps=policy.stop_slippage_bps,
            min_stop_to_friction_ratio=policy.min_stop_to_friction_ratio,
            spread_ticks=max(0, int(quote.ask_ticks) - int(quote.bid_ticks)),
        )
        if not ok_stop:
            return _reject(
                stop_reason or "STOP_BELOW_FRICTION",
                exec_data=True,
                exec_elig=True,
                econ_ok=False,
                entry_t=entry_ticks,
            )

        net_risk_ticks = d_ticks + stop_cost_ticks
        tp_cost_ticks = ceil_ticks(
            D(entry_ticks) * (policy.taker_fee_bps + policy.maker_fee_bps) / D("10000")
        )
        tp1_dist_ticks = max(1, ceil_ticks(policy.tp1_net_r * D(net_risk_ticks) + D(tp_cost_ticks)))
        tp2_dist_ticks = max(
            tp1_dist_ticks + 1,
            ceil_ticks(policy.tp2_net_r * D(net_risk_ticks) + D(tp_cost_ticks)),
        )

        # LSR target reachability against range_mid (Audit §6.8).
        if policy.strategy_id == StrategyId.LSR:
            ok_reach, reach_reason, _avail = check_lsr_target_reachability(
                signal,
                entry_ticks=entry_ticks,
                tp1_distance_ticks=tp1_dist_ticks,
                tp2_distance_ticks=tp2_dist_ticks,
            )
            if not ok_reach:
                return _reject(
                    reach_reason or "LSR_INSUFFICIENT_REVERSION_SPACE",
                    exec_data=True,
                    exec_elig=True,
                    econ_ok=False,
                    entry_t=entry_ticks,
                )

        tp1_ticks = entry_ticks + tp1_dist_ticks if signal.direction == Direction.LONG else max(1, entry_ticks - tp1_dist_ticks)
        tp2_ticks = entry_ticks + tp2_dist_ticks if signal.direction == Direction.LONG else max(1, entry_ticks - tp2_dist_ticks)
        be_cost_ticks = max(1, ceil_ticks(D(entry_ticks) * (policy.taker_fee_bps * D("2")) / D("10000")))
        be_stop_ticks = entry_ticks + be_cost_ticks if signal.direction == Direction.LONG else max(1, entry_ticks - be_cost_ticks)

        if not shadow_trading_enabled:
            return _reject(
                "SIGNAL_OBSERVATION_ONLY",
                exec_data=True,
                exec_elig=True,
                econ_ok=True,
                risk_ok=False,
                entry_t=entry_ticks,
            )

        # Atomic isolated-book risk checks & position open (RULE 24, #166-#171, #186).
        with self._lock:
            with db.connect(self._db_path) as conn:
                conn.execute("BEGIN IMMEDIATE")
                try:
                    # Idempotency check on signal_id (#164).
                    dup_sig = conn.execute(
                        "SELECT position_id FROM apc_research_positions WHERE signal_id = ?",
                        (sig_id,),
                    ).fetchone()
                    if dup_sig is not None:
                        conn.execute("ROLLBACK")
                        return {
                            "opened": False,
                            "signal_id": sig_id,
                            "reject_reason": "DUPLICATE_SIGNAL_ID",
                            "position_id": str(dup_sig["position_id"]),
                        }

                    book = dict(
                        conn.execute(
                            "SELECT * FROM apc_research_books WHERE book_id = ?",
                            (policy.book_id,),
                        ).fetchone()
                    )
                    equity = D(str(book["equity_usd"]))
                    cur_day = int(now_ts_ms) // 86_400_000
                    daily_loss = D(str(book["daily_loss_usd"])) if book["daily_day"] == cur_day else D("0")
                    cooldowns = json.loads(book["cooldowns_json"] or "{}")
                    cd_until = int(cooldowns.get(signal.symbol, 0))
                    if int(now_ts_ms) < cd_until:
                        conn.execute("ROLLBACK")
                        return _reject("BOOK_SYMBOL_COOLDOWN", exec_data=True, exec_elig=True, econ_ok=True, entry_t=entry_ticks)

                    open_rows = [
                        dict(r)
                        for r in conn.execute(
                            "SELECT * FROM apc_research_positions WHERE book_id = ? AND status = 'OPEN'",
                            (policy.book_id,),
                        ).fetchall()
                    ]
                    if len(open_rows) >= int(policy.max_open_positions):
                        conn.execute("ROLLBACK")
                        return _reject("BOOK_MAX_OPEN_POSITIONS", exec_data=True, exec_elig=True, econ_ok=True, entry_t=entry_ticks)

                    if any(r["symbol"] == signal.symbol for r in open_rows):
                        conn.execute("ROLLBACK")
                        return _reject("BOOK_SYMBOL_ALREADY_OPEN", exec_data=True, exec_elig=True, econ_ok=True, entry_t=entry_ticks)

                    risk_budget = equity * policy.risk_pct / D("100")
                    max_daily_loss = equity * policy.max_daily_loss_pct / D("100")
                    if daily_loss + risk_budget > max_daily_loss:
                        conn.execute("ROLLBACK")
                        return _reject("BOOK_DAILY_LOSS_LIMIT", exec_data=True, exec_elig=True, econ_ok=True, entry_t=entry_ticks)

                    open_risk = sum((D(str(r["actual_risk_usd"])) for r in open_rows), D("0"))
                    if open_risk + risk_budget > (equity * policy.max_open_risk_pct / D("100")):
                        conn.execute("ROLLBACK")
                        return _reject("BOOK_MAX_OPEN_RISK", exec_data=True, exec_elig=True, econ_ok=True, entry_t=entry_ticks)

                    dir_risk = sum(
                        (
                            D(str(r["actual_risk_usd"]))
                            for r in open_rows
                            if r["direction"] == signal.direction.value
                        ),
                        D("0"),
                    )
                    if dir_risk + risk_budget > (equity * policy.max_directional_risk_pct / D("100")):
                        conn.execute("ROLLBACK")
                        return _reject("BOOK_MAX_DIRECTIONAL_RISK", exec_data=True, exec_elig=True, econ_ok=True, entry_t=entry_ticks)

                    # Position sizing with contract_multiplier & never rounding UP past risk budget!
                    entry_price = D(entry_ticks) * quote.tick_size
                    risk_per_base = D(net_risk_ticks) * quote.tick_size
                    risk_per_contract = risk_per_base * quote.contract_multiplier
                    if risk_per_contract <= 0 or entry_price <= 0:
                        conn.execute("ROLLBACK")
                        return _reject("INVALID_RISK_UNIT", exec_data=True, exec_elig=True, econ_ok=False, entry_t=entry_ticks)

                    raw_contracts = risk_budget / risk_per_contract
                    # Apply leverage cap: notional <= equity * max_leverage.
                    max_notional = equity * policy.max_leverage
                    max_contracts_lev = max_notional / (entry_price * quote.contract_multiplier)
                    bounded_contracts = min(raw_contracts, max_contracts_lev)
                    steps = int((bounded_contracts / quote.qty_step).to_integral_value(rounding=ROUND_DOWN))
                    qty_contracts = D(steps) * quote.qty_step
                    if qty_contracts < quote.min_qty:
                        conn.execute("ROLLBACK")
                        return _reject("MIN_LOT_EXCEEDS_RISK", exec_data=True, exec_elig=True, econ_ok=False, entry_t=entry_ticks)

                    base_qty = qty_contracts * quote.contract_multiplier
                    notional = base_qty * entry_price
                    if notional < quote.min_notional_usd:
                        conn.execute("ROLLBACK")
                        return _reject("BELOW_MIN_NOTIONAL", exec_data=True, exec_elig=True, econ_ok=False, entry_t=entry_ticks)

                    actual_risk = base_qty * risk_per_base
                    entry_fee = notional * (policy.taker_fee_bps / D("10000"))

                    pos_id = f"rpos:{sha256(f'{sig_id}:{now_ts_ms}'.encode()).hexdigest()[:24]}"
                    contract_spec = json.dumps(
                        {
                            "contract_multiplier": str(quote.contract_multiplier),
                            "tick_size": str(quote.tick_size),
                            "qty_step": str(quote.qty_step),
                            "qty_unit": "CONTRACT" if quote.contract_multiplier != D("1") else "BASE",
                            "base_units_per_qty": str(quote.contract_multiplier),
                            "price_scale": str(quote.price_scale),
                        },
                        sort_keys=True,
                    )

                    conn.execute(
                        """
                        INSERT INTO apc_research_positions (
                            position_id, book_id, strategy_id, strategy_version,
                            profile_id, experiment_id, signal_id, root_opportunity_id,
                            symbol, direction, reference_exchange, execution_exchange,
                            status, entry_ts_ms, max_holding_sec, tick_size,
                            entry_ticks, stop_ticks, current_sl_ticks,
                            tp1_ticks, tp2_ticks, tp1_fraction, tp1_hit, be_stop_ticks,
                            qty_contracts, base_qty, remaining_base_qty,
                            contract_multiplier, contract_spec_json,
                            risk_budget_usd, actual_risk_usd, risk_ticks,
                            fee_bps_taker, fee_bps_maker, stop_slip_bps,
                            gross_pnl_usd, fees_usd, funding_usd, net_pnl_usd,
                            market_regime, config_hash, build_commit, run_id, features_json
                        )
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'OPEN', ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0.0, ?, 0.0, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            pos_id,
                            policy.book_id,
                            policy.strategy_id.value,
                            policy.strategy_version,
                            policy.profile_id,
                            policy.experiment_id,
                            sig_id,
                            root_opportunity_id,
                            signal.symbol,
                            signal.direction.value,
                            reference_exchange,
                            quote.execution_exchange,
                            int(now_ts_ms),
                            int(policy.max_holding_sec),
                            str(quote.tick_size),
                            int(entry_ticks),
                            int(stop_ticks),
                            int(stop_ticks),
                            int(tp1_ticks),
                            int(tp2_ticks),
                            float(policy.tp1_fraction),
                            int(be_stop_ticks),
                            float(qty_contracts),
                            float(base_qty),
                            float(base_qty),
                            float(quote.contract_multiplier),
                            contract_spec,
                            float(risk_budget),
                            float(actual_risk),
                            int(net_risk_ticks),
                            float(policy.taker_fee_bps),
                            float(policy.maker_fee_bps),
                            float(policy.stop_slippage_bps),
                            float(entry_fee),
                            float(-entry_fee),
                            market_regime,
                            signal.config_hash,
                            self._build_commit,
                            self._run_id,
                            json.dumps(signal.features_dict(), ensure_ascii=False, sort_keys=True),
                        ),
                    )
                    conn.execute(
                        """
                        INSERT INTO apc_research_fills (
                            fill_id, position_id, book_id, leg, fill_ts_ms,
                            fill_ticks, fill_price, base_qty, fee_usd,
                            gross_pnl_usd, net_pnl_usd, contract_multiplier
                        )
                        VALUES (?, ?, ?, 'ENTRY', ?, ?, ?, ?, ?, 0.0, ?, ?)
                        """,
                        (
                            f"rfill:{pos_id}:ENTRY",
                            pos_id,
                            policy.book_id,
                            int(now_ts_ms),
                            int(entry_ticks),
                            float(entry_price),
                            float(base_qty),
                            float(entry_fee),
                            float(-entry_fee),
                            float(quote.contract_multiplier),
                        ),
                    )
                    conn.execute("COMMIT")
                except sqlite3.IntegrityError:
                    conn.execute("ROLLBACK")
                    return _reject("BOOK_UNIQUE_CONSTRAINT", exec_data=True, exec_elig=True, econ_ok=True, entry_t=entry_ticks)
                except Exception:
                    conn.execute("ROLLBACK")
                    raise

        self.record_signal(
            policy=policy,
            signal=signal,
            signal_id=sig_id,
            reference_exchange=reference_exchange,
            execution_exchange=quote.execution_exchange,
            signal_available_ts_ms=avail_ts,
            execution_data_available=True,
            execution_eligible=True,
            economically_feasible=True,
            risk_eligible=True,
            position_opened=True,
            counterfactual_tracked=counterfactual_tracked,
            reject_reason=None,
            entry_ticks=entry_ticks,
            market_regime=market_regime,
            root_opportunity_id=root_opportunity_id,
        )
        return {
            "opened": True,
            "signal_id": sig_id,
            "position_id": pos_id,
            "reject_reason": None,
            "execution_exchange": quote.execution_exchange,
            "entry_ticks": entry_ticks,
            "stop_ticks": stop_ticks,
            "tp1_ticks": tp1_ticks,
            "tp2_ticks": tp2_ticks,
            "base_qty": float(base_qty),
            "actual_risk_usd": float(actual_risk),
        }

    def update_open_position(
        self,
        position_id: str,
        *,
        bid_ticks: int,
        ask_ticks: int,
        now_ts_ms: int,
        cooldown_sec: int = 900,
    ) -> dict[str, Any]:
        """Advance an open virtual research position (TP1 -> BE -> TP2 / SL / TIMEOUT)."""
        if bid_ticks <= 0 or ask_ticks < bid_ticks:
            return {"status": "INVALID_QUOTE", "closed": False}

        with self._lock:
            with db.connect(self._db_path) as conn:
                conn.execute("BEGIN IMMEDIATE")
                try:
                    row = conn.execute(
                        "SELECT * FROM apc_research_positions WHERE position_id = ? AND status = 'OPEN'",
                        (str(position_id),),
                    ).fetchone()
                    if row is None:
                        conn.execute("ROLLBACK")
                        return {"status": "NOT_OPEN", "closed": False}
                    pos = dict(row)
                    direction = pos["direction"]
                    tick = D(pos["tick_size"])
                    entry_ticks = int(pos["entry_ticks"])
                    cur_sl = int(pos["current_sl_ticks"])
                    tp1_ticks = int(pos["tp1_ticks"])
                    tp2_ticks = int(pos["tp2_ticks"])
                    tp1_hit = bool(pos["tp1_hit"])
                    be_ticks = int(pos["be_stop_ticks"] or entry_ticks)
                    risk_ticks = max(1, int(pos["risk_ticks"]))
                    mult = D(str(pos["contract_multiplier"]))
                    entry_px = D(entry_ticks) * tick
                    rem_qty = D(str(pos["remaining_base_qty"]))
                    gross = D(str(pos["gross_pnl_usd"]))
                    fees = D(str(pos["fees_usd"]))
                    actual_risk = D(str(pos["actual_risk_usd"]))
                    taker_bps = D(str(pos["fee_bps_taker"]))
                    maker_bps = D(str(pos["fee_bps_maker"]))
                    slip_bps = D(str(pos["stop_slip_bps"]))

                    mark_ticks = bid_ticks if direction == "LONG" else ask_ticks
                    fav_r = float(
                        ((mark_ticks - entry_ticks) if direction == "LONG" else (entry_ticks - mark_ticks))
                        / risk_ticks
                    )
                    mfe_r = max(float(pos["mfe_r"]), max(0.0, fav_r))
                    mae_r = max(float(pos["mae_r"]), max(0.0, -fav_r))

                    sl_hit = (mark_ticks <= cur_sl) if direction == "LONG" else (mark_ticks >= cur_sl)
                    tp1_now = (not tp1_hit) and (
                        (mark_ticks >= tp1_ticks) if direction == "LONG" else (mark_ticks <= tp1_ticks)
                    )
                    tp2_now = (
                        (mark_ticks >= tp2_ticks) if direction == "LONG" else (mark_ticks <= tp2_ticks)
                    )
                    timed_out = (int(now_ts_ms) - int(pos["entry_ts_ms"])) >= int(pos["max_holding_sec"]) * 1000

                    events: list[str] = []

                    def _book_leg(leg: str, fill_t: int, leg_qty: Decimal, fee_bps: Decimal) -> None:
                        nonlocal gross, fees, rem_qty
                        fill_px = D(fill_t) * tick
                        leg_gross = (
                            (fill_px - entry_px) * leg_qty
                            if direction == "LONG"
                            else (entry_px - fill_px) * leg_qty
                        )
                        leg_fee = fill_px * leg_qty * (fee_bps / D("10000"))
                        gross += leg_gross
                        fees += leg_fee
                        rem_qty = max(D("0"), rem_qty - leg_qty)
                        conn.execute(
                            """
                            INSERT OR IGNORE INTO apc_research_fills (
                                fill_id, position_id, book_id, leg, fill_ts_ms,
                                fill_ticks, fill_price, base_qty, fee_usd,
                                gross_pnl_usd, net_pnl_usd, contract_multiplier
                            )
                            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                            """,
                            (
                                f"rfill:{position_id}:{leg}",
                                position_id,
                                pos["book_id"],
                                leg,
                                int(now_ts_ms),
                                int(fill_t),
                                float(fill_px),
                                float(leg_qty),
                                float(leg_fee),
                                float(leg_gross),
                                float(leg_gross - leg_fee),
                                float(mult),
                            ),
                        )

                    closed = False
                    exit_reason: Optional[str] = None

                    # Conservative priority: SL before TP when both touched on same observation.
                    if sl_hit:
                        slip_t = ceil_ticks(D(cur_sl) * slip_bps / D("10000"))
                        sl_fill_t = max(1, cur_sl - slip_t) if direction == "LONG" else cur_sl + slip_t
                        leg_name = "BE" if tp1_hit else "SL"
                        _book_leg(leg_name, sl_fill_t, rem_qty, taker_bps)
                        closed = True
                        exit_reason = "BE_STOP" if tp1_hit else "STOP_LOSS"
                        events.append(exit_reason)
                    else:
                        if tp1_now:
                            tp1_qty = (D(str(pos["base_qty"])) * D(str(pos["tp1_fraction"]))).quantize(D("0.00000001"))
                            tp1_qty = min(rem_qty, tp1_qty)
                            if tp1_qty > 0:
                                _book_leg("TP1", tp1_ticks, tp1_qty, maker_bps)
                                tp1_hit = True
                                cur_sl = be_ticks
                                events.append("TP1")
                        if tp2_now and rem_qty > 0:
                            _book_leg("TP2", tp2_ticks, rem_qty, maker_bps)
                            closed = True
                            exit_reason = "TP2"
                            events.append("TP2")
                        elif timed_out and rem_qty > 0:
                            _book_leg("TIMEOUT", mark_ticks, rem_qty, taker_bps)
                            closed = True
                            exit_reason = "TIMEOUT"
                            events.append("TIMEOUT")

                    net_pnl = gross - fees
                    result_r = float(net_pnl / actual_risk) if (closed and actual_risk > 0) else None
                    duration_sec = max(0, (int(now_ts_ms) - int(pos["entry_ts_ms"])) // 1000)

                    conn.execute(
                        """
                        UPDATE apc_research_positions
                        SET status = ?,
                            exit_ts_ms = ?,
                            current_sl_ticks = ?,
                            tp1_hit = ?,
                            remaining_base_qty = ?,
                            gross_pnl_usd = ?,
                            fees_usd = ?,
                            net_pnl_usd = ?,
                            result_r = ?,
                            mfe_r = ?,
                            mae_r = ?,
                            duration_sec = ?,
                            exit_reason = ?
                        WHERE position_id = ?
                        """,
                        (
                            "CLOSED" if closed else "OPEN",
                            int(now_ts_ms) if closed else None,
                            int(cur_sl),
                            1 if tp1_hit else 0,
                            float(rem_qty),
                            float(gross),
                            float(fees),
                            float(net_pnl),
                            result_r,
                            mfe_r,
                            mae_r,
                            duration_sec if closed else None,
                            exit_reason,
                            position_id,
                        ),
                    )

                    if closed:
                        book = dict(
                            conn.execute(
                                "SELECT * FROM apc_research_books WHERE book_id = ?",
                                (pos["book_id"],),
                            ).fetchone()
                        )
                        new_equity = D(str(book["equity_usd"])) + net_pnl
                        new_realized = D(str(book["realized_pnl_usd"])) + net_pnl
                        peak = max(D(str(book["peak_equity_usd"])), new_equity)
                        dd_pct = float(((peak - new_equity) / peak) * D("100")) if peak > 0 else 0.0
                        max_dd = max(float(book["max_drawdown_pct"]), dd_pct)
                        cur_day = int(now_ts_ms) // 86_400_000
                        prev_daily = D(str(book["daily_loss_usd"])) if book["daily_day"] == cur_day else D("0")
                        new_daily = prev_daily + (abs(net_pnl) if net_pnl < 0 else D("0"))
                        cooldowns = json.loads(book["cooldowns_json"] or "{}")
                        cooldowns[pos["symbol"]] = int(now_ts_ms) + int(cooldown_sec) * 1000
                        conn.execute(
                            """
                            UPDATE apc_research_books
                            SET equity_usd = ?,
                                realized_pnl_usd = ?,
                                peak_equity_usd = ?,
                                max_drawdown_pct = ?,
                                daily_day = ?,
                                daily_loss_usd = ?,
                                cooldowns_json = ?,
                                updated_ts_ms = ?
                            WHERE book_id = ?
                            """,
                            (
                                float(new_equity),
                                float(new_realized),
                                float(peak),
                                max_dd,
                                cur_day,
                                float(new_daily),
                                json.dumps(cooldowns, sort_keys=True),
                                int(now_ts_ms),
                                pos["book_id"],
                            ),
                        )

                    conn.execute("COMMIT")
                    return {
                        "status": "CLOSED" if closed else "OPEN",
                        "closed": closed,
                        "events": events,
                        "exit_reason": exit_reason,
                        "net_pnl_usd": float(net_pnl),
                        "result_r": result_r,
                        "tp1_hit": tp1_hit,
                    }
                except Exception:
                    conn.execute("ROLLBACK")
                    raise


__all__ = [
    "ShadowBookPolicy",
    "ExecutionQuoteInput",
    "default_veb_book_policy",
    "default_lsr_book_policy",
    "build_research_signal_id",
    "ShadowBookManager",
]
