"""Position quantity conservation and PnL accounting invariants (APC v1.2.4).

Enforces conservation of lot steps across partial exits (TP1, TP2, stop/timeout)
and exact reconciliation of ``NetPnL = GrossPnL - Fees + SignedFunding``.
"""
from __future__ import annotations

from decimal import Decimal, InvalidOperation
from typing import Any, Mapping

D = Decimal

ACCOUNTING_INTEGRITY_ERROR = "ACCOUNTING_INTEGRITY_ERROR"


class AccountingIntegrityError(ArithmeticError):
    """Raised when position step conservation or PnL balance is violated."""


def _to_dec(value: Any) -> Decimal:
    if isinstance(value, Decimal):
        return value
    if isinstance(value, bool) or value is None:
        raise AccountingIntegrityError("INVALID_ACCOUNTING_AMOUNT")
    try:
        return D(str(value))
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise AccountingIntegrityError("INVALID_ACCOUNTING_AMOUNT") from exc


def validate_trade_accounting(
    *,
    initial_steps: int,
    tp1_filled_steps: int,
    tp2_filled_steps: int,
    other_exit_steps: int,
    remaining_steps: int,
    gross_pnl_usd: Decimal,
    fees_usd: Decimal,
    signed_funding_usd: Decimal,
    net_pnl_usd: Decimal,
    tolerance_usd: Decimal = D("0.00000001"),
) -> None:
    """Validate step conservation and NetPnL = GrossPnL - Fees + SignedFunding."""
    quantities = (
        initial_steps,
        tp1_filled_steps,
        tp2_filled_steps,
        other_exit_steps,
        remaining_steps,
    )
    if any(isinstance(q, bool) or not isinstance(q, int) for q in quantities):
        raise AccountingIntegrityError("INVALID_POSITION_QUANTITY")

    if min(quantities) < 0:
        raise AccountingIntegrityError("NEGATIVE_POSITION_QUANTITY")

    total_accounted = (
        tp1_filled_steps
        + tp2_filled_steps
        + other_exit_steps
        + remaining_steps
    )
    if total_accounted != initial_steps:
        raise AccountingIntegrityError("POSITION_CONSERVATION_VIOLATION")

    gross_dec = _to_dec(gross_pnl_usd)
    fees_dec = _to_dec(fees_usd)
    funding_dec = _to_dec(signed_funding_usd)
    net_dec = _to_dec(net_pnl_usd)
    if isinstance(tolerance_usd, bool):
        raise ValueError("INVALID_TOLERANCE")
    try:
        tol_dec = tolerance_usd if isinstance(tolerance_usd, Decimal) else D(str(tolerance_usd))
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise ValueError("INVALID_TOLERANCE") from exc

    amounts = (gross_dec, fees_dec, funding_dec, net_dec, tol_dec)
    if any(not x.is_finite() for x in amounts):
        raise AccountingIntegrityError("INVALID_ACCOUNTING_AMOUNT")

    if tol_dec < 0:
        raise ValueError("INVALID_TOLERANCE")

    expected_net = gross_dec - fees_dec + funding_dec
    if abs(expected_net - net_dec) > tol_dec:
        raise AccountingIntegrityError("PNL_ACCOUNTING_VIOLATION")


def verify_trade_record_accounting(
    trade: Mapping[str, Any],
    *,
    tolerance_usd: Decimal = D("0.000001"),
) -> bool:
    """Validate an open or closed ``apc_virtual_trades`` row dictionary.

    Returns ``True`` when step-based accounting was checked, or ``False`` for
    legacy pre-v1.2.1 rows where step allocations were not populated (0 steps).
    Note: ``tolerance_usd`` defaults to ``1e-6`` for SQLite ``REAL`` rows due to
    IEEE-754 float serialization, while pure ``Decimal`` calls to
    :func:`validate_trade_accounting` use ``1e-8``.
    """
    tp1_plan = int(trade.get("tp1_steps") or 0)
    tp2_plan = int(trade.get("tp2_steps") or 0)
    runner_plan = int(trade.get("runner_steps") or 0)
    initial_steps = tp1_plan + tp2_plan + runner_plan
    status = str(trade.get("status") or "OPEN").upper()

    if initial_steps <= 0:
        # Legacy row without step breakdown: still verify closed PnL identity if closed.
        if status == "CLOSED" and trade.get("net_pnl_usd") is not None:
            gross = _to_dec(trade.get("gross_pnl_usd") or 0.0)
            fees = _to_dec(trade.get("commission_usd") or 0.0)
            funding = _to_dec(trade.get("funding_pnl_usd") or 0.0)
            net = _to_dec(trade.get("net_pnl_usd") or 0.0)
            validate_trade_accounting(
                initial_steps=0,
                tp1_filled_steps=0,
                tp2_filled_steps=0,
                other_exit_steps=0,
                remaining_steps=0,
                gross_pnl_usd=gross,
                fees_usd=fees,
                signed_funding_usd=funding,
                net_pnl_usd=net,
                tolerance_usd=tolerance_usd,
            )
        return False

    raw_remaining = trade.get("remaining_steps")
    remaining = initial_steps if raw_remaining is None else int(raw_remaining)
    tp1_hit = bool(trade.get("tp1_hit"))
    tp2_hit = (
        trade.get("tp2_exit_ts") is not None
        or trade.get("tp2_exit_price") is not None
        or trade.get("tp2_exit_ticks") is not None
    )

    tp1_filled = min(tp1_plan, initial_steps) if tp1_hit else 0
    after_tp1 = max(0, initial_steps - tp1_filled)
    tp2_filled = min(tp2_plan, after_tp1) if tp2_hit else 0

    if status == "CLOSED":
        if remaining != 0:
            raise AccountingIntegrityError("POSITION_CONSERVATION_VIOLATION")
        other_exit = initial_steps - tp1_filled - tp2_filled
        gross = _to_dec(trade.get("gross_pnl_usd") or 0.0)
        fees = _to_dec(trade.get("commission_usd") or 0.0)
        funding = _to_dec(trade.get("funding_pnl_usd") or 0.0)
        net = _to_dec(trade.get("net_pnl_usd") or 0.0)
    else:
        other_exit = 0
        gross = _to_dec(trade.get("realized_gross_pnl_usd") or 0.0)
        fees = _to_dec(trade.get("realized_commission_usd") or 0.0)
        funding = _to_dec(trade.get("funding_pnl_usd") or 0.0)
        net = gross - fees + funding

    validate_trade_accounting(
        initial_steps=initial_steps,
        tp1_filled_steps=tp1_filled,
        tp2_filled_steps=tp2_filled,
        other_exit_steps=other_exit,
        remaining_steps=remaining,
        gross_pnl_usd=gross,
        fees_usd=fees,
        signed_funding_usd=funding,
        net_pnl_usd=net,
        tolerance_usd=tolerance_usd,
    )
    return True


__all__ = [
    "ACCOUNTING_INTEGRITY_ERROR",
    "AccountingIntegrityError",
    "validate_trade_accounting",
    "verify_trade_record_accounting",
]
