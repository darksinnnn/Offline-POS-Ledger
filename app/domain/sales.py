"""Pure deterministic domain decision helpers for sales, returns, and voids."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class SaleSnapshot:
    """In-memory view of a sale aggregate for pure decision evaluation."""

    sale_id: str
    store_id: str
    original_amount_minor: int
    accepted_returns_minor: int
    is_voided: bool


@dataclass(frozen=True, slots=True)
class DecisionResult:
    """Pure outcome for a return or void decision against an existing sale."""

    accepted: bool
    reason_code: str | None = None


def decide_return_against_sale(
    sale: SaleSnapshot,
    return_amount_minor: int,
    *,
    duplicate_return_id: bool = False,
) -> DecisionResult:
    """Evaluate a complete return against a sale (no partial refund truncation)."""
    if duplicate_return_id:
        return DecisionResult(accepted=False, reason_code="DUPLICATE_RETURN_ID")
    if return_amount_minor <= 0:
        return DecisionResult(accepted=False, reason_code="INVALID_RETURN_AMOUNT")
    if sale.is_voided:
        return DecisionResult(accepted=False, reason_code="CONFLICT_SALE_VOIDED")
    if sale.accepted_returns_minor + return_amount_minor > sale.original_amount_minor:
        return DecisionResult(accepted=False, reason_code="RETURN_EXCEEDS_SALE_AMOUNT")
    return DecisionResult(accepted=True, reason_code=None)


def decide_void_against_sale(
    sale: SaleSnapshot,
    void_store_id: str,
    *,
    duplicate_void_id: bool = False,
) -> DecisionResult:
    """Evaluate a void against a sale (must match store, no prior void/returns)."""
    if duplicate_void_id:
        return DecisionResult(accepted=False, reason_code="DUPLICATE_VOID_ID")
    if void_store_id != sale.store_id:
        return DecisionResult(accepted=False, reason_code="VOID_STORE_MISMATCH")
    if sale.is_voided:
        return DecisionResult(accepted=False, reason_code="CONFLICT_SALE_ALREADY_VOIDED")
    if sale.accepted_returns_minor > 0:
        return DecisionResult(accepted=False, reason_code="CONFLICT_RETURNS_ALREADY_ACCEPTED")
    return DecisionResult(accepted=True, reason_code=None)
