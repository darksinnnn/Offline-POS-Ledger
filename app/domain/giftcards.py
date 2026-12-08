"""Pure deterministic gift-card exposure, lease, and redemption policy rules."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta

RECONCILIATION_GRACE_WINDOW = timedelta(hours=48)


def compute_online_spendable_minor(
    current_balance_minor: int,
    reserved_offline_minor: int,
) -> int:
    """Online spendable balance never consumes capacity reserved for offline leases."""
    return max(0, current_balance_minor - reserved_offline_minor)


def compute_lease_grant_minor(
    *,
    requested_minor: int,
    current_balance_minor: int,
    max_exposure_minor: int,
    max_store_allowance_minor: int,
    total_reserved_minor: int,
    store_reserved_minor: int,
) -> int:
    """Compute permitted lease allocation bounded by requested amount, store cap, and Emax.

    Returns 0 when card balance is negative or either cap has zero remaining capacity.
    """
    if requested_minor <= 0 or current_balance_minor < 0:
        return 0
    card_remaining = max(0, (current_balance_minor + max_exposure_minor) - total_reserved_minor)
    store_remaining = max(0, max_store_allowance_minor - store_reserved_minor)
    return max(0, min(requested_minor, store_remaining, card_remaining))


def effective_lease_status(stored_status: str, expires_at: datetime, as_of: datetime) -> str:
    """Compute effective lease lifecycle state at timestamp as_of."""
    if stored_status == "RELEASED":
        return "RELEASED"
    if as_of >= expires_at:
        return "AWAITING_RECONCILIATION"
    return "ACTIVE"


def is_lease_eligible_for_expiry_release(
    *,
    stored_status: str,
    reconciliation_deadline: datetime,
    as_of: datetime,
) -> bool:
    """Automatic release occurs strictly after reconciliation_deadline (never at equality)."""
    return stored_status != "RELEASED" and as_of > reconciliation_deadline


@dataclass(frozen=True, slots=True)
class OfflineRedeemDecision:
    """Deterministic validation result for an offline giftcard_redeem event."""

    accepted: bool
    reason_code: str | None = None


def validate_offline_redemption(
    *,
    lease_card_id: str,
    lease_store_id: str,
    lease_terminal_id: str,
    lease_status: str,
    lease_issued_at: datetime,
    lease_expires_at: datetime,
    lease_reconciliation_deadline: datetime,
    lease_remaining_minor: int,
    event_card_id: str,
    event_store_id: str,
    event_terminal_id: str,
    occurred_at: datetime,
    decision_at: datetime,
    amount_minor: int,
) -> OfflineRedeemDecision:
    """Validate an offline gift-card redemption against its terminal-bound lease.

    Boundary rules:
    - Validity interval for occurred_at is [issued_at, expires_at) (expiry is exclusive).
    - Sync receipt decision_at is accepted up to and including reconciliation_deadline.
    """
    if lease_card_id != event_card_id:
        return OfflineRedeemDecision(False, "LEASE_CARD_MISMATCH")
    if lease_store_id != event_store_id or lease_terminal_id != event_terminal_id:
        return OfflineRedeemDecision(False, "LEASE_TERMINAL_MISMATCH")
    if lease_status == "RELEASED":
        return OfflineRedeemDecision(False, "LEASE_ALREADY_RELEASED")
    if occurred_at < lease_issued_at:
        return OfflineRedeemDecision(False, "REDEMPTION_BEFORE_LEASE_ISSUED")
    if occurred_at >= lease_expires_at:
        return OfflineRedeemDecision(False, "OFFLINE_LEASE_EXPIRED")
    if decision_at > lease_reconciliation_deadline:
        return OfflineRedeemDecision(False, "RECONCILIATION_DEADLINE_EXCEEDED")
    if amount_minor <= 0 or amount_minor > lease_remaining_minor:
        return OfflineRedeemDecision(False, "OFFLINE_ALLOWANCE_EXCEEDED")
    return OfflineRedeemDecision(True, None)
