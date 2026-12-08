"""Pure deterministic PN-counter domain rules for loyalty points."""

from __future__ import annotations

from collections.abc import Mapping

ONLINE_CENTRAL_COMPONENT_STORE_ID = "__ONLINE__"


def compute_pn_balance(
    opening_balance_points: int,
    earned_by_store: Mapping[str, int],
    burned_by_store: Mapping[str, int],
) -> int:
    """Compute exact PN-counter balance: opening + SUM(P[store]) - SUM(N[store])."""
    return opening_balance_points + sum(earned_by_store.values()) - sum(burned_by_store.values())


def compute_loyalty_status(balance_points: int) -> tuple[str, int]:
    """Return (status, debt_points) for a loyalty balance."""
    if balance_points < 0:
        return "NEGATIVE_BALANCE", -balance_points
    return "ACTIVE", 0


def validate_online_loyalty_burn(
    current_balance_points: int,
    requested_points: int,
) -> tuple[bool, str | None]:
    """Validate whether a synchronous online burn may proceed against current balance."""
    if requested_points <= 0:
        return False, "INVALID_POINTS"
    if current_balance_points < 0:
        return False, "NEGATIVE_BALANCE_BLOCKED"
    if requested_points > current_balance_points:
        return False, "INSUFFICIENT_POINTS"
    return True, None
