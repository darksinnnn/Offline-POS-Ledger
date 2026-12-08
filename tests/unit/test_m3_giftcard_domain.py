"""Unit tests for M3 pure gift-card exposure, lease lifecycle, and offline validation rules."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from app.domain.giftcards import (
    RECONCILIATION_GRACE_WINDOW,
    compute_lease_grant_minor,
    compute_online_spendable_minor,
    effective_lease_status,
    is_lease_eligible_for_expiry_release,
    validate_offline_redemption,
)


def test_spendable_and_lease_grant_3000_2000_2500_scenario() -> None:
    balance = 3000
    emax = 2000
    amax_store = 2500

    # First store lease of 2500 -> full 2500 granted
    g1 = compute_lease_grant_minor(
        requested_minor=2500,
        current_balance_minor=balance,
        max_exposure_minor=emax,
        max_store_allowance_minor=amax_store,
        total_reserved_minor=0,
        store_reserved_minor=0,
    )
    assert g1 == 2500
    assert compute_online_spendable_minor(balance, g1) == 500

    # Second store lease of 2500 -> full 2500 granted, total reserved = 5000
    g2 = compute_lease_grant_minor(
        requested_minor=2500,
        current_balance_minor=balance,
        max_exposure_minor=emax,
        max_store_allowance_minor=amax_store,
        total_reserved_minor=2500,
        store_reserved_minor=0,
    )
    assert g2 == 2500
    assert compute_online_spendable_minor(balance, g1 + g2) == 0

    # Third store lease gets 0
    g3 = compute_lease_grant_minor(
        requested_minor=1000,
        current_balance_minor=balance,
        max_exposure_minor=emax,
        max_store_allowance_minor=amax_store,
        total_reserved_minor=5000,
        store_reserved_minor=0,
    )
    assert g3 == 0

    # Negative card balance -> 0
    assert (
        compute_lease_grant_minor(
            requested_minor=500,
            current_balance_minor=-1,
            max_exposure_minor=2000,
            max_store_allowance_minor=2500,
            total_reserved_minor=0,
            store_reserved_minor=0,
        )
        == 0
    )


def test_lease_lifecycle_and_offline_redemption_boundaries() -> None:
    issued = datetime(2026, 12, 8, 10, 0, 0, tzinfo=timezone.utc)
    expires = issued + timedelta(hours=6)
    deadline = expires + RECONCILIATION_GRACE_WINDOW

    assert effective_lease_status("ACTIVE", expires, expires - timedelta(seconds=1)) == "ACTIVE"
    assert effective_lease_status("ACTIVE", expires, expires) == "AWAITING_RECONCILIATION"
    assert effective_lease_status("RELEASED", expires, expires) == "RELEASED"

    assert is_lease_eligible_for_expiry_release(
        stored_status="AWAITING_RECONCILIATION",
        reconciliation_deadline=deadline,
        as_of=deadline,
    ) is False
    assert is_lease_eligible_for_expiry_release(
        stored_status="AWAITING_RECONCILIATION",
        reconciliation_deadline=deadline,
        as_of=deadline + timedelta(seconds=1),
    ) is True

    common = dict(
        lease_card_id="C1",
        lease_store_id="S1",
        lease_terminal_id="T1",
        lease_status="ACTIVE",
        lease_issued_at=issued,
        lease_expires_at=expires,
        lease_reconciliation_deadline=deadline,
        lease_remaining_minor=1000,
        event_card_id="C1",
        event_store_id="S1",
        event_terminal_id="T1",
        amount_minor=500,
    )

    # Before issue -> rejected
    assert validate_offline_redemption(
        **common, occurred_at=issued - timedelta(seconds=1), decision_at=issued
    ).reason_code == "REDEMPTION_BEFORE_LEASE_ISSUED"

    # Exactly at expiry (exclusive) -> rejected
    assert validate_offline_redemption(
        **common, occurred_at=expires, decision_at=expires
    ).reason_code == "OFFLINE_LEASE_EXPIRED"

    # Valid occurrence before expiry, uploaded exactly at reconciliation_deadline -> accepted
    assert validate_offline_redemption(
        **common, occurred_at=expires - timedelta(seconds=1), decision_at=deadline
    ).accepted is True

    # 1 second past reconciliation_deadline -> rejected
    assert validate_offline_redemption(
        **common, occurred_at=expires - timedelta(seconds=1), decision_at=deadline + timedelta(seconds=1)
    ).reason_code == "RECONCILIATION_DEADLINE_EXCEEDED"

    # Wrong card / wrong terminal / over allowance
    assert validate_offline_redemption(
        **{**common, "event_card_id": "C2"},
        occurred_at=issued,
        decision_at=issued,
    ).reason_code == "LEASE_CARD_MISMATCH"
    assert validate_offline_redemption(
        **{**common, "event_terminal_id": "T2"},
        occurred_at=issued,
        decision_at=issued,
    ).reason_code == "LEASE_TERMINAL_MISMATCH"
    assert validate_offline_redemption(
        **{**common, "amount_minor": 1001},
        occurred_at=issued,
        decision_at=issued,
    ).reason_code == "OFFLINE_ALLOWANCE_EXCEEDED"
