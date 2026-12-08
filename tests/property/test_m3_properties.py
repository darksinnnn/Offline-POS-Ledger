"""Hypothesis property tests for M3 gift-card exposure and lease invariants."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from hypothesis import given, settings
from hypothesis import strategies as st

from app.domain.giftcards import (
    RECONCILIATION_GRACE_WINDOW,
    compute_lease_grant_minor,
    compute_online_spendable_minor,
    is_lease_eligible_for_expiry_release,
    validate_offline_redemption,
)


@settings(max_examples=200)
@given(
    initial_balance=st.integers(min_value=1, max_value=50_000),
    max_exposure=st.integers(min_value=0, max_value=20_000),
    max_store_allowance=st.integers(min_value=0, max_value=20_000),
    ops=st.lists(
        st.one_of(
            st.tuples(st.just("load"), st.integers(min_value=1, max_value=10_000), st.just(0), st.just(0)),
            st.tuples(st.just("online"), st.integers(min_value=1, max_value=20_000), st.just(0), st.just(0)),
            st.tuples(
                st.just("lease"),
                st.integers(min_value=1, max_value=15_000),
                st.integers(min_value=0, max_value=2),  # store idx
                st.integers(min_value=0, max_value=2),  # terminal idx
            ),
            st.tuples(
                st.just("offline"),
                st.integers(min_value=1, max_value=15_000),
                st.integers(min_value=0, max_value=2),
                st.integers(min_value=0, max_value=2),
            ),
            st.tuples(st.just("advance"), st.integers(min_value=1, max_value=60), st.just(0), st.just(0)),
        ),
        max_size=60,
    ),
)
def test_property_giftcard_exposure_and_cap_invariants(
    initial_balance: int,
    max_exposure: int,
    max_store_allowance: int,
    ops: list[tuple[str, int, int, int]],
) -> None:
    balance = initial_balance
    now = datetime(2026, 12, 8, 10, 0, tzinfo=timezone.utc)
    leases: dict[tuple[int, int], dict] = {}

    def assert_invariants() -> None:
        unreleased = [l for l in leases.values() if l["status"] != "RELEASED"]
        total_reserved = sum(l["remaining"] for l in unreleased)
        assert total_reserved <= balance + max_exposure
        assert balance >= -max_exposure
        for s_idx in range(3):
            store_res = sum(l["remaining"] for (st_i, _), l in leases.items() if st_i == s_idx and l["status"] != "RELEASED")
            assert store_res <= max_store_allowance
        for l in leases.values():
            assert 0 <= l["remaining"] <= l["original"]
            assert l["redeemed"] + l["remaining"] <= l["original"]

    assert_invariants()

    for kind, val, s_idx, t_idx in ops:
        if kind == "load":
            balance += val
        elif kind == "online":
            reserved = sum(l["remaining"] for l in leases.values() if l["status"] != "RELEASED")
            spendable = compute_online_spendable_minor(balance, reserved)
            if val <= spendable:
                balance -= val
                assert balance >= 0
        elif kind == "lease":
            key = (s_idx, t_idx)
            existing = leases.get(key)
            if existing is None or existing["status"] == "RELEASED":
                total_res = sum(l["remaining"] for l in leases.values() if l["status"] != "RELEASED")
                store_res = sum(
                    l["remaining"]
                    for (st_i, _), l in leases.items()
                    if st_i == s_idx and l["status"] != "RELEASED"
                )
                granted = compute_lease_grant_minor(
                    requested_minor=val,
                    current_balance_minor=balance,
                    max_exposure_minor=max_exposure,
                    max_store_allowance_minor=max_store_allowance,
                    total_reserved_minor=total_res,
                    store_reserved_minor=store_res,
                )
                if granted > 0:
                    expires = now + timedelta(hours=6)
                    leases[key] = {
                        "original": granted,
                        "remaining": granted,
                        "redeemed": 0,
                        "issued_at": now,
                        "expires_at": expires,
                        "deadline": expires + RECONCILIATION_GRACE_WINDOW,
                        "status": "ACTIVE",
                    }
        elif kind == "offline":
            key = (s_idx, t_idx)
            lease = leases.get(key)
            if lease is not None:
                occurred = min(now, lease["expires_at"] - timedelta(seconds=1))
                dec = validate_offline_redemption(
                    lease_card_id="C1",
                    lease_store_id=str(s_idx),
                    lease_terminal_id=str(t_idx),
                    lease_status=lease["status"],
                    lease_issued_at=lease["issued_at"],
                    lease_expires_at=lease["expires_at"],
                    lease_reconciliation_deadline=lease["deadline"],
                    lease_remaining_minor=lease["remaining"],
                    event_card_id="C1",
                    event_store_id=str(s_idx),
                    event_terminal_id=str(t_idx),
                    occurred_at=occurred,
                    decision_at=now,
                    amount_minor=val,
                )
                if dec.accepted:
                    lease["remaining"] -= val
                    lease["redeemed"] += val
                    balance -= val
        elif kind == "advance":
            now += timedelta(hours=val)
            for lease in leases.values():
                if is_lease_eligible_for_expiry_release(
                    stored_status=lease["status"],
                    reconciliation_deadline=lease["deadline"],
                    as_of=now,
                ):
                    lease["status"] = "RELEASED"
                    lease["remaining"] = 0

        assert_invariants()
