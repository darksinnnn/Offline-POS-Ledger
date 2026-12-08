"""Unit tests for M4 pure loyalty PN-counter domain rules."""

from __future__ import annotations

from app.domain.loyalty import (
    compute_loyalty_status,
    compute_pn_balance,
    validate_online_loyalty_burn,
)


def test_pn_counter_per_store_balance_and_negative_examples() -> None:
    # TESTING_STRATEGY §6 #1: opening 500, two stores burn 300 each offline -> -100
    bal1 = compute_pn_balance(
        500,
        earned_by_store={},
        burned_by_store={"STORE-A": 300, "STORE-B": 300},
    )
    assert bal1 == -100
    assert compute_loyalty_status(bal1) == ("NEGATIVE_BALANCE", 100)

    # TESTING_STRATEGY §6 #2: opening 500, burn 300 and earn 100 across stores -> 300
    bal2 = compute_pn_balance(
        500,
        earned_by_store={"STORE-B": 100},
        burned_by_store={"STORE-A": 300},
    )
    assert bal2 == 300
    assert compute_loyalty_status(bal2) == ("ACTIVE", 0)

    # Boundary at exactly zero is ACTIVE with 0 debt
    assert compute_loyalty_status(0) == ("ACTIVE", 0)


def test_online_loyalty_burn_policy_guards() -> None:
    assert validate_online_loyalty_burn(300, 300) == (True, None)
    assert validate_online_loyalty_burn(300, 301) == (False, "INSUFFICIENT_POINTS")
    assert validate_online_loyalty_burn(0, 1) == (False, "INSUFFICIENT_POINTS")
    assert validate_online_loyalty_burn(-100, 1) == (False, "NEGATIVE_BALANCE_BLOCKED")
    assert validate_online_loyalty_burn(100, 0) == (False, "INVALID_POINTS")
