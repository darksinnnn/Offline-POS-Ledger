"""Unit tests for M2 business-date engine, DST boundaries, totals formula, and pure sale rules."""

from __future__ import annotations

from datetime import date, datetime, timezone

import pytest

from app.domain.business_date import (
    compute_close_instant_utc,
    derive_business_date,
    latest_due_business_date,
)
from app.domain.sales import SaleSnapshot, decide_return_against_sale, decide_void_against_sale
from app.domain.totals import build_posting_effect, compute_net_total_minor


def test_business_date_utc_0200_boundary() -> None:
    before = datetime(2026, 12, 8, 1, 59, 59, tzinfo=timezone.utc)
    at_cutoff = datetime(2026, 12, 8, 2, 0, 0, tzinfo=timezone.utc)
    after = datetime(2026, 12, 8, 2, 0, 1, tzinfo=timezone.utc)

    assert derive_business_date(before, "UTC", 120) == date(2026, 12, 7)
    assert derive_business_date(at_cutoff, "UTC", 120) == date(2026, 12, 8)
    assert derive_business_date(after, "UTC", 120) == date(2026, 12, 8)


def test_business_date_non_utc_timezone_conversion() -> None:
    # Asia/Kolkata is UTC+05:30 -> 02:00 IST is 20:30 UTC on the previous UTC day
    before_ist_cutoff = datetime(2026, 12, 7, 20, 29, 59, tzinfo=timezone.utc)  # 2026-12-08 01:59:59 IST
    at_ist_cutoff = datetime(2026, 12, 7, 20, 30, 0, tzinfo=timezone.utc)      # 2026-12-08 02:00:00 IST

    assert derive_business_date(before_ist_cutoff, "Asia/Kolkata", 120) == date(2026, 12, 7)
    assert derive_business_date(at_ist_cutoff, "Asia/Kolkata", 120) == date(2026, 12, 8)


def test_business_date_and_close_instant_across_dst_spring_forward() -> None:
    # America/New_York spring forward on 2026-03-08: 01:59:59 EST jumps to 03:00:00 EDT (02:00 does not exist).
    # Policy: nonexistent cutoff resolves to first valid instant after the DST gap (03:00 EDT == 07:00 UTC).
    just_before = datetime(2026, 3, 8, 6, 59, 59, tzinfo=timezone.utc)
    at_jump = datetime(2026, 3, 8, 7, 0, 0, tzinfo=timezone.utc)
    just_after = datetime(2026, 3, 8, 7, 0, 1, tzinfo=timezone.utc)

    resolved_close = compute_close_instant_utc(date(2026, 3, 7), "America/New_York", 120)
    assert resolved_close == at_jump
    assert derive_business_date(just_before, "America/New_York", 120) == date(2026, 3, 7)
    assert derive_business_date(at_jump, "America/New_York", 120) == date(2026, 3, 8)
    assert derive_business_date(just_after, "America/New_York", 120) == date(2026, 3, 8)
    assert latest_due_business_date(just_before, "America/New_York", 120) == date(2026, 3, 6)
    assert latest_due_business_date(at_jump, "America/New_York", 120) == date(2026, 3, 7)
    assert latest_due_business_date(just_after, "America/New_York", 120) == date(2026, 3, 7)


def test_business_date_and_close_instant_across_dst_fall_back_europe_berlin() -> None:
    # Europe/Berlin fall back on 2026-10-25: 02:59:59 CEST (00:59:59 UTC) -> 02:00:00 CET (01:00:00 UTC).
    # 02:00 local occurs twice: first occurrence (fold=0, CEST) is 00:00:00 UTC; second (fold=1, CET) is 01:00:00 UTC.
    # Policy: ambiguous cutoff resolves to the first occurrence (fold=0 == 2026-10-25T00:00:00Z).
    just_before = datetime(2026, 10, 24, 23, 59, 59, tzinfo=timezone.utc)  # 01:59:59 CEST
    at_first_0200 = datetime(2026, 10, 25, 0, 0, 0, tzinfo=timezone.utc)   # 02:00:00 CEST (fold=0)
    just_after = datetime(2026, 10, 25, 0, 0, 1, tzinfo=timezone.utc)      # 02:00:01 CEST
    at_second_0200 = datetime(2026, 10, 25, 1, 0, 0, tzinfo=timezone.utc)  # 02:00:00 CET (fold=1)

    resolved_close = compute_close_instant_utc(date(2026, 10, 24), "Europe/Berlin", 120)
    assert resolved_close == at_first_0200
    assert derive_business_date(just_before, "Europe/Berlin", 120) == date(2026, 10, 24)
    assert derive_business_date(at_first_0200, "Europe/Berlin", 120) == date(2026, 10, 25)
    assert derive_business_date(just_after, "Europe/Berlin", 120) == date(2026, 10, 25)
    assert derive_business_date(at_second_0200, "Europe/Berlin", 120) == date(2026, 10, 25)
    assert latest_due_business_date(just_before, "Europe/Berlin", 120) == date(2026, 10, 23)
    assert latest_due_business_date(at_first_0200, "Europe/Berlin", 120) == date(2026, 10, 24)
    assert latest_due_business_date(just_after, "Europe/Berlin", 120) == date(2026, 10, 24)


def test_business_date_and_close_instant_across_dst_fall_back() -> None:
    # America/New_York fall back: 2026-11-01 01:30 EDT = 05:30 UTC; 01:30 EST = 06:30 UTC; 02:00 EST = 07:00 UTC
    first_0130 = datetime(2026, 11, 1, 5, 30, 0, tzinfo=timezone.utc)
    second_0130 = datetime(2026, 11, 1, 6, 30, 0, tzinfo=timezone.utc)
    at_0200_est = datetime(2026, 11, 1, 7, 0, 0, tzinfo=timezone.utc)

    assert derive_business_date(first_0130, "America/New_York", 120) == date(2026, 10, 31)
    assert derive_business_date(second_0130, "America/New_York", 120) == date(2026, 10, 31)
    assert derive_business_date(at_0200_est, "America/New_York", 120) == date(2026, 11, 1)
    assert compute_close_instant_utc(date(2026, 10, 31), "America/New_York", 120) == at_0200_est


def test_totals_formula_and_adjustment_sign_rules() -> None:
    assert compute_net_total_minor(
        gross_sales_minor=10_000,
        returns_minor=2_500,
        voids_minor=1_000,
        adjustments_minor=-500,
    ) == 6_000

    normal_ret = build_posting_effect(
        category="RETURN", magnitude_minor=500, is_closed_economic_day=False, related_sale_id="S1"
    )
    assert normal_ret.entry_type == "RETURN"
    assert normal_ret.amount_minor == 500
    assert normal_ret.is_adjustment is False

    late_sale = build_posting_effect(
        category="SALE", magnitude_minor=1000, is_closed_economic_day=True, related_sale_id="S2"
    )
    assert late_sale.entry_type == "ADJUSTMENT"
    assert late_sale.amount_minor == 1000
    assert late_sale.is_adjustment is True

    late_void = build_posting_effect(
        category="VOID", magnitude_minor=1000, is_closed_economic_day=True, related_sale_id="S2"
    )
    assert late_void.entry_type == "ADJUSTMENT"
    assert late_void.amount_minor == -1000
    assert late_void.is_adjustment is True


def test_pure_return_and_void_decision_guards() -> None:
    sale = SaleSnapshot(
        sale_id="S1",
        store_id="STORE-UTC",
        original_amount_minor=1000,
        accepted_returns_minor=400,
        is_voided=False,
    )
    assert decide_return_against_sale(sale, 600).accepted is True
    assert decide_return_against_sale(sale, 601).reason_code == "RETURN_EXCEEDS_SALE_AMOUNT"
    assert decide_void_against_sale(sale, "STORE-UTC").reason_code == "CONFLICT_RETURNS_ALREADY_ACCEPTED"

    fresh_sale = SaleSnapshot("S2", "STORE-UTC", 1000, 0, False)
    assert decide_void_against_sale(fresh_sale, "STORE-NYC").reason_code == "VOID_STORE_MISMATCH"
    assert decide_void_against_sale(fresh_sale, "STORE-UTC").accepted is True

    with pytest.raises(ValueError):
        derive_business_date(datetime(2026, 12, 8, 12, 0), "UTC", 120)
