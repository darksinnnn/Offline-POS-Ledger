"""Hypothesis property tests for M2 financial, return-cap, void-exclusivity, and date invariants."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

from hypothesis import given, settings
from hypothesis import strategies as st

from app.domain.business_date import compute_close_instant_utc, derive_business_date
from app.domain.sales import SaleSnapshot, decide_return_against_sale, decide_void_against_sale
from app.domain.totals import build_posting_effect, compute_net_total_minor


@settings(max_examples=200)
@given(
    sale_amount=st.integers(min_value=1, max_value=10_000_000),
    actions=st.lists(
        st.one_of(
            st.tuples(st.just("return"), st.integers(min_value=1, max_value=12_000_000)),
            st.tuples(st.just("void"), st.just(0)),
        ),
        max_size=40,
    ),
)
def test_property_return_cap_and_void_exclusivity(
    sale_amount: int,
    actions: list[tuple[str, int]],
) -> None:
    sale = SaleSnapshot(
        sale_id="S-PROP",
        store_id="STORE-UTC",
        original_amount_minor=sale_amount,
        accepted_returns_minor=0,
        is_voided=False,
    )
    accepted_returns: list[int] = []
    accepted_voids = 0

    for kind, amt in actions:
        if kind == "return":
            dec = decide_return_against_sale(sale, amt)
            if dec.accepted:
                accepted_returns.append(amt)
                sale = SaleSnapshot(
                    sale_id=sale.sale_id,
                    store_id=sale.store_id,
                    original_amount_minor=sale.original_amount_minor,
                    accepted_returns_minor=sale.accepted_returns_minor + amt,
                    is_voided=sale.is_voided,
                )
        else:
            dec = decide_void_against_sale(sale, "STORE-UTC")
            if dec.accepted:
                accepted_voids += 1
                sale = SaleSnapshot(
                    sale_id=sale.sale_id,
                    store_id=sale.store_id,
                    original_amount_minor=sale.original_amount_minor,
                    accepted_returns_minor=sale.accepted_returns_minor,
                    is_voided=True,
                )

    assert 0 <= sum(accepted_returns) <= sale_amount
    assert sum(accepted_returns) == sale.accepted_returns_minor
    assert accepted_voids <= 1
    assert not (accepted_voids > 0 and len(accepted_returns) > 0)


@settings(max_examples=150)
@given(
    ops=st.lists(
        st.tuples(
            st.sampled_from(["SALE", "RETURN", "VOID"]),
            st.integers(min_value=1, max_value=100_000),
            st.integers(min_value=0, max_value=4),  # economic day offset
            st.integers(min_value=0, max_value=4),  # close watermark day
        ),
        max_size=50,
    )
)
def test_property_totals_formula_and_closed_day_immutability(
    ops: list[tuple[str, int, int, int]],
) -> None:
    totals_by_day: dict[int, dict[str, int]] = {
        d: {"gross": 0, "returns": 0, "voids": 0, "adj": 0, "net": 0}
        for d in range(10)
    }
    closed_days: set[int] = set()
    closed_snapshots: dict[int, tuple[int, int, int, int, int]] = {}
    expected_net_sum = 0

    for category, mag, econ_day, close_day in ops:
        if close_day not in closed_days:
            closed_days.add(close_day)
            row = totals_by_day[close_day]
            closed_snapshots[close_day] = (
                row["gross"],
                row["returns"],
                row["voids"],
                row["adj"],
                row["net"],
            )

        is_closed_econ = econ_day in closed_days
        posting_day = econ_day
        if is_closed_econ:
            posting_day = econ_day + 1
            while posting_day in closed_days:
                posting_day += 1

        effect = build_posting_effect(
            category=category,  # type: ignore[arg-type]
            magnitude_minor=mag,
            is_closed_economic_day=is_closed_econ,
            related_sale_id="S-1",
        )
        t = totals_by_day[posting_day]
        if effect.entry_type == "SALE":
            t["gross"] += effect.amount_minor
        elif effect.entry_type == "RETURN":
            t["returns"] += effect.amount_minor
        elif effect.entry_type == "VOID":
            t["voids"] += effect.amount_minor
        else:
            t["adj"] += effect.amount_minor

        t["net"] = compute_net_total_minor(
            gross_sales_minor=t["gross"],
            returns_minor=t["returns"],
            voids_minor=t["voids"],
            adjustments_minor=t["adj"],
        )
        expected_net_sum += mag if category == "SALE" else -mag

        # Closed days must never mutate after being sealed
        for cd, snap in closed_snapshots.items():
            cur = totals_by_day[cd]
            assert (cur["gross"], cur["returns"], cur["voids"], cur["adj"], cur["net"]) == snap

    assert sum(row["net"] for row in totals_by_day.values()) == expected_net_sum


@settings(max_examples=200)
@given(
    tz_name=st.sampled_from(["UTC", "America/New_York", "Asia/Kolkata", "Europe/London"]),
    ts_offset_hours=st.integers(min_value=-24 * 120, max_value=24 * 120),
    ts_offset_seconds=st.integers(min_value=0, max_value=3599),
)
def test_property_business_date_consistent_with_close_instant(
    tz_name: str,
    ts_offset_hours: int,
    ts_offset_seconds: int,
) -> None:
    anchor = datetime(2026, 3, 8, 6, 0, 0, tzinfo=timezone.utc)
    occurred = anchor + timedelta(hours=ts_offset_hours, seconds=ts_offset_seconds)
    bdate = derive_business_date(occurred, tz_name, 120)
    close_prev = compute_close_instant_utc(bdate - timedelta(days=1), tz_name, 120)
    close_curr = compute_close_instant_utc(bdate, tz_name, 120)

    assert close_prev <= occurred < close_curr
