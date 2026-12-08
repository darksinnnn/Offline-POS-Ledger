"""Pure financial total arithmetic in integer BIGINT minor units."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

EntryType = Literal["SALE", "RETURN", "VOID", "ADJUSTMENT"]


def compute_net_total_minor(
    *,
    gross_sales_minor: int,
    returns_minor: int,
    voids_minor: int,
    adjustments_minor: int,
) -> int:
    """Canonical totals formula: net = gross - returns - voids + adjustments."""
    return gross_sales_minor - returns_minor - voids_minor + adjustments_minor


@dataclass(frozen=True, slots=True)
class PostingEffect:
    """Normalized financial effect to apply to a store-day projection."""

    entry_type: EntryType
    amount_minor: int
    is_adjustment: bool
    related_sale_id: str | None


def build_posting_effect(
    *,
    category: Literal["SALE", "RETURN", "VOID"],
    magnitude_minor: int,
    is_closed_economic_day: bool,
    related_sale_id: str | None,
) -> PostingEffect:
    """Build either a normal store-day posting or a signed late-event adjustment."""
    if magnitude_minor <= 0:
        raise ValueError(f"magnitude_minor must be positive, got {magnitude_minor}")

    if not is_closed_economic_day:
        return PostingEffect(
            entry_type=category,
            amount_minor=magnitude_minor,
            is_adjustment=False,
            related_sale_id=related_sale_id,
        )

    signed_adjustment = magnitude_minor if category == "SALE" else -magnitude_minor
    return PostingEffect(
        entry_type="ADJUSTMENT",
        amount_minor=signed_adjustment,
        is_adjustment=True,
        related_sale_id=related_sale_id,
    )
