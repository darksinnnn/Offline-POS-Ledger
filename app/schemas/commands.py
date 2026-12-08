"""Request and response schemas for store day-close and financial totals endpoints."""

from __future__ import annotations

from datetime import date, datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict

from app.schemas.common import (
    NonEmptyStr,
    StrictNonNegativePointsInt,
    StrictNonNegativeSeqInt,
    StrictPositiveMinorInt,
    StrictPositivePointsInt,
    UtcDateTime,
)


class DayCloseRequest(BaseModel):
    """Request body for POST /api/v1/stores/{store_id}/day-close."""

    model_config = ConfigDict(extra="forbid")

    business_date: date


class DayCloseResponse(BaseModel):
    """Response returned by POST /api/v1/stores/{store_id}/day-close."""

    model_config = ConfigDict(extra="forbid")

    store_id: str
    business_date: date
    is_closed: bool
    already_closed: bool
    close_event_id: UUID
    closed_at: datetime
    gross_sales_minor: int
    returns_minor: int
    voids_minor: int
    adjustments_minor: int
    net_total_minor: int


class LinkedAdjustmentOut(BaseModel):
    """Traceable late-event adjustment entry posted onto a later open day."""

    model_config = ConfigDict(extra="forbid")

    entry_id: int
    event_id: UUID
    economic_business_date: date
    posting_business_date: date
    amount_minor: int
    related_sale_id: str | None


class StoreDayTotalsResponse(BaseModel):
    """Response returned by GET /api/v1/stores/{store_id}/totals."""

    model_config = ConfigDict(extra="forbid")

    store_id: str
    business_date: date
    generation_id: int
    gross_sales_minor: int
    returns_minor: int
    voids_minor: int
    adjustments_minor: int
    net_total_minor: int
    is_closed: bool
    close_event_id: UUID | None
    closed_at: datetime | None
    adjustments: list[LinkedAdjustmentOut]


class GiftCardLoadRequest(BaseModel):
    """Request body for POST /api/v1/giftcards/{card_id}/load."""

    model_config = ConfigDict(extra="forbid")

    amount_minor: StrictPositiveMinorInt
    max_exposure_minor: StrictNonNegativePointsInt | None = None
    max_store_allowance_minor: StrictNonNegativePointsInt | None = None


class GiftCardLoadResponse(BaseModel):
    """Response returned by POST /api/v1/giftcards/{card_id}/load."""

    model_config = ConfigDict(extra="forbid")

    card_id: str
    event_id: UUID
    current_balance_minor: int
    max_exposure_minor: int
    max_store_allowance_minor: int
    status: str
    overspend_minor: int
    created: bool


class GiftCardLeaseRequest(BaseModel):
    """Request body for POST /api/v1/giftcards/{card_id}/leases (and /allowances)."""

    model_config = ConfigDict(extra="forbid")

    lease_id: NonEmptyStr | None = None
    store_id: NonEmptyStr
    terminal_id: NonEmptyStr
    allowance_minor: StrictPositiveMinorInt
    expires_at: UtcDateTime


class GiftCardLeaseResponse(BaseModel):
    """Response returned upon issuing a terminal-bound offline allowance lease."""

    model_config = ConfigDict(extra="forbid")

    lease_id: str
    card_id: str
    store_id: str
    terminal_id: str
    event_id: UUID
    original_allowance_minor: int
    remaining_allowance_minor: int
    issued_at: datetime
    expires_at: datetime
    reconciliation_deadline: datetime
    status: str
    card_balance_minor: int
    reserved_offline_minor: int
    spendable_online_minor: int


class GiftCardOnlineRedeemRequest(BaseModel):
    """Request body for POST /api/v1/giftcards/{card_id}/redeem-online."""

    model_config = ConfigDict(extra="forbid")

    amount_minor: StrictPositiveMinorInt
    store_id: NonEmptyStr | None = None
    terminal_id: NonEmptyStr | None = None


class GiftCardOnlineRedeemResponse(BaseModel):
    """Response returned by POST /api/v1/giftcards/{card_id}/redeem-online."""

    model_config = ConfigDict(extra="forbid")

    card_id: str
    event_id: UUID
    amount_minor: int
    current_balance_minor: int
    reserved_offline_minor: int
    spendable_online_minor: int
    status: str


class GiftCardLeaseReleaseRequest(BaseModel):
    """Request body for explicit early release via terminal finalization."""

    model_config = ConfigDict(extra="forbid")

    store_id: NonEmptyStr
    terminal_id: NonEmptyStr
    terminal_finalized: Literal[True]
    final_seq: StrictNonNegativeSeqInt
    finalized_at: UtcDateTime


class GiftCardLeaseReleaseResponse(BaseModel):
    """Response returned by lease finalization release."""

    model_config = ConfigDict(extra="forbid")

    lease_id: str
    card_id: str
    status: str
    release_reason: str
    finalized_seq: int | None = None
    already_released: bool
    released_event_id: UUID
    released_at: datetime


class GiftCardStoreBreakdownOut(BaseModel):
    model_config = ConfigDict(extra="forbid")

    store_id: str
    unreleased_allowance_minor: int
    active_lease_count: int


class GiftCardTerminalLeaseOut(BaseModel):
    model_config = ConfigDict(extra="forbid")

    lease_id: str
    store_id: str
    terminal_id: str
    original_allowance_minor: int
    remaining_allowance_minor: int
    cumulative_redeemed_minor: int
    issued_at: datetime
    expires_at: datetime
    reconciliation_deadline: datetime
    status: str
    release_reason: str | None
    finalized_seq: int | None = None


class GiftCardAuditOut(BaseModel):
    model_config = ConfigDict(extra="forbid")

    audit_id: int
    event_id: UUID
    audit_type: str
    amount_minor: int
    balance_after_minor: int
    overspend_minor: int
    lease_id: str | None
    store_id: str | None
    terminal_id: str | None
    reason_code: str | None
    created_at: datetime


class GiftCardQueryResponse(BaseModel):
    """Response returned by GET /api/v1/giftcards/{card_id}."""

    model_config = ConfigDict(extra="forbid")

    card_id: str
    generation_id: int
    current_balance_minor: int
    max_exposure_minor: int
    max_store_allowance_minor: int
    spendable_online_minor: int
    total_active_lease_allowance_minor: int
    status: str
    is_overspent: bool
    overspend_minor: int
    store_breakdown: list[GiftCardStoreBreakdownOut]
    terminal_leases: list[GiftCardTerminalLeaseOut]
    audit_history: list[GiftCardAuditOut]


class LoyaltyOpeningBalanceRequest(BaseModel):
    """Request body for POST /api/v1/loyalty/{account_id}/opening-balance."""

    model_config = ConfigDict(extra="forbid")

    points: StrictNonNegativePointsInt


class LoyaltyOpeningBalanceResponse(BaseModel):
    """Response returned by POST /api/v1/loyalty/{account_id}/opening-balance."""

    model_config = ConfigDict(extra="forbid")

    account_id: str
    event_id: UUID
    opening_balance_points: int
    total_earned_points: int
    total_burned_points: int
    current_balance_points: int
    status: str
    debt_points: int


class LoyaltyOnlineBurnRequest(BaseModel):
    """Request body for POST /api/v1/loyalty/{account_id}/burn-online."""

    model_config = ConfigDict(extra="forbid")

    points: StrictPositivePointsInt
    store_id: NonEmptyStr | None = None
    terminal_id: NonEmptyStr | None = None


class LoyaltyOnlineBurnResponse(BaseModel):
    """Response returned by POST /api/v1/loyalty/{account_id}/burn-online."""

    model_config = ConfigDict(extra="forbid")

    account_id: str
    event_id: UUID
    points: int
    store_id: str
    total_earned_points: int
    total_burned_points: int
    current_balance_points: int
    status: str
    debt_points: int


class LoyaltyStoreComponentOut(BaseModel):
    model_config = ConfigDict(extra="forbid")

    store_id: str
    earned_points: int
    burned_points: int


class LoyaltyAuditOut(BaseModel):
    model_config = ConfigDict(extra="forbid")

    audit_id: int
    event_id: UUID
    audit_type: str
    points: int
    balance_after_points: int
    debt_after_points: int
    store_id: str | None
    terminal_id: str | None
    reason_code: str | None
    created_at: datetime


class LoyaltyQueryResponse(BaseModel):
    """Response returned by GET /api/v1/loyalty/{account_id}."""

    model_config = ConfigDict(extra="forbid")

    account_id: str
    generation_id: int
    opening_balance_points: int
    has_opening_balance: bool
    total_earned_points: int
    total_burned_points: int
    current_balance_points: int
    status: str
    is_negative_balance: bool
    debt_points: int
    store_components: list[LoyaltyStoreComponentOut]
    audit_history: list[LoyaltyAuditOut]


class RebuildOutcomeCountsOut(BaseModel):
    model_config = ConfigDict(extra="forbid")

    accepted: int
    rejected: int
    pending_reference: int
    resolved_pending: int


class RebuildValidationOut(BaseModel):
    model_config = ConfigDict(extra="forbid")

    store_day_totals_reconciled: bool
    closed_days_preserved: bool
    adjustments_validly_linked: bool
    no_duplicate_financial_effects: bool
    gift_card_balances_verified: bool
    gift_card_exposure_verified: bool
    loyalty_pn_counters_verified: bool
    loyalty_negative_status_verified: bool


class RebuildResponse(BaseModel):
    """Response returned by POST /api/v1/admin/rebuild."""

    model_config = ConfigDict(extra="forbid")

    previous_generation_id: int
    new_generation_id: int
    status: str
    replayed_event_count: int
    outcome_counts: RebuildOutcomeCountsOut
    validation_results: RebuildValidationOut
    previous_sha256: str
    new_sha256: str
    hashes_match: bool
    duration_ms: float
