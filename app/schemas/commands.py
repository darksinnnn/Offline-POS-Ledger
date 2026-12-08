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
