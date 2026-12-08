"""Request and response schemas for store day-close and financial totals endpoints."""

from __future__ import annotations

from datetime import date, datetime
from uuid import UUID

from pydantic import BaseModel, ConfigDict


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
