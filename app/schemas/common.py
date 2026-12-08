"""Common strict types, enums, and API response schemas."""

from __future__ import annotations

from datetime import date, datetime, timezone
from enum import StrEnum
from typing import Annotated
from uuid import UUID

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, StrictInt

BIGINT_MAX = 9_223_372_036_854_775_807


def _reject_bool(value: int) -> int:
    if isinstance(value, bool):
        raise ValueError("Boolean values are not valid integer monetary/point units")
    return value


def _require_utc_datetime(value: datetime) -> datetime:
    if isinstance(value, str):
        raise ValueError("Expected datetime")
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("Timestamp must include an explicit UTC or timezone offset")
    return value.astimezone(timezone.utc)


StrictPositiveMinorInt = Annotated[
    StrictInt,
    AfterValidator(_reject_bool),
    Field(gt=0, le=BIGINT_MAX),
]

StrictNonNegativePointsInt = Annotated[
    StrictInt,
    AfterValidator(_reject_bool),
    Field(ge=0, le=BIGINT_MAX),
]

StrictPositivePointsInt = Annotated[
    StrictInt,
    AfterValidator(_reject_bool),
    Field(gt=0, le=BIGINT_MAX),
]

StrictPositiveSeqInt = Annotated[
    StrictInt,
    AfterValidator(_reject_bool),
    Field(gt=0, le=BIGINT_MAX),
]

StrictNonNegativeSeqInt = Annotated[
    StrictInt,
    AfterValidator(_reject_bool),
    Field(ge=0, le=BIGINT_MAX),
]

NonEmptyStr = Annotated[str, Field(min_length=1, max_length=128)]
UtcDateTime = Annotated[datetime, AfterValidator(_require_utc_datetime)]


class EventType(StrEnum):
    """Complete immutable journal event catalog (PRD §3.3)."""

    SALE = "sale"
    RETURN = "return"
    VOID = "void"
    GIFTCARD_LOAD = "giftcard_load"
    OFFLINE_ALLOWANCE_ISSUED = "offline_allowance_issued"
    OFFLINE_ALLOWANCE_RELEASED = "offline_allowance_released"
    GIFTCARD_REDEEM = "giftcard_redeem"
    LOYALTY_OPENING_BALANCE = "loyalty_opening_balance"
    LOYALTY_EARN = "loyalty_earn"
    LOYALTY_BURN = "loyalty_burn"
    BUSINESS_DAY_CLOSED = "business_day_closed"


class TerminalBatchEventType(StrEnum):
    """Terminal-originated event types accepted on POST /api/v1/events/batch (PRD §3.1)."""

    SALE = "sale"
    RETURN = "return"
    VOID = "void"
    GIFTCARD_REDEEM = "giftcard_redeem"
    LOYALTY_EARN = "loyalty_earn"
    LOYALTY_BURN = "loyalty_burn"


class OutcomeStatus(StrEnum):
    """Derived processing status persisted in event_outcomes."""

    ACCEPTED = "ACCEPTED"
    PENDING_REFERENCE = "PENDING_REFERENCE"
    REJECTED = "REJECTED"


class BatchItemResult(BaseModel):
    """Per-event result entry returned by POST /api/v1/events/batch."""

    model_config = ConfigDict(extra="forbid")

    event_id: UUID
    status: OutcomeStatus
    reason: str | None = None


class BatchIngestResponse(BaseModel):
    """Summary response returned by POST /api/v1/events/batch."""

    model_config = ConfigDict(extra="forbid")

    batch_id: UUID
    accepted: int
    duplicates: int
    pending: int
    rejected: int
    flagged: int
    items: list[BatchItemResult]


class EventStatusResponse(BaseModel):
    """Current derived processing state returned by GET /api/v1/events/{event_id}."""

    model_config = ConfigDict(extra="forbid")

    event_id: UUID
    event_type: str
    ledger_seq: int
    store_id: str | None
    terminal_id: str | None
    store_seq: int | None
    occurred_at: datetime
    received_at: datetime
    decision_at: datetime
    economic_business_date: date | None
    status: OutcomeStatus
    reason_code: str | None
    posting_business_date: date | None
    resolved_by_ledger_seq: int | None
