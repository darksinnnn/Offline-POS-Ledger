"""Strict typed event schemas for batch ingestion and the full event catalog."""

from __future__ import annotations

from datetime import date
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, PrivateAttr, model_validator

from app.schemas.common import (
    NonEmptyStr,
    StrictNonNegativePointsInt,
    StrictPositiveMinorInt,
    StrictPositivePointsInt,
    TerminalBatchEventType,
    UtcDateTime,
)


class SalePayload(BaseModel):
    model_config = ConfigDict(extra="forbid")

    sale_id: NonEmptyStr
    amount_minor: StrictPositiveMinorInt


class ReturnPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")

    return_id: NonEmptyStr
    original_sale_id: NonEmptyStr
    amount_minor: StrictPositiveMinorInt


class VoidPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")

    void_id: NonEmptyStr
    target_sale_id: NonEmptyStr


class GiftCardLoadPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")

    card_id: NonEmptyStr
    amount_minor: StrictPositiveMinorInt
    max_exposure_minor: StrictNonNegativePointsInt | None = None
    max_store_allowance_minor: StrictNonNegativePointsInt | None = None


class OfflineAllowanceIssuedPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")

    lease_id: NonEmptyStr
    card_id: NonEmptyStr
    store_id: NonEmptyStr
    terminal_id: NonEmptyStr
    allowance_minor: StrictPositiveMinorInt
    expires_at: UtcDateTime


class OfflineAllowanceReleasedPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")

    lease_id: NonEmptyStr
    card_id: NonEmptyStr
    reason: Literal["RECONCILED", "EXPIRED"]


class GiftCardRedeemPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")

    card_id: NonEmptyStr
    amount_minor: StrictPositiveMinorInt
    mode: Literal["online", "offline"]
    lease_id: NonEmptyStr | None = None

    @model_validator(mode="after")
    def validate_mode_lease(self) -> "GiftCardRedeemPayload":
        if self.mode == "offline" and not self.lease_id:
            raise ValueError("Offline giftcard_redeem requires lease_id")
        if self.mode == "online" and self.lease_id is not None:
            raise ValueError("Online giftcard_redeem must not specify lease_id")
        return self


class LoyaltyOpeningBalancePayload(BaseModel):
    model_config = ConfigDict(extra="forbid")

    account_id: NonEmptyStr
    points: StrictNonNegativePointsInt


class LoyaltyEarnPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")

    account_id: NonEmptyStr
    points: StrictPositivePointsInt


class LoyaltyBurnPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")

    account_id: NonEmptyStr
    points: StrictPositivePointsInt
    mode: Literal["online", "offline"]


class BusinessDayClosedPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")

    store_id: NonEmptyStr
    business_date: date
    closed_at: UtcDateTime


TerminalPayload = (
    SalePayload
    | ReturnPayload
    | VoidPayload
    | GiftCardRedeemPayload
    | LoyaltyEarnPayload
    | LoyaltyBurnPayload
)

_TERMINAL_PAYLOAD_MODELS: dict[TerminalBatchEventType, type[BaseModel]] = {
    TerminalBatchEventType.SALE: SalePayload,
    TerminalBatchEventType.RETURN: ReturnPayload,
    TerminalBatchEventType.VOID: VoidPayload,
    TerminalBatchEventType.GIFTCARD_REDEEM: GiftCardRedeemPayload,
    TerminalBatchEventType.LOYALTY_EARN: LoyaltyEarnPayload,
    TerminalBatchEventType.LOYALTY_BURN: LoyaltyBurnPayload,
}


class BatchEventIn(BaseModel):
    """Schema-validated terminal-originated event envelope for batch ingestion."""

    model_config = ConfigDict(extra="forbid")

    event_id: UUID
    event_type: TerminalBatchEventType
    store_id: NonEmptyStr
    terminal_id: NonEmptyStr
    occurred_at: UtcDateTime
    payload: dict[str, Any]

    _typed_payload: TerminalPayload = PrivateAttr()

    @model_validator(mode="after")
    def validate_typed_payload(self) -> "BatchEventIn":
        model_cls = _TERMINAL_PAYLOAD_MODELS[self.event_type]
        typed = model_cls.model_validate(self.payload)

        if isinstance(typed, GiftCardRedeemPayload) and typed.mode != "offline":
            raise ValueError(
                "Online giftcard_redeem must use POST /api/v1/giftcards/{card_id}/redeem-online"
            )
        if isinstance(typed, LoyaltyBurnPayload) and typed.mode != "offline":
            raise ValueError(
                "Online loyalty_burn must use POST /api/v1/loyalty/{account_id}/burn-online"
            )

        self._typed_payload = typed  # type: ignore[assignment]
        return self

    @property
    def typed_payload(self) -> TerminalPayload:
        """Return the strictly validated typed payload model."""
        return self._typed_payload


class BatchIngestRequest(BaseModel):
    """Batch request envelope accepting up to 500 terminal events."""

    model_config = ConfigDict(extra="forbid")

    events: list[BatchEventIn] = Field(min_length=1, max_length=500)
