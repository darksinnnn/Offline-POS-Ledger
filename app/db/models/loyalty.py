"""Generation-aware loyalty PN-counter accounts, per-store components, and audit projections."""

from __future__ import annotations

import uuid
from datetime import datetime

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Identity,
    Index,
    PrimaryKeyConstraint,
    String,
    text,
)
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base


class LoyaltyAccount(Base):
    """Generation-aware loyalty account holding opening balance and aggregated PN-counter totals."""

    __tablename__ = "loyalty_accounts"
    __table_args__ = (
        PrimaryKeyConstraint("generation_id", "account_id", name="pk_loyalty_accounts"),
        CheckConstraint("opening_balance_points >= 0", name="non_negative_opening_balance"),
        CheckConstraint(
            "(has_opening_balance = false AND opening_balance_points = 0 AND opening_balance_event_id IS NULL) "
            "OR (has_opening_balance = true AND opening_balance_points >= 0 AND opening_balance_event_id IS NOT NULL)",
            name="opening_balance_state_consistent",
        ),
        CheckConstraint("total_earned_points >= 0", name="non_negative_total_earned"),
        CheckConstraint("total_burned_points >= 0", name="non_negative_total_burned"),
        CheckConstraint(
            "current_balance_points = opening_balance_points + total_earned_points - total_burned_points",
            name="pn_counter_balance_equation",
        ),
        CheckConstraint("debt_points >= 0", name="non_negative_debt"),
        CheckConstraint("status IN ('ACTIVE', 'NEGATIVE_BALANCE')", name="valid_loyalty_status"),
        CheckConstraint(
            "(current_balance_points >= 0 AND status = 'ACTIVE' AND debt_points = 0) "
            "OR (current_balance_points < 0 AND status = 'NEGATIVE_BALANCE' AND debt_points = -current_balance_points)",
            name="negative_balance_status_consistent",
        ),
        Index("ix_loyalty_accounts_gen_status", "generation_id", "status"),
    )

    generation_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("projection_generations.generation_id", ondelete="CASCADE"),
        nullable=False,
    )
    account_id: Mapped[str] = mapped_column(String(128), nullable=False)
    opening_balance_points: Mapped[int] = mapped_column(
        BigInteger, nullable=False, server_default=text("0")
    )
    has_opening_balance: Mapped[bool] = mapped_column(
        Boolean, nullable=False, server_default=text("false")
    )
    opening_balance_event_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("event_log.event_id", ondelete="RESTRICT"),
        nullable=True,
    )
    total_earned_points: Mapped[int] = mapped_column(
        BigInteger, nullable=False, server_default=text("0")
    )
    total_burned_points: Mapped[int] = mapped_column(
        BigInteger, nullable=False, server_default=text("0")
    )
    current_balance_points: Mapped[int] = mapped_column(
        BigInteger, nullable=False, server_default=text("0")
    )
    status: Mapped[str] = mapped_column(String(24), nullable=False, server_default=text("'ACTIVE'"))
    debt_points: Mapped[int] = mapped_column(
        BigInteger, nullable=False, server_default=text("0")
    )
    created_event_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("event_log.event_id", ondelete="RESTRICT"),
        nullable=False,
    )
    last_event_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("event_log.event_id", ondelete="RESTRICT"),
        nullable=False,
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=text("clock_timestamp()"),
    )


class LoyaltyComponent(Base):
    """Per-store cumulative earned (P) and burned (N) grow-only PN-counter components."""

    __tablename__ = "loyalty_components"
    __table_args__ = (
        PrimaryKeyConstraint("generation_id", "account_id", "store_id", name="pk_loyalty_components"),
        ForeignKeyConstraint(
            ["generation_id", "account_id"],
            ["loyalty_accounts.generation_id", "loyalty_accounts.account_id"],
            name="fk_loyalty_components_account",
            ondelete="CASCADE",
        ),
        CheckConstraint("earned_points >= 0", name="non_negative_earned_points"),
        CheckConstraint("burned_points >= 0", name="non_negative_burned_points"),
        Index("ix_loyalty_components_gen_store", "generation_id", "store_id"),
    )

    generation_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("projection_generations.generation_id", ondelete="CASCADE"),
        nullable=False,
    )
    account_id: Mapped[str] = mapped_column(String(128), nullable=False)
    store_id: Mapped[str] = mapped_column(String(64), nullable=False)
    earned_points: Mapped[int] = mapped_column(BigInteger, nullable=False, server_default=text("0"))
    burned_points: Mapped[int] = mapped_column(BigInteger, nullable=False, server_default=text("0"))
    last_event_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("event_log.event_id", ondelete="RESTRICT"),
        nullable=False,
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=text("clock_timestamp()"),
    )


class LoyaltyAudit(Base):
    """Auditable loyalty lifecycle, burn, and negative-balance transition/clearance facts."""

    __tablename__ = "loyalty_audit"
    __table_args__ = (
        CheckConstraint("debt_after_points >= 0", name="non_negative_debt_after"),
        CheckConstraint(
            "audit_type IN ('OPENING_BALANCE_SET', 'EARN', 'OFFLINE_BURN', 'ONLINE_BURN', "
            "'NEGATIVE_BALANCE_FLAGGED', 'NEGATIVE_BALANCE_CLEARED')",
            name="valid_loyalty_audit_type",
        ),
        Index("ix_loyalty_audit_gen_acc_id", "generation_id", "account_id", "audit_id"),
    )

    audit_id: Mapped[int] = mapped_column(BigInteger, Identity(always=True), primary_key=True)
    generation_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("projection_generations.generation_id", ondelete="CASCADE"),
        nullable=False,
    )
    account_id: Mapped[str] = mapped_column(String(128), nullable=False)
    event_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("event_log.event_id", ondelete="RESTRICT"),
        nullable=False,
    )
    audit_type: Mapped[str] = mapped_column(String(32), nullable=False)
    points: Mapped[int] = mapped_column(BigInteger, nullable=False)
    balance_after_points: Mapped[int] = mapped_column(BigInteger, nullable=False)
    debt_after_points: Mapped[int] = mapped_column(
        BigInteger, nullable=False, server_default=text("0")
    )
    store_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    terminal_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    reason_code: Mapped[str | None] = mapped_column(String(64), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=text("clock_timestamp()"),
    )
