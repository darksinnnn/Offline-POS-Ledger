"""Generation-aware gift-card, terminal-bound lease, and audit projections."""

from __future__ import annotations

import uuid
from datetime import datetime

from sqlalchemy import (
    BigInteger,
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


class GiftCard(Base):
    """Gift-card balance, exposure policy, and overspend status per generation."""

    __tablename__ = "gift_cards"
    __table_args__ = (
        PrimaryKeyConstraint("generation_id", "card_id", name="pk_gift_cards"),
        CheckConstraint("max_exposure_minor >= 0", name="non_negative_max_exposure"),
        CheckConstraint("max_store_allowance_minor >= 0", name="non_negative_max_store_allowance"),
        CheckConstraint(
            "current_balance_minor + max_exposure_minor >= 0",
            name="balance_within_max_exposure",
        ),
        CheckConstraint("overspend_minor >= 0", name="non_negative_overspend"),
        CheckConstraint("status IN ('ACTIVE', 'OVERSPENT')", name="valid_card_status"),
        CheckConstraint(
            "(current_balance_minor >= 0 AND status = 'ACTIVE' AND overspend_minor = 0) "
            "OR (current_balance_minor < 0 AND status = 'OVERSPENT' AND overspend_minor = -current_balance_minor)",
            name="overspend_status_consistent",
        ),
        Index("ix_gift_cards_gen_status", "generation_id", "status"),
    )

    generation_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("projection_generations.generation_id", ondelete="CASCADE"),
        nullable=False,
    )
    card_id: Mapped[str] = mapped_column(String(128), nullable=False)
    current_balance_minor: Mapped[int] = mapped_column(BigInteger, nullable=False)
    max_exposure_minor: Mapped[int] = mapped_column(BigInteger, nullable=False)
    max_store_allowance_minor: Mapped[int] = mapped_column(BigInteger, nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False, server_default=text("'ACTIVE'"))
    overspend_minor: Mapped[int] = mapped_column(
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


class GiftCardLease(Base):
    """Terminal-bound offline gift-card allowance lease per generation."""

    __tablename__ = "gift_card_leases"
    __table_args__ = (
        PrimaryKeyConstraint("generation_id", "lease_id", name="pk_gift_card_leases"),
        ForeignKeyConstraint(
            ["generation_id", "card_id"],
            ["gift_cards.generation_id", "gift_cards.card_id"],
            name="fk_gift_card_leases_card",
            ondelete="CASCADE",
        ),
        CheckConstraint("original_allowance_minor > 0", name="positive_original_allowance"),
        CheckConstraint(
            "remaining_allowance_minor >= 0 AND remaining_allowance_minor <= original_allowance_minor",
            name="remaining_within_original",
        ),
        CheckConstraint(
            "cumulative_redeemed_minor >= 0 AND "
            "cumulative_redeemed_minor + remaining_allowance_minor <= original_allowance_minor",
            name="redeemed_within_original",
        ),
        CheckConstraint("expires_at > issued_at", name="expires_after_issued"),
        CheckConstraint("reconciliation_deadline > expires_at", name="deadline_after_expires"),
        CheckConstraint(
            "status IN ('ACTIVE', 'AWAITING_RECONCILIATION', 'RELEASED')",
            name="valid_lease_status",
        ),
        CheckConstraint(
            "release_reason IS NULL OR release_reason IN ('EXPIRED', 'RECONCILED')",
            name="valid_release_reason",
        ),
        CheckConstraint(
            "(status <> 'RELEASED' AND release_reason IS NULL AND released_event_id IS NULL AND released_at IS NULL) "
            "OR (status = 'RELEASED' AND remaining_allowance_minor = 0 AND release_reason IS NOT NULL AND released_event_id IS NOT NULL AND released_at IS NOT NULL)",
            name="release_fields_consistent",
        ),
        CheckConstraint(
            "finalized_seq IS NULL OR finalized_seq >= 0",
            name="non_negative_finalized_seq",
        ),
        CheckConstraint(
            "(release_reason IS DISTINCT FROM 'RECONCILED') OR (finalized_seq IS NOT NULL)",
            name="reconciled_requires_finalized_seq",
        ),
        Index(
            "uq_gift_card_leases_live_card_terminal",
            "generation_id",
            "card_id",
            "store_id",
            "terminal_id",
            unique=True,
            postgresql_where=text("status <> 'RELEASED'"),
        ),
        Index("ix_gift_card_leases_gen_card_status", "generation_id", "card_id", "status"),
        Index(
            "ix_gift_card_leases_unreleased_deadline",
            "generation_id",
            "reconciliation_deadline",
            postgresql_where=text("status <> 'RELEASED'"),
        ),
    )

    generation_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("projection_generations.generation_id", ondelete="CASCADE"),
        nullable=False,
    )
    lease_id: Mapped[str] = mapped_column(String(128), nullable=False)
    card_id: Mapped[str] = mapped_column(String(128), nullable=False)
    store_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("stores.store_id", ondelete="RESTRICT"),
        nullable=False,
    )
    terminal_id: Mapped[str] = mapped_column(String(64), nullable=False)
    original_allowance_minor: Mapped[int] = mapped_column(BigInteger, nullable=False)
    remaining_allowance_minor: Mapped[int] = mapped_column(BigInteger, nullable=False)
    cumulative_redeemed_minor: Mapped[int] = mapped_column(
        BigInteger, nullable=False, server_default=text("0")
    )
    issued_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    reconciliation_deadline: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    status: Mapped[str] = mapped_column(String(32), nullable=False, server_default=text("'ACTIVE'"))
    release_reason: Mapped[str | None] = mapped_column(String(32), nullable=True)
    finalized_seq: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    issued_event_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("event_log.event_id", ondelete="RESTRICT"),
        nullable=False,
    )
    released_event_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("event_log.event_id", ondelete="RESTRICT"),
        nullable=True,
    )
    released_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class GiftCardLeaseSequence(Base):
    """Ingested terminal-local offline event sequence numbers per lease and generation."""

    __tablename__ = "gift_card_lease_sequences"
    __table_args__ = (
        PrimaryKeyConstraint("generation_id", "lease_id", "terminal_seq", name="pk_gift_card_lease_sequences"),
        ForeignKeyConstraint(
            ["generation_id", "lease_id"],
            ["gift_card_leases.generation_id", "gift_card_leases.lease_id"],
            name="fk_gift_card_lease_sequences_lease",
            ondelete="CASCADE",
        ),
        CheckConstraint("terminal_seq >= 1", name="positive_terminal_seq"),
        CheckConstraint(
            "outcome_status IN ('ACCEPTED', 'REJECTED')",
            name="valid_outcome_status",
        ),
    )

    generation_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("projection_generations.generation_id", ondelete="CASCADE"),
        nullable=False,
    )
    lease_id: Mapped[str] = mapped_column(String(128), nullable=False)
    terminal_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    event_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("event_log.event_id", ondelete="RESTRICT"),
        nullable=False,
    )
    outcome_status: Mapped[str] = mapped_column(String(32), nullable=False)
    recorded_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=text("clock_timestamp()"),
    )


class GiftCardAudit(Base):
    """Auditable gift-card lifecycle, overspend, and offline-exception facts."""

    __tablename__ = "gift_card_audit"
    __table_args__ = (
        CheckConstraint("overspend_minor >= 0", name="non_negative_overspend"),
        CheckConstraint(
            "audit_type IN ('CARD_CREATED', 'CARD_LOADED', 'ONLINE_REDEEM', 'OFFLINE_REDEEM', "
            "'OVERSPENT', 'OVERSPEND_CLEARED', 'LEASE_ISSUED', 'LEASE_RELEASED', 'OFFLINE_EXCEPTION')",
            name="valid_audit_type",
        ),
        Index("ix_gift_card_audit_gen_card_id", "generation_id", "card_id", "audit_id"),
    )

    audit_id: Mapped[int] = mapped_column(BigInteger, Identity(always=True), primary_key=True)
    generation_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("projection_generations.generation_id", ondelete="CASCADE"),
        nullable=False,
    )
    card_id: Mapped[str] = mapped_column(String(128), nullable=False)
    event_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("event_log.event_id", ondelete="RESTRICT"),
        nullable=False,
    )
    audit_type: Mapped[str] = mapped_column(String(32), nullable=False)
    amount_minor: Mapped[int] = mapped_column(BigInteger, nullable=False)
    balance_after_minor: Mapped[int] = mapped_column(BigInteger, nullable=False)
    overspend_minor: Mapped[int] = mapped_column(
        BigInteger, nullable=False, server_default=text("0")
    )
    lease_id: Mapped[str | None] = mapped_column(String(128), nullable=True)
    store_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    terminal_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    reason_code: Mapped[str | None] = mapped_column(String(64), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=text("clock_timestamp()"),
    )
