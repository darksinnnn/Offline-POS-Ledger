"""Immutable event journal, batch operational log, derived outcomes, and API idempotency."""

from __future__ import annotations

import uuid
from datetime import date, datetime
from typing import Any

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    Date,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Identity,
    Index,
    Integer,
    PrimaryKeyConstraint,
    String,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base


class EventBatch(Base):
    """Operational trace for submitted event batches."""

    __tablename__ = "event_batches"
    __table_args__ = (
        CheckConstraint("item_count > 0", name="positive_item_count"),
        CheckConstraint("char_length(request_fingerprint) = 64", name="fingerprint_len"),
    )

    batch_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True)
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    decision_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    item_count: Mapped[int] = mapped_column(Integer, nullable=False)
    request_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    replica_id: Mapped[str] = mapped_column(String(64), nullable=False)


class EventLog(Base):
    """Immutable append-only event journal.

    Note: ledger_seq is a PostgreSQL identity sequence assigned after aggregate locks
    are held; it provides deterministic replay order for conflicting aggregates and
    does not represent wall-clock commit order across disjoint aggregates.
    """

    __tablename__ = "event_log"
    __table_args__ = (
        UniqueConstraint("event_id", name="uq_event_log_event_id"),
        UniqueConstraint("event_id", "ledger_seq", name="uq_event_log_event_id_ledger_seq"),
        CheckConstraint("char_length(payload_hash) = 64", name="payload_hash_len"),
        CheckConstraint("schema_version >= 1", name="positive_schema_version"),
        CheckConstraint(
            "store_seq IS NULL OR (store_id IS NOT NULL AND store_seq >= 1)",
            name="store_seq_requires_store",
        ),
        CheckConstraint(
            "economic_business_date IS NULL OR (store_timezone IS NOT NULL AND store_cutoff_minute IS NOT NULL)",
            name="business_date_requires_tz_snapshot",
        ),
        CheckConstraint(
            "store_cutoff_minute IS NULL OR (store_cutoff_minute >= 0 AND store_cutoff_minute < 1440)",
            name="store_cutoff_range",
        ),
        Index(
            "uq_event_log_store_seq",
            "store_id",
            "store_seq",
            unique=True,
            postgresql_where=text("store_seq IS NOT NULL"),
        ),
        Index("ix_event_log_event_type_ledger_seq", "event_type", "ledger_seq"),
        Index("ix_event_log_store_occurred_at", "store_id", "occurred_at"),
    )

    ledger_seq: Mapped[int] = mapped_column(
        BigInteger, Identity(always=True), primary_key=True
    )
    event_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    payload_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    event_type: Mapped[str] = mapped_column(String(64), nullable=False)
    batch_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("event_batches.batch_id", ondelete="RESTRICT"),
        nullable=True,
    )
    store_id: Mapped[str | None] = mapped_column(
        String(64),
        ForeignKey("stores.store_id", ondelete="RESTRICT"),
        nullable=True,
    )
    terminal_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    occurred_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    decision_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    economic_business_date: Mapped[date | None] = mapped_column(Date, nullable=True)
    store_timezone: Mapped[str | None] = mapped_column(String(64), nullable=True)
    store_cutoff_minute: Mapped[int | None] = mapped_column(Integer, nullable=True)
    store_seq: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    schema_version: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default=text("1")
    )
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)


class EventOutcome(Base):
    """Rebuildable per-generation derived processing outcome for journaled events."""

    __tablename__ = "event_outcomes"
    __table_args__ = (
        PrimaryKeyConstraint("generation_id", "event_id", name="pk_event_outcomes"),
        ForeignKeyConstraint(
            ["event_id", "event_ledger_seq"],
            ["event_log.event_id", "event_log.ledger_seq"],
            name="fk_event_outcomes_event_log_identity",
            ondelete="RESTRICT",
        ),
        CheckConstraint(
            "status IN ('ACCEPTED', 'PENDING_REFERENCE', 'REJECTED')",
            name="valid_status",
        ),
        Index(
            "ix_event_outcomes_pending_sale_ref",
            "generation_id",
            "sale_ref_id",
            "event_ledger_seq",
            postgresql_where=text("status = 'PENDING_REFERENCE'"),
        ),
        Index("ix_event_outcomes_event_id", "event_id"),
    )

    generation_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("projection_generations.generation_id", ondelete="CASCADE"),
        nullable=False,
    )
    event_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    event_ledger_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    reason_code: Mapped[str | None] = mapped_column(String(64), nullable=True)
    sale_ref_id: Mapped[str | None] = mapped_column(String(128), nullable=True)
    posting_business_date: Mapped[date | None] = mapped_column(Date, nullable=True)
    resolved_by_ledger_seq: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=text("clock_timestamp()"),
    )


class ApiIdempotency(Base):
    """Transactional idempotency store for single-command online/admin HTTP endpoints."""

    __tablename__ = "api_idempotency"
    __table_args__ = (
        PrimaryKeyConstraint("scope", "idempotency_key", name="pk_api_idempotency"),
        CheckConstraint("char_length(request_hash) = 64", name="request_hash_len"),
        CheckConstraint("response_status >= 100 AND response_status < 600", name="http_status_range"),
    )

    scope: Mapped[str] = mapped_column(String(64), nullable=False)
    idempotency_key: Mapped[str] = mapped_column(String(128), nullable=False)
    request_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    event_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("event_log.event_id", ondelete="RESTRICT"),
        nullable=True,
    )
    response_status: Mapped[int] = mapped_column(Integer, nullable=False)
    response_body: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=text("clock_timestamp()"),
    )
