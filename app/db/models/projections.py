"""Generation-aware projection control and store-day / sales / return / void projections."""

from __future__ import annotations

import uuid
from datetime import date, datetime

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    Date,
    DateTime,
    ForeignKey,
    Identity,
    Index,
    PrimaryKeyConstraint,
    SmallInteger,
    String,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base


class ProjectionGeneration(Base):
    """Registry of live and shadow rebuild projection generations."""

    __tablename__ = "projection_generations"
    __table_args__ = (
        CheckConstraint(
            "status IN ('BUILDING', 'ACTIVE', 'RETIRED', 'FAILED')",
            name="valid_generation_status",
        ),
    )

    generation_id: Mapped[int] = mapped_column(
        BigInteger, Identity(always=False), primary_key=True
    )
    status: Mapped[str] = mapped_column(String(16), nullable=False)
    totals_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=text("clock_timestamp()"),
    )
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class ProjectionControl(Base):
    """Singleton active projection-generation pointer."""

    __tablename__ = "projection_control"
    __table_args__ = (CheckConstraint("id = 1", name="singleton_id"),)

    id: Mapped[int] = mapped_column(SmallInteger, primary_key=True, server_default=text("1"))
    active_generation_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("projection_generations.generation_id", ondelete="RESTRICT"),
        nullable=False,
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=text("clock_timestamp()"),
    )


class StoreBusinessDay(Base):
    """Open/closed status of each (generation_id, store_id, business_date)."""

    __tablename__ = "store_business_days"
    __table_args__ = (
        PrimaryKeyConstraint(
            "generation_id", "store_id", "business_date", name="pk_store_business_days"
        ),
        CheckConstraint("status IN ('OPEN', 'CLOSED')", name="valid_day_status"),
        CheckConstraint(
            "(status = 'OPEN' AND close_event_id IS NULL AND closed_at IS NULL) "
            "OR (status = 'CLOSED' AND close_event_id IS NOT NULL AND closed_at IS NOT NULL)",
            name="closed_fields_consistent",
        ),
    )

    generation_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("projection_generations.generation_id", ondelete="CASCADE"),
        nullable=False,
    )
    store_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("stores.store_id", ondelete="RESTRICT"),
        nullable=False,
    )
    business_date: Mapped[date] = mapped_column(Date, nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False, server_default=text("'OPEN'"))
    close_event_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("event_log.event_id", ondelete="RESTRICT"),
        nullable=True,
    )
    closed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class StoreDayTotal(Base):
    """Aggregated store-day financial totals in integer BIGINT minor units."""

    __tablename__ = "store_day_totals"
    __table_args__ = (
        PrimaryKeyConstraint(
            "generation_id", "store_id", "business_date", name="pk_store_day_totals"
        ),
        CheckConstraint("gross_sales_minor >= 0", name="non_negative_gross_sales"),
        CheckConstraint("returns_minor >= 0", name="non_negative_returns"),
        CheckConstraint("voids_minor >= 0", name="non_negative_voids"),
        CheckConstraint(
            "net_total_minor = gross_sales_minor - returns_minor - voids_minor + adjustments_minor",
            name="net_total_formula",
        ),
    )

    generation_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("projection_generations.generation_id", ondelete="CASCADE"),
        nullable=False,
    )
    store_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("stores.store_id", ondelete="RESTRICT"),
        nullable=False,
    )
    business_date: Mapped[date] = mapped_column(Date, nullable=False)
    gross_sales_minor: Mapped[int] = mapped_column(
        BigInteger, nullable=False, server_default=text("0")
    )
    returns_minor: Mapped[int] = mapped_column(
        BigInteger, nullable=False, server_default=text("0")
    )
    voids_minor: Mapped[int] = mapped_column(
        BigInteger, nullable=False, server_default=text("0")
    )
    adjustments_minor: Mapped[int] = mapped_column(
        BigInteger, nullable=False, server_default=text("0")
    )
    net_total_minor: Mapped[int] = mapped_column(
        BigInteger, nullable=False, server_default=text("0")
    )
    is_closed: Mapped[bool] = mapped_column(
        Boolean, nullable=False, server_default=text("false")
    )


class StoreDayEntry(Base):
    """Per-event financial posting (normal or linked late adjustment) for a store-day."""

    __tablename__ = "store_day_entries"
    __table_args__ = (
        UniqueConstraint("generation_id", "event_id", name="uq_store_day_entries_gen_event"),
        CheckConstraint(
            "entry_type IN ('SALE', 'RETURN', 'VOID', 'ADJUSTMENT')",
            name="valid_entry_type",
        ),
        CheckConstraint("amount_minor <> 0", name="non_zero_amount"),
        CheckConstraint(
            "(is_adjustment = false AND entry_type IN ('SALE', 'RETURN', 'VOID') "
            "AND posting_business_date = economic_business_date) "
            "OR (is_adjustment = true AND entry_type = 'ADJUSTMENT' "
            "AND posting_business_date > economic_business_date)",
            name="adjustment_date_semantics",
        ),
        Index(
            "ix_store_day_entries_gen_store_posting_date",
            "generation_id",
            "store_id",
            "posting_business_date",
        ),
        Index(
            "ix_store_day_entries_gen_store_econ_date",
            "generation_id",
            "store_id",
            "economic_business_date",
        ),
    )

    entry_id: Mapped[int] = mapped_column(BigInteger, Identity(always=True), primary_key=True)
    generation_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("projection_generations.generation_id", ondelete="CASCADE"),
        nullable=False,
    )
    event_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("event_log.event_id", ondelete="RESTRICT"),
        nullable=False,
    )
    store_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("stores.store_id", ondelete="RESTRICT"),
        nullable=False,
    )
    economic_business_date: Mapped[date] = mapped_column(Date, nullable=False)
    posting_business_date: Mapped[date] = mapped_column(Date, nullable=False)
    entry_type: Mapped[str] = mapped_column(String(16), nullable=False)
    amount_minor: Mapped[int] = mapped_column(BigInteger, nullable=False)
    is_adjustment: Mapped[bool] = mapped_column(
        Boolean, nullable=False, server_default=text("false")
    )
    related_sale_id: Mapped[str | None] = mapped_column(String(128), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=text("clock_timestamp()"),
    )


class Sale(Base):
    """Sale projection tracking refundable balance and void status per generation."""

    __tablename__ = "sales"
    __table_args__ = (
        PrimaryKeyConstraint("generation_id", "sale_id", name="pk_sales"),
        CheckConstraint("original_amount_minor > 0", name="positive_original_amount"),
        CheckConstraint(
            "accepted_returns_minor >= 0 AND accepted_returns_minor <= original_amount_minor",
            name="accepted_returns_within_sale",
        ),
        CheckConstraint(
            "void_event_id IS NULL OR accepted_returns_minor = 0",
            name="void_excludes_returns",
        ),
        Index("ix_sales_gen_store", "generation_id", "store_id"),
    )

    generation_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("projection_generations.generation_id", ondelete="CASCADE"),
        nullable=False,
    )
    sale_id: Mapped[str] = mapped_column(String(128), nullable=False)
    store_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("stores.store_id", ondelete="RESTRICT"),
        nullable=False,
    )
    original_amount_minor: Mapped[int] = mapped_column(BigInteger, nullable=False)
    accepted_returns_minor: Mapped[int] = mapped_column(
        BigInteger, nullable=False, server_default=text("0")
    )
    sale_event_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("event_log.event_id", ondelete="RESTRICT"),
        nullable=False,
    )
    void_event_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("event_log.event_id", ondelete="RESTRICT"),
        nullable=True,
    )


class ReturnIdentity(Base):
    """Natural return_id uniqueness guard per generation."""

    __tablename__ = "return_identities"
    __table_args__ = (
        PrimaryKeyConstraint("generation_id", "return_id", name="pk_return_identities"),
        CheckConstraint("amount_minor > 0", name="positive_return_amount"),
        Index("ix_return_identities_gen_sale", "generation_id", "original_sale_id"),
    )

    generation_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("projection_generations.generation_id", ondelete="CASCADE"),
        nullable=False,
    )
    return_id: Mapped[str] = mapped_column(String(128), nullable=False)
    original_sale_id: Mapped[str] = mapped_column(String(128), nullable=False)
    store_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("stores.store_id", ondelete="RESTRICT"),
        nullable=False,
    )
    amount_minor: Mapped[int] = mapped_column(BigInteger, nullable=False)
    event_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("event_log.event_id", ondelete="RESTRICT"),
        nullable=False,
    )


class VoidIdentity(Base):
    """Natural void_id uniqueness guard per generation."""

    __tablename__ = "void_identities"
    __table_args__ = (
        PrimaryKeyConstraint("generation_id", "void_id", name="pk_void_identities"),
        Index("ix_void_identities_gen_sale", "generation_id", "target_sale_id"),
    )

    generation_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("projection_generations.generation_id", ondelete="CASCADE"),
        nullable=False,
    )
    void_id: Mapped[str] = mapped_column(String(128), nullable=False)
    target_sale_id: Mapped[str] = mapped_column(String(128), nullable=False)
    store_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("stores.store_id", ondelete="RESTRICT"),
        nullable=False,
    )
    event_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("event_log.event_id", ondelete="RESTRICT"),
        nullable=False,
    )
