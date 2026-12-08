"""Concurrency-control and per-store stream sequencing models."""

from __future__ import annotations

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    ForeignKey,
    PrimaryKeyConstraint,
    SmallInteger,
    String,
    text,
)
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base


class WriterGate(Base):
    """Singleton lock row: FOR SHARE for normal writers, FOR UPDATE for rebuild."""

    __tablename__ = "writer_gate"
    __table_args__ = (CheckConstraint("id = 1", name="singleton_id"),)

    id: Mapped[int] = mapped_column(SmallInteger, primary_key=True, server_default=text("1"))


class AggregateMutex(Base):
    """Canonical aggregate lock rows acquired in sorted hierarchy order."""

    __tablename__ = "aggregate_mutexes"
    __table_args__ = (
        PrimaryKeyConstraint("aggregate_type", "aggregate_id", name="pk_aggregate_mutexes"),
        CheckConstraint(
            "aggregate_type IN ('sale_ref', 'store', 'giftcard', 'loyalty')",
            name="valid_aggregate_type",
        ),
    )

    aggregate_type: Mapped[str] = mapped_column(String(16), nullable=False)
    aggregate_id: Mapped[str] = mapped_column(String(128), nullable=False)


class StoreStream(Base):
    """Monotonic per-store sequence counter updated under the store mutex."""

    __tablename__ = "store_streams"
    __table_args__ = (CheckConstraint("last_store_seq >= 0", name="non_negative_seq"),)

    store_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("stores.store_id", ondelete="RESTRICT"),
        primary_key=True,
    )
    last_store_seq: Mapped[int] = mapped_column(
        BigInteger, nullable=False, server_default=text("0")
    )
