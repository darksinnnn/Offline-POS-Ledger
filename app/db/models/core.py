"""Core configuration and simulation-clock database models."""

from datetime import datetime

from sqlalchemy import Boolean, CheckConstraint, DateTime, Integer, SmallInteger, String, text
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base


class Store(Base):
    """Stable store master configuration (timezone and 02:00 business-date cutoff)."""

    __tablename__ = "stores"
    __table_args__ = (
        CheckConstraint("cutoff_minute >= 0 AND cutoff_minute < 1440", name="cutoff_minute_range"),
    )

    store_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    timezone: Mapped[str] = mapped_column(String(64), nullable=False)
    cutoff_minute: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("120"))
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default=text("true"))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=text("clock_timestamp()"),
    )


class SimulationClock(Base):
    """Singleton shared simulation clock control row (test/simulation profile only)."""

    __tablename__ = "simulation_clock"
    __table_args__ = (
        CheckConstraint("id = 1", name="singleton_id"),
        CheckConstraint("NOT enabled OR simulated_now IS NOT NULL", name="enabled_requires_time"),
    )

    id: Mapped[int] = mapped_column(SmallInteger, primary_key=True, server_default=text("1"))
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default=text("false"))
    simulated_now: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=text("clock_timestamp()"),
    )
