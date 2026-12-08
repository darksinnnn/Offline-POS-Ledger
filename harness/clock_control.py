"""Test-only database helper for controlling the shared simulation_clock row.

This module is strictly for test/simulation harness execution and must never be
exposed as a public HTTP endpoint. Backward simulation clock movement is rejected.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from sqlalchemy import text
from sqlalchemy.orm import Session

from app.core.errors import ClockConfigurationError, ClockMonotonicityError


def _require_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError("Simulation timestamp must be timezone-aware (UTC)")
    return dt.astimezone(timezone.utc)


def get_simulation_clock(session: Session) -> tuple[bool, datetime | None]:
    """Read the current state of the singleton simulation_clock row."""
    row = session.execute(
        text("SELECT enabled, simulated_now FROM simulation_clock WHERE id = 1")
    ).one_or_none()
    if row is None:
        raise ClockConfigurationError("simulation_clock singleton row (id=1) does not exist")
    simulated_now = (
        row.simulated_now.astimezone(timezone.utc) if row.simulated_now is not None else None
    )
    return bool(row.enabled), simulated_now


def initialize_simulation_clock(session: Session, initial_now: datetime) -> datetime:
    """Enable and initialize the shared simulation clock for a test run.

    If already enabled, rejects moving the clock backwards (use a fresh database
    reset to start a new earlier run).
    """
    target_utc = _require_utc(initial_now)

    row = session.execute(
        text("SELECT enabled, simulated_now FROM simulation_clock WHERE id = 1 FOR UPDATE")
    ).one_or_none()
    if row is None:
        raise ClockConfigurationError("simulation_clock singleton row (id=1) does not exist")

    if row.enabled and row.simulated_now is not None:
        current_utc = row.simulated_now.astimezone(timezone.utc)
        if target_utc < current_utc:
            raise ClockMonotonicityError(
                f"Cannot initialize simulation_clock backwards from {current_utc.isoformat()} to {target_utc.isoformat()}"
            )

    session.execute(
        text(
            "UPDATE simulation_clock "
            "SET enabled = true, simulated_now = :target_now, updated_at = clock_timestamp() "
            "WHERE id = 1"
        ),
        {"target_now": target_utc},
    )
    return target_utc


def advance_simulation_clock(session: Session, target_now: datetime) -> datetime:
    """Advance the shared simulation_clock monotonically to target_now."""
    target_utc = _require_utc(target_now)

    row = session.execute(
        text("SELECT enabled, simulated_now FROM simulation_clock WHERE id = 1 FOR UPDATE")
    ).one_or_none()
    if row is None or not row.enabled or row.simulated_now is None:
        raise ClockConfigurationError(
            "simulation_clock must be initialized and enabled before advancing"
        )

    current_utc = row.simulated_now.astimezone(timezone.utc)
    if target_utc < current_utc:
        raise ClockMonotonicityError(
            f"Backward clock movement is prohibited: current={current_utc.isoformat()}, target={target_utc.isoformat()}"
        )

    session.execute(
        text(
            "UPDATE simulation_clock "
            "SET simulated_now = :target_now, updated_at = clock_timestamp() "
            "WHERE id = 1"
        ),
        {"target_now": target_utc},
    )
    return target_utc


def advance_simulation_clock_by(session: Session, delta: timedelta) -> datetime:
    """Advance the shared simulation_clock monotonically by a non-negative timedelta."""
    if delta < timedelta(0):
        raise ClockMonotonicityError(f"Backward clock movement is prohibited: delta={delta}")

    row = session.execute(
        text("SELECT enabled, simulated_now FROM simulation_clock WHERE id = 1 FOR UPDATE")
    ).one_or_none()
    if row is None or not row.enabled or row.simulated_now is None:
        raise ClockConfigurationError(
            "simulation_clock must be initialized and enabled before advancing"
        )

    target_utc = row.simulated_now.astimezone(timezone.utc) + delta
    session.execute(
        text(
            "UPDATE simulation_clock "
            "SET simulated_now = :target_now, updated_at = clock_timestamp() "
            "WHERE id = 1"
        ),
        {"target_now": target_utc},
    )
    return target_utc
