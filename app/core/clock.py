"""Database-backed operational clock contract (real receipt time + effective decision time)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone

from sqlalchemy import text
from sqlalchemy.orm import Session

from app.core.config import Settings, get_settings
from app.core.errors import ClockConfigurationError

_PRODUCTION_CLOCK_SQL = text(
    """
    WITH ts AS (SELECT clock_timestamp() AS now_ts)
    SELECT now_ts AS received_at, now_ts AS decision_at
    FROM ts
    """
)

_SIMULATION_CLOCK_SQL = text(
    """
    WITH ts AS (SELECT clock_timestamp() AS now_ts)
    SELECT
        ts.now_ts AS received_at,
        sc.enabled AS sim_enabled,
        sc.simulated_now AS simulated_now
    FROM ts
    LEFT JOIN simulation_clock sc ON sc.id = 1
    """
)


@dataclass(frozen=True, slots=True)
class ClockPair:
    """Captured database timestamps for a serialized transaction."""

    received_at: datetime
    decision_at: datetime


def _ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def capture_clock_pair(session: Session, settings: Settings | None = None) -> ClockPair:
    """Capture real PostgreSQL received_at and effective decision_at in one statement.

    Uses PostgreSQL clock_timestamp() (never NOW()/CURRENT_TIMESTAMP) so timestamps
    reflect the post-lock acceptance point within the transaction.
    """
    resolved = settings or get_settings()

    if not resolved.app_simulation_mode:
        row = session.execute(_PRODUCTION_CLOCK_SQL).one()
        received_at = _ensure_utc(row.received_at)
        decision_at = _ensure_utc(row.decision_at)
        return ClockPair(received_at=received_at, decision_at=decision_at)

    if resolved.deployment_profile not in {"test", "simulation"}:
        raise ClockConfigurationError(
            "Simulation mode requires deployment_profile to be 'test' or 'simulation'"
        )

    row = session.execute(_SIMULATION_CLOCK_SQL).one()
    if row.sim_enabled is not True or row.simulated_now is None:
        raise ClockConfigurationError(
            "APP_SIMULATION_MODE=true requires an enabled simulation_clock singleton row with simulated_now set"
        )

    return ClockPair(
        received_at=_ensure_utc(row.received_at),
        decision_at=_ensure_utc(row.simulated_now),
    )


def verify_clock_readiness(session: Session, settings: Settings | None = None) -> None:
    """Verify clock configuration is valid and database-ready."""
    resolved = settings or get_settings()
    if not resolved.app_simulation_mode:
        session.execute(text("SELECT clock_timestamp()")).scalar_one()
        return

    if resolved.deployment_profile not in {"test", "simulation"}:
        raise ClockConfigurationError(
            "Simulation mode requires deployment_profile to be 'test' or 'simulation'"
        )

    row = session.execute(
        text("SELECT enabled, simulated_now FROM simulation_clock WHERE id = 1")
    ).one_or_none()
    if row is None or row.enabled is not True or row.simulated_now is None:
        raise ClockConfigurationError(
            "Simulation clock row (id=1) is missing, disabled, or has NULL simulated_now"
        )
