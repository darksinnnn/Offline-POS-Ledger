"""Single-leader PostgreSQL-coordinated scheduler shell.

M0.4 establishes process lifecycle, DB-backed advisory-lock leader coordination,
shared clock verification, and graceful shutdown. Domain jobs (store-day close
and expired-lease release) are added in Milestones 2 and 3.
"""

from __future__ import annotations

import signal
import threading
from types import FrameType

from sqlalchemy import Connection, Engine, text
from sqlalchemy.orm import Session, sessionmaker

from app.core.clock import capture_clock_pair, verify_clock_readiness
from app.core.config import Settings, get_settings
from app.core.database import create_db_engine, create_session_factory
from app.core.errors import ClockConfigurationError
from app.core.logging import configure_logging, get_logger
from app.services.day_close import run_due_store_closes
from app.services.giftcard_commands import run_lease_lifecycle_tick

logger = get_logger(__name__)


def try_acquire_scheduler_lock(conn: Connection, lock_key: int) -> bool:
    """Attempt to acquire a PostgreSQL session-level advisory lock."""
    acquired = conn.execute(
        text("SELECT pg_try_advisory_lock(:lock_key)"),
        {"lock_key": lock_key},
    ).scalar_one()
    return bool(acquired)


def release_scheduler_lock(conn: Connection, lock_key: int) -> bool:
    """Release a PostgreSQL session-level advisory lock."""
    released = conn.execute(
        text("SELECT pg_advisory_unlock(:lock_key)"),
        {"lock_key": lock_key},
    ).scalar_one()
    return bool(released)


class SchedulerShell:
    """Graceful PostgreSQL-coordinated scheduler process shell."""

    def __init__(
        self,
        settings: Settings | None = None,
        engine: Engine | None = None,
    ) -> None:
        self.settings = settings or get_settings()
        self._owns_engine = engine is None
        self.engine = engine or create_db_engine(self.settings)
        self.session_factory: sessionmaker[Session] = create_session_factory(self.engine)
        self.stop_event = threading.Event()
        self._lock_conn: Connection | None = None
        self._has_lock = False

    def request_stop(self, signum: int | None = None, _frame: FrameType | None = None) -> None:
        """Signal the scheduler loop to exit gracefully."""
        logger.info("Scheduler shutdown requested", extra={"signal": signum})
        self.stop_event.set()

    def run_tick(self) -> bool:
        """Execute one coordination/heartbeat tick under the DB advisory lock.

        Returns True when this instance holds the leader lock and checked clock readiness.
        """
        if not self._has_lock:
            if self._lock_conn is None or self._lock_conn.closed:
                self._lock_conn = self.engine.connect().execution_options(
                    isolation_level="AUTOCOMMIT"
                )
            self._has_lock = try_acquire_scheduler_lock(
                self._lock_conn, self.settings.scheduler_lock_key
            )
            if not self._has_lock:
                logger.info(
                    "Scheduler advisory lock held by another instance; standing by",
                    extra={"scheduler_lock_key": self.settings.scheduler_lock_key},
                )
                return False
            logger.info(
                "Scheduler acquired advisory lock",
                extra={"scheduler_lock_key": self.settings.scheduler_lock_key},
            )

        with self.session_factory() as session:
            try:
                verify_clock_readiness(session, settings=self.settings)
                clock_pair = capture_clock_pair(session, settings=self.settings)
                closed = run_due_store_closes(self.session_factory, settings=self.settings)
                lease_res = run_lease_lifecycle_tick(self.session_factory, settings=self.settings)
                logger.info(
                    "Scheduler heartbeat",
                    extra={
                        "decision_at": clock_pair.decision_at.isoformat(),
                        "received_at": clock_pair.received_at.isoformat(),
                        "closed_store_days": {
                            sid: [d.isoformat() for d in dates] for sid, dates in closed.items()
                        },
                        "leases_awaiting": lease_res.transitioned_awaiting,
                        "leases_released": lease_res.released_count,
                    },
                )
            except ClockConfigurationError as exc:
                logger.warning("Scheduler waiting for clock readiness", extra={"reason": str(exc)})
        return True

    def close(self) -> None:
        """Release advisory lock and dispose database connections cleanly."""
        if self._lock_conn is not None and not self._lock_conn.closed:
            try:
                if self._has_lock:
                    release_scheduler_lock(self._lock_conn, self.settings.scheduler_lock_key)
                    logger.info(
                        "Scheduler released advisory lock",
                        extra={"scheduler_lock_key": self.settings.scheduler_lock_key},
                    )
            except Exception:
                logger.exception("Failed to release scheduler advisory lock cleanly")
            finally:
                self._has_lock = False
                self._lock_conn.close()
                self._lock_conn = None

        if self._owns_engine:
            self.engine.dispose()

    def run_forever(self) -> None:
        """Run scheduler loop until stop_event is set."""
        logger.info(
            "Scheduler starting",
            extra={
                "poll_interval_seconds": self.settings.scheduler_poll_interval_seconds,
                "scheduler_lock_key": self.settings.scheduler_lock_key,
            },
        )
        try:
            while not self.stop_event.is_set():
                try:
                    self.run_tick()
                except Exception:
                    logger.exception("Scheduler tick failed; resetting lock connection")
                    if self._lock_conn is not None and not self._lock_conn.closed:
                        self._lock_conn.close()
                    self._lock_conn = None
                    self._has_lock = False
                self.stop_event.wait(self.settings.scheduler_poll_interval_seconds)
        finally:
            self.close()
            logger.info("Scheduler stopped cleanly")


def main() -> None:
    """Entrypoint for `python -m app.jobs.scheduler`."""
    settings = get_settings()
    configure_logging(level=settings.log_level, replica_id=settings.replica_id)
    shell = SchedulerShell(settings=settings)
    signal.signal(signal.SIGINT, shell.request_stop)
    signal.signal(signal.SIGTERM, shell.request_stop)
    shell.run_forever()


if __name__ == "__main__":
    main()
