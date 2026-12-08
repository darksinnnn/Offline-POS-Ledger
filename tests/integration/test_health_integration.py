"""PostgreSQL integration tests for M0.4 health readiness and scheduler advisory locking."""

from __future__ import annotations

from datetime import datetime, timezone

from fastapi.testclient import TestClient
from sqlalchemy import Engine, text
from sqlalchemy.orm import Session

from app.api.routes.health import get_expected_migration_head
from app.core.config import Settings
from app.jobs.scheduler import SchedulerShell
from app.main import create_app
from harness.clock_control import initialize_simulation_clock


def test_health_endpoints_against_real_postgresql(test_db_url: str, migrated_engine: Engine) -> None:
    settings = Settings(
        _env_file=None,
        database_url=test_db_url,
        deployment_profile="production",
        app_simulation_mode=False,
        replica_id="api-int",
    )
    app = create_app(settings=settings)
    with TestClient(app) as client:
        live = client.get("/health/live")
        assert live.status_code == 200
        assert live.headers["X-Replica-Id"] == "api-int"

        ready = client.get("/health/ready")
        assert ready.status_code == 200
        assert ready.headers["X-Replica-Id"] == "api-int"
        payload = ready.json()
        assert payload["status"] == "ready"
        assert payload["database"] == "ok"
        assert payload["migration_version"] == get_expected_migration_head()


def test_health_ready_reflects_simulation_clock_state(
    test_db_url: str,
    db_session: Session,
) -> None:
    sim_settings = Settings(
        _env_file=None,
        database_url=test_db_url,
        deployment_profile="test",
        app_simulation_mode=True,
        replica_id="api-sim",
    )
    app = create_app(settings=sim_settings)
    try:
        with TestClient(app) as client:
            not_ready = client.get("/health/ready")
            assert not_ready.status_code == 503
            assert not_ready.json()["reason"] == "CLOCK_NOT_READY"

            initialize_simulation_clock(db_session, datetime(2026, 12, 8, 9, 0, tzinfo=timezone.utc))
            db_session.commit()

            ready = client.get("/health/ready")
            assert ready.status_code == 200
            assert ready.json()["status"] == "ready"
    finally:
        db_session.rollback()
        db_session.execute(
            text("UPDATE simulation_clock SET enabled = false, simulated_now = NULL WHERE id = 1")
        )
        db_session.commit()


def test_scheduler_advisory_lock_prevents_concurrent_leader(
    test_db_url: str,
    migrated_engine: Engine,
) -> None:
    s1_settings = Settings(
        _env_file=None,
        database_url=test_db_url,
        replica_id="scheduler-1",
        scheduler_lock_key=20261209,
    )
    s2_settings = Settings(
        _env_file=None,
        database_url=test_db_url,
        replica_id="scheduler-2",
        scheduler_lock_key=20261209,
    )

    shell1 = SchedulerShell(settings=s1_settings)
    shell2 = SchedulerShell(settings=s2_settings)
    try:
        assert shell1.run_tick() is True
        assert shell2.run_tick() is False

        shell1.close()
        assert shell2.run_tick() is True
    finally:
        shell1.close()
        shell2.close()
