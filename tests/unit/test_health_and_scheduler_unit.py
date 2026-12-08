"""Unit tests for M0.4 health probes, replica header, and scheduler shell."""

from __future__ import annotations

from unittest.mock import MagicMock

from fastapi.testclient import TestClient
from sqlalchemy.exc import OperationalError

from app.core.config import Settings
from app.core.errors import ClockConfigurationError
from app.jobs.scheduler import SchedulerShell
from app.main import create_app


def test_health_live_succeeds_even_when_database_unreachable() -> None:
    settings = Settings(
        _env_file=None,
        database_url="postgresql+psycopg://postgres:secret@127.0.0.1:1/unreachable_db",
        replica_id="api-unit",
    )
    app = create_app(settings=settings)
    with TestClient(app) as client:
        response = client.get("/health/live")
    assert response.status_code == 200
    assert response.json() == {"status": "live", "replica_id": "api-unit"}
    assert response.headers["X-Replica-Id"] == "api-unit"


def test_health_ready_returns_503_without_leaking_credentials_on_db_error() -> None:
    settings = Settings(
        _env_file=None,
        database_url="postgresql+psycopg://postgres:supersecret@127.0.0.1:1/unreachable_db",
        replica_id="api-unit",
    )
    app = create_app(settings=settings)
    failing_session = MagicMock()
    failing_session.execute.side_effect = OperationalError("SELECT 1", {}, Exception("connection refused"))
    app.state.session_factory = MagicMock(return_value=failing_session)

    with TestClient(app) as client:
        response = client.get("/health/ready")

    assert response.status_code == 503
    body = response.json()
    assert body == {
        "status": "not_ready",
        "replica_id": "api-unit",
        "reason": "DATABASE_UNAVAILABLE",
    }
    assert "supersecret" not in response.text
    assert response.headers["X-Replica-Id"] == "api-unit"
    failing_session.close.assert_called_once()


def test_health_ready_returns_503_on_migration_mismatch(monkeypatch) -> None:
    settings = Settings(_env_file=None, replica_id="api-unit")
    app = create_app(settings=settings)

    mock_session = MagicMock()
    select1_result = MagicMock()
    select1_result.scalar_one.return_value = 1
    version_result = MagicMock()
    version_result.scalar_one_or_none.return_value = "0000_wrong"
    mock_session.execute.side_effect = [select1_result, version_result]
    app.state.session_factory = MagicMock(return_value=mock_session)
    monkeypatch.setattr("app.api.routes.health.get_expected_migration_head", lambda: "0001_initial_clock_and_stores")

    with TestClient(app) as client:
        response = client.get("/health/ready")

    assert response.status_code == 503
    assert response.json()["reason"] == "MIGRATION_NOT_READY"


def test_health_ready_returns_503_on_clock_error(monkeypatch) -> None:
    settings = Settings(_env_file=None, replica_id="api-unit")
    app = create_app(settings=settings)

    mock_session = MagicMock()
    select1_result = MagicMock()
    select1_result.scalar_one.return_value = 1
    version_result = MagicMock()
    version_result.scalar_one_or_none.return_value = "0001_initial_clock_and_stores"
    mock_session.execute.side_effect = [select1_result, version_result]
    app.state.session_factory = MagicMock(return_value=mock_session)
    monkeypatch.setattr("app.api.routes.health.get_expected_migration_head", lambda: "0001_initial_clock_and_stores")

    def raise_clock_err(*args, **kwargs):
        raise ClockConfigurationError("disabled")

    monkeypatch.setattr("app.api.routes.health.verify_clock_readiness", raise_clock_err)

    with TestClient(app) as client:
        response = client.get("/health/ready")

    assert response.status_code == 503
    assert response.json()["reason"] == "CLOCK_NOT_READY"


def test_scheduler_shell_stops_gracefully() -> None:
    settings = Settings(
        _env_file=None,
        replica_id="scheduler-unit",
        scheduler_poll_interval_seconds=0.05,
    )
    mock_engine = MagicMock()
    shell = SchedulerShell(settings=settings, engine=mock_engine)
    shell.run_tick = MagicMock(side_effect=lambda: (shell.request_stop(), True)[1])  # type: ignore[method-assign]

    shell.run_forever()

    shell.run_tick.assert_called_once()
    assert shell.stop_event.is_set()
