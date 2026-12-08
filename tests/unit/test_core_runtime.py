"""Unit tests for core configuration, clock contracts, logging, health probes, scheduler, and lock retries."""

from __future__ import annotations

import io
import json
import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import ValidationError
from sqlalchemy.exc import IntegrityError, OperationalError

from app.core.clock import _PRODUCTION_CLOCK_SQL, _SIMULATION_CLOCK_SQL, ClockPair, capture_clock_pair
from app.core.config import Settings, get_settings
from app.core.errors import (
    ClockConfigurationError,
    ClockMonotonicityError,
    EventIdReuseError,
    RetryExhaustedError,
)
from app.core.logging import JsonFormatter, log_context
from app.jobs.scheduler import SchedulerShell
from app.main import app, create_app
from app.services.lock_manager import LockKey, run_in_tx_with_retry, sort_and_dedupe_lock_keys
from harness.clock_control import (
    advance_simulation_clock,
    advance_simulation_clock_by,
    initialize_simulation_clock,
)


class _FakePgError(Exception):
    def __init__(self, sqlstate: str) -> None:
        super().__init__(f"pg error {sqlstate}")
        self.sqlstate = sqlstate


def test_create_app_routes_and_no_public_clock_route() -> None:
    custom_settings = Settings(_env_file=None, replica_id="api-test")
    application = create_app(settings=custom_settings)
    assert isinstance(application, FastAPI)
    assert isinstance(app, FastAPI)
    assert application.title == "Offline POS Ledger"
    assert application.state.settings.replica_id == "api-test"

    paths = set(application.openapi()["paths"].keys())
    for route in application.routes:
        path = getattr(route, "path", None)
        if path:
            paths.add(path)
        for subroute in getattr(getattr(route, "router", None), "routes", ()):
            subpath = getattr(subroute, "path", None)
            if subpath:
                paths.add(subpath)

    for expected_path in (
        "/health/live",
        "/health/ready",
        "/api/v1/events/batch",
        "/api/v1/events/{event_id}",
        "/api/v1/admin/rebuild",
    ):
        assert expected_path in paths
    assert not any("clock" in path.lower() for path in paths)


def test_default_settings_safe_production_defaults() -> None:
    settings = Settings(_env_file=None)
    assert settings.app_simulation_mode is False
    assert settings.deployment_profile == "production"
    assert settings.batch_max_size == 500
    assert settings.tx_retry_max_attempts == 3
    assert settings.db_pool_size == 10
    assert settings.db_max_overflow == 5
    assert settings.database_url.startswith("postgresql+psycopg://")


@pytest.mark.parametrize("profile", ["production", "development"])
def test_simulation_mode_rejected_outside_test_or_simulation_profile(profile: str) -> None:
    with pytest.raises(ValidationError, match="APP_SIMULATION_MODE=true is forbidden"):
        Settings(_env_file=None, deployment_profile=profile, app_simulation_mode=True)  # type: ignore[arg-type]


@pytest.mark.parametrize("profile", ["test", "simulation"])
def test_simulation_mode_allowed_in_explicit_test_or_simulation_profile(profile: str) -> None:
    settings = Settings(_env_file=None, deployment_profile=profile, app_simulation_mode=True)  # type: ignore[arg-type]
    assert settings.app_simulation_mode is True
    assert settings.deployment_profile == profile


@pytest.mark.parametrize(
    "bad_url",
    [
        "sqlite:///./local.db",
        "postgresql://postgres:postgres@localhost:5432/pos_ledger",
        "postgresql+asyncpg://postgres:postgres@localhost:5432/pos_ledger",
        "postgresql+psycopg2://postgres:postgres@localhost:5432/pos_ledger",
    ],
)
def test_database_url_rejects_non_psycopg3_or_non_postgres(bad_url: str) -> None:
    with pytest.raises(ValidationError, match="postgresql\\+psycopg://"):
        Settings(_env_file=None, database_url=bad_url)


def test_config_bounds_env_example_and_cache(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(ValidationError, match="tx_retry_max_delay_ms"):
        Settings(_env_file=None, tx_retry_base_delay_ms=200, tx_retry_max_delay_ms=100)
    with pytest.raises(ValidationError):
        Settings(_env_file=None, batch_max_size=501)
    with pytest.raises(ValidationError):
        Settings(_env_file=None, batch_max_size=0)

    env_example = Path(__file__).resolve().parents[2] / ".env.example"
    assert env_example.exists()
    parsed = Settings(_env_file=env_example)
    assert parsed.app_simulation_mode is False
    assert parsed.deployment_profile == "development"
    assert parsed.batch_max_size == 500

    get_settings.cache_clear()
    monkeypatch.setenv("BATCH_MAX_SIZE", "250")
    monkeypatch.setenv("DEPLOYMENT_PROFILE", "test")
    monkeypatch.setenv("APP_SIMULATION_MODE", "true")
    try:
        cached = get_settings()
        assert cached.batch_max_size == 250
        assert cached.app_simulation_mode is True
    finally:
        get_settings.cache_clear()


def test_clock_queries_immutability_and_guards() -> None:
    for stmt in (_PRODUCTION_CLOCK_SQL, _SIMULATION_CLOCK_SQL):
        sql = stmt.text.upper()
        assert "CLOCK_TIMESTAMP()" in sql
        assert "NOW()" not in sql
        assert "CURRENT_TIMESTAMP" not in sql

    now = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)
    pair = ClockPair(received_at=now, decision_at=now)
    with pytest.raises(AttributeError):
        pair.decision_at = now + timedelta(seconds=1)  # type: ignore[misc]

    dummy_session = MagicMock()
    naive = datetime(2026, 12, 8, 12, 0, 0)
    with pytest.raises(ValueError, match="timezone-aware"):
        initialize_simulation_clock(dummy_session, naive)
    with pytest.raises(ValueError, match="timezone-aware"):
        advance_simulation_clock(dummy_session, naive)
    with pytest.raises(ClockMonotonicityError, match="Backward"):
        advance_simulation_clock_by(dummy_session, timedelta(seconds=-1))

    bad_settings = Settings.model_construct(app_simulation_mode=True, deployment_profile="production")
    with pytest.raises(ClockConfigurationError, match="deployment_profile"):
        capture_clock_pair(dummy_session, settings=bad_settings)


def test_json_formatter_includes_standard_context_and_extra_fields() -> None:
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    handler.setFormatter(JsonFormatter(replica_id="api1"))

    logger = logging.getLogger("tests.logging")
    logger.handlers = [handler]
    logger.setLevel(logging.INFO)
    logger.propagate = False

    with log_context(request_id="req-123", store_id="STORE-UTC"):
        logger.info("Batch accepted", extra={"batch_id": "batch-1", "ledger_seq": 42})

    record = json.loads(stream.getvalue().strip())
    assert record["level"] == "INFO"
    assert record["replica_id"] == "api1"
    assert record["message"] == "Batch accepted"
    assert record["request_id"] == "req-123"
    assert record["store_id"] == "STORE-UTC"
    assert record["batch_id"] == "batch-1"
    assert record["ledger_seq"] == 42
    assert "timestamp" in record

    stream.truncate(0)
    stream.seek(0)
    logger.info("Outside context")
    after = json.loads(stream.getvalue().strip())
    assert "request_id" not in after
    assert "store_id" not in after


def test_health_probes_and_scheduler_unit(monkeypatch: pytest.MonkeyPatch) -> None:
    live_settings = Settings(
        _env_file=None,
        database_url="postgresql+psycopg://postgres:secret@127.0.0.1:1/unreachable_db",
        replica_id="api-unit",
    )
    with TestClient(create_app(settings=live_settings)) as client:
        live = client.get("/health/live")
    assert live.status_code == 200
    assert live.json() == {"status": "live", "replica_id": "api-unit"}
    assert live.headers["X-Replica-Id"] == "api-unit"

    err_settings = Settings(
        _env_file=None,
        database_url="postgresql+psycopg://postgres:supersecret@127.0.0.1:1/unreachable_db",
        replica_id="api-unit",
    )
    err_app = create_app(settings=err_settings)
    failing_session = MagicMock()
    failing_session.execute.side_effect = OperationalError("SELECT 1", {}, Exception("connection refused"))
    err_app.state.session_factory = MagicMock(return_value=failing_session)
    with TestClient(err_app) as client:
        resp = client.get("/health/ready")
    assert resp.status_code == 503
    assert resp.json() == {"status": "not_ready", "replica_id": "api-unit", "reason": "DATABASE_UNAVAILABLE"}
    assert "supersecret" not in resp.text

    mig_app = create_app(settings=Settings(_env_file=None, replica_id="api-unit"))
    mock_session = MagicMock()
    r1, r2 = MagicMock(), MagicMock()
    r1.scalar_one.return_value = 1
    r2.scalar_one_or_none.return_value = "0000_wrong"
    mock_session.execute.side_effect = [r1, r2]
    mig_app.state.session_factory = MagicMock(return_value=mock_session)
    monkeypatch.setattr("app.api.routes.health.get_expected_migration_head", lambda: "0001_initial_clock_and_stores")
    with TestClient(mig_app) as client:
        assert client.get("/health/ready").json()["reason"] == "MIGRATION_NOT_READY"

    clk_app = create_app(settings=Settings(_env_file=None, replica_id="api-unit"))
    mock_session2 = MagicMock()
    r1b, r2b = MagicMock(), MagicMock()
    r1b.scalar_one.return_value = 1
    r2b.scalar_one_or_none.return_value = "0001_initial_clock_and_stores"
    mock_session2.execute.side_effect = [r1b, r2b]
    clk_app.state.session_factory = MagicMock(return_value=mock_session2)
    monkeypatch.setattr("app.api.routes.health.verify_clock_readiness", MagicMock(side_effect=ClockConfigurationError("disabled")))
    with TestClient(clk_app) as client:
        assert client.get("/health/ready").json()["reason"] == "CLOCK_NOT_READY"

    shell = SchedulerShell(
        settings=Settings(_env_file=None, replica_id="scheduler-unit", scheduler_poll_interval_seconds=0.05),
        engine=MagicMock(),
    )
    shell.run_tick = MagicMock(side_effect=lambda: (shell.request_stop(), True)[1])  # type: ignore[method-assign]
    shell.run_forever()
    shell.run_tick.assert_called_once()
    assert shell.stop_event.is_set()


def test_canonical_lock_order_and_tx_retry_behavior() -> None:
    keys = [
        LockKey("loyalty", "acc-2"),
        LockKey("store", "STORE-UTC"),
        LockKey("giftcard", "card-1"),
        LockKey("sale_ref", "sale-b"),
        LockKey("sale_ref", "sale-a"),
        LockKey("store", "STORE-BLR"),
        LockKey("sale_ref", "sale-a"),
    ]
    assert sort_and_dedupe_lock_keys(keys) == [
        LockKey("sale_ref", "sale-a"),
        LockKey("sale_ref", "sale-b"),
        LockKey("store", "STORE-BLR"),
        LockKey("store", "STORE-UTC"),
        LockKey("giftcard", "card-1"),
        LockKey("loyalty", "acc-2"),
    ]

    for sqlstate in ("40P01", "40001"):
        settings = Settings(_env_file=None, tx_retry_max_attempts=3, tx_retry_base_delay_ms=1, tx_retry_max_delay_ms=5)
        sessions = [MagicMock(), MagicMock()]
        factory = MagicMock(side_effect=sessions)
        attempts = 0
        sleeps: list[float] = []

        def op(session):
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise OperationalError("SELECT 1", {}, _FakePgError(sqlstate))
            return "ok"

        assert run_in_tx_with_retry(factory, op, settings=settings, sleep_fn=sleeps.append) == "ok"
        assert attempts == 2 and len(sleeps) == 1
        sessions[0].rollback.assert_called_once()
        sessions[1].commit.assert_called_once()

    settings = Settings(_env_file=None, tx_retry_max_attempts=3, tx_retry_base_delay_ms=1, tx_retry_max_delay_ms=5)
    exhaust_sessions = [MagicMock(), MagicMock(), MagicMock()]
    with pytest.raises(RetryExhaustedError, match="40P01"):
        run_in_tx_with_retry(
            MagicMock(side_effect=exhaust_sessions),
            lambda _s: (_ for _ in ()).throw(OperationalError("SELECT 1", {}, _FakePgError("40P01"))),
            settings=settings,
            sleep_fn=lambda _d: None,
        )

    for exc in (EventIdReuseError("conflict"), IntegrityError("INSERT", {}, _FakePgError("23505"))):
        sess = MagicMock()
        with pytest.raises(type(exc)):
            run_in_tx_with_retry(
                MagicMock(return_value=sess),
                lambda _s, e=exc: (_ for _ in ()).throw(e),
                settings=settings,
            )
        sess.rollback.assert_called_once()
