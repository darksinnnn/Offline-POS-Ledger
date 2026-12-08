"""PostgreSQL integration tests for database connectivity, shared simulation clock, health, scheduler, and locks."""

from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import Engine, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session, sessionmaker

from app.api.routes.health import get_expected_migration_head
from app.core.clock import capture_clock_pair, verify_clock_readiness
from app.core.config import Settings
from app.core.database import check_database_connection, create_db_engine, create_session_factory, session_scope
from app.core.errors import ClockConfigurationError, ClockMonotonicityError
from app.db.models import SimulationClock
from app.jobs.scheduler import SchedulerShell
from app.main import create_app
from app.services.lock_manager import (
    LockKey,
    acquire_aggregate_locks,
    acquire_writer_gate_exclusive,
    acquire_writer_gate_shared,
    run_in_tx_with_retry,
)
from harness.clock_control import (
    advance_simulation_clock,
    advance_simulation_clock_by,
    get_simulation_clock,
    initialize_simulation_clock,
)


@pytest.fixture()
def reset_simulation_clock(db_session: Session):
    """Restore simulation_clock control row to disabled after each test."""
    yield
    db_session.rollback()
    db_session.execute(
        text("UPDATE simulation_clock SET enabled = false, simulated_now = NULL WHERE id = 1")
    )
    db_session.commit()


def test_sync_sqlalchemy_psycopg3_and_simulation_clock_constraints(
    test_db_url: str,
    db_session: Session,
) -> None:
    settings = Settings(_env_file=None, database_url=test_db_url)
    engine = create_db_engine(settings)
    try:
        assert engine.dialect.name == "postgresql"
        assert engine.dialect.driver == "psycopg"
        factory = create_session_factory(engine)
        with session_scope(factory) as session:
            check_database_connection(session)
    finally:
        engine.dispose()

    clock = db_session.execute(select(SimulationClock).where(SimulationClock.id == 1)).scalar_one()
    assert clock.enabled is False and clock.simulated_now is None

    db_session.add(SimulationClock(id=2, enabled=False, simulated_now=None))
    with pytest.raises(IntegrityError):
        db_session.flush()
    db_session.rollback()

    with pytest.raises(IntegrityError):
        db_session.execute(
            text("UPDATE simulation_clock SET enabled = true, simulated_now = NULL WHERE id = 1")
        )


def test_production_and_shared_simulation_clock_across_replicas(
    test_db_url: str,
    db_session: Session,
    reset_simulation_clock: None,
) -> None:
    prod_settings = Settings(
        _env_file=None,
        database_url=test_db_url,
        deployment_profile="production",
        app_simulation_mode=False,
    )
    verify_clock_readiness(db_session, settings=prod_settings)
    first = capture_clock_pair(db_session, settings=prod_settings)
    time.sleep(0.02)
    second = capture_clock_pair(db_session, settings=prod_settings)
    assert first.received_at == first.decision_at
    assert second.received_at > first.received_at

    sim_settings = Settings(
        _env_file=None,
        database_url=test_db_url,
        deployment_profile="test",
        app_simulation_mode=True,
    )
    with pytest.raises(ClockConfigurationError):
        verify_clock_readiness(db_session, settings=sim_settings)

    t0 = datetime(2026, 12, 8, 10, 0, 0, tzinfo=timezone.utc)
    initialize_simulation_clock(db_session, t0)
    db_session.commit()

    r1_cfg = Settings(_env_file=None, database_url=test_db_url, deployment_profile="simulation", app_simulation_mode=True, replica_id="api1")
    r2_cfg = Settings(_env_file=None, database_url=test_db_url, deployment_profile="simulation", app_simulation_mode=True, replica_id="api2")
    e1, e2 = create_db_engine(r1_cfg), create_db_engine(r2_cfg)
    try:
        sf1, sf2 = create_session_factory(e1), create_session_factory(e2)
        with sf1() as s1, sf2() as s2:
            assert capture_clock_pair(s1, settings=r1_cfg).decision_at == t0
            assert capture_clock_pair(s2, settings=r2_cfg).decision_at == t0

        t1 = advance_simulation_clock_by(db_session, timedelta(hours=48))
        db_session.commit()
        with sf1() as s1, sf2() as s2:
            assert capture_clock_pair(s1, settings=r1_cfg).decision_at == t1
            assert capture_clock_pair(s2, settings=r2_cfg).decision_at == t1

        with pytest.raises(ClockMonotonicityError, match="Backward"):
            advance_simulation_clock(db_session, t1 - timedelta(seconds=1))
        db_session.rollback()
        assert get_simulation_clock(db_session) == (True, t1)
    finally:
        e1.dispose()
        e2.dispose()


def test_health_endpoints_and_scheduler_advisory_lock(
    test_db_url: str,
    db_session: Session,
    migrated_engine: Engine,
    reset_simulation_clock: None,
) -> None:
    prod_app = create_app(
        settings=Settings(_env_file=None, database_url=test_db_url, deployment_profile="production", app_simulation_mode=False, replica_id="api-int")
    )
    with TestClient(prod_app) as client:
        assert client.get("/health/live").status_code == 200
        ready = client.get("/health/ready")
        assert ready.status_code == 200
        assert ready.json()["migration_version"] == get_expected_migration_head()

    sim_app = create_app(
        settings=Settings(_env_file=None, database_url=test_db_url, deployment_profile="test", app_simulation_mode=True, replica_id="api-sim")
    )
    with TestClient(sim_app) as client:
        assert client.get("/health/ready").status_code == 503
        initialize_simulation_clock(db_session, datetime(2026, 12, 8, 9, 0, tzinfo=timezone.utc))
        db_session.commit()
        assert client.get("/health/ready").status_code == 200

    shell1 = SchedulerShell(settings=Settings(_env_file=None, database_url=test_db_url, replica_id="scheduler-1", scheduler_lock_key=20261209))
    shell2 = SchedulerShell(settings=Settings(_env_file=None, database_url=test_db_url, replica_id="scheduler-2", scheduler_lock_key=20261209))
    try:
        assert shell1.run_tick() is True
        assert shell2.run_tick() is False
        shell1.close()
        assert shell2.run_tick() is True
    finally:
        shell1.close()
        shell2.close()


def test_writer_gate_canonical_locks_and_deadlock_40p01_retry(migrated_engine: Engine) -> None:
    SessionLocal = sessionmaker(bind=migrated_engine, class_=Session, autoflush=False, expire_on_commit=False)

    both_shared = threading.Barrier(2, timeout=5)
    release_shared = threading.Event()
    excl_acquired = threading.Event()

    def shared_writer() -> None:
        with SessionLocal() as sess:
            acquire_writer_gate_shared(sess)
            both_shared.wait()
            assert not excl_acquired.is_set()
            release_shared.wait(timeout=5)
            sess.commit()

    def exclusive_rebuilder() -> None:
        with SessionLocal() as sess:
            acquire_writer_gate_exclusive(sess)
            excl_acquired.set()
            sess.commit()

    t1 = threading.Thread(target=shared_writer)
    t2 = threading.Thread(target=shared_writer)
    t1.start()
    t2.start()
    time.sleep(0.15)
    t_excl = threading.Thread(target=exclusive_rebuilder)
    t_excl.start()
    time.sleep(0.15)
    assert not excl_acquired.is_set()
    release_shared.set()
    t1.join(timeout=5)
    t2.join(timeout=5)
    t_excl.join(timeout=5)
    assert excl_acquired.is_set()

    settings = Settings(_env_file=None, tx_retry_max_attempts=4, tx_retry_base_delay_ms=10, tx_retry_max_delay_ms=50)
    with SessionLocal() as setup_sess:
        acquire_aggregate_locks(setup_sess, [LockKey("store", "DEADLOCK-S1"), LockKey("store", "DEADLOCK-S2")])
        setup_sess.commit()

    barrier = threading.Barrier(2, timeout=5)
    attempts = {"w1": 0, "w2": 0}

    def invert_worker(name: str, first_id: str, second_id: str) -> str:
        def op(session: Session) -> str:
            attempts[name] += 1
            session.execute(
                text("SELECT 1 FROM aggregate_mutexes WHERE aggregate_type = 'store' AND aggregate_id = :id FOR UPDATE"),
                {"id": first_id},
            )
            if attempts[name] == 1:
                barrier.wait()
            session.execute(
                text("SELECT 1 FROM aggregate_mutexes WHERE aggregate_type = 'store' AND aggregate_id = :id FOR UPDATE"),
                {"id": second_id},
            )
            return "committed"

        return run_in_tx_with_retry(SessionLocal, op, settings=settings)

    with ThreadPoolExecutor(max_workers=2) as pool:
        f1 = pool.submit(invert_worker, "w1", "DEADLOCK-S1", "DEADLOCK-S2")
        f2 = pool.submit(invert_worker, "w2", "DEADLOCK-S2", "DEADLOCK-S1")
        assert f1.result(timeout=10) == "committed" and f2.result(timeout=10) == "committed"
    assert max(attempts.values()) >= 2

    def canonical_worker(keys: list[LockKey]) -> list[LockKey]:
        return run_in_tx_with_retry(
            SessionLocal,
            lambda s: (acquire_writer_gate_shared(s), acquire_aggregate_locks(s, keys))[1],
            settings=settings,
        )

    k_a = [LockKey("loyalty", "acc-z"), LockKey("sale_ref", "sale-a"), LockKey("store", "STORE-UTC")]
    k_b = list(reversed(k_a))
    with ThreadPoolExecutor(max_workers=6) as pool:
        results = [f.result(timeout=10) for f in [pool.submit(canonical_worker, k_a if i % 2 == 0 else k_b) for i in range(12)]]
    expected_order = [LockKey("sale_ref", "sale-a"), LockKey("store", "STORE-UTC"), LockKey("loyalty", "acc-z")]
    assert all(res == expected_order for res in results)
