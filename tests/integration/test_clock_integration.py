"""PostgreSQL integration tests for M0.3: production & shared simulation clock."""

from __future__ import annotations

import time
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import text
from sqlalchemy.orm import Session

from app.core.clock import capture_clock_pair, verify_clock_readiness
from app.core.config import Settings
from app.core.database import create_db_engine, create_session_factory
from app.core.errors import ClockConfigurationError, ClockMonotonicityError
from harness.clock_control import (
    advance_simulation_clock,
    advance_simulation_clock_by,
    get_simulation_clock,
    initialize_simulation_clock,
)


@pytest.fixture()
def reset_simulation_clock(db_session: Session):
    """Restore the simulation_clock row to disabled after each test."""
    yield
    db_session.rollback()
    db_session.execute(
        text("UPDATE simulation_clock SET enabled = false, simulated_now = NULL WHERE id = 1")
    )
    db_session.commit()


def test_production_clock_uses_clock_timestamp_and_decision_equals_received(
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

    # Two calls inside one open transaction must advance because clock_timestamp() is used, not NOW()
    first = capture_clock_pair(db_session, settings=prod_settings)
    time.sleep(0.02)
    second = capture_clock_pair(db_session, settings=prod_settings)

    assert first.received_at == first.decision_at
    assert second.received_at == second.decision_at
    assert first.received_at.tzinfo == timezone.utc
    assert second.received_at > first.received_at


def test_simulation_mode_fails_when_clock_row_disabled(
    test_db_url: str,
    db_session: Session,
    reset_simulation_clock: None,
) -> None:
    sim_settings = Settings(
        _env_file=None,
        database_url=test_db_url,
        deployment_profile="test",
        app_simulation_mode=True,
    )
    with pytest.raises(ClockConfigurationError):
        verify_clock_readiness(db_session, settings=sim_settings)

    with pytest.raises(ClockConfigurationError):
        capture_clock_pair(db_session, settings=sim_settings)


def test_shared_simulation_clock_consistent_across_independent_replicas(
    test_db_url: str,
    db_session: Session,
    reset_simulation_clock: None,
) -> None:
    t0 = datetime(2026, 12, 8, 10, 0, 0, tzinfo=timezone.utc)
    initialize_simulation_clock(db_session, t0)
    db_session.commit()

    replica1_settings = Settings(
        _env_file=None,
        database_url=test_db_url,
        deployment_profile="simulation",
        app_simulation_mode=True,
        replica_id="api1",
    )
    replica2_settings = Settings(
        _env_file=None,
        database_url=test_db_url,
        deployment_profile="simulation",
        app_simulation_mode=True,
        replica_id="api2",
    )

    engine1 = create_db_engine(replica1_settings)
    engine2 = create_db_engine(replica2_settings)
    try:
        sf1 = create_session_factory(engine1)
        sf2 = create_session_factory(engine2)

        with sf1() as s1, sf2() as s2:
            verify_clock_readiness(s1, settings=replica1_settings)
            verify_clock_readiness(s2, settings=replica2_settings)
            pair1 = capture_clock_pair(s1, settings=replica1_settings)
            pair2 = capture_clock_pair(s2, settings=replica2_settings)

            assert pair1.decision_at == t0
            assert pair2.decision_at == t0
            # received_at remains real PostgreSQL wall clock (far from simulated t0 or distinct)
            assert pair1.received_at != pair1.decision_at
            assert pair2.received_at >= pair1.received_at

        # Advance simulation clock by 48 hours and verify both replicas observe it
        t1 = advance_simulation_clock_by(db_session, timedelta(hours=48))
        db_session.commit()
        assert t1 == t0 + timedelta(hours=48)

        with sf1() as s1, sf2() as s2:
            assert capture_clock_pair(s1, settings=replica1_settings).decision_at == t1
            assert capture_clock_pair(s2, settings=replica2_settings).decision_at == t1

        # Advance to exact timestamp (+1s)
        t2 = t1 + timedelta(seconds=1)
        advance_simulation_clock(db_session, t2)
        db_session.commit()

        with sf1() as s1, sf2() as s2:
            assert capture_clock_pair(s1, settings=replica1_settings).decision_at == t2
            assert capture_clock_pair(s2, settings=replica2_settings).decision_at == t2
    finally:
        engine1.dispose()
        engine2.dispose()


def test_backward_simulation_clock_movement_is_rejected(
    db_session: Session,
    reset_simulation_clock: None,
) -> None:
    t0 = datetime(2026, 12, 8, 12, 0, 0, tzinfo=timezone.utc)
    initialize_simulation_clock(db_session, t0)
    db_session.commit()

    # Equal timestamp is allowed (monotonic >=)
    assert advance_simulation_clock(db_session, t0) == t0
    db_session.commit()

    earlier = t0 - timedelta(seconds=1)
    with pytest.raises(ClockMonotonicityError, match="Backward"):
        advance_simulation_clock(db_session, earlier)
    db_session.rollback()

    with pytest.raises(ClockMonotonicityError, match="(?i)backward"):
        initialize_simulation_clock(db_session, earlier)
    db_session.rollback()

    with pytest.raises(ClockMonotonicityError, match="Backward"):
        advance_simulation_clock_by(db_session, timedelta(seconds=-5))
    db_session.rollback()

    enabled, current = get_simulation_clock(db_session)
    assert enabled is True
    assert current == t0
