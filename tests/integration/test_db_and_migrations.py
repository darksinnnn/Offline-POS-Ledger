"""PostgreSQL integration tests for M0.2: SQLAlchemy + psycopg 3 and Alembic migrations."""

from __future__ import annotations

import pytest
from alembic import command
from sqlalchemy import Engine, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.core.config import Settings
from app.core.database import check_database_connection, create_db_engine, create_session_factory, session_scope
from app.db.models import SimulationClock, Store
from tests.integration.conftest import build_alembic_config


def test_sync_sqlalchemy_psycopg3_connection_and_session_scope(test_db_url: str) -> None:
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


def test_alembic_downgrade_and_upgrade_cycle(test_db_url: str, migrated_engine: Engine) -> None:
    cfg = build_alembic_config(test_db_url)
    command.downgrade(cfg, "base")
    with migrated_engine.connect() as conn:
        tables = conn.execute(
            text(
                "SELECT tablename FROM pg_tables WHERE schemaname = 'public' "
                "AND tablename IN ('stores', 'simulation_clock')"
            )
        ).fetchall()
        assert tables == []

    command.upgrade(cfg, "head")
    with migrated_engine.connect() as conn:
        tables = {
            row[0]
            for row in conn.execute(
                text(
                    "SELECT tablename FROM pg_tables WHERE schemaname = 'public' "
                    "AND tablename IN ('stores', 'simulation_clock')"
                )
            ).fetchall()
        }
        assert tables == {"stores", "simulation_clock"}


def test_fresh_migration_does_not_seed_test_stores(
    test_db_url: str,
    migrated_engine: Engine,
    db_session: Session,
) -> None:
    cfg = build_alembic_config(test_db_url)
    command.downgrade(cfg, "base")
    command.upgrade(cfg, "head")
    db_session.expire_all()
    stores = db_session.execute(select(Store)).scalars().all()
    assert stores == []


def test_seeded_stores_fixture_includes_utc_and_non_utc(
    db_session: Session,
    seeded_stores: list[Store],
) -> None:
    stores = {store.store_id: store for store in seeded_stores}
    assert "STORE-UTC" in stores
    assert stores["STORE-UTC"].timezone == "UTC"
    assert stores["STORE-UTC"].cutoff_minute == 120
    assert stores["STORE-UTC"].enabled is True

    non_utc = [s for s in stores.values() if s.timezone != "UTC"]
    assert len(non_utc) >= 1


def test_seeded_simulation_clock_is_disabled_singleton_and_constraints_enforced(
    db_session: Session,
) -> None:
    clock = db_session.execute(select(SimulationClock).where(SimulationClock.id == 1)).scalar_one()
    assert clock.enabled is False
    assert clock.simulated_now is None

    # Cannot insert a second row with id=2
    db_session.add(SimulationClock(id=2, enabled=False, simulated_now=None))
    with pytest.raises(IntegrityError):
        db_session.flush()
    db_session.rollback()

    # Cannot enable simulation_clock with NULL simulated_now
    with pytest.raises(IntegrityError):
        db_session.execute(
            text("UPDATE simulation_clock SET enabled = true, simulated_now = NULL WHERE id = 1")
        )
    db_session.rollback()

    # Cannot insert store with invalid cutoff_minute
    db_session.add(Store(store_id="BAD-STORE", timezone="UTC", cutoff_minute=1440, enabled=True))
    with pytest.raises(IntegrityError):
        db_session.flush()
    db_session.rollback()
