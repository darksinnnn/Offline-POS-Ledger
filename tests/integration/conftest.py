"""PostgreSQL fixtures for M0.2 and M0.3 integration tests."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Iterator

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import Engine, create_engine, make_url, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session, sessionmaker

from app.db.models import Store

DEFAULT_TEST_DB_URL = "postgresql+psycopg://postgres:postgres@localhost:5433/pos_ledger_test"


def get_test_database_url() -> str:
    return os.environ.get("TEST_DATABASE_URL", DEFAULT_TEST_DB_URL)


def build_alembic_config(database_url: str) -> Config:
    root = Path(__file__).resolve().parents[2]
    cfg = Config(str(root / "alembic.ini"))
    cfg.set_main_option("script_location", str(root / "migrations"))
    cfg.set_main_option("sqlalchemy.url", database_url)
    return cfg


@pytest.fixture(scope="session")
def test_db_url() -> str:
    return get_test_database_url()


@pytest.fixture(scope="session")
def migrated_engine(test_db_url: str) -> Iterator[Engine]:
    db_name = make_url(test_db_url).database or ""
    if not db_name.endswith("_test") and os.environ.get("ALLOW_DESTRUCTIVE_TEST_DB", "").lower() != "true":
        raise RuntimeError(
            f"Refusing to run destructive Alembic downgrade base against non-test database '{db_name}'. "
            "Use a dedicated '*_test' database (default: pos_ledger_test) or set ALLOW_DESTRUCTIVE_TEST_DB=true."
        )

    engine = create_engine(test_db_url, pool_pre_ping=True, future=True)
    # Verify real PostgreSQL is reachable; fail loudly if unavailable
    with engine.connect() as conn:
        conn.execute(text("SELECT 1"))

    alembic_cfg = build_alembic_config(test_db_url)
    command.downgrade(alembic_cfg, "base")
    command.upgrade(alembic_cfg, "head")
    try:
        yield engine
    finally:
        engine.dispose()


@pytest.fixture()
def db_session(migrated_engine: Engine) -> Iterator[Session]:
    SessionLocal = sessionmaker(
        bind=migrated_engine,
        class_=Session,
        autoflush=False,
        expire_on_commit=False,
    )
    session = SessionLocal()
    try:
        yield session
    finally:
        session.rollback()
        session.close()


TEST_STORES = [
    {"store_id": "STORE-UTC", "timezone": "UTC", "cutoff_minute": 120, "enabled": True},
    {"store_id": "STORE-NYC", "timezone": "America/New_York", "cutoff_minute": 120, "enabled": True},
    {"store_id": "STORE-BLR", "timezone": "Asia/Kolkata", "cutoff_minute": 120, "enabled": True},
]


@pytest.fixture()
def seeded_stores(db_session: Session) -> Iterator[list[Store]]:
    """Seed test stores (UTC and non-UTC IANA timezones) for integration tests."""
    stmt = pg_insert(Store).values(TEST_STORES).on_conflict_do_nothing(index_elements=["store_id"])
    db_session.execute(stmt)
    db_session.commit()
    try:
        yield list(db_session.query(Store).order_by(Store.store_id).all())
    finally:
        db_session.rollback()
        store_ids = [item["store_id"] for item in TEST_STORES]
        try:
            db_session.query(Store).filter(Store.store_id.in_(store_ids)).delete(
                synchronize_session=False
            )
            db_session.commit()
        except IntegrityError:
            # Immutable event_log rows with ondelete=RESTRICT intentionally prevent deleting referenced stores
            db_session.rollback()
