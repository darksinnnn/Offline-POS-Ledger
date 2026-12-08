"""PostgreSQL fixtures for M0.2 and M0.3 integration tests."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Iterator

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import Engine, create_engine, text
from sqlalchemy.orm import Session, sessionmaker

DEFAULT_TEST_DB_URL = "postgresql+psycopg://postgres:postgres@localhost:5433/pos_ledger"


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
