"""Unit tests for M0.1 configuration and profile guards."""

from pathlib import Path

import pytest
from pydantic import ValidationError

from app.core.config import Settings, get_settings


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
        Settings(
            _env_file=None,
            deployment_profile=profile,  # type: ignore[arg-type]
            app_simulation_mode=True,
        )


@pytest.mark.parametrize("profile", ["test", "simulation"])
def test_simulation_mode_allowed_in_explicit_test_or_simulation_profile(profile: str) -> None:
    settings = Settings(
        _env_file=None,
        deployment_profile=profile,  # type: ignore[arg-type]
        app_simulation_mode=True,
    )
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


def test_retry_delay_bounds_validated() -> None:
    with pytest.raises(ValidationError, match="tx_retry_max_delay_ms"):
        Settings(_env_file=None, tx_retry_base_delay_ms=200, tx_retry_max_delay_ms=100)


def test_batch_max_size_bounded() -> None:
    with pytest.raises(ValidationError):
        Settings(_env_file=None, batch_max_size=501)
    with pytest.raises(ValidationError):
        Settings(_env_file=None, batch_max_size=0)


def test_env_example_parses_cleanly() -> None:
    env_example = Path(__file__).resolve().parents[2] / ".env.example"
    assert env_example.exists()
    settings = Settings(_env_file=env_example)
    assert settings.app_simulation_mode is False
    assert settings.deployment_profile == "development"
    assert settings.batch_max_size == 500


def test_get_settings_reads_env_and_caches(monkeypatch: pytest.MonkeyPatch) -> None:
    get_settings.cache_clear()
    monkeypatch.setenv("BATCH_MAX_SIZE", "250")
    monkeypatch.setenv("DEPLOYMENT_PROFILE", "test")
    monkeypatch.setenv("APP_SIMULATION_MODE", "true")
    try:
        settings = get_settings()
        assert settings.batch_max_size == 250
        assert settings.app_simulation_mode is True
    finally:
        get_settings.cache_clear()
