"""Application configuration and startup profile validation."""

from functools import lru_cache
from typing import Literal

from pydantic import Field, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Typed, validated runtime settings sourced from environment variables."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    app_name: str = "Offline POS Ledger"
    app_env: Literal["development", "test", "production"] = "development"
    deployment_profile: Literal["development", "test", "simulation", "production"] = "production"
    app_simulation_mode: bool = False

    database_url: str = "postgresql+psycopg://postgres:postgres@localhost:5432/pos_ledger"
    db_pool_size: int = Field(default=10, ge=1, le=100)
    db_max_overflow: int = Field(default=5, ge=0, le=100)
    db_pool_timeout_seconds: int = Field(default=30, ge=1, le=300)

    batch_max_size: int = Field(default=500, ge=1, le=500)
    tx_retry_max_attempts: int = Field(default=3, ge=1, le=10)
    tx_retry_base_delay_ms: int = Field(default=25, ge=1, le=5000)
    tx_retry_max_delay_ms: int = Field(default=250, ge=1, le=10000)
    future_clock_skew_tolerance_seconds: int = Field(default=60, ge=0, le=3600)

    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = "INFO"
    replica_id: str = Field(default="api", min_length=1, max_length=64)
    scheduler_lock_key: int = Field(default=20261208, ge=1)
    scheduler_poll_interval_seconds: float = Field(default=15.0, gt=0.0, le=3600.0)

    @field_validator("database_url")
    @classmethod
    def validate_database_url(cls, value: str) -> str:
        """Enforce synchronous PostgreSQL via psycopg 3."""
        if not value.startswith("postgresql+psycopg://"):
            raise ValueError(
                "DATABASE_URL must use synchronous psycopg 3 ('postgresql+psycopg://...')"
            )
        return value

    @model_validator(mode="after")
    def validate_cross_field_invariants(self) -> "Settings":
        """Enforce simulation profile restriction and retry bound ordering."""
        if self.app_simulation_mode and self.deployment_profile not in {"test", "simulation"}:
            raise ValueError(
                "APP_SIMULATION_MODE=true is forbidden outside an explicit 'test' or 'simulation' deployment_profile"
            )
        if self.tx_retry_max_delay_ms < self.tx_retry_base_delay_ms:
            raise ValueError("tx_retry_max_delay_ms must be >= tx_retry_base_delay_ms")
        return self


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return cached application settings."""
    return Settings()
