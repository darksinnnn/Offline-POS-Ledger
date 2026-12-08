"""Liveness and readiness health check endpoints."""

from __future__ import annotations

from functools import lru_cache
from pathlib import Path

from alembic.config import Config
from alembic.script import ScriptDirectory
from fastapi import APIRouter, Request, status
from fastapi.responses import JSONResponse
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from app.core.clock import verify_clock_readiness
from app.core.database import check_database_connection
from app.core.errors import ClockConfigurationError
from app.core.logging import get_logger

router = APIRouter(tags=["health"])
logger = get_logger(__name__)


@lru_cache(maxsize=1)
def get_expected_migration_head() -> str | None:
    """Return the single expected Alembic head revision from migrations/."""
    root = Path(__file__).resolve().parents[3]
    alembic_ini = root / "alembic.ini"
    if alembic_ini.exists():
        cfg = Config(str(alembic_ini))
        cfg.set_main_option("script_location", str(root / "migrations"))
    else:
        cfg = Config()
        cfg.set_main_option("script_location", str(root / "migrations"))
    script = ScriptDirectory.from_config(cfg)
    return script.get_current_head()


@router.get("/health/live")
def health_live(request: Request) -> dict[str, str]:
    """Process liveness probe; does not depend on PostgreSQL."""
    settings = request.app.state.settings
    return {
        "status": "live",
        "replica_id": settings.replica_id,
    }


@router.get("/health/ready")
def health_ready(request: Request) -> JSONResponse:
    """Readiness probe verifying PostgreSQL connectivity, migration head, and clock state."""
    settings = request.app.state.settings
    session_factory = request.app.state.session_factory
    expected_head = get_expected_migration_head()

    session = session_factory()
    try:
        check_database_connection(session)
        current_version = session.execute(
            text("SELECT version_num FROM alembic_version")
        ).scalar_one_or_none()
        if expected_head is not None and current_version != expected_head:
            logger.warning(
                "Readiness check failed: migration mismatch",
                extra={"current_version": current_version, "expected_head": expected_head},
            )
            return JSONResponse(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                content={
                    "status": "not_ready",
                    "replica_id": settings.replica_id,
                    "reason": "MIGRATION_NOT_READY",
                },
            )

        verify_clock_readiness(session, settings=settings)
        return JSONResponse(
            status_code=status.HTTP_200_OK,
            content={
                "status": "ready",
                "replica_id": settings.replica_id,
                "database": "ok",
                "migration_version": current_version,
            },
        )
    except ClockConfigurationError as exc:
        logger.warning("Readiness check failed: clock configuration error", extra={"reason": str(exc)})
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={
                "status": "not_ready",
                "replica_id": settings.replica_id,
                "reason": "CLOCK_NOT_READY",
            },
        )
    except SQLAlchemyError:
        logger.exception("Readiness check failed: database error")
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={
                "status": "not_ready",
                "replica_id": settings.replica_id,
                "reason": "DATABASE_UNAVAILABLE",
            },
        )
    finally:
        session.close()
