"""Administrative endpoints for atomic shadow projection rebuilds."""

from __future__ import annotations

from fastapi import APIRouter, Request, status
from fastapi.responses import JSONResponse
from sqlalchemy.exc import SQLAlchemyError

from app.core.errors import (
    ClockConfigurationError,
    RebuildInvariantError,
    RetryExhaustedError,
)
from app.core.logging import get_logger
from app.schemas.commands import RebuildResponse
from app.services.rebuild import rebuild_projection_generation

router = APIRouter(prefix="/api/v1/admin", tags=["admin"])
logger = get_logger(__name__)


@router.post("/rebuild", response_model=RebuildResponse)
def post_admin_rebuild(request: Request) -> RebuildResponse | JSONResponse:
    """Rebuild all generation-aware projections from event_log and switch active generation atomically."""
    settings = request.app.state.settings
    session_factory = request.app.state.session_factory
    try:
        return rebuild_projection_generation(session_factory, settings=settings)
    except RebuildInvariantError as exc:
        logger.error("Rebuild aborted due to invariant violation", extra={"code": exc.code})
        return JSONResponse(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            content={"error": exc.code, "detail": str(exc)},
        )
    except (RetryExhaustedError, ClockConfigurationError):
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={"error": "SERVICE_UNAVAILABLE", "detail": "Temporary service failure during rebuild"},
        )
    except SQLAlchemyError:
        logger.exception("Database error during projection rebuild")
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={"error": "DATABASE_UNAVAILABLE", "detail": "Database transaction failed during rebuild"},
        )
