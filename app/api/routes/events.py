"""Batch event ingestion and event status API endpoints."""

from __future__ import annotations

from uuid import UUID

from fastapi import APIRouter, Request, status
from fastapi.responses import JSONResponse
from sqlalchemy.exc import SQLAlchemyError

from app.core.errors import (
    BatchTooLargeError,
    ClockConfigurationError,
    EventIdReuseError,
    RetryExhaustedError,
    UnknownStoreError,
)
from app.core.logging import get_logger
from app.schemas.common import BatchIngestResponse, EventStatusResponse
from app.schemas.events import BatchIngestRequest
from app.services.event_ingestion import get_event_status, ingest_batch

router = APIRouter(prefix="/api/v1/events", tags=["events"])
logger = get_logger(__name__)


@router.post("/batch", response_model=BatchIngestResponse)
def post_events_batch(
    payload: BatchIngestRequest,
    request: Request,
) -> BatchIngestResponse | JSONResponse:
    """Ingest up to 500 terminal events atomically."""
    settings = request.app.state.settings
    session_factory = request.app.state.session_factory

    try:
        return ingest_batch(session_factory, payload.events, settings=settings)
    except BatchTooLargeError as exc:
        return JSONResponse(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            content={"error": "BATCH_TOO_LARGE", "detail": str(exc)},
        )
    except UnknownStoreError as exc:
        return JSONResponse(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            content={"error": "UNKNOWN_STORE", "detail": str(exc)},
        )
    except EventIdReuseError as exc:
        return JSONResponse(
            status_code=status.HTTP_409_CONFLICT,
            content={"error": "EVENT_ID_REUSE", "detail": str(exc)},
        )
    except (RetryExhaustedError, ClockConfigurationError) as exc:
        logger.warning("Batch failed due to retry exhaustion or clock config", extra={"detail": str(exc)})
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={"error": "SERVICE_UNAVAILABLE", "detail": "Temporary transaction failure"},
        )
    except SQLAlchemyError:
        logger.exception("Unexpected database error during batch ingestion")
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={"error": "DATABASE_UNAVAILABLE", "detail": "Database transaction failed"},
        )


@router.get("/{event_id}", response_model=EventStatusResponse)
def get_event_by_id(
    event_id: UUID,
    request: Request,
) -> EventStatusResponse | JSONResponse:
    """Return current derived processing outcome for a journaled event."""
    session_factory = request.app.state.session_factory
    try:
        result = get_event_status(session_factory, event_id)
    except SQLAlchemyError:
        logger.exception("Unexpected database error during event status lookup")
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={"error": "DATABASE_UNAVAILABLE", "detail": "Database lookup failed"},
        )

    if result is None:
        return JSONResponse(
            status_code=status.HTTP_404_NOT_FOUND,
            content={"error": "EVENT_NOT_FOUND", "detail": f"Event {event_id} not found"},
        )
    return result
