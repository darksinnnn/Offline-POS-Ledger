"""Store day-close and store-day financial totals endpoints."""

from __future__ import annotations

from datetime import date

from fastapi import APIRouter, Query, Request, status
from fastapi.responses import JSONResponse
from sqlalchemy.exc import SQLAlchemyError

from app.core.errors import (
    ClockConfigurationError,
    DayCloseTooEarlyError,
    RetryExhaustedError,
    UnknownStoreError,
)
from app.core.logging import get_logger
from app.schemas.commands import DayCloseRequest, DayCloseResponse, StoreDayTotalsResponse
from app.services.day_close import close_store_day, get_store_day_totals

router = APIRouter(prefix="/api/v1/stores", tags=["stores"])
logger = get_logger(__name__)


@router.post("/{store_id}/day-close", response_model=DayCloseResponse)
def post_store_day_close(
    store_id: str,
    body: DayCloseRequest,
    request: Request,
) -> DayCloseResponse | JSONResponse:
    """Close a store business day idempotently under canonical store locking."""
    settings = request.app.state.settings
    session_factory = request.app.state.session_factory
    try:
        return close_store_day(
            session_factory,
            store_id=store_id,
            business_date=body.business_date,
            settings=settings,
        )
    except UnknownStoreError as exc:
        return JSONResponse(
            status_code=status.HTTP_404_NOT_FOUND,
            content={"error": "STORE_NOT_FOUND", "detail": str(exc)},
        )
    except DayCloseTooEarlyError as exc:
        return JSONResponse(
            status_code=status.HTTP_409_CONFLICT,
            content={"error": "DAY_CLOSE_TOO_EARLY", "detail": str(exc)},
        )
    except (RetryExhaustedError, ClockConfigurationError) as exc:
        logger.warning("Day close failed due to contention or clock state", extra={"detail": str(exc)})
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={"error": "SERVICE_UNAVAILABLE", "detail": "Temporary transaction failure"},
        )
    except SQLAlchemyError:
        logger.exception("Unexpected database error during store day close")
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={"error": "DATABASE_UNAVAILABLE", "detail": "Database transaction failed"},
        )


@router.get("/{store_id}/totals", response_model=StoreDayTotalsResponse)
def get_store_totals(
    store_id: str,
    request: Request,
    business_date: date = Query(...),
) -> StoreDayTotalsResponse | JSONResponse:
    """Return store-day totals and linked adjustment details from one consistent snapshot."""
    session_factory = request.app.state.session_factory
    try:
        return get_store_day_totals(session_factory, store_id=store_id, business_date=business_date)
    except UnknownStoreError as exc:
        return JSONResponse(
            status_code=status.HTTP_404_NOT_FOUND,
            content={"error": "STORE_NOT_FOUND", "detail": str(exc)},
        )
    except SQLAlchemyError:
        logger.exception("Unexpected database error during store totals lookup")
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={"error": "DATABASE_UNAVAILABLE", "detail": "Database lookup failed"},
        )
