"""Loyalty command and query HTTP endpoints."""

from __future__ import annotations

from fastapi import APIRouter, Header, Request, status
from fastapi.responses import JSONResponse
from sqlalchemy.exc import SQLAlchemyError

from app.core.errors import (
    AccountNotFoundError,
    ClockConfigurationError,
    IdempotencyKeyConflictError,
    LoyaltyConflictError,
    LoyaltyValidationError,
    RetryExhaustedError,
    UnknownStoreError,
)
from app.core.logging import get_logger
from app.schemas.commands import (
    LoyaltyOnlineBurnRequest,
    LoyaltyOpeningBalanceRequest,
    LoyaltyQueryResponse,
)
from app.services.command_helpers import CommandHttpResult
from app.services.loyalty_commands import (
    get_loyalty_summary,
    redeem_online_loyalty,
    set_loyalty_opening_balance,
)

router = APIRouter(prefix="/api/v1/loyalty", tags=["loyalty"])
logger = get_logger(__name__)


def _to_json_response(result: CommandHttpResult) -> JSONResponse:
    return JSONResponse(status_code=result.status_code, content=result.body)


def _handle_loyalty_error(exc: Exception) -> JSONResponse:
    if isinstance(exc, AccountNotFoundError):
        return JSONResponse(
            status_code=status.HTTP_404_NOT_FOUND,
            content={"error": "ACCOUNT_NOT_FOUND", "detail": str(exc)},
        )
    if isinstance(exc, UnknownStoreError):
        return JSONResponse(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            content={"error": "UNKNOWN_STORE", "detail": str(exc)},
        )
    if isinstance(exc, IdempotencyKeyConflictError):
        return JSONResponse(
            status_code=status.HTTP_409_CONFLICT,
            content={"error": "IDEMPOTENCY_KEY_REUSE", "detail": str(exc)},
        )
    if isinstance(exc, LoyaltyConflictError):
        return JSONResponse(
            status_code=status.HTTP_409_CONFLICT,
            content={"error": exc.code, "detail": str(exc)},
        )
    if isinstance(exc, LoyaltyValidationError):
        return JSONResponse(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            content={"error": exc.code, "detail": str(exc)},
        )
    if isinstance(exc, (RetryExhaustedError, ClockConfigurationError)):
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={"error": "SERVICE_UNAVAILABLE", "detail": "Temporary service failure"},
        )
    raise exc


@router.post("/{account_id}/opening-balance")
def post_loyalty_opening_balance(
    account_id: str,
    body: LoyaltyOpeningBalanceRequest,
    request: Request,
    idempotency_key: str = Header(..., alias="Idempotency-Key", min_length=1, max_length=128),
) -> JSONResponse:
    """Initialize opening balance for a loyalty account exactly once."""
    settings = request.app.state.settings
    session_factory = request.app.state.session_factory
    try:
        res = set_loyalty_opening_balance(
            session_factory,
            account_id=account_id,
            request=body,
            idempotency_key=idempotency_key,
            settings=settings,
        )
        return _to_json_response(res)
    except (
        LoyaltyConflictError,
        LoyaltyValidationError,
        IdempotencyKeyConflictError,
        RetryExhaustedError,
        ClockConfigurationError,
    ) as exc:
        return _handle_loyalty_error(exc)
    except SQLAlchemyError:
        logger.exception("Database error during loyalty opening balance")
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={"error": "DATABASE_UNAVAILABLE", "detail": "Database transaction failed"},
        )


@router.post("/{account_id}/burn-online")
def post_loyalty_burn_online(
    account_id: str,
    body: LoyaltyOnlineBurnRequest,
    request: Request,
    idempotency_key: str = Header(..., alias="Idempotency-Key", min_length=1, max_length=128),
) -> JSONResponse:
    """Synchronously burn points against the live account balance."""
    settings = request.app.state.settings
    session_factory = request.app.state.session_factory
    try:
        res = redeem_online_loyalty(
            session_factory,
            account_id=account_id,
            request=body,
            idempotency_key=idempotency_key,
            settings=settings,
        )
        return _to_json_response(res)
    except (
        AccountNotFoundError,
        UnknownStoreError,
        LoyaltyConflictError,
        LoyaltyValidationError,
        IdempotencyKeyConflictError,
        RetryExhaustedError,
        ClockConfigurationError,
    ) as exc:
        return _handle_loyalty_error(exc)
    except SQLAlchemyError:
        logger.exception("Database error during online loyalty burn")
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={"error": "DATABASE_UNAVAILABLE", "detail": "Database transaction failed"},
        )


@router.get("/{account_id}", response_model=LoyaltyQueryResponse)
def get_loyalty_account(
    account_id: str,
    request: Request,
) -> LoyaltyQueryResponse | JSONResponse:
    """Return PN-counter components, balance, negative status, and audit history."""
    settings = request.app.state.settings
    session_factory = request.app.state.session_factory
    try:
        return get_loyalty_summary(session_factory, account_id, settings=settings)
    except AccountNotFoundError as exc:
        return _handle_loyalty_error(exc)
    except SQLAlchemyError:
        logger.exception("Database error querying loyalty account")
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={"error": "DATABASE_UNAVAILABLE", "detail": "Database transaction failed"},
        )
