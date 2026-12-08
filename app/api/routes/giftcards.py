"""Gift-card command and query HTTP endpoints."""

from __future__ import annotations

from fastapi import APIRouter, Header, Request, status
from fastapi.responses import JSONResponse
from sqlalchemy.exc import SQLAlchemyError

from app.core.errors import (
    CardNotFoundError,
    ClockConfigurationError,
    GiftCardConflictError,
    GiftCardValidationError,
    IdempotencyKeyConflictError,
    LeaseNotFoundError,
    RetryExhaustedError,
    UnknownStoreError,
)
from app.core.logging import get_logger
from app.schemas.commands import (
    GiftCardLeaseReleaseRequest,
    GiftCardLeaseRequest,
    GiftCardLoadRequest,
    GiftCardOnlineRedeemRequest,
    GiftCardQueryResponse,
)
from app.services.giftcard_commands import (
    CommandHttpResult,
    get_giftcard_summary,
    issue_offline_lease,
    load_giftcard,
    redeem_online_giftcard,
    release_lease_by_finalization,
)

router = APIRouter(prefix="/api/v1/giftcards", tags=["giftcards"])
logger = get_logger(__name__)


def _to_json_response(result: CommandHttpResult) -> JSONResponse:
    return JSONResponse(status_code=result.status_code, content=result.body)


def _handle_command_error(exc: Exception) -> JSONResponse:
    if isinstance(exc, CardNotFoundError):
        return JSONResponse(
            status_code=status.HTTP_404_NOT_FOUND,
            content={"error": "CARD_NOT_FOUND", "detail": str(exc)},
        )
    if isinstance(exc, LeaseNotFoundError):
        return JSONResponse(
            status_code=status.HTTP_404_NOT_FOUND,
            content={"error": "LEASE_NOT_FOUND", "detail": str(exc)},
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
    if isinstance(exc, GiftCardConflictError):
        return JSONResponse(
            status_code=status.HTTP_409_CONFLICT,
            content={"error": exc.code, "detail": str(exc)},
        )
    if isinstance(exc, GiftCardValidationError):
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


@router.post("/{card_id}/load")
def post_giftcard_load(
    card_id: str,
    body: GiftCardLoadRequest,
    request: Request,
    idempotency_key: str = Header(..., alias="Idempotency-Key", min_length=1, max_length=128),
) -> JSONResponse:
    """Create or load a gift card idempotently."""
    settings = request.app.state.settings
    session_factory = request.app.state.session_factory
    try:
        res = load_giftcard(
            session_factory,
            card_id=card_id,
            request=body,
            idempotency_key=idempotency_key,
            settings=settings,
        )
        return _to_json_response(res)
    except (
        GiftCardConflictError,
        GiftCardValidationError,
        IdempotencyKeyConflictError,
        RetryExhaustedError,
        ClockConfigurationError,
    ) as exc:
        return _handle_command_error(exc)
    except SQLAlchemyError:
        logger.exception("Database error during giftcard load")
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={"error": "DATABASE_UNAVAILABLE", "detail": "Database transaction failed"},
        )


def _issue_lease_endpoint(
    card_id: str,
    body: GiftCardLeaseRequest,
    request: Request,
    idempotency_key: str,
) -> JSONResponse:
    settings = request.app.state.settings
    session_factory = request.app.state.session_factory
    try:
        res = issue_offline_lease(
            session_factory,
            card_id=card_id,
            request=body,
            idempotency_key=idempotency_key,
            settings=settings,
        )
        return _to_json_response(res)
    except (
        CardNotFoundError,
        UnknownStoreError,
        GiftCardConflictError,
        GiftCardValidationError,
        IdempotencyKeyConflictError,
        RetryExhaustedError,
        ClockConfigurationError,
    ) as exc:
        return _handle_command_error(exc)
    except SQLAlchemyError:
        logger.exception("Database error during offline lease issuance")
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={"error": "DATABASE_UNAVAILABLE", "detail": "Database transaction failed"},
        )


@router.post("/{card_id}/leases")
def post_giftcard_lease(
    card_id: str,
    body: GiftCardLeaseRequest,
    request: Request,
    idempotency_key: str = Header(..., alias="Idempotency-Key", min_length=1, max_length=128),
) -> JSONResponse:
    """Issue a terminal-bound offline allowance lease (PRD route)."""
    return _issue_lease_endpoint(card_id, body, request, idempotency_key)


@router.post("/{card_id}/allowances")
def post_giftcard_allowance(
    card_id: str,
    body: GiftCardLeaseRequest,
    request: Request,
    idempotency_key: str = Header(..., alias="Idempotency-Key", min_length=1, max_length=128),
) -> JSONResponse:
    """Issue a terminal-bound offline allowance lease (alias route)."""
    return _issue_lease_endpoint(card_id, body, request, idempotency_key)


@router.post("/{card_id}/redeem-online")
def post_giftcard_redeem_online(
    card_id: str,
    body: GiftCardOnlineRedeemRequest,
    request: Request,
    idempotency_key: str = Header(..., alias="Idempotency-Key", min_length=1, max_length=128),
) -> JSONResponse:
    """Execute exact atomic online redemption."""
    settings = request.app.state.settings
    session_factory = request.app.state.session_factory
    try:
        res = redeem_online_giftcard(
            session_factory,
            card_id=card_id,
            request=body,
            idempotency_key=idempotency_key,
            settings=settings,
        )
        return _to_json_response(res)
    except (
        CardNotFoundError,
        UnknownStoreError,
        GiftCardConflictError,
        IdempotencyKeyConflictError,
        RetryExhaustedError,
        ClockConfigurationError,
    ) as exc:
        return _handle_command_error(exc)
    except SQLAlchemyError:
        logger.exception("Database error during online giftcard redemption")
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={"error": "DATABASE_UNAVAILABLE", "detail": "Database transaction failed"},
        )


@router.post("/{card_id}/leases/{lease_id}/release")
def post_giftcard_lease_release(
    card_id: str,
    lease_id: str,
    body: GiftCardLeaseReleaseRequest,
    request: Request,
    idempotency_key: str = Header(..., alias="Idempotency-Key", min_length=1, max_length=128),
) -> JSONResponse:
    """Release an offline lease early upon valid terminal finalization."""
    settings = request.app.state.settings
    session_factory = request.app.state.session_factory
    try:
        res = release_lease_by_finalization(
            session_factory,
            card_id=card_id,
            lease_id=lease_id,
            request=body,
            idempotency_key=idempotency_key,
            settings=settings,
        )
        return _to_json_response(res)
    except (
        LeaseNotFoundError,
        UnknownStoreError,
        GiftCardConflictError,
        IdempotencyKeyConflictError,
        RetryExhaustedError,
        ClockConfigurationError,
    ) as exc:
        return _handle_command_error(exc)
    except SQLAlchemyError:
        logger.exception("Database error during lease finalization release")
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={"error": "DATABASE_UNAVAILABLE", "detail": "Database transaction failed"},
        )


@router.get("/{card_id}", response_model=GiftCardQueryResponse)
def get_giftcard(card_id: str, request: Request) -> GiftCardQueryResponse | JSONResponse:
    """Return gift-card balance, exposure policy, lease reserves, and audit history."""
    settings = request.app.state.settings
    session_factory = request.app.state.session_factory
    try:
        return get_giftcard_summary(session_factory, card_id, settings=settings)
    except CardNotFoundError as exc:
        return JSONResponse(
            status_code=status.HTTP_404_NOT_FOUND,
            content={"error": "CARD_NOT_FOUND", "detail": str(exc)},
        )
    except ClockConfigurationError as exc:
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={"error": "SERVICE_UNAVAILABLE", "detail": str(exc)},
        )
    except SQLAlchemyError:
        logger.exception("Database error during giftcard query")
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={"error": "DATABASE_UNAVAILABLE", "detail": "Database lookup failed"},
        )
