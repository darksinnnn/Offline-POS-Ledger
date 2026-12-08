"""Loyalty command services (opening balance, online burn) and query projection reader."""

from __future__ import annotations

import uuid
from typing import Any

from sqlalchemy import select, text
from sqlalchemy.orm import Session, sessionmaker

from app.core.clock import capture_clock_pair
from app.core.config import Settings, get_settings
from app.core.errors import AccountNotFoundError, LoyaltyConflictError
from app.db.models import LoyaltyAccount, LoyaltyAudit, LoyaltyComponent
from app.domain.loyalty import (
    ONLINE_CENTRAL_COMPONENT_STORE_ID,
    validate_online_loyalty_burn,
)
from app.projections.loyalty_writer import (
    apply_loyalty_event,
    apply_loyalty_opening_balance_event,
)
from app.schemas.commands import (
    LoyaltyAuditOut,
    LoyaltyOnlineBurnRequest,
    LoyaltyOnlineBurnResponse,
    LoyaltyOpeningBalanceRequest,
    LoyaltyOpeningBalanceResponse,
    LoyaltyQueryResponse,
    LoyaltyStoreComponentOut,
)
from app.schemas.common import EventType, OutcomeStatus
from app.services.command_helpers import (
    CommandHttpResult,
    append_central_event,
    run_idempotent_command,
)
from app.services.lock_manager import LockKey, acquire_aggregate_locks


def set_loyalty_opening_balance(
    session_factory: sessionmaker[Session],
    *,
    account_id: str,
    request: LoyaltyOpeningBalanceRequest,
    idempotency_key: str,
    settings: Settings | None = None,
) -> CommandHttpResult:
    """Initialize a loyalty account opening balance exactly once under idempotency + loyalty lock."""
    resolved = settings or get_settings()
    req_canonical = {
        "account_id": account_id,
        "points": request.points,
    }

    def _op(session: Session) -> tuple[int, uuid.UUID | None, dict[str, Any]]:
        acquire_aggregate_locks(session, [LockKey("loyalty", account_id)])
        clock_pair = capture_clock_pair(session, settings=resolved)
        active_gen = session.execute(
            text("SELECT active_generation_id FROM projection_control WHERE id = 1")
        ).scalar_one()

        existing = session.execute(
            select(LoyaltyAccount).where(
                LoyaltyAccount.generation_id == active_gen,
                LoyaltyAccount.account_id == account_id,
            )
        ).scalar_one_or_none()
        if existing is not None and existing.has_opening_balance:
            raise LoyaltyConflictError(
                "OPENING_BALANCE_ALREADY_SET",
                f"Opening balance for loyalty account '{account_id}' has already been set",
            )

        event_id = uuid.uuid4()
        payload = {
            "account_id": account_id,
            "points": request.points,
        }
        log_row = append_central_event(
            session,
            event_id=event_id,
            event_type=EventType.LOYALTY_OPENING_BALANCE,
            store_id=None,
            terminal_id=None,
            received_at=clock_pair.received_at,
            decision_at=clock_pair.decision_at,
            payload=payload,
        )
        apply_loyalty_opening_balance_event(
            session,
            generation_id=active_gen,
            event_row=log_row,
        )
        account = session.execute(
            select(LoyaltyAccount).where(
                LoyaltyAccount.generation_id == active_gen,
                LoyaltyAccount.account_id == account_id,
            )
        ).scalar_one()
        resp = LoyaltyOpeningBalanceResponse(
            account_id=account.account_id,
            event_id=event_id,
            opening_balance_points=account.opening_balance_points,
            total_earned_points=account.total_earned_points,
            total_burned_points=account.total_burned_points,
            current_balance_points=account.current_balance_points,
            status=account.status,
            debt_points=account.debt_points,
        )
        return 201, event_id, resp.model_dump(mode="json")

    return run_idempotent_command(
        session_factory,
        scope=f"loyalty_opening_balance:{account_id}",
        idempotency_key=idempotency_key,
        request_payload=req_canonical,
        settings=resolved,
        fn=_op,
    )


def redeem_online_loyalty(
    session_factory: sessionmaker[Session],
    *,
    account_id: str,
    request: LoyaltyOnlineBurnRequest,
    idempotency_key: str,
    settings: Settings | None = None,
) -> CommandHttpResult:
    """Synchronously burn loyalty points online under canonical lock order."""
    resolved = settings or get_settings()
    req_canonical = {
        "account_id": account_id,
        "points": request.points,
        "store_id": request.store_id,
        "terminal_id": request.terminal_id,
    }

    def _op(session: Session) -> tuple[int, uuid.UUID | None, dict[str, Any]]:
        locks: list[LockKey] = []
        if request.store_id is not None:
            locks.append(LockKey("store", request.store_id))
        locks.append(LockKey("loyalty", account_id))
        acquire_aggregate_locks(session, locks)

        clock_pair = capture_clock_pair(session, settings=resolved)
        active_gen = session.execute(
            text("SELECT active_generation_id FROM projection_control WHERE id = 1")
        ).scalar_one()

        account = session.execute(
            select(LoyaltyAccount).where(
                LoyaltyAccount.generation_id == active_gen,
                LoyaltyAccount.account_id == account_id,
            )
        ).scalar_one_or_none()
        if account is None:
            raise AccountNotFoundError(f"Loyalty account '{account_id}' not found")

        ok, reason = validate_online_loyalty_burn(account.current_balance_points, request.points)
        if not ok:
            assert reason is not None
            raise LoyaltyConflictError(
                reason,
                f"Online loyalty burn rejected ({reason}): current_balance={account.current_balance_points}, requested={request.points}",
            )

        event_id = uuid.uuid4()
        payload = {
            "account_id": account_id,
            "points": request.points,
            "mode": "online",
        }
        log_row = append_central_event(
            session,
            event_id=event_id,
            event_type=EventType.LOYALTY_BURN,
            store_id=request.store_id,
            terminal_id=request.terminal_id,
            received_at=clock_pair.received_at,
            decision_at=clock_pair.decision_at,
            payload=payload,
        )
        status_out, reason_out, _ = apply_loyalty_event(
            session,
            generation_id=active_gen,
            event_row=log_row,
        )
        if status_out != OutcomeStatus.ACCEPTED:
            raise LoyaltyConflictError(reason_out or "ONLINE_BURN_REJECTED", "Online loyalty burn rejected")

        session.refresh(account)
        resp = LoyaltyOnlineBurnResponse(
            account_id=account.account_id,
            event_id=event_id,
            points=request.points,
            store_id=request.store_id or ONLINE_CENTRAL_COMPONENT_STORE_ID,
            total_earned_points=account.total_earned_points,
            total_burned_points=account.total_burned_points,
            current_balance_points=account.current_balance_points,
            status=account.status,
            debt_points=account.debt_points,
        )
        return 200, event_id, resp.model_dump(mode="json")

    return run_idempotent_command(
        session_factory,
        scope=f"loyalty_burn_online:{account_id}",
        idempotency_key=idempotency_key,
        request_payload=req_canonical,
        settings=resolved,
        fn=_op,
    )


def get_loyalty_summary(
    session_factory: sessionmaker[Session],
    account_id: str,
    settings: Settings | None = None,
) -> LoyaltyQueryResponse:
    """Read loyalty balance, per-store PN components, negative flag, and audit in one snapshot."""
    _ = settings or get_settings()
    with session_factory() as session:
        session.connection(execution_options={"isolation_level": "REPEATABLE READ"})
        active_gen = session.execute(
            text("SELECT active_generation_id FROM projection_control WHERE id = 1")
        ).scalar_one()

        account = session.execute(
            select(LoyaltyAccount).where(
                LoyaltyAccount.generation_id == active_gen,
                LoyaltyAccount.account_id == account_id,
            )
        ).scalar_one_or_none()
        if account is None:
            raise AccountNotFoundError(f"Loyalty account '{account_id}' not found")

        components = session.execute(
            select(LoyaltyComponent)
            .where(
                LoyaltyComponent.generation_id == active_gen,
                LoyaltyComponent.account_id == account_id,
            )
            .order_by(LoyaltyComponent.store_id.asc())
        ).scalars().all()

        audits = session.execute(
            select(LoyaltyAudit)
            .where(
                LoyaltyAudit.generation_id == active_gen,
                LoyaltyAudit.account_id == account_id,
            )
            .order_by(LoyaltyAudit.audit_id.asc())
        ).scalars().all()

        return LoyaltyQueryResponse(
            account_id=account.account_id,
            generation_id=active_gen,
            opening_balance_points=account.opening_balance_points,
            has_opening_balance=account.has_opening_balance,
            total_earned_points=account.total_earned_points,
            total_burned_points=account.total_burned_points,
            current_balance_points=account.current_balance_points,
            status=account.status,
            is_negative_balance=(account.status == "NEGATIVE_BALANCE"),
            debt_points=account.debt_points,
            store_components=[
                LoyaltyStoreComponentOut(
                    store_id=comp.store_id,
                    earned_points=comp.earned_points,
                    burned_points=comp.burned_points,
                )
                for comp in components
            ],
            audit_history=[
                LoyaltyAuditOut(
                    audit_id=a.audit_id,
                    event_id=a.event_id,
                    audit_type=a.audit_type,
                    points=a.points,
                    balance_after_points=a.balance_after_points,
                    debt_after_points=a.debt_after_points,
                    store_id=a.store_id,
                    terminal_id=a.terminal_id,
                    reason_code=a.reason_code,
                    created_at=a.created_at,
                )
                for a in audits
            ],
        )
