"""Deterministic generation-aware PN-counter projection writer for loyalty."""

from __future__ import annotations

from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.db.models import EventLog, EventOutcome, LoyaltyAccount, LoyaltyAudit, LoyaltyComponent
from app.domain.loyalty import (
    ONLINE_CENTRAL_COMPONENT_STORE_ID,
    compute_loyalty_status,
    validate_online_loyalty_burn,
)
from app.schemas.common import EventType, OutcomeStatus


def _set_loyalty_outcome(
    session: Session,
    *,
    generation_id: int,
    event_id: UUID,
    event_ledger_seq: int,
    status: OutcomeStatus,
    reason_code: str | None = None,
    posting_business_date=None,
) -> None:
    session.add(
        EventOutcome(
            generation_id=generation_id,
            event_id=event_id,
            event_ledger_seq=event_ledger_seq,
            status=status.value,
            reason_code=reason_code,
            sale_ref_id=None,
            posting_business_date=posting_business_date,
            resolved_by_ledger_seq=None,
        )
    )


def _get_or_create_account(
    session: Session,
    *,
    generation_id: int,
    account_id: str,
    event_row: EventLog,
) -> LoyaltyAccount:
    account = session.execute(
        select(LoyaltyAccount).where(
            LoyaltyAccount.generation_id == generation_id,
            LoyaltyAccount.account_id == account_id,
        )
    ).scalar_one_or_none()
    if account is None:
        account = LoyaltyAccount(
            generation_id=generation_id,
            account_id=account_id,
            opening_balance_points=0,
            has_opening_balance=False,
            opening_balance_event_id=None,
            total_earned_points=0,
            total_burned_points=0,
            current_balance_points=0,
            status="ACTIVE",
            debt_points=0,
            created_event_id=event_row.event_id,
            last_event_id=event_row.event_id,
            updated_at=event_row.decision_at,
        )
        session.add(account)
        session.flush()
    return account


def _recompute_account_from_components(
    session: Session,
    *,
    generation_id: int,
    account: LoyaltyAccount,
    event_row: EventLog,
) -> None:
    earned_sum_raw, burned_sum_raw = session.execute(
        select(
            func.coalesce(func.sum(LoyaltyComponent.earned_points), 0),
            func.coalesce(func.sum(LoyaltyComponent.burned_points), 0),
        ).where(
            LoyaltyComponent.generation_id == generation_id,
            LoyaltyComponent.account_id == account.account_id,
        )
    ).one()
    account.total_earned_points = int(earned_sum_raw)
    account.total_burned_points = int(burned_sum_raw)
    account.current_balance_points = (
        account.opening_balance_points + account.total_earned_points - account.total_burned_points
    )
    status, debt = compute_loyalty_status(account.current_balance_points)
    account.status = status
    account.debt_points = debt
    account.last_event_id = event_row.event_id
    account.updated_at = event_row.decision_at


def apply_loyalty_opening_balance_event(
    session: Session,
    *,
    generation_id: int,
    event_row: EventLog,
) -> tuple[OutcomeStatus, str | None]:
    """Apply an immutable loyalty_opening_balance event to the target generation."""
    payload = event_row.payload
    account_id: str = payload["account_id"]
    points = int(payload["points"])

    account = session.execute(
        select(LoyaltyAccount).where(
            LoyaltyAccount.generation_id == generation_id,
            LoyaltyAccount.account_id == account_id,
        )
    ).scalar_one_or_none()

    if account is not None and account.has_opening_balance:
        _set_loyalty_outcome(
            session,
            generation_id=generation_id,
            event_id=event_row.event_id,
            event_ledger_seq=event_row.ledger_seq,
            status=OutcomeStatus.REJECTED,
            reason_code="OPENING_BALANCE_ALREADY_SET",
        )
        session.flush()
        return OutcomeStatus.REJECTED, "OPENING_BALANCE_ALREADY_SET"

    if account is None:
        account = LoyaltyAccount(
            generation_id=generation_id,
            account_id=account_id,
            opening_balance_points=points,
            has_opening_balance=True,
            opening_balance_event_id=event_row.event_id,
            total_earned_points=0,
            total_burned_points=0,
            current_balance_points=points,
            status="ACTIVE",
            debt_points=0,
            created_event_id=event_row.event_id,
            last_event_id=event_row.event_id,
            updated_at=event_row.decision_at,
        )
        session.add(account)
        prev_status = "ACTIVE"
    else:
        prev_status = account.status
        account.opening_balance_points = points
        account.has_opening_balance = True
        account.opening_balance_event_id = event_row.event_id
        _recompute_account_from_components(
            session,
            generation_id=generation_id,
            account=account,
            event_row=event_row,
        )

    session.add(
        LoyaltyAudit(
            generation_id=generation_id,
            account_id=account_id,
            event_id=event_row.event_id,
            audit_type="OPENING_BALANCE_SET",
            points=points,
            balance_after_points=account.current_balance_points,
            debt_after_points=account.debt_points,
            created_at=event_row.decision_at,
        )
    )
    if prev_status == "NEGATIVE_BALANCE" and account.status == "ACTIVE":
        session.add(
            LoyaltyAudit(
                generation_id=generation_id,
                account_id=account_id,
                event_id=event_row.event_id,
                audit_type="NEGATIVE_BALANCE_CLEARED",
                points=points,
                balance_after_points=account.current_balance_points,
                debt_after_points=0,
                reason_code="BALANCE_RESTORED",
                created_at=event_row.decision_at,
            )
        )
    _set_loyalty_outcome(
        session,
        generation_id=generation_id,
        event_id=event_row.event_id,
        event_ledger_seq=event_row.ledger_seq,
        status=OutcomeStatus.ACCEPTED,
    )
    session.flush()
    return OutcomeStatus.ACCEPTED, None


def apply_loyalty_event(
    session: Session,
    *,
    generation_id: int,
    event_row: EventLog,
) -> tuple[OutcomeStatus, str | None, bool]:
    """Apply loyalty_earn or loyalty_burn (online/offline) to PN-counter projections.

    Returns (outcome_status, reason_code, is_flagged).
    """
    payload = event_row.payload
    account_id: str = payload["account_id"]
    points = int(payload["points"])
    store_key = event_row.store_id or ONLINE_CENTRAL_COMPONENT_STORE_ID

    account = _get_or_create_account(
        session,
        generation_id=generation_id,
        account_id=account_id,
        event_row=event_row,
    )

    if event_row.event_type == EventType.LOYALTY_BURN.value and payload["mode"] == "online":
        ok, reason = validate_online_loyalty_burn(account.current_balance_points, points)
        if not ok:
            _set_loyalty_outcome(
                session,
                generation_id=generation_id,
                event_id=event_row.event_id,
                event_ledger_seq=event_row.ledger_seq,
                status=OutcomeStatus.REJECTED,
                reason_code=reason,
            )
            session.flush()
            return OutcomeStatus.REJECTED, reason, False

    component = session.execute(
        select(LoyaltyComponent).where(
            LoyaltyComponent.generation_id == generation_id,
            LoyaltyComponent.account_id == account_id,
            LoyaltyComponent.store_id == store_key,
        )
    ).scalar_one_or_none()
    if component is None:
        component = LoyaltyComponent(
            generation_id=generation_id,
            account_id=account_id,
            store_id=store_key,
            earned_points=0,
            burned_points=0,
            last_event_id=event_row.event_id,
            updated_at=event_row.decision_at,
        )
        session.add(component)
        session.flush()

    prev_status = account.status
    is_flagged = False

    if event_row.event_type == EventType.LOYALTY_EARN.value:
        component.earned_points += points
        component.last_event_id = event_row.event_id
        component.updated_at = event_row.decision_at
        session.flush()

        _recompute_account_from_components(
            session,
            generation_id=generation_id,
            account=account,
            event_row=event_row,
        )
        session.add(
            LoyaltyAudit(
                generation_id=generation_id,
                account_id=account_id,
                event_id=event_row.event_id,
                audit_type="EARN",
                points=points,
                balance_after_points=account.current_balance_points,
                debt_after_points=account.debt_points,
                store_id=store_key,
                terminal_id=event_row.terminal_id,
                created_at=event_row.decision_at,
            )
        )
        if prev_status == "NEGATIVE_BALANCE" and account.status == "ACTIVE":
            session.add(
                LoyaltyAudit(
                    generation_id=generation_id,
                    account_id=account_id,
                    event_id=event_row.event_id,
                    audit_type="NEGATIVE_BALANCE_CLEARED",
                    points=points,
                    balance_after_points=account.current_balance_points,
                    debt_after_points=0,
                    store_id=store_key,
                    terminal_id=event_row.terminal_id,
                    reason_code="BALANCE_RESTORED",
                    created_at=event_row.decision_at,
                )
            )
    else:
        mode = payload["mode"]
        component.burned_points += points
        component.last_event_id = event_row.event_id
        component.updated_at = event_row.decision_at
        session.flush()

        _recompute_account_from_components(
            session,
            generation_id=generation_id,
            account=account,
            event_row=event_row,
        )
        session.add(
            LoyaltyAudit(
                generation_id=generation_id,
                account_id=account_id,
                event_id=event_row.event_id,
                audit_type="ONLINE_BURN" if mode == "online" else "OFFLINE_BURN",
                points=points,
                balance_after_points=account.current_balance_points,
                debt_after_points=account.debt_points,
                store_id=store_key,
                terminal_id=event_row.terminal_id,
                created_at=event_row.decision_at,
            )
        )
        if account.current_balance_points < 0:
            is_flagged = True
            session.add(
                LoyaltyAudit(
                    generation_id=generation_id,
                    account_id=account_id,
                    event_id=event_row.event_id,
                    audit_type="NEGATIVE_BALANCE_FLAGGED",
                    points=account.debt_points,
                    balance_after_points=account.current_balance_points,
                    debt_after_points=account.debt_points,
                    store_id=store_key,
                    terminal_id=event_row.terminal_id,
                    reason_code="OFFLINE_NEGATIVE_BALANCE",
                    created_at=event_row.decision_at,
                )
            )

    _set_loyalty_outcome(
        session,
        generation_id=generation_id,
        event_id=event_row.event_id,
        event_ledger_seq=event_row.ledger_seq,
        status=OutcomeStatus.ACCEPTED,
        posting_business_date=event_row.economic_business_date,
    )
    session.flush()
    return OutcomeStatus.ACCEPTED, None, is_flagged
