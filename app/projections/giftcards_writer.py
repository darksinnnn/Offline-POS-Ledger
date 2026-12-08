"""Deterministic generation-aware projection writer for gift cards, leases, and audits."""

from __future__ import annotations

from datetime import datetime
from uuid import UUID

from sqlalchemy import func, select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from app.db.models import (
    EventLog,
    EventOutcome,
    GiftCard,
    GiftCardAudit,
    GiftCardLease,
    GiftCardLeaseSequence,
)
from app.domain.giftcards import (
    RECONCILIATION_GRACE_WINDOW,
    compute_online_spendable_minor,
    validate_offline_redemption,
)
from app.schemas.common import OutcomeStatus


def get_reserved_totals(
    session: Session,
    *,
    generation_id: int,
    card_id: str,
    store_id: str | None = None,
) -> tuple[int, int]:
    """Return (total_reserved_minor, store_reserved_minor) across unreleased leases."""
    total_reserved = session.execute(
        select(func.coalesce(func.sum(GiftCardLease.remaining_allowance_minor), 0)).where(
            GiftCardLease.generation_id == generation_id,
            GiftCardLease.card_id == card_id,
            GiftCardLease.status != "RELEASED",
        )
    ).scalar_one()

    store_reserved = 0
    if store_id is not None:
        store_reserved = session.execute(
            select(func.coalesce(func.sum(GiftCardLease.remaining_allowance_minor), 0)).where(
                GiftCardLease.generation_id == generation_id,
                GiftCardLease.card_id == card_id,
                GiftCardLease.store_id == store_id,
                GiftCardLease.status != "RELEASED",
            )
        ).scalar_one()

    return int(total_reserved), int(store_reserved)


def _set_giftcard_outcome(
    session: Session,
    *,
    generation_id: int,
    event_id: UUID,
    event_ledger_seq: int,
    status: OutcomeStatus,
    reason_code: str | None = None,
    posting_business_date=None,
) -> None:
    stmt = (
        pg_insert(EventOutcome)
        .values(
            generation_id=generation_id,
            event_id=event_id,
            event_ledger_seq=event_ledger_seq,
            status=status.value,
            reason_code=reason_code,
            sale_ref_id=None,
            posting_business_date=posting_business_date,
            resolved_by_ledger_seq=None,
        )
        .on_conflict_do_update(
            index_elements=["generation_id", "event_id"],
            set_={
                "status": status.value,
                "reason_code": reason_code,
                "posting_business_date": posting_business_date,
                "updated_at": text("clock_timestamp()"),
            },
        )
    )
    session.execute(stmt)


def apply_giftcard_load_event(
    session: Session,
    *,
    generation_id: int,
    event_row: EventLog,
) -> bool:
    """Apply a giftcard_load event to the target generation. Returns True if card was newly created."""
    card_id: str = event_row.payload["card_id"]
    amount_minor = int(event_row.payload["amount_minor"])

    card = session.execute(
        select(GiftCard).where(
            GiftCard.generation_id == generation_id,
            GiftCard.card_id == card_id,
        )
    ).scalar_one_or_none()

    if card is None:
        max_exposure = int(event_row.payload["max_exposure_minor"])
        max_store = int(event_row.payload["max_store_allowance_minor"])
        card = GiftCard(
            generation_id=generation_id,
            card_id=card_id,
            current_balance_minor=amount_minor,
            max_exposure_minor=max_exposure,
            max_store_allowance_minor=max_store,
            status="ACTIVE",
            overspend_minor=0,
            created_event_id=event_row.event_id,
            last_event_id=event_row.event_id,
            updated_at=event_row.decision_at,
        )
        session.add(card)
        session.flush()

        session.add(
            GiftCardAudit(
                generation_id=generation_id,
                card_id=card_id,
                event_id=event_row.event_id,
                audit_type="CARD_CREATED",
                amount_minor=amount_minor,
                balance_after_minor=amount_minor,
                overspend_minor=0,
                created_at=event_row.decision_at,
            )
        )
        _set_giftcard_outcome(
            session,
            generation_id=generation_id,
            event_id=event_row.event_id,
            event_ledger_seq=event_row.ledger_seq,
            status=OutcomeStatus.ACCEPTED,
        )
        session.flush()
        return True

    was_overspent = card.status == "OVERSPENT"
    new_balance = card.current_balance_minor + amount_minor
    card.current_balance_minor = new_balance
    card.last_event_id = event_row.event_id
    card.updated_at = event_row.decision_at
    if new_balance >= 0:
        card.status = "ACTIVE"
        card.overspend_minor = 0
    else:
        card.status = "OVERSPENT"
        card.overspend_minor = -new_balance

    session.add(
        GiftCardAudit(
            generation_id=generation_id,
            card_id=card_id,
            event_id=event_row.event_id,
            audit_type="CARD_LOADED",
            amount_minor=amount_minor,
            balance_after_minor=new_balance,
            overspend_minor=card.overspend_minor,
            created_at=event_row.decision_at,
        )
    )
    if was_overspent and new_balance >= 0:
        session.add(
            GiftCardAudit(
                generation_id=generation_id,
                card_id=card_id,
                event_id=event_row.event_id,
                audit_type="OVERSPEND_CLEARED",
                amount_minor=0,
                balance_after_minor=new_balance,
                overspend_minor=0,
                created_at=event_row.decision_at,
            )
        )
    _set_giftcard_outcome(
        session,
        generation_id=generation_id,
        event_id=event_row.event_id,
        event_ledger_seq=event_row.ledger_seq,
        status=OutcomeStatus.ACCEPTED,
    )
    session.flush()
    return False


def apply_offline_allowance_issued_event(
    session: Session,
    *,
    generation_id: int,
    event_row: EventLog,
) -> None:
    """Apply an offline_allowance_issued event to the target generation."""
    payload = event_row.payload
    lease_id: str = payload["lease_id"]
    card_id: str = payload["card_id"]
    store_id: str = payload["store_id"]
    terminal_id: str = payload["terminal_id"]
    allowance_minor = int(payload["allowance_minor"])
    expires_at = datetime.fromisoformat(payload["expires_at"])
    reconciliation_deadline = expires_at + RECONCILIATION_GRACE_WINDOW

    card = session.execute(
        select(GiftCard).where(
            GiftCard.generation_id == generation_id,
            GiftCard.card_id == card_id,
        )
    ).scalar_one()
    card.last_event_id = event_row.event_id
    card.updated_at = event_row.decision_at

    lease = GiftCardLease(
        generation_id=generation_id,
        lease_id=lease_id,
        card_id=card_id,
        store_id=store_id,
        terminal_id=terminal_id,
        original_allowance_minor=allowance_minor,
        remaining_allowance_minor=allowance_minor,
        cumulative_redeemed_minor=0,
        issued_at=event_row.decision_at,
        expires_at=expires_at,
        reconciliation_deadline=reconciliation_deadline,
        status="ACTIVE",
        release_reason=None,
        issued_event_id=event_row.event_id,
        released_event_id=None,
        released_at=None,
    )
    session.add(lease)
    session.add(
        GiftCardAudit(
            generation_id=generation_id,
            card_id=card_id,
            event_id=event_row.event_id,
            audit_type="LEASE_ISSUED",
            amount_minor=allowance_minor,
            balance_after_minor=card.current_balance_minor,
            overspend_minor=card.overspend_minor,
            lease_id=lease_id,
            store_id=store_id,
            terminal_id=terminal_id,
            created_at=event_row.decision_at,
        )
    )
    _set_giftcard_outcome(
        session,
        generation_id=generation_id,
        event_id=event_row.event_id,
        event_ledger_seq=event_row.ledger_seq,
        status=OutcomeStatus.ACCEPTED,
    )
    session.flush()


def apply_offline_allowance_released_event(
    session: Session,
    *,
    generation_id: int,
    event_row: EventLog,
) -> None:
    """Apply an offline_allowance_released event to the target generation."""
    payload = event_row.payload
    lease_id: str = payload["lease_id"]
    card_id: str = payload["card_id"]
    reason: str = payload["reason"]

    card = session.execute(
        select(GiftCard).where(
            GiftCard.generation_id == generation_id,
            GiftCard.card_id == card_id,
        )
    ).scalar_one()
    lease = session.execute(
        select(GiftCardLease).where(
            GiftCardLease.generation_id == generation_id,
            GiftCardLease.lease_id == lease_id,
        )
    ).scalar_one()

    finalized_seq_raw = payload.get("finalized_seq")
    released_unused = lease.remaining_allowance_minor
    lease.status = "RELEASED"
    lease.remaining_allowance_minor = 0
    lease.release_reason = reason
    lease.finalized_seq = int(finalized_seq_raw) if finalized_seq_raw is not None else None
    lease.released_event_id = event_row.event_id
    lease.released_at = event_row.decision_at

    card.last_event_id = event_row.event_id
    card.updated_at = event_row.decision_at

    session.add(
        GiftCardAudit(
            generation_id=generation_id,
            card_id=card_id,
            event_id=event_row.event_id,
            audit_type="LEASE_RELEASED",
            amount_minor=released_unused,
            balance_after_minor=card.current_balance_minor,
            overspend_minor=card.overspend_minor,
            lease_id=lease_id,
            store_id=lease.store_id,
            terminal_id=lease.terminal_id,
            reason_code=reason,
            created_at=event_row.decision_at,
        )
    )
    _set_giftcard_outcome(
        session,
        generation_id=generation_id,
        event_id=event_row.event_id,
        event_ledger_seq=event_row.ledger_seq,
        status=OutcomeStatus.ACCEPTED,
    )
    session.flush()


def apply_giftcard_redeem_event(
    session: Session,
    *,
    generation_id: int,
    event_row: EventLog,
) -> tuple[OutcomeStatus, str | None, bool]:
    """Apply online or offline giftcard_redeem event. Returns (status, reason_code, flagged)."""
    payload = event_row.payload
    card_id: str = payload["card_id"]
    amount_minor = int(payload["amount_minor"])
    mode: str = payload["mode"]

    card = session.execute(
        select(GiftCard).where(
            GiftCard.generation_id == generation_id,
            GiftCard.card_id == card_id,
        )
    ).scalar_one_or_none()

    if mode == "online":
        if card is None:
            _set_giftcard_outcome(
                session,
                generation_id=generation_id,
                event_id=event_row.event_id,
                event_ledger_seq=event_row.ledger_seq,
                status=OutcomeStatus.REJECTED,
                reason_code="CARD_NOT_FOUND",
            )
            return OutcomeStatus.REJECTED, "CARD_NOT_FOUND", False

        total_reserved, _ = get_reserved_totals(
            session, generation_id=generation_id, card_id=card_id
        )
        spendable = compute_online_spendable_minor(card.current_balance_minor, total_reserved)
        if amount_minor > spendable:
            _set_giftcard_outcome(
                session,
                generation_id=generation_id,
                event_id=event_row.event_id,
                event_ledger_seq=event_row.ledger_seq,
                status=OutcomeStatus.REJECTED,
                reason_code="INSUFFICIENT_FUNDS",
            )
            return OutcomeStatus.REJECTED, "INSUFFICIENT_FUNDS", False

        card.current_balance_minor -= amount_minor
        card.last_event_id = event_row.event_id
        card.updated_at = event_row.decision_at
        session.add(
            GiftCardAudit(
                generation_id=generation_id,
                card_id=card_id,
                event_id=event_row.event_id,
                audit_type="ONLINE_REDEEM",
                amount_minor=amount_minor,
                balance_after_minor=card.current_balance_minor,
                overspend_minor=card.overspend_minor,
                store_id=event_row.store_id,
                terminal_id=event_row.terminal_id,
                created_at=event_row.decision_at,
            )
        )
        _set_giftcard_outcome(
            session,
            generation_id=generation_id,
            event_id=event_row.event_id,
            event_ledger_seq=event_row.ledger_seq,
            status=OutcomeStatus.ACCEPTED,
            posting_business_date=event_row.economic_business_date,
        )
        session.flush()
        return OutcomeStatus.ACCEPTED, None, False

    # Offline redemption via batch sync (lease_seq starts independently at 1 per lease)
    lease_id: str = payload["lease_id"]
    lease_seq = int(payload["lease_seq"])
    lease = session.execute(
        select(GiftCardLease).where(
            GiftCardLease.generation_id == generation_id,
            GiftCardLease.lease_id == lease_id,
        )
    ).scalar_one_or_none()

    if card is None or lease is None:
        reason = "CARD_NOT_FOUND" if card is None else "LEASE_NOT_FOUND"
        session.add(
            GiftCardAudit(
                generation_id=generation_id,
                card_id=card_id,
                event_id=event_row.event_id,
                audit_type="OFFLINE_EXCEPTION",
                amount_minor=amount_minor,
                balance_after_minor=card.current_balance_minor if card else 0,
                overspend_minor=card.overspend_minor if card else 0,
                lease_id=lease_id,
                store_id=event_row.store_id,
                terminal_id=event_row.terminal_id,
                reason_code=reason,
                created_at=event_row.decision_at,
            )
        )
        _set_giftcard_outcome(
            session,
            generation_id=generation_id,
            event_id=event_row.event_id,
            event_ledger_seq=event_row.ledger_seq,
            status=OutcomeStatus.REJECTED,
            reason_code=reason,
        )
        session.flush()
        return OutcomeStatus.REJECTED, reason, False

    assert event_row.store_id is not None and event_row.terminal_id is not None
    is_owner_and_live = (
        lease.card_id == card_id
        and lease.store_id == event_row.store_id
        and lease.terminal_id == event_row.terminal_id
        and lease.status != "RELEASED"
    )
    if is_owner_and_live:
        existing_seq = session.execute(
            select(GiftCardLeaseSequence).where(
                GiftCardLeaseSequence.generation_id == generation_id,
                GiftCardLeaseSequence.lease_id == lease_id,
                GiftCardLeaseSequence.lease_seq == lease_seq,
            )
        ).scalar_one_or_none()
        if existing_seq is not None:
            session.add(
                GiftCardAudit(
                    generation_id=generation_id,
                    card_id=card_id,
                    event_id=event_row.event_id,
                    audit_type="OFFLINE_EXCEPTION",
                    amount_minor=amount_minor,
                    balance_after_minor=card.current_balance_minor,
                    overspend_minor=card.overspend_minor,
                    lease_id=lease_id,
                    store_id=event_row.store_id,
                    terminal_id=event_row.terminal_id,
                    reason_code="DUPLICATE_LEASE_SEQ",
                    created_at=event_row.decision_at,
                )
            )
            _set_giftcard_outcome(
                session,
                generation_id=generation_id,
                event_id=event_row.event_id,
                event_ledger_seq=event_row.ledger_seq,
                status=OutcomeStatus.REJECTED,
                reason_code="DUPLICATE_LEASE_SEQ",
            )
            session.flush()
            return OutcomeStatus.REJECTED, "DUPLICATE_LEASE_SEQ", False

    decision = validate_offline_redemption(
        lease_card_id=lease.card_id,
        lease_store_id=lease.store_id,
        lease_terminal_id=lease.terminal_id,
        lease_status=lease.status,
        lease_issued_at=lease.issued_at,
        lease_expires_at=lease.expires_at,
        lease_reconciliation_deadline=lease.reconciliation_deadline,
        lease_remaining_minor=lease.remaining_allowance_minor,
        event_card_id=card_id,
        event_store_id=event_row.store_id,
        event_terminal_id=event_row.terminal_id,
        occurred_at=event_row.occurred_at,
        decision_at=event_row.decision_at,
        amount_minor=amount_minor,
    )
    if is_owner_and_live:
        session.add(
            GiftCardLeaseSequence(
                generation_id=generation_id,
                lease_id=lease_id,
                lease_seq=lease_seq,
                event_id=event_row.event_id,
                outcome_status=(
                    OutcomeStatus.ACCEPTED.value if decision.accepted else OutcomeStatus.REJECTED.value
                ),
                recorded_at=event_row.decision_at,
            )
        )
    if not decision.accepted:
        session.add(
            GiftCardAudit(
                generation_id=generation_id,
                card_id=card_id,
                event_id=event_row.event_id,
                audit_type="OFFLINE_EXCEPTION",
                amount_minor=amount_minor,
                balance_after_minor=card.current_balance_minor,
                overspend_minor=card.overspend_minor,
                lease_id=lease_id,
                store_id=event_row.store_id,
                terminal_id=event_row.terminal_id,
                reason_code=decision.reason_code,
                created_at=event_row.decision_at,
            )
        )
        _set_giftcard_outcome(
            session,
            generation_id=generation_id,
            event_id=event_row.event_id,
            event_ledger_seq=event_row.ledger_seq,
            status=OutcomeStatus.REJECTED,
            reason_code=decision.reason_code,
        )
        session.flush()
        return OutcomeStatus.REJECTED, decision.reason_code, False

    # Valid offline sync: decrement both balance and lease remaining allowance equally
    lease.remaining_allowance_minor -= amount_minor
    lease.cumulative_redeemed_minor += amount_minor
    if event_row.decision_at >= lease.expires_at and lease.status == "ACTIVE":
        lease.status = "AWAITING_RECONCILIATION"

    card.current_balance_minor -= amount_minor
    card.last_event_id = event_row.event_id
    card.updated_at = event_row.decision_at

    is_flagged = False
    if card.current_balance_minor < 0:
        card.status = "OVERSPENT"
        card.overspend_minor = -card.current_balance_minor
        is_flagged = True

    session.add(
        GiftCardAudit(
            generation_id=generation_id,
            card_id=card_id,
            event_id=event_row.event_id,
            audit_type="OFFLINE_REDEEM",
            amount_minor=amount_minor,
            balance_after_minor=card.current_balance_minor,
            overspend_minor=card.overspend_minor,
            lease_id=lease_id,
            store_id=event_row.store_id,
            terminal_id=event_row.terminal_id,
            created_at=event_row.decision_at,
        )
    )
    if is_flagged:
        session.add(
            GiftCardAudit(
                generation_id=generation_id,
                card_id=card_id,
                event_id=event_row.event_id,
                audit_type="OVERSPENT",
                amount_minor=card.overspend_minor,
                balance_after_minor=card.current_balance_minor,
                overspend_minor=card.overspend_minor,
                lease_id=lease_id,
                store_id=event_row.store_id,
                terminal_id=event_row.terminal_id,
                reason_code="OFFLINE_OVERSPEND",
                created_at=event_row.decision_at,
            )
        )

    _set_giftcard_outcome(
        session,
        generation_id=generation_id,
        event_id=event_row.event_id,
        event_ledger_seq=event_row.ledger_seq,
        status=OutcomeStatus.ACCEPTED,
        posting_business_date=event_row.economic_business_date,
    )
    session.flush()
    return OutcomeStatus.ACCEPTED, None, is_flagged
