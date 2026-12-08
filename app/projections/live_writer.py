"""Deterministic generation-aware projection writer for store-day, sales, returns, and voids."""

from __future__ import annotations

from datetime import date, datetime, timedelta
from typing import Literal
from uuid import UUID

from sqlalchemy import select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from app.domain.sales import (
    SaleSnapshot,
    decide_return_against_sale,
    decide_void_against_sale,
)
from app.domain.totals import build_posting_effect
from app.db.models import (
    EventLog,
    EventOutcome,
    ReturnIdentity,
    Sale,
    StoreBusinessDay,
    StoreDayEntry,
    StoreDayTotal,
    VoidIdentity,
)
from app.schemas.common import EventType, OutcomeStatus


def ensure_store_day_rows(
    session: Session,
    *,
    generation_id: int,
    store_id: str,
    business_date: date,
) -> None:
    """Create OPEN store_business_days and zeroed store_day_totals rows if absent."""
    session.execute(
        pg_insert(StoreBusinessDay)
        .values(
            generation_id=generation_id,
            store_id=store_id,
            business_date=business_date,
            status="OPEN",
            close_event_id=None,
            closed_at=None,
        )
        .on_conflict_do_nothing(index_elements=["generation_id", "store_id", "business_date"])
    )
    session.execute(
        pg_insert(StoreDayTotal)
        .values(
            generation_id=generation_id,
            store_id=store_id,
            business_date=business_date,
            gross_sales_minor=0,
            returns_minor=0,
            voids_minor=0,
            adjustments_minor=0,
            net_total_minor=0,
            is_closed=False,
        )
        .on_conflict_do_nothing(index_elements=["generation_id", "store_id", "business_date"])
    )


def resolve_posting_business_date(
    session: Session,
    *,
    generation_id: int,
    store_id: str,
    economic_business_date: date,
) -> tuple[date, bool]:
    """Return (posting_business_date, is_closed_economic_day).

    If economic_business_date is OPEN (or absent), posts directly to it.
    If CLOSED, advances day-by-day to the earliest later date that is not CLOSED.
    """
    econ_day = session.execute(
        select(StoreBusinessDay).where(
            StoreBusinessDay.generation_id == generation_id,
            StoreBusinessDay.store_id == store_id,
            StoreBusinessDay.business_date == economic_business_date,
        )
    ).scalar_one_or_none()

    if econ_day is None or econ_day.status == "OPEN":
        ensure_store_day_rows(
            session,
            generation_id=generation_id,
            store_id=store_id,
            business_date=economic_business_date,
        )
        return economic_business_date, False

    candidate = economic_business_date + timedelta(days=1)
    while True:
        row = session.execute(
            select(StoreBusinessDay).where(
                StoreBusinessDay.generation_id == generation_id,
                StoreBusinessDay.store_id == store_id,
                StoreBusinessDay.business_date == candidate,
            )
        ).scalar_one_or_none()
        if row is None or row.status == "OPEN":
            ensure_store_day_rows(
                session,
                generation_id=generation_id,
                store_id=store_id,
                business_date=candidate,
            )
            return candidate, True
        candidate += timedelta(days=1)


def post_financial_effect(
    session: Session,
    *,
    generation_id: int,
    event_id: UUID,
    store_id: str,
    economic_business_date: date,
    category: Literal["SALE", "RETURN", "VOID"],
    magnitude_minor: int,
    related_sale_id: str | None,
) -> date:
    """Create one StoreDayEntry and update StoreDayTotal atomically (never mutating closed days)."""
    posting_date, is_closed_econ = resolve_posting_business_date(
        session,
        generation_id=generation_id,
        store_id=store_id,
        economic_business_date=economic_business_date,
    )
    effect = build_posting_effect(
        category=category,
        magnitude_minor=magnitude_minor,
        is_closed_economic_day=is_closed_econ,
        related_sale_id=related_sale_id,
    )

    session.add(
        StoreDayEntry(
            generation_id=generation_id,
            event_id=event_id,
            store_id=store_id,
            economic_business_date=economic_business_date,
            posting_business_date=posting_date,
            entry_type=effect.entry_type,
            amount_minor=effect.amount_minor,
            is_adjustment=effect.is_adjustment,
            related_sale_id=effect.related_sale_id,
        )
    )
    session.flush()

    if effect.entry_type == "SALE":
        session.execute(
            text(
                "UPDATE store_day_totals "
                "SET gross_sales_minor = gross_sales_minor + :amt, "
                "    net_total_minor = net_total_minor + :amt "
                "WHERE generation_id = :gen AND store_id = :sid AND business_date = :bdate AND is_closed = false"
            ),
            {"amt": effect.amount_minor, "gen": generation_id, "sid": store_id, "bdate": posting_date},
        )
    elif effect.entry_type == "RETURN":
        session.execute(
            text(
                "UPDATE store_day_totals "
                "SET returns_minor = returns_minor + :amt, "
                "    net_total_minor = net_total_minor - :amt "
                "WHERE generation_id = :gen AND store_id = :sid AND business_date = :bdate AND is_closed = false"
            ),
            {"amt": effect.amount_minor, "gen": generation_id, "sid": store_id, "bdate": posting_date},
        )
    elif effect.entry_type == "VOID":
        session.execute(
            text(
                "UPDATE store_day_totals "
                "SET voids_minor = voids_minor + :amt, "
                "    net_total_minor = net_total_minor - :amt "
                "WHERE generation_id = :gen AND store_id = :sid AND business_date = :bdate AND is_closed = false"
            ),
            {"amt": effect.amount_minor, "gen": generation_id, "sid": store_id, "bdate": posting_date},
        )
    else:
        session.execute(
            text(
                "UPDATE store_day_totals "
                "SET adjustments_minor = adjustments_minor + :amt, "
                "    net_total_minor = net_total_minor + :amt "
                "WHERE generation_id = :gen AND store_id = :sid AND business_date = :bdate AND is_closed = false"
            ),
            {"amt": effect.amount_minor, "gen": generation_id, "sid": store_id, "bdate": posting_date},
        )

    return posting_date


def seal_store_day_projection(
    session: Session,
    *,
    generation_id: int,
    store_id: str,
    business_date: date,
    close_event_id: UUID,
    closed_at: datetime,
) -> None:
    """Mark a store business day and its totals row as CLOSED."""
    ensure_store_day_rows(
        session,
        generation_id=generation_id,
        store_id=store_id,
        business_date=business_date,
    )
    session.execute(
        text(
            "UPDATE store_business_days "
            "SET status = 'CLOSED', close_event_id = :eid, closed_at = :cat "
            "WHERE generation_id = :gen AND store_id = :sid AND business_date = :bdate AND status = 'OPEN'"
        ),
        {
            "eid": close_event_id,
            "cat": closed_at,
            "gen": generation_id,
            "sid": store_id,
            "bdate": business_date,
        },
    )
    session.execute(
        text(
            "UPDATE store_day_totals "
            "SET is_closed = true "
            "WHERE generation_id = :gen AND store_id = :sid AND business_date = :bdate"
        ),
        {"gen": generation_id, "sid": store_id, "bdate": business_date},
    )


def _set_outcome(
    session: Session,
    *,
    generation_id: int,
    event_id: UUID,
    event_ledger_seq: int,
    status: OutcomeStatus,
    reason_code: str | None = None,
    sale_ref_id: str | None = None,
    posting_business_date: date | None = None,
    resolved_by_ledger_seq: int | None = None,
) -> None:
    stmt = (
        pg_insert(EventOutcome)
        .values(
            generation_id=generation_id,
            event_id=event_id,
            event_ledger_seq=event_ledger_seq,
            status=status.value,
            reason_code=reason_code,
            sale_ref_id=sale_ref_id,
            posting_business_date=posting_business_date,
            resolved_by_ledger_seq=resolved_by_ledger_seq,
        )
        .on_conflict_do_update(
            index_elements=["generation_id", "event_id"],
            set_={
                "status": status.value,
                "reason_code": reason_code,
                "sale_ref_id": sale_ref_id,
                "posting_business_date": posting_business_date,
                "resolved_by_ledger_seq": resolved_by_ledger_seq,
                "updated_at": text("clock_timestamp()"),
            },
        )
    )
    session.execute(stmt)


def _sale_snapshot(sale_row: Sale) -> SaleSnapshot:
    return SaleSnapshot(
        sale_id=sale_row.sale_id,
        store_id=sale_row.store_id,
        original_amount_minor=sale_row.original_amount_minor,
        accepted_returns_minor=sale_row.accepted_returns_minor,
        is_voided=sale_row.void_event_id is not None,
    )


def apply_sale_return_void_event(
    session: Session,
    *,
    generation_id: int,
    event_row: EventLog,
) -> tuple[OutcomeStatus, str | None, date | None]:
    """Apply a sale, return, or void event to the specified projection generation."""
    assert event_row.store_id is not None
    assert event_row.economic_business_date is not None

    if event_row.event_type == EventType.SALE.value:
        sale_id: str = event_row.payload["sale_id"]
        amount_minor: int = int(event_row.payload["amount_minor"])

        existing_sale = session.execute(
            select(Sale).where(Sale.generation_id == generation_id, Sale.sale_id == sale_id)
        ).scalar_one_or_none()
        if existing_sale is not None:
            _set_outcome(
                session,
                generation_id=generation_id,
                event_id=event_row.event_id,
                event_ledger_seq=event_row.ledger_seq,
                status=OutcomeStatus.REJECTED,
                reason_code="DUPLICATE_SALE_ID",
                sale_ref_id=sale_id,
            )
            return OutcomeStatus.REJECTED, "DUPLICATE_SALE_ID", None

        sale_row = Sale(
            generation_id=generation_id,
            sale_id=sale_id,
            store_id=event_row.store_id,
            original_amount_minor=amount_minor,
            accepted_returns_minor=0,
            sale_event_id=event_row.event_id,
            void_event_id=None,
        )
        session.add(sale_row)
        session.flush()

        sale_posting_date = post_financial_effect(
            session,
            generation_id=generation_id,
            event_id=event_row.event_id,
            store_id=event_row.store_id,
            economic_business_date=event_row.economic_business_date,
            category="SALE",
            magnitude_minor=amount_minor,
            related_sale_id=sale_id,
        )
        _set_outcome(
            session,
            generation_id=generation_id,
            event_id=event_row.event_id,
            event_ledger_seq=event_row.ledger_seq,
            status=OutcomeStatus.ACCEPTED,
            sale_ref_id=sale_id,
            posting_business_date=sale_posting_date,
        )

        # Resolve any parked returns/voids referencing this sale_id.
        # Pending voids take precedence over pending returns (PRD §3.4).
        pending_rows = session.execute(
            select(EventOutcome, EventLog)
            .join(
                EventLog,
                (EventLog.event_id == EventOutcome.event_id)
                & (EventLog.ledger_seq == EventOutcome.event_ledger_seq),
            )
            .where(
                EventOutcome.generation_id == generation_id,
                EventOutcome.sale_ref_id == sale_id,
                EventOutcome.status == OutcomeStatus.PENDING_REFERENCE.value,
            )
            .order_by(EventOutcome.event_ledger_seq.asc())
        ).all()

        pending_voids = [(out, ev) for out, ev in pending_rows if ev.event_type == EventType.VOID.value]
        pending_returns = [
            (out, ev) for out, ev in pending_rows if ev.event_type == EventType.RETURN.value
        ]

        for _, p_void in pending_voids:
            assert p_void.store_id is not None
            assert p_void.economic_business_date is not None
            void_id = p_void.payload["void_id"]
            dup_void = (
                session.execute(
                    select(VoidIdentity).where(
                        VoidIdentity.generation_id == generation_id,
                        VoidIdentity.void_id == void_id,
                    )
                ).scalar_one_or_none()
                is not None
            )
            decision = decide_void_against_sale(
                _sale_snapshot(sale_row),
                p_void.store_id,
                duplicate_void_id=dup_void,
            )
            if not decision.accepted:
                _set_outcome(
                    session,
                    generation_id=generation_id,
                    event_id=p_void.event_id,
                    event_ledger_seq=p_void.ledger_seq,
                    status=OutcomeStatus.REJECTED,
                    reason_code=decision.reason_code,
                    sale_ref_id=sale_id,
                    resolved_by_ledger_seq=event_row.ledger_seq,
                )
                continue

            session.add(
                VoidIdentity(
                    generation_id=generation_id,
                    void_id=void_id,
                    target_sale_id=sale_id,
                    store_id=p_void.store_id,
                    event_id=p_void.event_id,
                )
            )
            sale_row.void_event_id = p_void.event_id
            session.flush()

            void_posting_date = post_financial_effect(
                session,
                generation_id=generation_id,
                event_id=p_void.event_id,
                store_id=p_void.store_id,
                economic_business_date=p_void.economic_business_date,
                category="VOID",
                magnitude_minor=sale_row.original_amount_minor,
                related_sale_id=sale_id,
            )
            _set_outcome(
                session,
                generation_id=generation_id,
                event_id=p_void.event_id,
                event_ledger_seq=p_void.ledger_seq,
                status=OutcomeStatus.ACCEPTED,
                sale_ref_id=sale_id,
                posting_business_date=void_posting_date,
                resolved_by_ledger_seq=event_row.ledger_seq,
            )

        for _, p_ret in pending_returns:
            assert p_ret.store_id is not None
            assert p_ret.economic_business_date is not None
            ret_id = p_ret.payload["return_id"]
            ret_amount = int(p_ret.payload["amount_minor"])
            dup_ret = (
                session.execute(
                    select(ReturnIdentity).where(
                        ReturnIdentity.generation_id == generation_id,
                        ReturnIdentity.return_id == ret_id,
                    )
                ).scalar_one_or_none()
                is not None
            )
            decision = decide_return_against_sale(
                _sale_snapshot(sale_row),
                ret_amount,
                duplicate_return_id=dup_ret,
            )
            if not decision.accepted:
                _set_outcome(
                    session,
                    generation_id=generation_id,
                    event_id=p_ret.event_id,
                    event_ledger_seq=p_ret.ledger_seq,
                    status=OutcomeStatus.REJECTED,
                    reason_code=decision.reason_code,
                    sale_ref_id=sale_id,
                    resolved_by_ledger_seq=event_row.ledger_seq,
                )
                continue

            session.add(
                ReturnIdentity(
                    generation_id=generation_id,
                    return_id=ret_id,
                    original_sale_id=sale_id,
                    store_id=p_ret.store_id,
                    amount_minor=ret_amount,
                    event_id=p_ret.event_id,
                )
            )
            sale_row.accepted_returns_minor += ret_amount
            session.flush()

            ret_posting_date = post_financial_effect(
                session,
                generation_id=generation_id,
                event_id=p_ret.event_id,
                store_id=p_ret.store_id,
                economic_business_date=p_ret.economic_business_date,
                category="RETURN",
                magnitude_minor=ret_amount,
                related_sale_id=sale_id,
            )
            _set_outcome(
                session,
                generation_id=generation_id,
                event_id=p_ret.event_id,
                event_ledger_seq=p_ret.ledger_seq,
                status=OutcomeStatus.ACCEPTED,
                sale_ref_id=sale_id,
                posting_business_date=ret_posting_date,
                resolved_by_ledger_seq=event_row.ledger_seq,
            )

        return OutcomeStatus.ACCEPTED, None, sale_posting_date

    if event_row.event_type == EventType.RETURN.value:
        return_id = event_row.payload["return_id"]
        sale_id = event_row.payload["original_sale_id"]
        ret_amount = int(event_row.payload["amount_minor"])

        dup_ret = (
            session.execute(
                select(ReturnIdentity).where(
                    ReturnIdentity.generation_id == generation_id,
                    ReturnIdentity.return_id == return_id,
                )
            ).scalar_one_or_none()
            is not None
        )
        if dup_ret:
            _set_outcome(
                session,
                generation_id=generation_id,
                event_id=event_row.event_id,
                event_ledger_seq=event_row.ledger_seq,
                status=OutcomeStatus.REJECTED,
                reason_code="DUPLICATE_RETURN_ID",
                sale_ref_id=sale_id,
            )
            return OutcomeStatus.REJECTED, "DUPLICATE_RETURN_ID", None

        sale_row = session.execute(
            select(Sale).where(Sale.generation_id == generation_id, Sale.sale_id == sale_id)
        ).scalar_one_or_none()
        if sale_row is None:
            _set_outcome(
                session,
                generation_id=generation_id,
                event_id=event_row.event_id,
                event_ledger_seq=event_row.ledger_seq,
                status=OutcomeStatus.PENDING_REFERENCE,
                sale_ref_id=sale_id,
            )
            return OutcomeStatus.PENDING_REFERENCE, None, None

        decision = decide_return_against_sale(
            _sale_snapshot(sale_row),
            ret_amount,
            duplicate_return_id=False,
        )
        if not decision.accepted:
            _set_outcome(
                session,
                generation_id=generation_id,
                event_id=event_row.event_id,
                event_ledger_seq=event_row.ledger_seq,
                status=OutcomeStatus.REJECTED,
                reason_code=decision.reason_code,
                sale_ref_id=sale_id,
            )
            return OutcomeStatus.REJECTED, decision.reason_code, None

        session.add(
            ReturnIdentity(
                generation_id=generation_id,
                return_id=return_id,
                original_sale_id=sale_id,
                store_id=event_row.store_id,
                amount_minor=ret_amount,
                event_id=event_row.event_id,
            )
        )
        sale_row.accepted_returns_minor += ret_amount
        session.flush()

        posting_date = post_financial_effect(
            session,
            generation_id=generation_id,
            event_id=event_row.event_id,
            store_id=event_row.store_id,
            economic_business_date=event_row.economic_business_date,
            category="RETURN",
            magnitude_minor=ret_amount,
            related_sale_id=sale_id,
        )
        _set_outcome(
            session,
            generation_id=generation_id,
            event_id=event_row.event_id,
            event_ledger_seq=event_row.ledger_seq,
            status=OutcomeStatus.ACCEPTED,
            sale_ref_id=sale_id,
            posting_business_date=posting_date,
        )
        return OutcomeStatus.ACCEPTED, None, posting_date

    if event_row.event_type == EventType.VOID.value:
        void_id = event_row.payload["void_id"]
        sale_id = event_row.payload["target_sale_id"]

        dup_void = (
            session.execute(
                select(VoidIdentity).where(
                    VoidIdentity.generation_id == generation_id,
                    VoidIdentity.void_id == void_id,
                )
            ).scalar_one_or_none()
            is not None
        )
        if dup_void:
            _set_outcome(
                session,
                generation_id=generation_id,
                event_id=event_row.event_id,
                event_ledger_seq=event_row.ledger_seq,
                status=OutcomeStatus.REJECTED,
                reason_code="DUPLICATE_VOID_ID",
                sale_ref_id=sale_id,
            )
            return OutcomeStatus.REJECTED, "DUPLICATE_VOID_ID", None

        sale_row = session.execute(
            select(Sale).where(Sale.generation_id == generation_id, Sale.sale_id == sale_id)
        ).scalar_one_or_none()
        if sale_row is None:
            _set_outcome(
                session,
                generation_id=generation_id,
                event_id=event_row.event_id,
                event_ledger_seq=event_row.ledger_seq,
                status=OutcomeStatus.PENDING_REFERENCE,
                sale_ref_id=sale_id,
            )
            return OutcomeStatus.PENDING_REFERENCE, None, None

        decision = decide_void_against_sale(
            _sale_snapshot(sale_row),
            event_row.store_id,
            duplicate_void_id=False,
        )
        if not decision.accepted:
            _set_outcome(
                session,
                generation_id=generation_id,
                event_id=event_row.event_id,
                event_ledger_seq=event_row.ledger_seq,
                status=OutcomeStatus.REJECTED,
                reason_code=decision.reason_code,
                sale_ref_id=sale_id,
            )
            return OutcomeStatus.REJECTED, decision.reason_code, None

        session.add(
            VoidIdentity(
                generation_id=generation_id,
                void_id=void_id,
                target_sale_id=sale_id,
                store_id=event_row.store_id,
                event_id=event_row.event_id,
            )
        )
        sale_row.void_event_id = event_row.event_id
        session.flush()

        posting_date = post_financial_effect(
            session,
            generation_id=generation_id,
            event_id=event_row.event_id,
            store_id=event_row.store_id,
            economic_business_date=event_row.economic_business_date,
            category="VOID",
            magnitude_minor=sale_row.original_amount_minor,
            related_sale_id=sale_id,
        )
        _set_outcome(
            session,
            generation_id=generation_id,
            event_id=event_row.event_id,
            event_ledger_seq=event_row.ledger_seq,
            status=OutcomeStatus.ACCEPTED,
            sale_ref_id=sale_id,
            posting_business_date=posting_date,
        )
        return OutcomeStatus.ACCEPTED, None, posting_date

    raise ValueError(f"Unsupported event_type for sale/return/void processor: {event_row.event_type}")
