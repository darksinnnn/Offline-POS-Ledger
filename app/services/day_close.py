"""Store business-day close, due-close catch-up, and totals query service."""

from __future__ import annotations

import hashlib
import uuid
from datetime import date, datetime, timedelta
from typing import Iterable

from sqlalchemy import select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session, sessionmaker

from app.core.canonical import canonical_json_bytes, canonicalize_event_identity, format_utc_iso
from app.core.clock import capture_clock_pair
from app.core.config import Settings, get_settings
from app.core.errors import DayCloseTooEarlyError, UnknownStoreError
from app.core.logging import get_logger
from app.db.models import (
    EventLog,
    EventOutcome,
    Store,
    StoreBusinessDay,
    StoreDayEntry,
    StoreDayTotal,
    StoreStream,
)
from app.domain.business_date import compute_close_instant_utc, latest_due_business_date
from app.projections.live_writer import seal_store_day_projection
from app.schemas.commands import DayCloseResponse, LinkedAdjustmentOut, StoreDayTotalsResponse
from app.schemas.common import EventType, OutcomeStatus
from app.services.lock_manager import (
    LockKey,
    acquire_aggregate_locks,
    acquire_writer_gate_shared,
    run_in_tx_with_retry,
)

logger = get_logger(__name__)


def _allocate_store_seq(session: Session, store_id: str) -> int:
    session.execute(
        pg_insert(StoreStream)
        .values(store_id=store_id, last_store_seq=0)
        .on_conflict_do_nothing(index_elements=["store_id"])
    )
    current = session.execute(
        select(StoreStream.last_store_seq).where(StoreStream.store_id == store_id)
    ).scalar_one()
    next_seq = int(current) + 1
    session.execute(
        text("UPDATE store_streams SET last_store_seq = :seq WHERE store_id = :sid"),
        {"seq": next_seq, "sid": store_id},
    )
    return next_seq


def close_store_day_in_tx(
    session: Session,
    *,
    generation_id: int,
    store: Store,
    business_date: date,
    received_at: datetime,
    decision_at: datetime,
    replica_id: str,
    allow_early: bool,
) -> DayCloseResponse:
    """Seal a single (store_id, business_date) inside an active locked transaction."""
    existing_day = session.execute(
        select(StoreBusinessDay).where(
            StoreBusinessDay.generation_id == generation_id,
            StoreBusinessDay.store_id == store.store_id,
            StoreBusinessDay.business_date == business_date,
        )
    ).scalar_one_or_none()

    if existing_day is not None and existing_day.status == "CLOSED":
        totals = session.execute(
            select(StoreDayTotal).where(
                StoreDayTotal.generation_id == generation_id,
                StoreDayTotal.store_id == store.store_id,
                StoreDayTotal.business_date == business_date,
            )
        ).scalar_one_or_none()
        assert existing_day.close_event_id is not None
        assert existing_day.closed_at is not None
        return DayCloseResponse(
            store_id=store.store_id,
            business_date=business_date,
            is_closed=True,
            already_closed=True,
            close_event_id=existing_day.close_event_id,
            closed_at=existing_day.closed_at,
            gross_sales_minor=totals.gross_sales_minor if totals else 0,
            returns_minor=totals.returns_minor if totals else 0,
            voids_minor=totals.voids_minor if totals else 0,
            adjustments_minor=totals.adjustments_minor if totals else 0,
            net_total_minor=totals.net_total_minor if totals else 0,
        )

    cutoff_utc = compute_close_instant_utc(business_date, store.timezone, store.cutoff_minute)
    if not allow_early and decision_at < cutoff_utc:
        raise DayCloseTooEarlyError(
            f"Store {store.store_id} business_date {business_date.isoformat()} "
            f"cannot close before cutoff {cutoff_utc.isoformat()} (decision_at={decision_at.isoformat()})"
        )

    close_event_id = uuid.uuid4()
    closed_at = decision_at
    payload = {
        "store_id": store.store_id,
        "business_date": business_date.isoformat(),
        "closed_at": format_utc_iso(closed_at),
    }
    envelope = canonicalize_event_identity(
        event_id=close_event_id,
        event_type=EventType.BUSINESS_DAY_CLOSED.value,
        store_id=store.store_id,
        terminal_id=None,
        occurred_at=closed_at,
        payload=payload,
    )
    payload_hash = hashlib.sha256(canonical_json_bytes(envelope)).hexdigest()
    store_seq = _allocate_store_seq(session, store.store_id)

    log_row = EventLog(
        event_id=close_event_id,
        payload_hash=payload_hash,
        event_type=EventType.BUSINESS_DAY_CLOSED.value,
        batch_id=None,
        store_id=store.store_id,
        terminal_id=None,
        occurred_at=closed_at,
        received_at=received_at,
        decision_at=decision_at,
        economic_business_date=business_date,
        store_timezone=store.timezone,
        store_cutoff_minute=store.cutoff_minute,
        store_seq=store_seq,
        schema_version=1,
        payload=payload,
    )
    session.add(log_row)
    session.flush()

    session.add(
        EventOutcome(
            generation_id=generation_id,
            event_id=close_event_id,
            event_ledger_seq=log_row.ledger_seq,
            status=OutcomeStatus.ACCEPTED.value,
            reason_code=None,
            sale_ref_id=None,
            posting_business_date=business_date,
            resolved_by_ledger_seq=None,
        )
    )

    seal_store_day_projection(
        session,
        generation_id=generation_id,
        store_id=store.store_id,
        business_date=business_date,
        close_event_id=close_event_id,
        closed_at=closed_at,
    )
    session.flush()

    totals = session.execute(
        select(StoreDayTotal).where(
            StoreDayTotal.generation_id == generation_id,
            StoreDayTotal.store_id == store.store_id,
            StoreDayTotal.business_date == business_date,
        )
    ).scalar_one()

    logger.info(
        "Business day closed",
        extra={
            "store_id": store.store_id,
            "business_date": business_date.isoformat(),
            "event_id": str(close_event_id),
            "ledger_seq": log_row.ledger_seq,
            "replica_id": replica_id,
        },
    )

    return DayCloseResponse(
        store_id=store.store_id,
        business_date=business_date,
        is_closed=True,
        already_closed=False,
        close_event_id=close_event_id,
        closed_at=closed_at,
        gross_sales_minor=totals.gross_sales_minor,
        returns_minor=totals.returns_minor,
        voids_minor=totals.voids_minor,
        adjustments_minor=totals.adjustments_minor,
        net_total_minor=totals.net_total_minor,
    )


def ensure_due_closes_for_store_in_tx(
    session: Session,
    *,
    generation_id: int,
    store: Store,
    received_at: datetime,
    decision_at: datetime,
    replica_id: str,
    target_economic_dates: Iterable[date] = (),
) -> list[date]:
    """Close all open/due business days <= latest_due_business_date(decision_at)."""
    latest_due = latest_due_business_date(decision_at, store.timezone, store.cutoff_minute)

    open_due_dates = set(
        session.execute(
            select(StoreBusinessDay.business_date).where(
                StoreBusinessDay.generation_id == generation_id,
                StoreBusinessDay.store_id == store.store_id,
                StoreBusinessDay.status == "OPEN",
                StoreBusinessDay.business_date <= latest_due,
            )
        )
        .scalars()
        .all()
    )

    due_dates: set[date] = set(open_due_dates)
    for econ_date in target_economic_dates:
        if econ_date <= latest_due:
            cursor = econ_date
            while cursor <= latest_due:
                due_dates.add(cursor)
                cursor += timedelta(days=1)

    closed_dates: list[date] = []
    for d in sorted(due_dates):
        res = close_store_day_in_tx(
            session,
            generation_id=generation_id,
            store=store,
            business_date=d,
            received_at=received_at,
            decision_at=decision_at,
            replica_id=replica_id,
            allow_early=False,
        )
        if not res.already_closed:
            closed_dates.append(d)

    return closed_dates


def close_store_day(
    session_factory: sessionmaker[Session],
    store_id: str,
    business_date: date,
    settings: Settings | None = None,
) -> DayCloseResponse:
    """Close a store business day transactionally under canonical store locking."""
    resolved = settings or get_settings()

    def _tx(session: Session) -> DayCloseResponse:
        acquire_writer_gate_shared(session)
        acquire_aggregate_locks(session, [LockKey("store", store_id)])
        clock_pair = capture_clock_pair(session, settings=resolved)

        store = session.execute(
            select(Store).where(Store.store_id == store_id)
        ).scalar_one_or_none()
        if store is None or not store.enabled:
            raise UnknownStoreError(f"Unknown or disabled store_id: {store_id}")

        active_gen = session.execute(
            text("SELECT active_generation_id FROM projection_control WHERE id = 1")
        ).scalar_one()

        return close_store_day_in_tx(
            session,
            generation_id=active_gen,
            store=store,
            business_date=business_date,
            received_at=clock_pair.received_at,
            decision_at=clock_pair.decision_at,
            replica_id=resolved.replica_id,
            allow_early=resolved.app_simulation_mode,
        )

    return run_in_tx_with_retry(session_factory, _tx, settings=resolved)


def run_due_store_closes(
    session_factory: sessionmaker[Session],
    settings: Settings | None = None,
) -> dict[str, list[date]]:
    """Close all due open store business days across enabled stores using shared service logic."""
    resolved = settings or get_settings()
    with session_factory() as read_sess:
        store_ids = list(
            read_sess.execute(
                select(Store.store_id).where(Store.enabled.is_(True)).order_by(Store.store_id)
            )
            .scalars()
            .all()
        )

    closed_by_store: dict[str, list[date]] = {}
    for sid in store_ids:

        def _tx(session: Session, target_sid: str = sid) -> list[date]:
            acquire_writer_gate_shared(session)
            acquire_aggregate_locks(session, [LockKey("store", target_sid)])
            clock_pair = capture_clock_pair(session, settings=resolved)
            store = session.execute(
                select(Store).where(Store.store_id == target_sid)
            ).scalar_one_or_none()
            if store is None or not store.enabled:
                return []

            active_gen = session.execute(
                text("SELECT active_generation_id FROM projection_control WHERE id = 1")
            ).scalar_one()

            return ensure_due_closes_for_store_in_tx(
                session,
                generation_id=active_gen,
                store=store,
                received_at=clock_pair.received_at,
                decision_at=clock_pair.decision_at,
                replica_id=resolved.replica_id,
            )

        closed = run_in_tx_with_retry(session_factory, _tx, settings=resolved)
        if closed:
            closed_by_store[sid] = closed

    return closed_by_store


def get_store_day_totals(
    session_factory: sessionmaker[Session],
    store_id: str,
    business_date: date,
) -> StoreDayTotalsResponse:
    """Read store-day totals and linked adjustments in one REPEATABLE READ snapshot."""
    with session_factory() as session:
        session.connection(execution_options={"isolation_level": "REPEATABLE READ"})

        store = session.execute(
            select(Store).where(Store.store_id == store_id)
        ).scalar_one_or_none()
        if store is None:
            raise UnknownStoreError(f"Unknown store_id: {store_id}")

        active_gen = session.execute(
            text("SELECT active_generation_id FROM projection_control WHERE id = 1")
        ).scalar_one()

        totals = session.execute(
            select(StoreDayTotal).where(
                StoreDayTotal.generation_id == active_gen,
                StoreDayTotal.store_id == store_id,
                StoreDayTotal.business_date == business_date,
            )
        ).scalar_one_or_none()

        day_row = session.execute(
            select(StoreBusinessDay).where(
                StoreBusinessDay.generation_id == active_gen,
                StoreBusinessDay.store_id == store_id,
                StoreBusinessDay.business_date == business_date,
            )
        ).scalar_one_or_none()

        adjustment_rows = session.execute(
            select(StoreDayEntry)
            .where(
                StoreDayEntry.generation_id == active_gen,
                StoreDayEntry.store_id == store_id,
                StoreDayEntry.posting_business_date == business_date,
                StoreDayEntry.is_adjustment.is_(True),
            )
            .order_by(StoreDayEntry.entry_id.asc())
        ).scalars().all()

        return StoreDayTotalsResponse(
            store_id=store_id,
            business_date=business_date,
            generation_id=active_gen,
            gross_sales_minor=totals.gross_sales_minor if totals else 0,
            returns_minor=totals.returns_minor if totals else 0,
            voids_minor=totals.voids_minor if totals else 0,
            adjustments_minor=totals.adjustments_minor if totals else 0,
            net_total_minor=totals.net_total_minor if totals else 0,
            is_closed=day_row.status == "CLOSED" if day_row else False,
            close_event_id=day_row.close_event_id if day_row else None,
            closed_at=day_row.closed_at if day_row else None,
            adjustments=[
                LinkedAdjustmentOut(
                    entry_id=entry.entry_id,
                    event_id=entry.event_id,
                    economic_business_date=entry.economic_business_date,
                    posting_business_date=entry.posting_business_date,
                    amount_minor=entry.amount_minor,
                    related_sale_id=entry.related_sale_id,
                )
                for entry in adjustment_rows
            ],
        )
