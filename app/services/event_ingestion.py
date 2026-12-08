"""Transactional batch event intake, deduplication, canonical locking, and M2 dispatch."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Callable
from uuid import UUID

from sqlalchemy import select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session, sessionmaker

from app.core.canonical import compute_batch_fingerprint, compute_payload_hash
from app.core.clock import capture_clock_pair
from app.core.config import Settings, get_settings
from app.core.errors import BatchTooLargeError, EventIdReuseError, UnknownStoreError
from app.core.logging import get_logger, log_context
from app.db.models import EventBatch, EventLog, EventOutcome, Store, StoreStream
from app.domain.business_date import derive_business_date
from app.projections.giftcards_writer import apply_giftcard_redeem_event
from app.projections.live_writer import apply_sale_return_void_event
from app.schemas.common import (
    BatchIngestResponse,
    BatchItemResult,
    EventStatusResponse,
    OutcomeStatus,
    TerminalBatchEventType,
)
from app.schemas.events import (
    BatchEventIn,
    ReturnPayload,
    SalePayload,
    VoidPayload,
)
from app.services.day_close import ensure_due_closes_for_store_in_tx
from app.services.lock_manager import (
    LockKey,
    acquire_aggregate_locks,
    acquire_writer_gate_shared,
    extract_event_lock_keys,
    run_in_tx_with_retry,
)

logger = get_logger(__name__)

MAX_SUPPORTED_LATE_WINDOW = timedelta(hours=48)

_SALE_RETURN_VOID_TYPES = frozenset(
    {
        TerminalBatchEventType.SALE,
        TerminalBatchEventType.RETURN,
        TerminalBatchEventType.VOID,
    }
)


@dataclass(frozen=True, slots=True)
class _PreparedItem:
    index: int
    event: BatchEventIn
    payload_hash: str
    duplicate_of_index: int | None


def _extract_sale_ref_id(event: BatchEventIn) -> str | None:
    typed = event.typed_payload
    if isinstance(typed, SalePayload):
        return typed.sale_id
    if isinstance(typed, ReturnPayload):
        return typed.original_sale_id
    if isinstance(typed, VoidPayload):
        return typed.target_sale_id
    return None


def _prepare_batch(
    events: list[BatchEventIn],
    *,
    max_batch_size: int,
) -> tuple[list[_PreparedItem], list[_PreparedItem], str]:
    """Validate batch size, canonicalize payloads, and collapse in-batch repeats."""
    if len(events) > max_batch_size:
        raise BatchTooLargeError(
            f"Batch size {len(events)} exceeds configured limit {max_batch_size}"
        )

    seen_hashes: dict[UUID, tuple[int, str]] = {}
    prepared: list[_PreparedItem] = []
    retained: list[_PreparedItem] = []

    for idx, ev in enumerate(events):
        payload_hash = compute_payload_hash(ev)
        prior = seen_hashes.get(ev.event_id)
        if prior is not None:
            first_idx, prior_hash = prior
            if prior_hash != payload_hash:
                raise EventIdReuseError(
                    f"Conflicting payloads for repeated event_id {ev.event_id} within batch"
                )
            prepared.append(
                _PreparedItem(
                    index=idx,
                    event=ev,
                    payload_hash=payload_hash,
                    duplicate_of_index=first_idx,
                )
            )
            continue

        seen_hashes[ev.event_id] = (idx, payload_hash)
        item = _PreparedItem(
            index=idx,
            event=ev,
            payload_hash=payload_hash,
            duplicate_of_index=None,
        )
        prepared.append(item)
        retained.append(item)

    fingerprint = compute_batch_fingerprint(
        [(item.event.event_id, item.payload_hash) for item in retained]
    )
    return prepared, retained, fingerprint


def _evaluate_intake_time_window(
    event: BatchEventIn,
    *,
    decision_at,
    future_skew_tolerance_seconds: int,
) -> tuple[OutcomeStatus, str | None]:
    """Enforce PRD §3.2 48-hour lateness window and future-clock skew guard.

    For offline giftcard_redeem, reconciliation_deadline (= expires_at + 48h) governs
    sync acceptance inside apply_giftcard_redeem_event (PRD §3.7).
    """
    if event.occurred_at - decision_at > timedelta(seconds=future_skew_tolerance_seconds):
        return OutcomeStatus.REJECTED, "FUTURE_OCCURRED_AT"
    if (
        event.event_type != TerminalBatchEventType.GIFTCARD_REDEEM
        and decision_at - event.occurred_at > MAX_SUPPORTED_LATE_WINDOW
    ):
        return OutcomeStatus.REJECTED, "LATE_BEYOND_SUPPORTED_WINDOW"
    return OutcomeStatus.ACCEPTED, None


def ingest_batch(
    session_factory: sessionmaker[Session],
    events: list[BatchEventIn],
    settings: Settings | None = None,
    *,
    on_after_journal_hook: Callable[[Session], None] | None = None,
) -> BatchIngestResponse:
    """Ingest a batch of terminal events in one atomic, retry-safe PostgreSQL transaction."""
    resolved = settings or get_settings()
    prepared, retained, request_fingerprint = _prepare_batch(
        events, max_batch_size=resolved.batch_max_size
    )
    batch_id = uuid.uuid4()

    def _tx(session: Session) -> BatchIngestResponse:
        with log_context(batch_id=str(batch_id)):
            acquire_writer_gate_shared(session)

            active_gen = session.execute(
                text("SELECT active_generation_id FROM projection_control WHERE id = 1")
            ).scalar_one()

            # Canonical lock phase 1: lock all sale_ref keys first
            all_keys: list[LockKey] = []
            sale_ids_in_batch: list[str] = []
            for item in retained:
                item_keys = extract_event_lock_keys(item.event)
                all_keys.extend(item_keys)
                if item.event.event_type == TerminalBatchEventType.SALE:
                    assert isinstance(item.event.typed_payload, SalePayload)
                    sale_ids_in_batch.append(item.event.typed_payload.sale_id)

            sale_ref_keys = [k for k in all_keys if k.aggregate_type == "sale_ref"]
            other_keys = [k for k in all_keys if k.aggregate_type != "sale_ref"]

            acquire_aggregate_locks(session, sale_ref_keys)

            # While sale_ref locks are held, discover source stores and dates of pending
            # returns/voids so their store locks are acquired in canonical order (ARCHITECTURE §4.1).
            pending_dates_by_store: dict[str, set[date]] = {}
            if sale_ids_in_batch:
                pending_rows = session.execute(
                    select(EventLog.store_id, EventLog.economic_business_date)
                    .join(
                        EventOutcome,
                        (EventOutcome.event_id == EventLog.event_id)
                        & (EventOutcome.event_ledger_seq == EventLog.ledger_seq),
                    )
                    .where(
                        EventOutcome.generation_id == active_gen,
                        EventOutcome.status == OutcomeStatus.PENDING_REFERENCE.value,
                        EventOutcome.sale_ref_id.in_(sorted(set(sale_ids_in_batch))),
                    )
                ).all()
                for p_store_id, p_econ_date in pending_rows:
                    if p_store_id is not None:
                        other_keys.append(LockKey("store", p_store_id))
                        if p_econ_date is not None:
                            pending_dates_by_store.setdefault(p_store_id, set()).add(p_econ_date)

            # Canonical lock phase 2: store -> giftcard -> loyalty
            acquire_aggregate_locks(session, other_keys)

            clock_pair = capture_clock_pair(session, settings=resolved)

            store_ids = sorted(
                {k.aggregate_id for k in other_keys if k.aggregate_type == "store"}
            )
            stores_by_id: dict[str, Store] = {}
            if store_ids:
                store_rows = session.execute(
                    select(Store).where(Store.store_id.in_(store_ids))
                ).scalars().all()
                stores_by_id = {row.store_id: row for row in store_rows}
                for sid in store_ids:
                    store_row = stores_by_id.get(sid)
                    if store_row is None or not store_row.enabled:
                        raise UnknownStoreError(f"Unknown or disabled store_id: {sid}")

            retained_ids = [item.event.event_id for item in retained]
            existing_rows = session.execute(
                select(EventLog, EventOutcome)
                .outerjoin(
                    EventOutcome,
                    (EventOutcome.event_id == EventLog.event_id)
                    & (EventOutcome.event_ledger_seq == EventLog.ledger_seq)
                    & (EventOutcome.generation_id == active_gen),
                )
                .where(EventLog.event_id.in_(retained_ids))
            ).all()
            existing_by_id: dict[UUID, tuple[EventLog, EventOutcome | None]] = {
                ev_row.event_id: (ev_row, out_row) for ev_row, out_row in existing_rows
            }

            new_items: list[_PreparedItem] = []
            for item in retained:
                existing = existing_by_id.get(item.event.event_id)
                if existing is None:
                    new_items.append(item)
                else:
                    existing_log, _ = existing
                    if existing_log.payload_hash != item.payload_hash:
                        raise EventIdReuseError(
                            f"Event ID {item.event.event_id} already exists with a different canonical payload"
                        )

            # Derive economic business dates for new events and run due 02:00 store closes
            # under each locked store BEFORE posting events.
            econ_date_by_index: dict[int, date] = {}
            time_window_by_index: dict[int, tuple[OutcomeStatus, str | None]] = {}
            target_dates_by_store: dict[str, set[date]] = {
                sid: set(dates) for sid, dates in pending_dates_by_store.items()
            }

            for item in new_items:
                store_row = stores_by_id[item.event.store_id]
                econ_date = derive_business_date(
                    item.event.occurred_at,
                    store_row.timezone,
                    store_row.cutoff_minute,
                )
                econ_date_by_index[item.index] = econ_date
                tw_status, tw_reason = _evaluate_intake_time_window(
                    item.event,
                    decision_at=clock_pair.decision_at,
                    future_skew_tolerance_seconds=resolved.future_clock_skew_tolerance_seconds,
                )
                time_window_by_index[item.index] = (tw_status, tw_reason)
                if tw_status != OutcomeStatus.REJECTED:
                    target_dates_by_store.setdefault(store_row.store_id, set()).add(econ_date)

            for sid in store_ids:
                ensure_due_closes_for_store_in_tx(
                    session,
                    generation_id=active_gen,
                    store=stores_by_id[sid],
                    received_at=clock_pair.received_at,
                    decision_at=clock_pair.decision_at,
                    replica_id=resolved.replica_id,
                    target_economic_dates=target_dates_by_store.get(sid, ()),
                )

            store_seq_map: dict[str, int] = {}
            new_store_ids = sorted({item.event.store_id for item in new_items})
            if new_items:
                batch_row = EventBatch(
                    batch_id=batch_id,
                    received_at=clock_pair.received_at,
                    decision_at=clock_pair.decision_at,
                    item_count=len(events),
                    request_fingerprint=request_fingerprint,
                    replica_id=resolved.replica_id,
                )
                session.add(batch_row)
                session.flush()

                session.execute(
                    pg_insert(StoreStream)
                    .values([{"store_id": sid, "last_store_seq": 0} for sid in new_store_ids])
                    .on_conflict_do_nothing(index_elements=["store_id"])
                )
                stream_rows = session.execute(
                    select(StoreStream).where(StoreStream.store_id.in_(new_store_ids))
                ).scalars().all()
                store_seq_map = {row.store_id: row.last_store_seq for row in stream_rows}

            retained_results_by_index: dict[int, tuple[BatchItemResult, bool]] = {}
            new_event_ids_by_index: dict[int, UUID] = {}
            flagged_indices: set[int] = set()

            for item in retained:
                if item.event.event_id in existing_by_id:
                    _, existing_outcome = existing_by_id[item.event.event_id]
                    status_val = (
                        OutcomeStatus(existing_outcome.status)
                        if existing_outcome is not None
                        else OutcomeStatus.ACCEPTED
                    )
                    reason_val = (
                        existing_outcome.reason_code if existing_outcome is not None else None
                    )
                    retained_results_by_index[item.index] = (
                        BatchItemResult(
                            event_id=item.event.event_id,
                            status=status_val,
                            reason=reason_val,
                        ),
                        True,  # db duplicate
                    )
                    continue

                store_id = item.event.store_id
                store_row = stores_by_id[store_id]
                next_seq = store_seq_map[store_id] + 1
                store_seq_map[store_id] = next_seq
                econ_date = econ_date_by_index[item.index]

                log_row = EventLog(
                    event_id=item.event.event_id,
                    payload_hash=item.payload_hash,
                    event_type=item.event.event_type.value,
                    batch_id=batch_id,
                    store_id=store_id,
                    terminal_id=item.event.terminal_id,
                    occurred_at=item.event.occurred_at,
                    received_at=clock_pair.received_at,
                    decision_at=clock_pair.decision_at,
                    economic_business_date=econ_date,
                    store_timezone=store_row.timezone,
                    store_cutoff_minute=store_row.cutoff_minute,
                    store_seq=next_seq,
                    schema_version=1,
                    payload=item.event.typed_payload.model_dump(mode="json"),
                )
                session.add(log_row)
                session.flush()

                tw_status, tw_reason = time_window_by_index[item.index]
                sale_ref_id = _extract_sale_ref_id(item.event)

                if tw_status == OutcomeStatus.REJECTED:
                    outcome_row = EventOutcome(
                        generation_id=active_gen,
                        event_id=log_row.event_id,
                        event_ledger_seq=log_row.ledger_seq,
                        status=OutcomeStatus.REJECTED.value,
                        reason_code=tw_reason,
                        sale_ref_id=sale_ref_id,
                        posting_business_date=None,
                        resolved_by_ledger_seq=None,
                    )
                    session.add(outcome_row)
                    session.flush()
                    outcome_status, reason_code = OutcomeStatus.REJECTED, tw_reason
                elif item.event.event_type in _SALE_RETURN_VOID_TYPES:
                    outcome_status, reason_code, _ = apply_sale_return_void_event(
                        session,
                        generation_id=active_gen,
                        event_row=log_row,
                    )
                elif item.event.event_type == TerminalBatchEventType.GIFTCARD_REDEEM:
                    outcome_status, reason_code, is_flagged = apply_giftcard_redeem_event(
                        session,
                        generation_id=active_gen,
                        event_row=log_row,
                    )
                    if is_flagged:
                        flagged_indices.add(item.index)
                else:
                    # Loyalty domain processor is implemented in M4.
                    outcome_row = EventOutcome(
                        generation_id=active_gen,
                        event_id=log_row.event_id,
                        event_ledger_seq=log_row.ledger_seq,
                        status=OutcomeStatus.ACCEPTED.value,
                        reason_code=None,
                        sale_ref_id=sale_ref_id,
                        posting_business_date=None,
                        resolved_by_ledger_seq=None,
                    )
                    session.add(outcome_row)
                    session.flush()
                    outcome_status, reason_code = OutcomeStatus.ACCEPTED, None

                new_event_ids_by_index[item.index] = log_row.event_id
                retained_results_by_index[item.index] = (
                    BatchItemResult(
                        event_id=item.event.event_id,
                        status=outcome_status,
                        reason=reason_code,
                    ),
                    False,
                )

            if new_items:
                for sid, final_seq in store_seq_map.items():
                    session.execute(
                        text(
                            "UPDATE store_streams SET last_store_seq = :seq WHERE store_id = :sid"
                        ),
                        {"seq": final_seq, "sid": sid},
                    )
                if on_after_journal_hook is not None:
                    on_after_journal_hook(session)

                # Refresh final outcomes for new events in case an earlier item in the same
                # batch was resolved (accepted/rejected) by a later sale in the same batch.
                final_outcomes = session.execute(
                    select(EventOutcome).where(
                        EventOutcome.generation_id == active_gen,
                        EventOutcome.event_id.in_(list(new_event_ids_by_index.values())),
                    )
                ).scalars().all()
                by_eid = {row.event_id: row for row in final_outcomes}
                for idx, eid in new_event_ids_by_index.items():
                    row = by_eid[eid]
                    retained_results_by_index[idx] = (
                        BatchItemResult(
                            event_id=eid,
                            status=OutcomeStatus(row.status),
                            reason=row.reason_code,
                        ),
                        False,
                    )

            accepted = 0
            duplicates = 0
            pending = 0
            rejected = 0
            flagged = len(flagged_indices)
            items_out: list[BatchItemResult] = []

            for prep in prepared:
                if prep.duplicate_of_index is not None:
                    first_res, _ = retained_results_by_index[prep.duplicate_of_index]
                    duplicates += 1
                    items_out.append(
                        BatchItemResult(
                            event_id=prep.event.event_id,
                            status=first_res.status,
                            reason=first_res.reason,
                        )
                    )
                else:
                    res, is_db_dup = retained_results_by_index[prep.index]
                    items_out.append(res)
                    if is_db_dup:
                        duplicates += 1
                    elif res.status == OutcomeStatus.ACCEPTED:
                        accepted += 1
                    elif res.status == OutcomeStatus.PENDING_REFERENCE:
                        pending += 1
                    elif res.status == OutcomeStatus.REJECTED:
                        rejected += 1

            logger.info(
                "Batch processed",
                extra={
                    "accepted": accepted,
                    "duplicates": duplicates,
                    "pending": pending,
                    "rejected": rejected,
                    "item_count": len(events),
                },
            )

            return BatchIngestResponse(
                batch_id=batch_id,
                accepted=accepted,
                duplicates=duplicates,
                pending=pending,
                rejected=rejected,
                flagged=flagged,
                items=items_out,
            )

    return run_in_tx_with_retry(session_factory, _tx, settings=resolved)


def get_event_status(
    session_factory: sessionmaker[Session],
    event_id: UUID,
) -> EventStatusResponse | None:
    """Read an event's immutable journal metadata and active-generation outcome."""
    with session_factory() as session:
        session.connection(execution_options={"isolation_level": "REPEATABLE READ"})
        active_gen = session.execute(
            text("SELECT active_generation_id FROM projection_control WHERE id = 1")
        ).scalar_one()

        row = session.execute(
            select(EventLog, EventOutcome)
            .outerjoin(
                EventOutcome,
                (EventOutcome.event_id == EventLog.event_id)
                & (EventOutcome.event_ledger_seq == EventLog.ledger_seq)
                & (EventOutcome.generation_id == active_gen),
            )
            .where(EventLog.event_id == event_id)
        ).one_or_none()

        if row is None:
            return None

        ev_log, outcome = row
        status_val = (
            OutcomeStatus(outcome.status) if outcome is not None else OutcomeStatus.ACCEPTED
        )
        return EventStatusResponse(
            event_id=ev_log.event_id,
            event_type=ev_log.event_type,
            ledger_seq=ev_log.ledger_seq,
            store_id=ev_log.store_id,
            terminal_id=ev_log.terminal_id,
            store_seq=ev_log.store_seq,
            occurred_at=ev_log.occurred_at,
            received_at=ev_log.received_at,
            decision_at=ev_log.decision_at,
            economic_business_date=ev_log.economic_business_date,
            status=status_val,
            reason_code=outcome.reason_code if outcome is not None else None,
            posting_business_date=outcome.posting_business_date if outcome is not None else None,
            resolved_by_ledger_seq=(
                outcome.resolved_by_ledger_seq if outcome is not None else None
            ),
        )
