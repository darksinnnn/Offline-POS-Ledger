"""Authoritative deterministic replay pipeline across all domains into a target generation."""

from __future__ import annotations

import heapq
from collections import defaultdict, deque
from dataclasses import dataclass
from datetime import date, datetime, timedelta

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.core.config import Settings, get_settings
from app.db.models import EventLog, EventOutcome
from app.projections.giftcards_writer import (
    apply_giftcard_load_event,
    apply_giftcard_redeem_event,
    apply_offline_allowance_issued_event,
    apply_offline_allowance_released_event,
)
from app.projections.live_writer import (
    apply_sale_return_void_event,
    seal_store_day_projection,
)
from app.projections.loyalty_writer import (
    apply_loyalty_event,
    apply_loyalty_opening_balance_event,
)
from app.schemas.common import EventType, OutcomeStatus
from app.schemas.events import BatchEventIn, ReturnPayload, SalePayload, VoidPayload

_MAX_SUPPORTED_LATE_WINDOW = timedelta(hours=48)
_SALE_RETURN_VOID_TYPES = {
    EventType.SALE.value,
    EventType.RETURN.value,
    EventType.VOID.value,
}


@dataclass(frozen=True, slots=True)
class ReplayStats:
    """Counts recorded during deterministic journal replay."""

    replayed_event_count: int
    accepted_count: int
    rejected_count: int
    pending_count: int
    resolved_pending_count: int


def order_events_deterministically(events: list[EventLog]) -> list[EventLog]:
    """Produce a deterministic replay sequence honoring per-store store_seq and ledger_seq.

    Within each store_id, events are ordered strictly by (store_seq ASC, ledger_seq ASC).
    Across independent stores and central (store_id IS NULL) events, a min-heap merges heads
    by minimum ledger_seq so causal cross-store / central order is preserved while guaranteeing
    that no per-store sequence overtakes an earlier store_seq even under non-global commit order.
    """
    store_queues: dict[str, deque[EventLog]] = defaultdict(deque)
    central_queue: deque[EventLog] = deque()

    by_store: dict[str, list[EventLog]] = defaultdict(list)
    for ev in events:
        if ev.store_id is None:
            central_queue.append(ev)
        else:
            by_store[ev.store_id].append(ev)

    for sid, rows in by_store.items():
        rows.sort(key=lambda r: (r.store_seq if r.store_seq is not None else 0, r.ledger_seq))
        store_queues[sid] = deque(rows)

    central_sorted = deque(sorted(central_queue, key=lambda r: r.ledger_seq))

    heap: list[tuple[int, str, EventLog]] = []
    if central_sorted:
        first_c = central_sorted.popleft()
        heapq.heappush(heap, (first_c.ledger_seq, "__CENTRAL__", first_c))

    for sid, q in store_queues.items():
        if q:
            first_s = q.popleft()
            heapq.heappush(heap, (first_s.ledger_seq, sid, first_s))

    ordered: list[EventLog] = []
    while heap:
        _, bucket, row = heapq.heappop(heap)
        ordered.append(row)
        if bucket == "__CENTRAL__":
            if central_sorted:
                nxt = central_sorted.popleft()
                heapq.heappush(heap, (nxt.ledger_seq, "__CENTRAL__", nxt))
        else:
            q = store_queues[bucket]
            if q:
                nxt = q.popleft()
                heapq.heappush(heap, (nxt.ledger_seq, bucket, nxt))

    return ordered


def _evaluate_persisted_intake_window(
    ev: EventLog,
    *,
    future_skew_tolerance_seconds: int,
) -> tuple[OutcomeStatus, str | None]:
    """Re-evaluate persisted intake lateness/future-skew guard for batch-originated events."""
    if ev.batch_id is None:
        return OutcomeStatus.ACCEPTED, None
    if ev.occurred_at - ev.decision_at > timedelta(seconds=future_skew_tolerance_seconds):
        return OutcomeStatus.REJECTED, "FUTURE_OCCURRED_AT"
    if (
        ev.event_type != EventType.GIFTCARD_REDEEM.value
        and ev.decision_at - ev.occurred_at > _MAX_SUPPORTED_LATE_WINDOW
    ):
        return OutcomeStatus.REJECTED, "LATE_BEYOND_SUPPORTED_WINDOW"
    return OutcomeStatus.ACCEPTED, None


def _extract_sale_ref_from_row(ev: EventLog) -> str | None:
    if ev.event_type == EventType.SALE.value:
        return str(ev.payload.get("sale_id"))
    if ev.event_type == EventType.RETURN.value:
        return str(ev.payload.get("original_sale_id"))
    if ev.event_type == EventType.VOID.value:
        return str(ev.payload.get("target_sale_id"))
    return None


def replay_event_log_to_generation(
    session: Session,
    *,
    target_generation_id: int,
    max_ledger_seq: int | None = None,
    settings: Settings | None = None,
) -> ReplayStats:
    """Replay committed immutable event_log records deterministically into target_generation_id."""
    resolved = settings or get_settings()

    stmt = select(EventLog).order_by(EventLog.ledger_seq.asc())
    if max_ledger_seq is not None:
        stmt = stmt.where(EventLog.ledger_seq <= max_ledger_seq)

    raw_events = list(session.execute(stmt).scalars().all())
    ordered_events = order_events_deterministically(raw_events)

    for ev in ordered_events:
        tw_status, tw_reason = _evaluate_persisted_intake_window(
            ev,
            future_skew_tolerance_seconds=resolved.future_clock_skew_tolerance_seconds,
        )
        if tw_status == OutcomeStatus.REJECTED:
            session.add(
                EventOutcome(
                    generation_id=target_generation_id,
                    event_id=ev.event_id,
                    event_ledger_seq=ev.ledger_seq,
                    status=OutcomeStatus.REJECTED.value,
                    reason_code=tw_reason,
                    sale_ref_id=_extract_sale_ref_from_row(ev),
                    posting_business_date=None,
                    resolved_by_ledger_seq=None,
                )
            )
            session.flush()
            continue

        if ev.event_type in _SALE_RETURN_VOID_TYPES:
            apply_sale_return_void_event(
                session,
                generation_id=target_generation_id,
                event_row=ev,
            )
        elif ev.event_type == EventType.BUSINESS_DAY_CLOSED.value:
            store_id = str(ev.payload["store_id"])
            bdate = date.fromisoformat(str(ev.payload["business_date"]))
            closed_at = datetime.fromisoformat(str(ev.payload["closed_at"]))
            seal_store_day_projection(
                session,
                generation_id=target_generation_id,
                store_id=store_id,
                business_date=bdate,
                close_event_id=ev.event_id,
                closed_at=closed_at,
            )
            session.add(
                EventOutcome(
                    generation_id=target_generation_id,
                    event_id=ev.event_id,
                    event_ledger_seq=ev.ledger_seq,
                    status=OutcomeStatus.ACCEPTED.value,
                    reason_code=None,
                    sale_ref_id=None,
                    posting_business_date=bdate,
                    resolved_by_ledger_seq=None,
                )
            )
            session.flush()
        elif ev.event_type == EventType.GIFTCARD_LOAD.value:
            apply_giftcard_load_event(
                session,
                generation_id=target_generation_id,
                event_row=ev,
            )
        elif ev.event_type == EventType.OFFLINE_ALLOWANCE_ISSUED.value:
            apply_offline_allowance_issued_event(
                session,
                generation_id=target_generation_id,
                event_row=ev,
            )
        elif ev.event_type == EventType.OFFLINE_ALLOWANCE_RELEASED.value:
            apply_offline_allowance_released_event(
                session,
                generation_id=target_generation_id,
                event_row=ev,
            )
        elif ev.event_type == EventType.GIFTCARD_REDEEM.value:
            apply_giftcard_redeem_event(
                session,
                generation_id=target_generation_id,
                event_row=ev,
            )
        elif ev.event_type == EventType.LOYALTY_OPENING_BALANCE.value:
            apply_loyalty_opening_balance_event(
                session,
                generation_id=target_generation_id,
                event_row=ev,
            )
        elif ev.event_type in {EventType.LOYALTY_EARN.value, EventType.LOYALTY_BURN.value}:
            apply_loyalty_event(
                session,
                generation_id=target_generation_id,
                event_row=ev,
            )
        else:
            raise ValueError(f"Unsupported event_type during replay: {ev.event_type}")

    status_counts = dict(
        session.execute(
            select(EventOutcome.status, func.count())
            .where(EventOutcome.generation_id == target_generation_id)
            .group_by(EventOutcome.status)
        ).all()
    )
    resolved_count = session.execute(
        select(func.count())
        .where(
            EventOutcome.generation_id == target_generation_id,
            EventOutcome.resolved_by_ledger_seq.is_not(None),
        )
    ).scalar_one()

    return ReplayStats(
        replayed_event_count=len(ordered_events),
        accepted_count=int(status_counts.get(OutcomeStatus.ACCEPTED.value, 0)),
        rejected_count=int(status_counts.get(OutcomeStatus.REJECTED.value, 0)),
        pending_count=int(status_counts.get(OutcomeStatus.PENDING_REFERENCE.value, 0)),
        resolved_pending_count=int(resolved_count),
    )
