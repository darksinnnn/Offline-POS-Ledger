"""Authoritative deterministic replay pipeline across all domains into a target generation."""

from __future__ import annotations

import heapq
from collections import defaultdict, deque
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from app.core.config import Settings, get_settings
from app.db.models import (
    EventLog,
    EventOutcome,
    GiftCard,
    GiftCardAudit,
    GiftCardLease,
    GiftCardLeaseSequence,
    LoyaltyAccount,
    LoyaltyAudit,
    LoyaltyComponent,
    ReturnIdentity,
    Sale,
    StoreBusinessDay,
    StoreDayEntry,
    StoreDayTotal,
    VoidIdentity,
)
from app.domain.giftcards import (
    RECONCILIATION_GRACE_WINDOW,
    compute_online_spendable_minor,
    validate_offline_redemption,
)
from app.domain.loyalty import (
    ONLINE_CENTRAL_COMPONENT_STORE_ID,
    compute_loyalty_status,
    validate_online_loyalty_burn,
)
from app.domain.sales import (
    SaleSnapshot,
    decide_return_against_sale,
    decide_void_against_sale,
)
from app.domain.totals import build_posting_effect
from app.schemas.common import EventType, OutcomeStatus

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


def _bulk_insert_chunks(
    session: Session,
    model: type[Any],
    rows: list[dict[str, Any]],
    chunk_size: int = 1000,
) -> None:
    """Insert materialized projection dicts into target generation via multi-row VALUES."""
    if not rows:
        return
    for start in range(0, len(rows), chunk_size):
        chunk = rows[start : start + chunk_size]
        all_keys = tuple(dict.fromkeys(k for row in chunk for k in row))
        if any(len(row) != len(all_keys) for row in chunk):
            chunk = [{k: row.get(k) for k in all_keys} for row in chunk]
        session.execute(pg_insert(model).values(chunk))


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

    days: dict[tuple[str, date], dict[str, Any]] = {}
    totals: dict[tuple[str, date], dict[str, Any]] = {}
    entries: list[dict[str, Any]] = []
    sales_map: dict[str, dict[str, Any]] = {}
    return_ids: dict[str, dict[str, Any]] = {}
    void_ids: dict[str, dict[str, Any]] = {}
    pending_by_sale: dict[str, list[EventLog]] = defaultdict(list)

    cards: dict[str, dict[str, Any]] = {}
    leases: dict[str, dict[str, Any]] = {}
    leases_by_card: dict[str, list[dict[str, Any]]] = defaultdict(list)
    seen_lease_seqs: set[tuple[str, int]] = set()
    lease_seqs: list[dict[str, Any]] = []
    gc_audits: list[dict[str, Any]] = []

    loy_accounts: dict[str, dict[str, Any]] = {}
    loy_components: dict[tuple[str, str], dict[str, Any]] = {}
    loy_audits: list[dict[str, Any]] = []

    outcomes: dict[UUID, dict[str, Any]] = {}

    def set_outcome(
        *,
        event_id: UUID,
        ledger_seq: int,
        status: OutcomeStatus,
        reason_code: str | None = None,
        sale_ref_id: str | None = None,
        posting_business_date: date | None = None,
        resolved_by_ledger_seq: int | None = None,
    ) -> None:
        outcomes[event_id] = {
            "generation_id": target_generation_id,
            "event_id": event_id,
            "event_ledger_seq": ledger_seq,
            "status": status.value,
            "reason_code": reason_code,
            "sale_ref_id": sale_ref_id,
            "posting_business_date": posting_business_date,
            "resolved_by_ledger_seq": resolved_by_ledger_seq,
        }

    def ensure_day(sid: str, bdate: date) -> None:
        key = (sid, bdate)
        if key not in days:
            days[key] = {
                "generation_id": target_generation_id,
                "store_id": sid,
                "business_date": bdate,
                "status": "OPEN",
                "close_event_id": None,
                "closed_at": None,
            }
        if key not in totals:
            totals[key] = {
                "generation_id": target_generation_id,
                "store_id": sid,
                "business_date": bdate,
                "gross_sales_minor": 0,
                "returns_minor": 0,
                "voids_minor": 0,
                "adjustments_minor": 0,
                "net_total_minor": 0,
                "is_closed": False,
            }

    def resolve_posting_date(sid: str, econ_date: date) -> tuple[date, bool]:
        econ_day = days.get((sid, econ_date))
        if econ_day is None or econ_day["status"] == "OPEN":
            ensure_day(sid, econ_date)
            return econ_date, False
        cand = econ_date + timedelta(days=1)
        while True:
            row = days.get((sid, cand))
            if row is None or row["status"] == "OPEN":
                ensure_day(sid, cand)
                return cand, True
            cand += timedelta(days=1)

    def post_effect(
        *,
        event_id: UUID,
        sid: str,
        econ_date: date,
        category: str,
        magnitude_minor: int,
        related_sale_id: str | None,
    ) -> date:
        posting_date, is_closed_econ = resolve_posting_date(sid, econ_date)
        effect = build_posting_effect(
            category=category,  # type: ignore[arg-type]
            magnitude_minor=magnitude_minor,
            is_closed_economic_day=is_closed_econ,
            related_sale_id=related_sale_id,
        )
        entries.append(
            {
                "generation_id": target_generation_id,
                "event_id": event_id,
                "store_id": sid,
                "economic_business_date": econ_date,
                "posting_business_date": posting_date,
                "entry_type": effect.entry_type,
                "amount_minor": effect.amount_minor,
                "is_adjustment": effect.is_adjustment,
                "related_sale_id": effect.related_sale_id,
            }
        )
        tot = totals[(sid, posting_date)]
        if effect.entry_type == "SALE":
            tot["gross_sales_minor"] += effect.amount_minor
            tot["net_total_minor"] += effect.amount_minor
        elif effect.entry_type == "RETURN":
            tot["returns_minor"] += effect.amount_minor
            tot["net_total_minor"] -= effect.amount_minor
        elif effect.entry_type == "VOID":
            tot["voids_minor"] += effect.amount_minor
            tot["net_total_minor"] -= effect.amount_minor
        else:
            tot["adjustments_minor"] += effect.amount_minor
            tot["net_total_minor"] += effect.amount_minor
        return posting_date

    def to_sale_snapshot(srow: dict[str, Any]) -> SaleSnapshot:
        return SaleSnapshot(
            sale_id=srow["sale_id"],
            store_id=srow["store_id"],
            original_amount_minor=srow["original_amount_minor"],
            accepted_returns_minor=srow["accepted_returns_minor"],
            is_voided=srow["void_event_id"] is not None,
        )

    def apply_ret(srow: dict[str, Any], ev_item: EventLog, *, resolved_seq: int | None) -> None:
        assert ev_item.store_id is not None and ev_item.economic_business_date is not None
        ret_id = ev_item.payload["return_id"]
        ret_amount = int(ev_item.payload["amount_minor"])
        sid_ref = srow["sale_id"]
        decision = decide_return_against_sale(
            to_sale_snapshot(srow),
            ret_amount,
            duplicate_return_id=(ret_id in return_ids),
        )
        if not decision.accepted:
            set_outcome(
                event_id=ev_item.event_id,
                ledger_seq=ev_item.ledger_seq,
                status=OutcomeStatus.REJECTED,
                reason_code=decision.reason_code,
                sale_ref_id=sid_ref,
                resolved_by_ledger_seq=resolved_seq,
            )
            return
        return_ids[ret_id] = {
            "generation_id": target_generation_id,
            "return_id": ret_id,
            "original_sale_id": sid_ref,
            "store_id": ev_item.store_id,
            "amount_minor": ret_amount,
            "event_id": ev_item.event_id,
        }
        srow["accepted_returns_minor"] += ret_amount
        pdate = post_effect(
            event_id=ev_item.event_id,
            sid=ev_item.store_id,
            econ_date=ev_item.economic_business_date,
            category="RETURN",
            magnitude_minor=ret_amount,
            related_sale_id=sid_ref,
        )
        set_outcome(
            event_id=ev_item.event_id,
            ledger_seq=ev_item.ledger_seq,
            status=OutcomeStatus.ACCEPTED,
            sale_ref_id=sid_ref,
            posting_business_date=pdate,
            resolved_by_ledger_seq=resolved_seq,
        )

    def apply_void(srow: dict[str, Any], ev_item: EventLog, *, resolved_seq: int | None) -> None:
        assert ev_item.store_id is not None and ev_item.economic_business_date is not None
        void_id = ev_item.payload["void_id"]
        sid_ref = srow["sale_id"]
        decision = decide_void_against_sale(
            to_sale_snapshot(srow),
            ev_item.store_id,
            duplicate_void_id=(void_id in void_ids),
        )
        if not decision.accepted:
            set_outcome(
                event_id=ev_item.event_id,
                ledger_seq=ev_item.ledger_seq,
                status=OutcomeStatus.REJECTED,
                reason_code=decision.reason_code,
                sale_ref_id=sid_ref,
                resolved_by_ledger_seq=resolved_seq,
            )
            return
        void_ids[void_id] = {
            "generation_id": target_generation_id,
            "void_id": void_id,
            "target_sale_id": sid_ref,
            "store_id": ev_item.store_id,
            "event_id": ev_item.event_id,
        }
        srow["void_event_id"] = ev_item.event_id
        pdate = post_effect(
            event_id=ev_item.event_id,
            sid=ev_item.store_id,
            econ_date=ev_item.economic_business_date,
            category="VOID",
            magnitude_minor=srow["original_amount_minor"],
            related_sale_id=sid_ref,
        )
        set_outcome(
            event_id=ev_item.event_id,
            ledger_seq=ev_item.ledger_seq,
            status=OutcomeStatus.ACCEPTED,
            sale_ref_id=sid_ref,
            posting_business_date=pdate,
            resolved_by_ledger_seq=resolved_seq,
        )

    def ensure_loy_account(aid: str, ev_item: EventLog) -> dict[str, Any]:
        acc = loy_accounts.get(aid)
        if acc is None:
            acc = {
                "generation_id": target_generation_id,
                "account_id": aid,
                "opening_balance_points": 0,
                "has_opening_balance": False,
                "opening_balance_event_id": None,
                "total_earned_points": 0,
                "total_burned_points": 0,
                "current_balance_points": 0,
                "status": "ACTIVE",
                "debt_points": 0,
                "created_event_id": ev_item.event_id,
                "last_event_id": ev_item.event_id,
                "updated_at": ev_item.decision_at,
            }
            loy_accounts[aid] = acc
        return acc

    def recompute_loy_account(acc: dict[str, Any], ev_item: EventLog) -> None:
        bal = (
            acc["opening_balance_points"]
            + acc["total_earned_points"]
            - acc["total_burned_points"]
        )
        acc["current_balance_points"] = bal
        st, debt = compute_loyalty_status(bal)
        acc["status"] = st
        acc["debt_points"] = debt
        acc["last_event_id"] = ev_item.event_id
        acc["updated_at"] = ev_item.decision_at

    for ev in ordered_events:
        tw_status, tw_reason = _evaluate_persisted_intake_window(
            ev,
            future_skew_tolerance_seconds=resolved.future_clock_skew_tolerance_seconds,
        )
        if tw_status == OutcomeStatus.REJECTED:
            set_outcome(
                event_id=ev.event_id,
                ledger_seq=ev.ledger_seq,
                status=OutcomeStatus.REJECTED,
                reason_code=tw_reason,
                sale_ref_id=_extract_sale_ref_from_row(ev),
            )
            continue

        etype = ev.event_type
        pl = ev.payload

        if etype == EventType.SALE.value:
            assert ev.store_id is not None and ev.economic_business_date is not None
            sale_id = pl["sale_id"]
            if sale_id in sales_map:
                set_outcome(
                    event_id=ev.event_id,
                    ledger_seq=ev.ledger_seq,
                    status=OutcomeStatus.REJECTED,
                    reason_code="DUPLICATE_SALE_ID",
                    sale_ref_id=sale_id,
                )
                continue
            amount_minor = int(pl["amount_minor"])
            srow = {
                "generation_id": target_generation_id,
                "sale_id": sale_id,
                "store_id": ev.store_id,
                "original_amount_minor": amount_minor,
                "accepted_returns_minor": 0,
                "sale_event_id": ev.event_id,
                "void_event_id": None,
            }
            sales_map[sale_id] = srow
            sale_pdate = post_effect(
                event_id=ev.event_id,
                sid=ev.store_id,
                econ_date=ev.economic_business_date,
                category="SALE",
                magnitude_minor=amount_minor,
                related_sale_id=sale_id,
            )
            set_outcome(
                event_id=ev.event_id,
                ledger_seq=ev.ledger_seq,
                status=OutcomeStatus.ACCEPTED,
                sale_ref_id=sale_id,
                posting_business_date=sale_pdate,
            )
            parked = pending_by_sale.pop(sale_id, None)
            if parked:
                parked.sort(key=lambda r: r.ledger_seq)
                for pv in parked:
                    if pv.event_type == EventType.VOID.value:
                        apply_void(srow, pv, resolved_seq=ev.ledger_seq)
                for pr in parked:
                    if pr.event_type == EventType.RETURN.value:
                        apply_ret(srow, pr, resolved_seq=ev.ledger_seq)

        elif etype == EventType.RETURN.value:
            ret_id = pl["return_id"]
            sale_id = pl["original_sale_id"]
            if ret_id in return_ids:
                set_outcome(
                    event_id=ev.event_id,
                    ledger_seq=ev.ledger_seq,
                    status=OutcomeStatus.REJECTED,
                    reason_code="DUPLICATE_RETURN_ID",
                    sale_ref_id=sale_id,
                )
                continue
            srow = sales_map.get(sale_id)
            if srow is None:
                set_outcome(
                    event_id=ev.event_id,
                    ledger_seq=ev.ledger_seq,
                    status=OutcomeStatus.PENDING_REFERENCE,
                    sale_ref_id=sale_id,
                )
                pending_by_sale[sale_id].append(ev)
                continue
            apply_ret(srow, ev, resolved_seq=None)

        elif etype == EventType.VOID.value:
            void_id = pl["void_id"]
            sale_id = pl["target_sale_id"]
            if void_id in void_ids:
                set_outcome(
                    event_id=ev.event_id,
                    ledger_seq=ev.ledger_seq,
                    status=OutcomeStatus.REJECTED,
                    reason_code="DUPLICATE_VOID_ID",
                    sale_ref_id=sale_id,
                )
                continue
            srow = sales_map.get(sale_id)
            if srow is None:
                set_outcome(
                    event_id=ev.event_id,
                    ledger_seq=ev.ledger_seq,
                    status=OutcomeStatus.PENDING_REFERENCE,
                    sale_ref_id=sale_id,
                )
                pending_by_sale[sale_id].append(ev)
                continue
            apply_void(srow, ev, resolved_seq=None)

        elif etype == EventType.BUSINESS_DAY_CLOSED.value:
            sid = str(pl["store_id"])
            bdate = date.fromisoformat(str(pl["business_date"]))
            closed_at = datetime.fromisoformat(str(pl["closed_at"]))
            ensure_day(sid, bdate)
            drow = days[(sid, bdate)]
            if drow["status"] == "OPEN":
                drow["status"] = "CLOSED"
                drow["close_event_id"] = ev.event_id
                drow["closed_at"] = closed_at
            totals[(sid, bdate)]["is_closed"] = True
            set_outcome(
                event_id=ev.event_id,
                ledger_seq=ev.ledger_seq,
                status=OutcomeStatus.ACCEPTED,
                posting_business_date=bdate,
            )

        elif etype == EventType.GIFTCARD_LOAD.value:
            cid = pl["card_id"]
            amount_minor = int(pl["amount_minor"])
            card = cards.get(cid)
            if card is None:
                card = {
                    "generation_id": target_generation_id,
                    "card_id": cid,
                    "current_balance_minor": amount_minor,
                    "max_exposure_minor": int(pl["max_exposure_minor"]),
                    "max_store_allowance_minor": int(pl["max_store_allowance_minor"]),
                    "status": "ACTIVE",
                    "overspend_minor": 0,
                    "created_event_id": ev.event_id,
                    "last_event_id": ev.event_id,
                    "updated_at": ev.decision_at,
                }
                cards[cid] = card
                gc_audits.append(
                    {
                        "generation_id": target_generation_id,
                        "card_id": cid,
                        "event_id": ev.event_id,
                        "audit_type": "CARD_CREATED",
                        "amount_minor": amount_minor,
                        "balance_after_minor": amount_minor,
                        "overspend_minor": 0,
                        "created_at": ev.decision_at,
                    }
                )
            else:
                was_overspent = card["status"] == "OVERSPENT"
                new_balance = card["current_balance_minor"] + amount_minor
                card["current_balance_minor"] = new_balance
                card["last_event_id"] = ev.event_id
                card["updated_at"] = ev.decision_at
                if new_balance >= 0:
                    card["status"] = "ACTIVE"
                    card["overspend_minor"] = 0
                else:
                    card["status"] = "OVERSPENT"
                    card["overspend_minor"] = -new_balance
                gc_audits.append(
                    {
                        "generation_id": target_generation_id,
                        "card_id": cid,
                        "event_id": ev.event_id,
                        "audit_type": "CARD_LOADED",
                        "amount_minor": amount_minor,
                        "balance_after_minor": new_balance,
                        "overspend_minor": card["overspend_minor"],
                        "created_at": ev.decision_at,
                    }
                )
                if was_overspent and new_balance >= 0:
                    gc_audits.append(
                        {
                            "generation_id": target_generation_id,
                            "card_id": cid,
                            "event_id": ev.event_id,
                            "audit_type": "OVERSPEND_CLEARED",
                            "amount_minor": 0,
                            "balance_after_minor": new_balance,
                            "overspend_minor": 0,
                            "created_at": ev.decision_at,
                        }
                    )
            set_outcome(
                event_id=ev.event_id,
                ledger_seq=ev.ledger_seq,
                status=OutcomeStatus.ACCEPTED,
            )

        elif etype == EventType.OFFLINE_ALLOWANCE_ISSUED.value:
            lease_id = pl["lease_id"]
            cid = pl["card_id"]
            sid = pl["store_id"]
            tid = pl["terminal_id"]
            allowance_minor = int(pl["allowance_minor"])
            expires_at = datetime.fromisoformat(pl["expires_at"])
            reconciliation_deadline = expires_at + RECONCILIATION_GRACE_WINDOW
            card = cards[cid]
            card["last_event_id"] = ev.event_id
            card["updated_at"] = ev.decision_at
            lease = {
                "generation_id": target_generation_id,
                "lease_id": lease_id,
                "card_id": cid,
                "store_id": sid,
                "terminal_id": tid,
                "original_allowance_minor": allowance_minor,
                "remaining_allowance_minor": allowance_minor,
                "cumulative_redeemed_minor": 0,
                "issued_at": ev.decision_at,
                "expires_at": expires_at,
                "reconciliation_deadline": reconciliation_deadline,
                "status": "ACTIVE",
                "release_reason": None,
                "finalized_seq": None,
                "issued_event_id": ev.event_id,
                "released_event_id": None,
                "released_at": None,
            }
            leases[lease_id] = lease
            leases_by_card[cid].append(lease)
            gc_audits.append(
                {
                    "generation_id": target_generation_id,
                    "card_id": cid,
                    "event_id": ev.event_id,
                    "audit_type": "LEASE_ISSUED",
                    "amount_minor": allowance_minor,
                    "balance_after_minor": card["current_balance_minor"],
                    "overspend_minor": card["overspend_minor"],
                    "lease_id": lease_id,
                    "store_id": sid,
                    "terminal_id": tid,
                    "created_at": ev.decision_at,
                }
            )
            set_outcome(
                event_id=ev.event_id,
                ledger_seq=ev.ledger_seq,
                status=OutcomeStatus.ACCEPTED,
            )

        elif etype == EventType.OFFLINE_ALLOWANCE_RELEASED.value:
            lease_id = pl["lease_id"]
            cid = pl["card_id"]
            reason = pl["reason"]
            finalized_seq_raw = pl.get("finalized_seq")
            card = cards[cid]
            lease = leases[lease_id]
            released_unused = lease["remaining_allowance_minor"]
            lease["status"] = "RELEASED"
            lease["remaining_allowance_minor"] = 0
            lease["release_reason"] = reason
            lease["finalized_seq"] = int(finalized_seq_raw) if finalized_seq_raw is not None else None
            lease["released_event_id"] = ev.event_id
            lease["released_at"] = ev.decision_at
            card["last_event_id"] = ev.event_id
            card["updated_at"] = ev.decision_at
            gc_audits.append(
                {
                    "generation_id": target_generation_id,
                    "card_id": cid,
                    "event_id": ev.event_id,
                    "audit_type": "LEASE_RELEASED",
                    "amount_minor": released_unused,
                    "balance_after_minor": card["current_balance_minor"],
                    "overspend_minor": card["overspend_minor"],
                    "lease_id": lease_id,
                    "store_id": lease["store_id"],
                    "terminal_id": lease["terminal_id"],
                    "reason_code": reason,
                    "created_at": ev.decision_at,
                }
            )
            set_outcome(
                event_id=ev.event_id,
                ledger_seq=ev.ledger_seq,
                status=OutcomeStatus.ACCEPTED,
            )

        elif etype == EventType.GIFTCARD_REDEEM.value:
            cid = pl["card_id"]
            amount_minor = int(pl["amount_minor"])
            mode = pl["mode"]
            card = cards.get(cid)
            if mode == "online":
                if card is None:
                    set_outcome(
                        event_id=ev.event_id,
                        ledger_seq=ev.ledger_seq,
                        status=OutcomeStatus.REJECTED,
                        reason_code="CARD_NOT_FOUND",
                    )
                    continue
                total_reserved = sum(
                    l["remaining_allowance_minor"]
                    for l in leases_by_card[cid]
                    if l["status"] != "RELEASED"
                )
                spendable = compute_online_spendable_minor(
                    card["current_balance_minor"], total_reserved
                )
                if amount_minor > spendable:
                    set_outcome(
                        event_id=ev.event_id,
                        ledger_seq=ev.ledger_seq,
                        status=OutcomeStatus.REJECTED,
                        reason_code="INSUFFICIENT_FUNDS",
                    )
                    continue
                card["current_balance_minor"] -= amount_minor
                card["last_event_id"] = ev.event_id
                card["updated_at"] = ev.decision_at
                gc_audits.append(
                    {
                        "generation_id": target_generation_id,
                        "card_id": cid,
                        "event_id": ev.event_id,
                        "audit_type": "ONLINE_REDEEM",
                        "amount_minor": amount_minor,
                        "balance_after_minor": card["current_balance_minor"],
                        "overspend_minor": card["overspend_minor"],
                        "store_id": ev.store_id,
                        "terminal_id": ev.terminal_id,
                        "created_at": ev.decision_at,
                    }
                )
                set_outcome(
                    event_id=ev.event_id,
                    ledger_seq=ev.ledger_seq,
                    status=OutcomeStatus.ACCEPTED,
                    posting_business_date=ev.economic_business_date,
                )
            else:
                lease_id = pl["lease_id"]
                lease_seq = int(pl["lease_seq"])
                lease = leases.get(lease_id)
                if card is None or lease is None:
                    reason = "CARD_NOT_FOUND" if card is None else "LEASE_NOT_FOUND"
                    gc_audits.append(
                        {
                            "generation_id": target_generation_id,
                            "card_id": cid,
                            "event_id": ev.event_id,
                            "audit_type": "OFFLINE_EXCEPTION",
                            "amount_minor": amount_minor,
                            "balance_after_minor": card["current_balance_minor"] if card else 0,
                            "overspend_minor": card["overspend_minor"] if card else 0,
                            "lease_id": lease_id,
                            "store_id": ev.store_id,
                            "terminal_id": ev.terminal_id,
                            "reason_code": reason,
                            "created_at": ev.decision_at,
                        }
                    )
                    set_outcome(
                        event_id=ev.event_id,
                        ledger_seq=ev.ledger_seq,
                        status=OutcomeStatus.REJECTED,
                        reason_code=reason,
                    )
                    continue

                assert ev.store_id is not None and ev.terminal_id is not None
                is_owner_and_live = (
                    lease["card_id"] == cid
                    and lease["store_id"] == ev.store_id
                    and lease["terminal_id"] == ev.terminal_id
                    and lease["status"] != "RELEASED"
                )
                if is_owner_and_live and (lease_id, lease_seq) in seen_lease_seqs:
                    gc_audits.append(
                        {
                            "generation_id": target_generation_id,
                            "card_id": cid,
                            "event_id": ev.event_id,
                            "audit_type": "OFFLINE_EXCEPTION",
                            "amount_minor": amount_minor,
                            "balance_after_minor": card["current_balance_minor"],
                            "overspend_minor": card["overspend_minor"],
                            "lease_id": lease_id,
                            "store_id": ev.store_id,
                            "terminal_id": ev.terminal_id,
                            "reason_code": "DUPLICATE_LEASE_SEQ",
                            "created_at": ev.decision_at,
                        }
                    )
                    set_outcome(
                        event_id=ev.event_id,
                        ledger_seq=ev.ledger_seq,
                        status=OutcomeStatus.REJECTED,
                        reason_code="DUPLICATE_LEASE_SEQ",
                    )
                    continue

                decision = validate_offline_redemption(
                    lease_card_id=lease["card_id"],
                    lease_store_id=lease["store_id"],
                    lease_terminal_id=lease["terminal_id"],
                    lease_status=lease["status"],
                    lease_issued_at=lease["issued_at"],
                    lease_expires_at=lease["expires_at"],
                    lease_reconciliation_deadline=lease["reconciliation_deadline"],
                    lease_remaining_minor=lease["remaining_allowance_minor"],
                    event_card_id=cid,
                    event_store_id=ev.store_id,
                    event_terminal_id=ev.terminal_id,
                    occurred_at=ev.occurred_at,
                    decision_at=ev.decision_at,
                    amount_minor=amount_minor,
                )
                if is_owner_and_live:
                    seen_lease_seqs.add((lease_id, lease_seq))
                    lease_seqs.append(
                        {
                            "generation_id": target_generation_id,
                            "lease_id": lease_id,
                            "lease_seq": lease_seq,
                            "event_id": ev.event_id,
                            "outcome_status": (
                                OutcomeStatus.ACCEPTED.value
                                if decision.accepted
                                else OutcomeStatus.REJECTED.value
                            ),
                            "recorded_at": ev.decision_at,
                        }
                    )
                if not decision.accepted:
                    gc_audits.append(
                        {
                            "generation_id": target_generation_id,
                            "card_id": cid,
                            "event_id": ev.event_id,
                            "audit_type": "OFFLINE_EXCEPTION",
                            "amount_minor": amount_minor,
                            "balance_after_minor": card["current_balance_minor"],
                            "overspend_minor": card["overspend_minor"],
                            "lease_id": lease_id,
                            "store_id": ev.store_id,
                            "terminal_id": ev.terminal_id,
                            "reason_code": decision.reason_code,
                            "created_at": ev.decision_at,
                        }
                    )
                    set_outcome(
                        event_id=ev.event_id,
                        ledger_seq=ev.ledger_seq,
                        status=OutcomeStatus.REJECTED,
                        reason_code=decision.reason_code,
                    )
                    continue

                lease["remaining_allowance_minor"] -= amount_minor
                lease["cumulative_redeemed_minor"] += amount_minor
                if ev.decision_at >= lease["expires_at"] and lease["status"] == "ACTIVE":
                    lease["status"] = "AWAITING_RECONCILIATION"

                card["current_balance_minor"] -= amount_minor
                card["last_event_id"] = ev.event_id
                card["updated_at"] = ev.decision_at
                is_flagged = False
                if card["current_balance_minor"] < 0:
                    card["status"] = "OVERSPENT"
                    card["overspend_minor"] = -card["current_balance_minor"]
                    is_flagged = True

                gc_audits.append(
                    {
                        "generation_id": target_generation_id,
                        "card_id": cid,
                        "event_id": ev.event_id,
                        "audit_type": "OFFLINE_REDEEM",
                        "amount_minor": amount_minor,
                        "balance_after_minor": card["current_balance_minor"],
                        "overspend_minor": card["overspend_minor"],
                        "lease_id": lease_id,
                        "store_id": ev.store_id,
                        "terminal_id": ev.terminal_id,
                        "created_at": ev.decision_at,
                    }
                )
                if is_flagged:
                    gc_audits.append(
                        {
                            "generation_id": target_generation_id,
                            "card_id": cid,
                            "event_id": ev.event_id,
                            "audit_type": "OVERSPENT",
                            "amount_minor": card["overspend_minor"],
                            "balance_after_minor": card["current_balance_minor"],
                            "overspend_minor": card["overspend_minor"],
                            "lease_id": lease_id,
                            "store_id": ev.store_id,
                            "terminal_id": ev.terminal_id,
                            "reason_code": "OFFLINE_OVERSPEND",
                            "created_at": ev.decision_at,
                        }
                    )
                set_outcome(
                    event_id=ev.event_id,
                    ledger_seq=ev.ledger_seq,
                    status=OutcomeStatus.ACCEPTED,
                    posting_business_date=ev.economic_business_date,
                )

        elif etype == EventType.LOYALTY_OPENING_BALANCE.value:
            aid = pl["account_id"]
            pts = int(pl["points"])
            acc = loy_accounts.get(aid)
            if acc is not None and acc["has_opening_balance"]:
                set_outcome(
                    event_id=ev.event_id,
                    ledger_seq=ev.ledger_seq,
                    status=OutcomeStatus.REJECTED,
                    reason_code="OPENING_BALANCE_ALREADY_SET",
                )
                continue
            if acc is None:
                acc = {
                    "generation_id": target_generation_id,
                    "account_id": aid,
                    "opening_balance_points": pts,
                    "has_opening_balance": True,
                    "opening_balance_event_id": ev.event_id,
                    "total_earned_points": 0,
                    "total_burned_points": 0,
                    "current_balance_points": pts,
                    "status": "ACTIVE",
                    "debt_points": 0,
                    "created_event_id": ev.event_id,
                    "last_event_id": ev.event_id,
                    "updated_at": ev.decision_at,
                }
                loy_accounts[aid] = acc
                prev_status = "ACTIVE"
            else:
                prev_status = acc["status"]
                acc["opening_balance_points"] = pts
                acc["has_opening_balance"] = True
                acc["opening_balance_event_id"] = ev.event_id
                recompute_loy_account(acc, ev)
            loy_audits.append(
                {
                    "generation_id": target_generation_id,
                    "account_id": aid,
                    "event_id": ev.event_id,
                    "audit_type": "OPENING_BALANCE_SET",
                    "points": pts,
                    "balance_after_points": acc["current_balance_points"],
                    "debt_after_points": acc["debt_points"],
                    "created_at": ev.decision_at,
                }
            )
            if prev_status == "NEGATIVE_BALANCE" and acc["status"] == "ACTIVE":
                loy_audits.append(
                    {
                        "generation_id": target_generation_id,
                        "account_id": aid,
                        "event_id": ev.event_id,
                        "audit_type": "NEGATIVE_BALANCE_CLEARED",
                        "points": pts,
                        "balance_after_points": acc["current_balance_points"],
                        "debt_after_points": 0,
                        "reason_code": "BALANCE_RESTORED",
                        "created_at": ev.decision_at,
                    }
                )
            set_outcome(
                event_id=ev.event_id,
                ledger_seq=ev.ledger_seq,
                status=OutcomeStatus.ACCEPTED,
            )

        elif etype in {EventType.LOYALTY_EARN.value, EventType.LOYALTY_BURN.value}:
            aid = pl["account_id"]
            pts = int(pl["points"])
            store_key = ev.store_id or ONLINE_CENTRAL_COMPONENT_STORE_ID
            acc = ensure_loy_account(aid, ev)
            if etype == EventType.LOYALTY_BURN.value and pl["mode"] == "online":
                ok, reason = validate_online_loyalty_burn(acc["current_balance_points"], pts)
                if not ok:
                    set_outcome(
                        event_id=ev.event_id,
                        ledger_seq=ev.ledger_seq,
                        status=OutcomeStatus.REJECTED,
                        reason_code=reason,
                    )
                    continue
            comp_key = (aid, store_key)
            comp = loy_components.get(comp_key)
            if comp is None:
                comp = {
                    "generation_id": target_generation_id,
                    "account_id": aid,
                    "store_id": store_key,
                    "earned_points": 0,
                    "burned_points": 0,
                    "last_event_id": ev.event_id,
                    "updated_at": ev.decision_at,
                }
                loy_components[comp_key] = comp
            prev_status = acc["status"]
            if etype == EventType.LOYALTY_EARN.value:
                comp["earned_points"] += pts
                comp["last_event_id"] = ev.event_id
                comp["updated_at"] = ev.decision_at
                acc["total_earned_points"] += pts
                recompute_loy_account(acc, ev)
                loy_audits.append(
                    {
                        "generation_id": target_generation_id,
                        "account_id": aid,
                        "event_id": ev.event_id,
                        "audit_type": "EARN",
                        "points": pts,
                        "balance_after_points": acc["current_balance_points"],
                        "debt_after_points": acc["debt_points"],
                        "store_id": store_key,
                        "terminal_id": ev.terminal_id,
                        "created_at": ev.decision_at,
                    }
                )
                if prev_status == "NEGATIVE_BALANCE" and acc["status"] == "ACTIVE":
                    loy_audits.append(
                        {
                            "generation_id": target_generation_id,
                            "account_id": aid,
                            "event_id": ev.event_id,
                            "audit_type": "NEGATIVE_BALANCE_CLEARED",
                            "points": pts,
                            "balance_after_points": acc["current_balance_points"],
                            "debt_after_points": 0,
                            "store_id": store_key,
                            "terminal_id": ev.terminal_id,
                            "reason_code": "BALANCE_RESTORED",
                            "created_at": ev.decision_at,
                        }
                    )
            else:
                mode = pl["mode"]
                comp["burned_points"] += pts
                comp["last_event_id"] = ev.event_id
                comp["updated_at"] = ev.decision_at
                acc["total_burned_points"] += pts
                recompute_loy_account(acc, ev)
                loy_audits.append(
                    {
                        "generation_id": target_generation_id,
                        "account_id": aid,
                        "event_id": ev.event_id,
                        "audit_type": "ONLINE_BURN" if mode == "online" else "OFFLINE_BURN",
                        "points": pts,
                        "balance_after_points": acc["current_balance_points"],
                        "debt_after_points": acc["debt_points"],
                        "store_id": store_key,
                        "terminal_id": ev.terminal_id,
                        "created_at": ev.decision_at,
                    }
                )
                if acc["current_balance_points"] < 0:
                    loy_audits.append(
                        {
                            "generation_id": target_generation_id,
                            "account_id": aid,
                            "event_id": ev.event_id,
                            "audit_type": "NEGATIVE_BALANCE_FLAGGED",
                            "points": acc["debt_points"],
                            "balance_after_points": acc["current_balance_points"],
                            "debt_after_points": acc["debt_points"],
                            "store_id": store_key,
                            "terminal_id": ev.terminal_id,
                            "reason_code": "OFFLINE_NEGATIVE_BALANCE",
                            "created_at": ev.decision_at,
                        }
                    )
            set_outcome(
                event_id=ev.event_id,
                ledger_seq=ev.ledger_seq,
                status=OutcomeStatus.ACCEPTED,
                posting_business_date=ev.economic_business_date,
            )
        else:
            raise ValueError(f"Unsupported event_type during replay: {etype}")

    _bulk_insert_chunks(session, StoreBusinessDay, list(days.values()))
    _bulk_insert_chunks(session, StoreDayTotal, list(totals.values()))
    _bulk_insert_chunks(session, Sale, list(sales_map.values()))
    _bulk_insert_chunks(session, ReturnIdentity, list(return_ids.values()))
    _bulk_insert_chunks(session, VoidIdentity, list(void_ids.values()))
    _bulk_insert_chunks(session, StoreDayEntry, entries)

    _bulk_insert_chunks(session, GiftCard, list(cards.values()))
    _bulk_insert_chunks(session, GiftCardLease, list(leases.values()))
    _bulk_insert_chunks(session, GiftCardLeaseSequence, lease_seqs)
    _bulk_insert_chunks(session, GiftCardAudit, gc_audits)

    _bulk_insert_chunks(session, LoyaltyAccount, list(loy_accounts.values()))
    _bulk_insert_chunks(session, LoyaltyComponent, list(loy_components.values()))
    _bulk_insert_chunks(session, LoyaltyAudit, loy_audits)

    outcome_rows = list(outcomes.values())
    _bulk_insert_chunks(session, EventOutcome, outcome_rows)
    session.flush()

    accepted_count = 0
    rejected_count = 0
    pending_count = 0
    resolved_count = 0
    for o in outcome_rows:
        st = o["status"]
        if st == OutcomeStatus.ACCEPTED.value:
            accepted_count += 1
        elif st == OutcomeStatus.REJECTED.value:
            rejected_count += 1
        elif st == OutcomeStatus.PENDING_REFERENCE.value:
            pending_count += 1
        if o["resolved_by_ledger_seq"] is not None:
            resolved_count += 1

    return ReplayStats(
        replayed_event_count=len(ordered_events),
        accepted_count=accepted_count,
        rejected_count=rejected_count,
        pending_count=pending_count,
        resolved_pending_count=resolved_count,
    )
