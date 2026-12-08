"""Gift-card command services, lease lifecycle, and query projection reader."""

from __future__ import annotations

import hashlib
import uuid
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Callable

from sqlalchemy import func, select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session, sessionmaker

from app.core.canonical import canonical_json_bytes, canonicalize_event_identity, compute_request_hash
from app.core.clock import capture_clock_pair
from app.core.config import Settings, get_settings
from app.core.errors import (
    CardNotFoundError,
    GiftCardConflictError,
    GiftCardValidationError,
    IdempotencyKeyConflictError,
    LeaseNotFoundError,
    UnknownStoreError,
)
from app.core.logging import get_logger
from app.db.models import (
    ApiIdempotency,
    EventLog,
    GiftCard,
    GiftCardAudit,
    GiftCardLease,
    GiftCardLeaseSequence,
    Store,
)
from app.domain.giftcards import (
    compute_lease_grant_minor,
    compute_online_spendable_minor,
    effective_lease_status,
)
from app.projections.giftcards_writer import (
    apply_giftcard_load_event,
    apply_giftcard_redeem_event,
    apply_offline_allowance_issued_event,
    apply_offline_allowance_released_event,
    get_reserved_totals,
)
from app.schemas.commands import (
    GiftCardAuditOut,
    GiftCardLeaseReleaseRequest,
    GiftCardLeaseReleaseResponse,
    GiftCardLeaseRequest,
    GiftCardLeaseResponse,
    GiftCardLoadRequest,
    GiftCardLoadResponse,
    GiftCardOnlineRedeemRequest,
    GiftCardOnlineRedeemResponse,
    GiftCardQueryResponse,
    GiftCardStoreBreakdownOut,
    GiftCardTerminalLeaseOut,
)
from app.schemas.common import EventType, OutcomeStatus
from app.services.day_close import _allocate_store_seq
from app.services.lock_manager import (
    LockKey,
    acquire_aggregate_locks,
    acquire_writer_gate_shared,
    run_in_tx_with_retry,
)

logger = get_logger(__name__)


@dataclass(frozen=True, slots=True)
class CommandHttpResult:
    """HTTP status and JSON body returned by an idempotent command endpoint."""

    status_code: int
    body: dict[str, Any]


@dataclass(frozen=True, slots=True)
class LeaseReleaseResult:
    """Summary returned by release_expired_leases()."""

    checked_as_of: datetime
    transitioned_awaiting: int
    released_count: int
    released_lease_ids: list[str]


def _run_idempotent_command(
    session_factory: sessionmaker[Session],
    *,
    scope: str,
    idempotency_key: str,
    request_payload: Any,
    settings: Settings,
    fn: Callable[[Session], tuple[int, uuid.UUID | None, dict[str, Any]]],
) -> CommandHttpResult:
    """Claim (scope, idempotency_key) BEFORE aggregate locks and execute fn atomically."""
    req_hash = compute_request_hash(request_payload)

    def _tx(session: Session) -> CommandHttpResult:
        acquire_writer_gate_shared(session)

        # Claim idempotency slot before acquiring any aggregate mutex (ARCHITECTURE §5.1).
        # Status 102 is a transient uncommitted placeholder visible only if concurrent;
        # the row lock on SELECT ... FOR UPDATE serializes concurrent identical keys.
        session.execute(
            pg_insert(ApiIdempotency)
            .values(
                scope=scope,
                idempotency_key=idempotency_key,
                request_hash=req_hash,
                event_id=None,
                response_status=102,
                response_body={},
            )
            .on_conflict_do_nothing(index_elements=["scope", "idempotency_key"])
        )
        idem_row = session.execute(
            select(ApiIdempotency)
            .where(
                ApiIdempotency.scope == scope,
                ApiIdempotency.idempotency_key == idempotency_key,
            )
            .with_for_update()
        ).scalar_one()

        if idem_row.response_status != 102:
            if idem_row.request_hash != req_hash:
                raise IdempotencyKeyConflictError(
                    f"Idempotency-Key '{idempotency_key}' already used in scope '{scope}' with a different payload"
                )
            return CommandHttpResult(
                status_code=idem_row.response_status,
                body=dict(idem_row.response_body),
            )

        status_code, event_id, body = fn(session)
        idem_row.request_hash = req_hash
        idem_row.event_id = event_id
        idem_row.response_status = status_code
        idem_row.response_body = body
        session.flush()
        return CommandHttpResult(status_code=status_code, body=body)

    return run_in_tx_with_retry(session_factory, _tx, settings=settings)


def _append_central_giftcard_event(
    session: Session,
    *,
    event_id: uuid.UUID,
    event_type: EventType,
    store_id: str | None,
    terminal_id: str | None,
    received_at: datetime,
    decision_at: datetime,
    payload: dict[str, Any],
) -> EventLog:
    envelope = canonicalize_event_identity(
        event_id=event_id,
        event_type=event_type.value,
        store_id=store_id,
        terminal_id=terminal_id,
        occurred_at=decision_at,
        payload=payload,
    )
    payload_hash = hashlib.sha256(canonical_json_bytes(envelope)).hexdigest()

    store_seq: int | None = None
    store_tz: str | None = None
    store_cutoff: int | None = None
    econ_date = None

    if store_id is not None:
        store_row = session.execute(
            select(Store).where(Store.store_id == store_id)
        ).scalar_one_or_none()
        if store_row is None or not store_row.enabled:
            raise UnknownStoreError(f"Unknown or disabled store_id: {store_id}")
        store_seq = _allocate_store_seq(session, store_id)
        store_tz = store_row.timezone
        store_cutoff = store_row.cutoff_minute
        from app.domain.business_date import derive_business_date

        econ_date = derive_business_date(decision_at, store_tz, store_cutoff)

    log_row = EventLog(
        event_id=event_id,
        payload_hash=payload_hash,
        event_type=event_type.value,
        batch_id=None,
        store_id=store_id,
        terminal_id=terminal_id,
        occurred_at=decision_at,
        received_at=received_at,
        decision_at=decision_at,
        economic_business_date=econ_date,
        store_timezone=store_tz,
        store_cutoff_minute=store_cutoff,
        store_seq=store_seq,
        schema_version=1,
        payload=payload,
    )
    session.add(log_row)
    session.flush()
    return log_row


def load_giftcard(
    session_factory: sessionmaker[Session],
    *,
    card_id: str,
    request: GiftCardLoadRequest,
    idempotency_key: str,
    settings: Settings | None = None,
) -> CommandHttpResult:
    """Create or load a gift card atomically under giftcard mutex and idempotency."""
    resolved = settings or get_settings()
    req_canonical = {
        "card_id": card_id,
        "amount_minor": request.amount_minor,
        "max_exposure_minor": request.max_exposure_minor,
        "max_store_allowance_minor": request.max_store_allowance_minor,
    }

    def _op(session: Session) -> tuple[int, uuid.UUID | None, dict[str, Any]]:
        acquire_aggregate_locks(session, [LockKey("giftcard", card_id)])
        clock_pair = capture_clock_pair(session, settings=resolved)
        active_gen = session.execute(
            text("SELECT active_generation_id FROM projection_control WHERE id = 1")
        ).scalar_one()

        existing_card = session.execute(
            select(GiftCard).where(
                GiftCard.generation_id == active_gen,
                GiftCard.card_id == card_id,
            )
        ).scalar_one_or_none()

        if existing_card is None:
            if (
                request.max_exposure_minor is None
                or request.max_store_allowance_minor is None
            ):
                raise GiftCardValidationError(
                    "POLICY_REQUIRED_ON_INITIAL_LOAD",
                    "Initial giftcard load requires max_exposure_minor and max_store_allowance_minor",
                )
            payload: dict[str, Any] = {
                "card_id": card_id,
                "amount_minor": request.amount_minor,
                "max_exposure_minor": request.max_exposure_minor,
                "max_store_allowance_minor": request.max_store_allowance_minor,
            }
        else:
            if (
                request.max_exposure_minor is not None
                and request.max_exposure_minor != existing_card.max_exposure_minor
            ) or (
                request.max_store_allowance_minor is not None
                and request.max_store_allowance_minor != existing_card.max_store_allowance_minor
            ):
                raise GiftCardConflictError(
                    "POLICY_MISMATCH",
                    "Card exposure policy is immutable after initial load",
                )
            payload = {
                "card_id": card_id,
                "amount_minor": request.amount_minor,
            }

        event_id = uuid.uuid4()
        log_row = _append_central_giftcard_event(
            session,
            event_id=event_id,
            event_type=EventType.GIFTCARD_LOAD,
            store_id=None,
            terminal_id=None,
            received_at=clock_pair.received_at,
            decision_at=clock_pair.decision_at,
            payload=payload,
        )
        created = apply_giftcard_load_event(
            session, generation_id=active_gen, event_row=log_row
        )
        card = session.execute(
            select(GiftCard).where(
                GiftCard.generation_id == active_gen,
                GiftCard.card_id == card_id,
            )
        ).scalar_one()

        resp = GiftCardLoadResponse(
            card_id=card_id,
            event_id=event_id,
            current_balance_minor=card.current_balance_minor,
            max_exposure_minor=card.max_exposure_minor,
            max_store_allowance_minor=card.max_store_allowance_minor,
            status=card.status,
            overspend_minor=card.overspend_minor,
            created=created,
        )
        return (201 if created else 200), event_id, resp.model_dump(mode="json")

    return _run_idempotent_command(
        session_factory,
        scope=f"giftcard_load:{card_id}",
        idempotency_key=idempotency_key,
        request_payload=req_canonical,
        settings=resolved,
        fn=_op,
    )


def issue_offline_lease(
    session_factory: sessionmaker[Session],
    *,
    card_id: str,
    request: GiftCardLeaseRequest,
    idempotency_key: str,
    settings: Settings | None = None,
) -> CommandHttpResult:
    """Issue a terminal-bound offline allowance lease under store -> giftcard canonical locks."""
    resolved = settings or get_settings()
    req_canonical = {
        "card_id": card_id,
        "lease_id": request.lease_id,
        "store_id": request.store_id,
        "terminal_id": request.terminal_id,
        "allowance_minor": request.allowance_minor,
        "expires_at": request.expires_at,
    }

    def _op(session: Session) -> tuple[int, uuid.UUID | None, dict[str, Any]]:
        # Store before giftcard strictly preserves canonical lock hierarchy (ARCHITECTURE §5.1)
        acquire_aggregate_locks(
            session,
            [LockKey("store", request.store_id), LockKey("giftcard", card_id)],
        )
        clock_pair = capture_clock_pair(session, settings=resolved)
        active_gen = session.execute(
            text("SELECT active_generation_id FROM projection_control WHERE id = 1")
        ).scalar_one()

        store_row = session.execute(
            select(Store).where(Store.store_id == request.store_id)
        ).scalar_one_or_none()
        if store_row is None or not store_row.enabled:
            raise UnknownStoreError(f"Unknown or disabled store_id: {request.store_id}")

        card = session.execute(
            select(GiftCard).where(
                GiftCard.generation_id == active_gen,
                GiftCard.card_id == card_id,
            )
        ).scalar_one_or_none()
        if card is None:
            raise CardNotFoundError(f"Gift card '{card_id}' not found")

        if request.expires_at <= clock_pair.decision_at:
            raise GiftCardValidationError(
                "INVALID_LEASE_EXPIRY",
                "Lease expires_at must be strictly after decision_at",
            )

        if card.current_balance_minor < 0:
            raise GiftCardConflictError(
                "CARD_OVERSPENT",
                "Cannot issue offline allowance against a negative-balance gift card",
            )

        lease_id = request.lease_id or f"LEASE-{uuid.uuid4()}"
        existing_lease_id = session.execute(
            select(GiftCardLease).where(
                GiftCardLease.generation_id == active_gen,
                GiftCardLease.lease_id == lease_id,
            )
        ).scalar_one_or_none()
        if existing_lease_id is not None:
            raise GiftCardConflictError("DUPLICATE_LEASE_ID", f"Lease '{lease_id}' already exists")

        live_terminal_lease = session.execute(
            select(GiftCardLease).where(
                GiftCardLease.generation_id == active_gen,
                GiftCardLease.card_id == card_id,
                GiftCardLease.store_id == request.store_id,
                GiftCardLease.terminal_id == request.terminal_id,
                GiftCardLease.status != "RELEASED",
            )
        ).scalar_one_or_none()
        if live_terminal_lease is not None:
            raise GiftCardConflictError(
                "LIVE_LEASE_EXISTS",
                f"Terminal '{request.terminal_id}' at store '{request.store_id}' already holds an unreleased lease",
            )

        total_reserved, store_reserved = get_reserved_totals(
            session,
            generation_id=active_gen,
            card_id=card_id,
            store_id=request.store_id,
        )
        granted = compute_lease_grant_minor(
            requested_minor=request.allowance_minor,
            current_balance_minor=card.current_balance_minor,
            max_exposure_minor=card.max_exposure_minor,
            max_store_allowance_minor=card.max_store_allowance_minor,
            total_reserved_minor=total_reserved,
            store_reserved_minor=store_reserved,
        )
        if granted <= 0:
            store_rem = max(0, card.max_store_allowance_minor - store_reserved)
            if store_rem <= 0:
                raise GiftCardConflictError(
                    "STORE_ALLOWANCE_EXCEEDED",
                    "Per-store offline allowance cap exhausted",
                )
            raise GiftCardConflictError(
                "INSUFFICIENT_EXPOSURE_CAPACITY",
                "Aggregate card offline exposure cap exhausted",
            )

        event_id = uuid.uuid4()
        payload = {
            "lease_id": lease_id,
            "card_id": card_id,
            "store_id": request.store_id,
            "terminal_id": request.terminal_id,
            "allowance_minor": granted,
            "expires_at": request.expires_at.isoformat(),
        }
        log_row = _append_central_giftcard_event(
            session,
            event_id=event_id,
            event_type=EventType.OFFLINE_ALLOWANCE_ISSUED,
            store_id=request.store_id,
            terminal_id=request.terminal_id,
            received_at=clock_pair.received_at,
            decision_at=clock_pair.decision_at,
            payload=payload,
        )
        apply_offline_allowance_issued_event(
            session, generation_id=active_gen, event_row=log_row
        )

        lease = session.execute(
            select(GiftCardLease).where(
                GiftCardLease.generation_id == active_gen,
                GiftCardLease.lease_id == lease_id,
            )
        ).scalar_one()
        new_total_reserved = total_reserved + granted
        spendable = compute_online_spendable_minor(card.current_balance_minor, new_total_reserved)

        resp = GiftCardLeaseResponse(
            lease_id=lease.lease_id,
            card_id=lease.card_id,
            store_id=lease.store_id,
            terminal_id=lease.terminal_id,
            event_id=event_id,
            original_allowance_minor=lease.original_allowance_minor,
            remaining_allowance_minor=lease.remaining_allowance_minor,
            issued_at=lease.issued_at,
            expires_at=lease.expires_at,
            reconciliation_deadline=lease.reconciliation_deadline,
            status=lease.status,
            card_balance_minor=card.current_balance_minor,
            reserved_offline_minor=new_total_reserved,
            spendable_online_minor=spendable,
        )
        return 201, event_id, resp.model_dump(mode="json")

    return _run_idempotent_command(
        session_factory,
        scope=f"giftcard_lease:{card_id}",
        idempotency_key=idempotency_key,
        request_payload=req_canonical,
        settings=resolved,
        fn=_op,
    )


def redeem_online_giftcard(
    session_factory: sessionmaker[Session],
    *,
    card_id: str,
    request: GiftCardOnlineRedeemRequest,
    idempotency_key: str,
    settings: Settings | None = None,
) -> CommandHttpResult:
    """Execute exact atomic online gift-card redemption under card lock + idempotency."""
    resolved = settings or get_settings()
    req_canonical = {
        "card_id": card_id,
        "amount_minor": request.amount_minor,
        "store_id": request.store_id,
        "terminal_id": request.terminal_id,
    }

    def _op(session: Session) -> tuple[int, uuid.UUID | None, dict[str, Any]]:
        locks = [LockKey("giftcard", card_id)]
        if request.store_id is not None:
            locks.append(LockKey("store", request.store_id))
        acquire_aggregate_locks(session, locks)
        clock_pair = capture_clock_pair(session, settings=resolved)
        active_gen = session.execute(
            text("SELECT active_generation_id FROM projection_control WHERE id = 1")
        ).scalar_one()

        card = session.execute(
            select(GiftCard).where(
                GiftCard.generation_id == active_gen,
                GiftCard.card_id == card_id,
            )
        ).scalar_one_or_none()
        if card is None:
            raise CardNotFoundError(f"Gift card '{card_id}' not found")

        total_reserved, _ = get_reserved_totals(
            session, generation_id=active_gen, card_id=card_id
        )
        spendable = compute_online_spendable_minor(card.current_balance_minor, total_reserved)
        if request.amount_minor > spendable:
            # Persist deterministic 409 decision inside api_idempotency without debiting
            return (
                409,
                None,
                {
                    "error": "INSUFFICIENT_FUNDS",
                    "detail": (
                        f"Requested {request.amount_minor} exceeds online spendable {spendable} "
                        f"(balance={card.current_balance_minor}, reserved_offline={total_reserved})"
                    ),
                },
            )

        event_id = uuid.uuid4()
        payload = {
            "card_id": card_id,
            "amount_minor": request.amount_minor,
            "mode": "online",
        }
        log_row = _append_central_giftcard_event(
            session,
            event_id=event_id,
            event_type=EventType.GIFTCARD_REDEEM,
            store_id=request.store_id,
            terminal_id=request.terminal_id,
            received_at=clock_pair.received_at,
            decision_at=clock_pair.decision_at,
            payload=payload,
        )
        status_out, reason_out, _ = apply_giftcard_redeem_event(
            session, generation_id=active_gen, event_row=log_row
        )
        if status_out != OutcomeStatus.ACCEPTED:
            return 409, event_id, {"error": reason_out or "REDEEM_REJECTED"}

        session.refresh(card)
        new_spendable = compute_online_spendable_minor(card.current_balance_minor, total_reserved)
        resp = GiftCardOnlineRedeemResponse(
            card_id=card_id,
            event_id=event_id,
            amount_minor=request.amount_minor,
            current_balance_minor=card.current_balance_minor,
            reserved_offline_minor=total_reserved,
            spendable_online_minor=new_spendable,
            status=card.status,
        )
        return 200, event_id, resp.model_dump(mode="json")

    return _run_idempotent_command(
        session_factory,
        scope=f"giftcard_redeem_online:{card_id}",
        idempotency_key=idempotency_key,
        request_payload=req_canonical,
        settings=resolved,
        fn=_op,
    )


def release_lease_by_finalization(
    session_factory: sessionmaker[Session],
    *,
    card_id: str,
    lease_id: str,
    request: GiftCardLeaseReleaseRequest,
    idempotency_key: str,
    settings: Settings | None = None,
) -> CommandHttpResult:
    """Explicitly release an offline lease early upon valid terminal finalization."""
    resolved = settings or get_settings()
    req_canonical = {
        "card_id": card_id,
        "lease_id": lease_id,
        "store_id": request.store_id,
        "terminal_id": request.terminal_id,
        "terminal_finalized": request.terminal_finalized,
        "final_seq": request.final_seq,
        "finalized_at": request.finalized_at,
    }

    def _op(session: Session) -> tuple[int, uuid.UUID | None, dict[str, Any]]:
        acquire_aggregate_locks(
            session,
            [LockKey("store", request.store_id), LockKey("giftcard", card_id)],
        )
        clock_pair = capture_clock_pair(session, settings=resolved)
        active_gen = session.execute(
            text("SELECT active_generation_id FROM projection_control WHERE id = 1")
        ).scalar_one()

        lease = session.execute(
            select(GiftCardLease).where(
                GiftCardLease.generation_id == active_gen,
                GiftCardLease.lease_id == lease_id,
                GiftCardLease.card_id == card_id,
            )
        ).scalar_one_or_none()
        if lease is None:
            raise LeaseNotFoundError(f"Lease '{lease_id}' for card '{card_id}' not found")

        if lease.store_id != request.store_id or lease.terminal_id != request.terminal_id:
            raise GiftCardConflictError(
                "LEASE_TERMINAL_MISMATCH",
                "Terminal finalization store/terminal does not match lease owner",
            )
        if request.finalized_at < lease.issued_at:
            raise GiftCardConflictError(
                "INVALID_FINALIZATION_TIME",
                "Terminal finalization timestamp precedes lease issuance",
            )

        if lease.status == "RELEASED":
            assert lease.released_event_id is not None
            assert lease.released_at is not None
            assert lease.release_reason is not None
            if (
                lease.release_reason == "RECONCILED"
                and lease.finalized_seq is not None
                and lease.finalized_seq != request.final_seq
            ):
                raise GiftCardConflictError(
                    "FINALIZATION_SEQ_CONFLICT",
                    f"Lease '{lease.lease_id}' was already finalized at terminal_seq={lease.finalized_seq}; "
                    f"cannot re-finalize at final_seq={request.final_seq}",
                )
            resp = GiftCardLeaseReleaseResponse(
                lease_id=lease.lease_id,
                card_id=lease.card_id,
                status=lease.status,
                release_reason=lease.release_reason,
                finalized_seq=lease.finalized_seq,
                already_released=True,
                released_event_id=lease.released_event_id,
                released_at=lease.released_at,
            )
            return 200, lease.released_event_id, resp.model_dump(mode="json")

        # Verify monotonic terminal-local sequence completeness (1..final_seq) under giftcard lock
        ingested_count_raw, max_seq_raw = session.execute(
            select(
                func.count(GiftCardLeaseSequence.terminal_seq),
                func.coalesce(func.max(GiftCardLeaseSequence.terminal_seq), 0),
            ).where(
                GiftCardLeaseSequence.generation_id == active_gen,
                GiftCardLeaseSequence.lease_id == lease.lease_id,
            )
        ).one()
        ingested_count = int(ingested_count_raw)
        max_ingested_seq = int(max_seq_raw)

        if max_ingested_seq > request.final_seq:
            raise GiftCardConflictError(
                "FINALIZATION_SEQ_BELOW_INGESTED",
                f"Terminal claimed final_seq={request.final_seq}, but sequence {max_ingested_seq} is already ingested",
            )
        if ingested_count != request.final_seq:
            raise GiftCardConflictError(
                "INCOMPLETE_OFFLINE_SEQUENCE",
                f"Cannot finalize lease '{lease.lease_id}' at final_seq={request.final_seq}: "
                f"only {ingested_count} of {request.final_seq} sequential offline events are ingested",
            )

        event_id = uuid.uuid4()
        payload = {
            "lease_id": lease.lease_id,
            "card_id": card_id,
            "reason": "RECONCILED",
            "finalized_seq": request.final_seq,
        }
        log_row = _append_central_giftcard_event(
            session,
            event_id=event_id,
            event_type=EventType.OFFLINE_ALLOWANCE_RELEASED,
            store_id=lease.store_id,
            terminal_id=lease.terminal_id,
            received_at=clock_pair.received_at,
            decision_at=clock_pair.decision_at,
            payload=payload,
        )
        apply_offline_allowance_released_event(
            session, generation_id=active_gen, event_row=log_row
        )
        session.refresh(lease)
        resp = GiftCardLeaseReleaseResponse(
            lease_id=lease.lease_id,
            card_id=lease.card_id,
            status=lease.status,
            release_reason=lease.release_reason or "RECONCILED",
            finalized_seq=lease.finalized_seq,
            already_released=False,
            released_event_id=event_id,
            released_at=lease.released_at or clock_pair.decision_at,
        )
        return 200, event_id, resp.model_dump(mode="json")

    return _run_idempotent_command(
        session_factory,
        scope=f"giftcard_lease_release:{card_id}:{lease_id}",
        idempotency_key=idempotency_key,
        request_payload=req_canonical,
        settings=resolved,
        fn=_op,
    )


def release_expired_leases(
    session: Session,
    as_of: datetime,
    limit: int = 500,
    *,
    generation_id: int | None = None,
    received_at: datetime | None = None,
    replica_id: str = "scheduler",
) -> LeaseReleaseResult:
    """Transition expired leases to AWAITING_RECONCILIATION and release strictly past deadline.

    Caller must hold writer_gate FOR SHARE (or run inside a single transaction). Acquires
    giftcard mutexes in canonical sorted card_id order before mutating any lease/card.
    """
    active_gen = (
        generation_id
        if generation_id is not None
        else session.execute(
            text("SELECT active_generation_id FROM projection_control WHERE id = 1")
        ).scalar_one()
    )
    eff_received = received_at or as_of

    # Discover candidate cards first, then acquire canonical sorted giftcard locks
    awaiting_candidates = session.execute(
        select(GiftCardLease.card_id)
        .where(
            GiftCardLease.generation_id == active_gen,
            GiftCardLease.status == "ACTIVE",
            GiftCardLease.expires_at <= as_of,
            GiftCardLease.reconciliation_deadline >= as_of,
        )
        .limit(limit)
    ).scalars().all()

    release_candidates = session.execute(
        select(GiftCardLease.card_id)
        .where(
            GiftCardLease.generation_id == active_gen,
            GiftCardLease.status != "RELEASED",
            GiftCardLease.reconciliation_deadline < as_of,
        )
        .order_by(GiftCardLease.reconciliation_deadline.asc(), GiftCardLease.lease_id.asc())
        .limit(limit)
    ).scalars().all()

    candidate_card_ids = sorted(set(awaiting_candidates) | set(release_candidates))
    if not candidate_card_ids:
        return LeaseReleaseResult(
            checked_as_of=as_of,
            transitioned_awaiting=0,
            released_count=0,
            released_lease_ids=[],
        )

    acquire_aggregate_locks(
        session, [LockKey("giftcard", cid) for cid in candidate_card_ids]
    )

    # Re-query under card locks so concurrent syncs/manual releases are serialized cleanly
    to_await = session.execute(
        select(GiftCardLease).where(
            GiftCardLease.generation_id == active_gen,
            GiftCardLease.card_id.in_(candidate_card_ids),
            GiftCardLease.status == "ACTIVE",
            GiftCardLease.expires_at <= as_of,
            GiftCardLease.reconciliation_deadline >= as_of,
        )
    ).scalars().all()
    for lease in to_await:
        lease.status = "AWAITING_RECONCILIATION"

    to_release = session.execute(
        select(GiftCardLease)
        .where(
            GiftCardLease.generation_id == active_gen,
            GiftCardLease.card_id.in_(candidate_card_ids),
            GiftCardLease.status != "RELEASED",
            GiftCardLease.reconciliation_deadline < as_of,
        )
        .order_by(GiftCardLease.card_id.asc(), GiftCardLease.lease_id.asc())
        .limit(limit)
    ).scalars().all()

    released_ids: list[str] = []
    for lease in to_release:
        event_id = uuid.uuid4()
        payload = {
            "lease_id": lease.lease_id,
            "card_id": lease.card_id,
            "reason": "EXPIRED",
        }
        envelope = canonicalize_event_identity(
            event_id=event_id,
            event_type=EventType.OFFLINE_ALLOWANCE_RELEASED.value,
            store_id=None,
            terminal_id=None,
            occurred_at=as_of,
            payload=payload,
        )
        payload_hash = hashlib.sha256(canonical_json_bytes(envelope)).hexdigest()
        log_row = EventLog(
            event_id=event_id,
            payload_hash=payload_hash,
            event_type=EventType.OFFLINE_ALLOWANCE_RELEASED.value,
            batch_id=None,
            store_id=None,
            terminal_id=None,
            occurred_at=as_of,
            received_at=eff_received,
            decision_at=as_of,
            economic_business_date=None,
            store_timezone=None,
            store_cutoff_minute=None,
            store_seq=None,
            schema_version=1,
            payload=payload,
        )
        session.add(log_row)
        session.flush()

        apply_offline_allowance_released_event(
            session, generation_id=active_gen, event_row=log_row
        )
        released_ids.append(lease.lease_id)

    if released_ids or to_await:
        logger.info(
            "Lease lifecycle tick completed",
            extra={
                "replica_id": replica_id,
                "transitioned_awaiting": len(to_await),
                "released_count": len(released_ids),
            },
        )

    return LeaseReleaseResult(
        checked_as_of=as_of,
        transitioned_awaiting=len(to_await),
        released_count=len(released_ids),
        released_lease_ids=released_ids,
    )


def run_lease_lifecycle_tick(
    session_factory: sessionmaker[Session],
    settings: Settings | None = None,
    *,
    limit: int = 500,
) -> LeaseReleaseResult:
    """Run lease expiry transitions & post-deadline releases in one transaction."""
    resolved = settings or get_settings()

    def _tx(session: Session) -> LeaseReleaseResult:
        acquire_writer_gate_shared(session)
        clock_pair = capture_clock_pair(session, settings=resolved)
        return release_expired_leases(
            session,
            as_of=clock_pair.decision_at,
            limit=limit,
            received_at=clock_pair.received_at,
            replica_id=resolved.replica_id,
        )

    return run_in_tx_with_retry(session_factory, _tx, settings=resolved)


def get_giftcard_summary(
    session_factory: sessionmaker[Session],
    card_id: str,
    settings: Settings | None = None,
) -> GiftCardQueryResponse:
    """Read gift-card balance, leases, per-store breakdown, and audit history in one snapshot."""
    resolved = settings or get_settings()
    with session_factory() as session:
        session.connection(execution_options={"isolation_level": "REPEATABLE READ"})
        clock_pair = capture_clock_pair(session, settings=resolved)
        active_gen = session.execute(
            text("SELECT active_generation_id FROM projection_control WHERE id = 1")
        ).scalar_one()

        card = session.execute(
            select(GiftCard).where(
                GiftCard.generation_id == active_gen,
                GiftCard.card_id == card_id,
            )
        ).scalar_one_or_none()
        if card is None:
            raise CardNotFoundError(f"Gift card '{card_id}' not found")

        leases = session.execute(
            select(GiftCardLease)
            .where(
                GiftCardLease.generation_id == active_gen,
                GiftCardLease.card_id == card_id,
            )
            .order_by(GiftCardLease.issued_at.asc(), GiftCardLease.lease_id.asc())
        ).scalars().all()

        audits = session.execute(
            select(GiftCardAudit)
            .where(
                GiftCardAudit.generation_id == active_gen,
                GiftCardAudit.card_id == card_id,
            )
            .order_by(GiftCardAudit.audit_id.asc())
        ).scalars().all()

        total_reserved = 0
        by_store: dict[str, tuple[int, int]] = {}
        terminal_leases: list[GiftCardTerminalLeaseOut] = []

        for lease in leases:
            eff_status = effective_lease_status(
                lease.status, lease.expires_at, clock_pair.decision_at
            )
            if eff_status != "RELEASED":
                total_reserved += lease.remaining_allowance_minor
                prev_amt, prev_cnt = by_store.get(lease.store_id, (0, 0))
                by_store[lease.store_id] = (prev_amt + lease.remaining_allowance_minor, prev_cnt + 1)

            terminal_leases.append(
                GiftCardTerminalLeaseOut(
                    lease_id=lease.lease_id,
                    store_id=lease.store_id,
                    terminal_id=lease.terminal_id,
                    original_allowance_minor=lease.original_allowance_minor,
                    remaining_allowance_minor=lease.remaining_allowance_minor,
                    cumulative_redeemed_minor=lease.cumulative_redeemed_minor,
                    issued_at=lease.issued_at,
                    expires_at=lease.expires_at,
                    reconciliation_deadline=lease.reconciliation_deadline,
                    status=eff_status,
                    release_reason=lease.release_reason,
                    finalized_seq=lease.finalized_seq,
                )
            )

        store_breakdown = [
            GiftCardStoreBreakdownOut(
                store_id=sid,
                unreleased_allowance_minor=amt,
                active_lease_count=cnt,
            )
            for sid, (amt, cnt) in sorted(by_store.items())
        ]

        return GiftCardQueryResponse(
            card_id=card.card_id,
            generation_id=active_gen,
            current_balance_minor=card.current_balance_minor,
            max_exposure_minor=card.max_exposure_minor,
            max_store_allowance_minor=card.max_store_allowance_minor,
            spendable_online_minor=compute_online_spendable_minor(
                card.current_balance_minor, total_reserved
            ),
            total_active_lease_allowance_minor=total_reserved,
            status=card.status,
            is_overspent=(card.status == "OVERSPENT"),
            overspend_minor=card.overspend_minor,
            store_breakdown=store_breakdown,
            terminal_leases=terminal_leases,
            audit_history=[
                GiftCardAuditOut(
                    audit_id=a.audit_id,
                    event_id=a.event_id,
                    audit_type=a.audit_type,
                    amount_minor=a.amount_minor,
                    balance_after_minor=a.balance_after_minor,
                    overspend_minor=a.overspend_minor,
                    lease_id=a.lease_id,
                    store_id=a.store_id,
                    terminal_id=a.terminal_id,
                    reason_code=a.reason_code,
                    created_at=a.created_at,
                )
                for a in audits
            ],
        )
