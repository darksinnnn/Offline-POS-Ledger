"""Shared idempotent HTTP command execution and central journal append helpers."""

from __future__ import annotations

import hashlib
import uuid
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Callable

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session, sessionmaker

from app.core.canonical import canonical_json_bytes, canonicalize_event_identity, compute_request_hash
from app.core.config import Settings
from app.core.errors import IdempotencyKeyConflictError, UnknownStoreError
from app.db.models import ApiIdempotency, EventLog, Store
from app.domain.business_date import derive_business_date
from app.schemas.common import EventType
from app.services.day_close import _allocate_store_seq
from app.services.lock_manager import acquire_writer_gate_shared, run_in_tx_with_retry


@dataclass(frozen=True, slots=True)
class CommandHttpResult:
    """HTTP status and JSON body returned by an idempotent command endpoint."""

    status_code: int
    body: dict[str, Any]


def run_idempotent_command(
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

        # Status 102 placeholder row locked FOR UPDATE serializes concurrent identical keys
        # before any aggregate mutex is acquired (canonical lock ordering).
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


def append_central_event(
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
    """Append a central or terminal-attributed command event directly to event_log."""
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
