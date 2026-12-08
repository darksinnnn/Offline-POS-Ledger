"""Centralized writer-gate locking, canonical aggregate mutexes, and bounded TX retry."""

from __future__ import annotations

import random
import time
from dataclasses import dataclass
from typing import Callable, Iterable, Literal, TypeVar

from sqlalchemy import text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import Session, sessionmaker

from app.core.config import Settings, get_settings
from app.core.errors import RetryExhaustedError
from app.core.logging import get_logger
from app.db.models import AggregateMutex
from app.schemas.common import TerminalBatchEventType
from app.schemas.events import (
    BatchEventIn,
    GiftCardRedeemPayload,
    LoyaltyBurnPayload,
    LoyaltyEarnPayload,
    ReturnPayload,
    SalePayload,
    VoidPayload,
)

logger = get_logger(__name__)

AggregateType = Literal["sale_ref", "store", "giftcard", "loyalty"]

# Canonical lock hierarchy (ARCHITECTURE.md §5.1):
# 1. sale_ref -> 2. store -> 3. giftcard -> 4. loyalty
CANONICAL_LOCK_ORDER: dict[AggregateType, int] = {
    "sale_ref": 1,
    "store": 2,
    "giftcard": 3,
    "loyalty": 4,
}

RETRYABLE_PG_SQLSTATES = frozenset({"40P01", "40001"})

T = TypeVar("T")


@dataclass(frozen=True, slots=True)
class LockKey:
    """Typed aggregate mutex identifier."""

    aggregate_type: AggregateType
    aggregate_id: str

    def sort_key(self) -> tuple[int, str]:
        return (CANONICAL_LOCK_ORDER[self.aggregate_type], self.aggregate_id)


def sort_and_dedupe_lock_keys(keys: Iterable[LockKey]) -> list[LockKey]:
    """Deduplicate and sort lock keys strictly according to the canonical lock hierarchy."""
    unique = set(keys)
    return sorted(unique, key=lambda item: item.sort_key())


def extract_event_lock_keys(event: BatchEventIn) -> list[LockKey]:
    """Derive required canonical mutex keys for a validated terminal event."""
    keys: list[LockKey] = [LockKey("store", event.store_id)]
    typed = event.typed_payload

    if event.event_type == TerminalBatchEventType.SALE:
        assert isinstance(typed, SalePayload)
        keys.append(LockKey("sale_ref", typed.sale_id))
    elif event.event_type == TerminalBatchEventType.RETURN:
        assert isinstance(typed, ReturnPayload)
        keys.append(LockKey("sale_ref", typed.original_sale_id))
    elif event.event_type == TerminalBatchEventType.VOID:
        assert isinstance(typed, VoidPayload)
        keys.append(LockKey("sale_ref", typed.target_sale_id))
    elif event.event_type == TerminalBatchEventType.GIFTCARD_REDEEM:
        assert isinstance(typed, GiftCardRedeemPayload)
        keys.append(LockKey("giftcard", typed.card_id))
    elif event.event_type == TerminalBatchEventType.LOYALTY_EARN:
        assert isinstance(typed, LoyaltyEarnPayload)
        keys.append(LockKey("loyalty", typed.account_id))
    elif event.event_type == TerminalBatchEventType.LOYALTY_BURN:
        assert isinstance(typed, LoyaltyBurnPayload)
        keys.append(LockKey("loyalty", typed.account_id))

    return keys


def acquire_writer_gate_shared(session: Session) -> None:
    """Acquire shared writer-gate lock allowing concurrent normal writers."""
    row = session.execute(text("SELECT id FROM writer_gate WHERE id = 1 FOR SHARE")).scalar_one_or_none()
    if row != 1:
        raise RuntimeError("writer_gate singleton row (id=1) is missing")


def acquire_writer_gate_exclusive(session: Session) -> None:
    """Acquire exclusive writer-gate lock for shadow projection rebuilds."""
    row = session.execute(
        text("SELECT id FROM writer_gate WHERE id = 1 FOR UPDATE")
    ).scalar_one_or_none()
    if row != 1:
        raise RuntimeError("writer_gate singleton row (id=1) is missing")


def acquire_aggregate_locks(session: Session, lock_keys: Iterable[LockKey]) -> list[LockKey]:
    """Insert missing aggregate mutex rows and lock them in canonical sorted order."""
    ordered = sort_and_dedupe_lock_keys(lock_keys)
    if not ordered:
        return []

    rows = [
        {"aggregate_type": key.aggregate_type, "aggregate_id": key.aggregate_id}
        for key in ordered
    ]
    insert_stmt = pg_insert(AggregateMutex).values(rows).on_conflict_do_nothing(
        index_elements=["aggregate_type", "aggregate_id"]
    )
    session.execute(insert_stmt)

    types = [key.aggregate_type for key in ordered]
    ids = [key.aggregate_id for key in ordered]

    locked_rows = session.execute(
        text(
            """
            SELECT am.aggregate_type, am.aggregate_id
            FROM aggregate_mutexes AS am
            JOIN UNNEST(CAST(:types AS varchar[]), CAST(:ids AS varchar[]))
                 WITH ORDINALITY AS k(agg_type, agg_id, ord)
              ON am.aggregate_type = k.agg_type
             AND am.aggregate_id = k.agg_id
            ORDER BY k.ord
            FOR UPDATE OF am
            """
        ),
        {"types": types, "ids": ids},
    ).all()

    return [LockKey(row.aggregate_type, row.aggregate_id) for row in locked_rows]


def extract_pg_sqlstate(exc: BaseException) -> str | None:
    """Extract PostgreSQL SQLSTATE from a SQLAlchemy or psycopg exception."""
    current: BaseException | None = exc
    visited: set[int] = set()
    while current is not None and id(current) not in visited:
        visited.add(id(current))
        sqlstate = getattr(current, "sqlstate", None)
        if isinstance(sqlstate, str):
            return sqlstate
        if isinstance(current, DBAPIError) and current.orig is not None:
            orig_sqlstate = getattr(current.orig, "sqlstate", None)
            if isinstance(orig_sqlstate, str):
                return orig_sqlstate
        current = current.__cause__ or current.__context__
    return None


def is_retryable_db_error(exc: BaseException) -> bool:
    """Return True only for PostgreSQL 40P01 (deadlock) or 40001 (serialization failure)."""
    return extract_pg_sqlstate(exc) in RETRYABLE_PG_SQLSTATES


def run_in_tx_with_retry(
    session_factory: sessionmaker[Session],
    fn: Callable[[Session], T],
    settings: Settings | None = None,
    *,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> T:
    """Run fn(session) in one transaction, retrying only 40P01/40001 with bounded jitter."""
    resolved = settings or get_settings()
    max_attempts = resolved.tx_retry_max_attempts

    for attempt in range(1, max_attempts + 1):
        session = session_factory()
        try:
            result = fn(session)
            session.commit()
            return result
        except Exception as exc:
            session.rollback()
            sqlstate = extract_pg_sqlstate(exc)
            if sqlstate in RETRYABLE_PG_SQLSTATES:
                if attempt < max_attempts:
                    base_s = resolved.tx_retry_base_delay_ms / 1000.0
                    max_s = resolved.tx_retry_max_delay_ms / 1000.0
                    delay_s = min(max_s, base_s * (2 ** (attempt - 1))) * random.uniform(0.5, 1.0)
                    logger.warning(
                        "Retryable PostgreSQL contention detected; retrying transaction",
                        extra={"attempt": attempt, "max_attempts": max_attempts, "sqlstate": sqlstate},
                    )
                    sleep_fn(delay_s)
                    continue
                logger.error(
                    "Retryable PostgreSQL contention exhausted max attempts",
                    extra={"attempt": attempt, "max_attempts": max_attempts, "sqlstate": sqlstate},
                )
                raise RetryExhaustedError(
                    f"Transaction failed after {max_attempts} attempts (SQLSTATE {sqlstate})"
                ) from exc
            raise
        finally:
            session.close()

    raise AssertionError("Unreachable retry loop exit")
