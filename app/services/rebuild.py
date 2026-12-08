"""Atomic exclusive writer-gate shadow projection rebuild service (ARCHITECTURE §8.2)."""

from __future__ import annotations

import time
from typing import Callable

from sqlalchemy import func, select
from sqlalchemy.orm import Session, sessionmaker

from app.core.clock import capture_clock_pair
from app.core.config import Settings, get_settings
from app.core.logging import get_logger
from app.db.models import EventLog, ProjectionControl, ProjectionGeneration
from app.domain.canonical_totals import compute_generation_totals_sha256
from app.schemas.commands import (
    RebuildOutcomeCountsOut,
    RebuildResponse,
    RebuildValidationOut,
)
from app.services.invariant_checker import validate_generation_invariants
from app.services.lock_manager import acquire_writer_gate_exclusive, run_in_tx_with_retry
from app.services.replay import replay_event_log_to_generation

logger = get_logger(__name__)


def rebuild_projection_generation(
    session_factory: sessionmaker[Session],
    settings: Settings | None = None,
    *,
    on_before_switch_hook: Callable[[Session, int], None] | None = None,
) -> RebuildResponse:
    """Rebuild all projection tables into a shadow generation and switch pointer atomically.

    Lifecycle inside one transaction:
    1. Acquire writer_gate FOR UPDATE (blocks concurrent writers, lets old readers continue via MVCC).
    2. Compute previous active generation totals SHA-256 & capture journal ledger_seq cutoff.
    3. Create BUILDING generation row in projection_generations.
    4. Replay immutable event_log deterministically into the new generation.
    5. Run independent SQL invariant validation checks.
    6. Compute canonical SHA-256 of rebuilt store_day_totals.
    7. Mark new generation ACTIVE, atomically update projection_control.active_generation_id,
       and mark previous generation RETIRED.
    8. Commit (on any exception, PostgreSQL rolls back all changes leaving previous generation intact).
    """
    resolved = settings or get_settings()
    started = time.perf_counter()

    def _tx(session: Session) -> RebuildResponse:
        acquire_writer_gate_exclusive(session)

        control = session.execute(
            select(ProjectionControl).where(ProjectionControl.id == 1).with_for_update()
        ).scalar_one()
        previous_gen_id = control.active_generation_id
        previous_gen = session.execute(
            select(ProjectionGeneration).where(
                ProjectionGeneration.generation_id == previous_gen_id
            )
        ).scalar_one()

        previous_sha256 = compute_generation_totals_sha256(
            session, generation_id=previous_gen_id
        )
        max_ledger_seq = int(
            session.execute(select(func.coalesce(func.max(EventLog.ledger_seq), 0))).scalar_one()
        )
        clock_pair = capture_clock_pair(session, settings=resolved)

        new_gen = ProjectionGeneration(status="BUILDING", totals_sha256=None, completed_at=None)
        session.add(new_gen)
        session.flush()
        new_gen_id = new_gen.generation_id

        replay_stats = replay_event_log_to_generation(
            session,
            target_generation_id=new_gen_id,
            max_ledger_seq=max_ledger_seq if max_ledger_seq > 0 else None,
            settings=resolved,
        )
        validation = validate_generation_invariants(session, generation_id=new_gen_id)
        new_sha256 = compute_generation_totals_sha256(session, generation_id=new_gen_id)

        if on_before_switch_hook is not None:
            on_before_switch_hook(session, new_gen_id)

        new_gen.status = "ACTIVE"
        new_gen.totals_sha256 = new_sha256
        new_gen.completed_at = clock_pair.decision_at
        control.active_generation_id = new_gen_id
        control.updated_at = clock_pair.decision_at
        previous_gen.status = "RETIRED"
        session.flush()

        elapsed_ms = round((time.perf_counter() - started) * 1000.0, 3)
        hashes_match = previous_sha256 == new_sha256

        logger.info(
            "Projection rebuild completed",
            extra={
                "replica_id": resolved.replica_id,
                "previous_generation_id": previous_gen_id,
                "new_generation_id": new_gen_id,
                "replayed_event_count": replay_stats.replayed_event_count,
                "hashes_match": hashes_match,
                "duration_ms": elapsed_ms,
            },
        )

        return RebuildResponse(
            previous_generation_id=previous_gen_id,
            new_generation_id=new_gen_id,
            status=new_gen.status,
            replayed_event_count=replay_stats.replayed_event_count,
            outcome_counts=RebuildOutcomeCountsOut(
                accepted=replay_stats.accepted_count,
                rejected=replay_stats.rejected_count,
                pending_reference=replay_stats.pending_count,
                resolved_pending=replay_stats.resolved_pending_count,
            ),
            validation_results=RebuildValidationOut(**validation.to_dict()),
            previous_sha256=previous_sha256,
            new_sha256=new_sha256,
            hashes_match=hashes_match,
            duration_ms=elapsed_ms,
        )

    return run_in_tx_with_retry(session_factory, _tx, settings=resolved)
