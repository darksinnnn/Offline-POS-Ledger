"""PostgreSQL integration tests for M1.1: core models, constraints, and append-only event_log."""

from __future__ import annotations

import os
import uuid
from datetime import date, datetime, timezone

import pytest
from alembic import command
from sqlalchemy import Engine, create_engine, text
from sqlalchemy.exc import IntegrityError, ProgrammingError
from sqlalchemy.orm import Session

from app.db.models import Store
from tests.integration.conftest import build_alembic_config


def _runtime_db_url(admin_db_url: str) -> str:
    password = os.environ.get("RUNTIME_DB_PASSWORD", "ledger_runtime_dev")
    prefix, rest = admin_db_url.split("://", 1)
    _, host_and_db = rest.split("@", 1)
    return f"{prefix}://ledger_runtime:{password}@{host_and_db}"


def test_alembic_upgrade_downgrade_cycle_and_seeds(
    test_db_url: str,
    migrated_engine: Engine,
) -> None:
    cfg = build_alembic_config(test_db_url)
    command.downgrade(cfg, "0001_initial_clock_and_stores")
    with migrated_engine.connect() as conn:
        m1_tables = conn.execute(
            text(
                "SELECT tablename FROM pg_tables WHERE schemaname = 'public' "
                "AND tablename IN ('event_log', 'event_outcomes', 'writer_gate', 'projection_control')"
            )
        ).fetchall()
        assert m1_tables == []

    command.upgrade(cfg, "head")
    with migrated_engine.connect() as conn:
        assert conn.execute(text("SELECT id FROM writer_gate")).scalar_one() == 1
        assert conn.execute(text("SELECT active_generation_id FROM projection_control")).scalar_one() == 1
        gen_status = conn.execute(
            text("SELECT status FROM projection_generations WHERE generation_id = 1")
        ).scalar_one()
        assert gen_status == "ACTIVE"


def test_event_log_conditional_constraints_and_partial_store_seq_uniqueness(
    db_session: Session,
    seeded_stores: list[Store],
) -> None:
    now = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)
    h1 = "a" * 64
    h2 = "b" * 64

    # Central/admin event with NULL store_id, terminal_id, store_seq, economic_business_date is allowed
    central_eid = uuid.uuid4()
    central_seq = db_session.execute(
        text(
            "INSERT INTO event_log (event_id, payload_hash, event_type, occurred_at, received_at, decision_at, payload) "
            "VALUES (:eid, :ph, 'giftcard_load', :t, :t, :t, CAST(:payload AS jsonb)) RETURNING ledger_seq"
        ),
        {"eid": central_eid, "ph": h1, "t": now, "payload": '{"card_id":"c1","amount_minor":1000}'},
    ).scalar_one()
    assert central_seq >= 1
    db_session.commit()

    # Second central event with NULL store_seq also succeeds (partial unique index skips NULL store_seq)
    db_session.execute(
        text(
            "INSERT INTO event_log (event_id, payload_hash, event_type, occurred_at, received_at, decision_at, payload) "
            "VALUES (:eid, :ph, 'loyalty_opening_balance', :t, :t, :t, CAST(:payload AS jsonb))"
        ),
        {"eid": uuid.uuid4(), "ph": h2, "t": now, "payload": '{"account_id":"a1","points":100}'},
    )
    db_session.commit()

    # store_seq without store_id violates conditional check constraint
    with pytest.raises(IntegrityError):
        db_session.execute(
            text(
                "INSERT INTO event_log (event_id, payload_hash, event_type, store_seq, occurred_at, received_at, decision_at, payload) "
                "VALUES (:eid, :ph, 'sale', 1, :t, :t, :t, '{}'::jsonb)"
            ),
            {"eid": uuid.uuid4(), "ph": h1, "t": now},
        )
    db_session.rollback()

    # economic_business_date without timezone/cutoff snapshot violates check constraint
    with pytest.raises(IntegrityError):
        db_session.execute(
            text(
                "INSERT INTO event_log (event_id, payload_hash, event_type, store_id, store_seq, economic_business_date, occurred_at, received_at, decision_at, payload) "
                "VALUES (:eid, :ph, 'sale', 'STORE-UTC', 1, :d, :t, :t, :t, '{}'::jsonb)"
            ),
            {"eid": uuid.uuid4(), "ph": h1, "d": date(2026, 12, 8), "t": now},
        )
    db_session.rollback()

    # Duplicate (store_id, store_seq) violates partial unique index
    db_session.execute(
        text(
            "INSERT INTO event_log (event_id, payload_hash, event_type, store_id, terminal_id, store_seq, economic_business_date, store_timezone, store_cutoff_minute, occurred_at, received_at, decision_at, payload) "
            "VALUES (:eid, :ph, 'sale', 'STORE-UTC', 'T1', 1, :d, 'UTC', 120, :t, :t, :t, '{}'::jsonb)"
        ),
        {"eid": uuid.uuid4(), "ph": h1, "d": date(2026, 12, 8), "t": now},
    )
    db_session.commit()

    with pytest.raises(IntegrityError):
        db_session.execute(
            text(
                "INSERT INTO event_log (event_id, payload_hash, event_type, store_id, terminal_id, store_seq, economic_business_date, store_timezone, store_cutoff_minute, occurred_at, received_at, decision_at, payload) "
                "VALUES (:eid, :ph, 'sale', 'STORE-UTC', 'T2', 1, :d, 'UTC', 120, :t, :t, :t, '{}'::jsonb)"
            ),
            {"eid": uuid.uuid4(), "ph": h2, "d": date(2026, 12, 8), "t": now},
        )
    db_session.rollback()


def test_event_outcomes_composite_fk_enforces_exact_ledger_seq(
    db_session: Session,
) -> None:
    now = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)
    eid = uuid.uuid4()
    seq = db_session.execute(
        text(
            "INSERT INTO event_log (event_id, payload_hash, event_type, occurred_at, received_at, decision_at, payload) "
            "VALUES (:eid, :ph, 'sale', :t, :t, :t, '{}'::jsonb) RETURNING ledger_seq"
        ),
        {"eid": eid, "ph": "c" * 64, "t": now},
    ).scalar_one()
    db_session.commit()

    # Mismatched ledger_seq fails composite FK
    with pytest.raises(IntegrityError):
        db_session.execute(
            text(
                "INSERT INTO event_outcomes (generation_id, event_id, event_ledger_seq, status) "
                "VALUES (1, :eid, :bad_seq, 'PENDING_REFERENCE')"
            ),
            {"eid": eid, "bad_seq": seq + 9999},
        )
    db_session.rollback()

    # Exact ledger_seq succeeds
    db_session.execute(
        text(
            "INSERT INTO event_outcomes (generation_id, event_id, event_ledger_seq, status, sale_ref_id) "
            "VALUES (1, :eid, :seq, 'PENDING_REFERENCE', 'sale-1')"
        ),
        {"eid": eid, "seq": seq},
    )
    db_session.commit()


def test_event_log_append_only_triggers_and_runtime_permissions(
    test_db_url: str,
    db_session: Session,
) -> None:
    now = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)
    eid = uuid.uuid4()
    seq = db_session.execute(
        text(
            "INSERT INTO event_log (event_id, payload_hash, event_type, occurred_at, received_at, decision_at, payload) "
            "VALUES (:eid, :ph, 'sale', :t, :t, :t, '{}'::jsonb) RETURNING ledger_seq"
        ),
        {"eid": eid, "ph": "d" * 64, "t": now},
    ).scalar_one()
    db_session.commit()

    # Owner role is blocked by triggers on UPDATE, DELETE, TRUNCATE
    with pytest.raises(ProgrammingError, match="append-only"):
        db_session.execute(
            text("UPDATE event_log SET event_type = 'tampered' WHERE ledger_seq = :seq"),
            {"seq": seq},
        )
    db_session.rollback()

    with pytest.raises(ProgrammingError, match="append-only"):
        db_session.execute(text("DELETE FROM event_log WHERE ledger_seq = :seq"), {"seq": seq})
    db_session.rollback()

    with pytest.raises(ProgrammingError, match="append-only"):
        db_session.execute(text("TRUNCATE TABLE event_log CASCADE"))
    db_session.rollback()

    # Runtime role checks: non-owner, no UPDATE/DELETE/TRUNCATE privilege, can INSERT/SELECT
    rt_engine = create_engine(_runtime_db_url(test_db_url), pool_pre_ping=True, future=True)
    try:
        with rt_engine.connect() as conn:
            owner = conn.execute(
                text("SELECT tableowner FROM pg_tables WHERE schemaname = 'public' AND tablename = 'event_log'")
            ).scalar_one()
            assert owner != "ledger_runtime"

            privs = conn.execute(
                text(
                    "SELECT "
                    "has_table_privilege('ledger_runtime', 'event_log', 'SELECT'), "
                    "has_table_privilege('ledger_runtime', 'event_log', 'INSERT'), "
                    "has_table_privilege('ledger_runtime', 'event_log', 'UPDATE'), "
                    "has_table_privilege('ledger_runtime', 'event_log', 'DELETE'), "
                    "has_table_privilege('ledger_runtime', 'event_log', 'TRUNCATE')"
                )
            ).one()
            assert tuple(privs) == (True, True, False, False, False)

            # Runtime role can insert into event_log and lock writer_gate/aggregate_mutexes
            rt_eid = uuid.uuid4()
            conn.execute(text("SELECT id FROM writer_gate WHERE id = 1 FOR SHARE"))
            rt_seq = conn.execute(
                text(
                    "INSERT INTO event_log (event_id, payload_hash, event_type, occurred_at, received_at, decision_at, payload) "
                    "VALUES (:eid, :ph, 'sale', :t, :t, :t, '{}'::jsonb) RETURNING ledger_seq"
                ),
                {"eid": rt_eid, "ph": "e" * 64, "t": now},
            ).scalar_one()
            conn.execute(
                text(
                    "INSERT INTO event_outcomes (generation_id, event_id, event_ledger_seq, status) "
                    "VALUES (1, :eid, :seq, 'ACCEPTED')"
                ),
                {"eid": rt_eid, "seq": rt_seq},
            )
            conn.commit()

            # Runtime role cannot UPDATE/DELETE/TRUNCATE event_log (permission denied)
            with pytest.raises(ProgrammingError):
                conn.execute(
                    text("UPDATE event_log SET event_type = 'x' WHERE ledger_seq = :seq"),
                    {"seq": rt_seq},
                )
            conn.rollback()

            with pytest.raises(ProgrammingError):
                conn.execute(text("TRUNCATE TABLE event_log"))
            conn.rollback()
    finally:
        rt_engine.dispose()


def test_projection_control_and_financial_check_constraints(
    db_session: Session,
    seeded_stores: list[Store],
) -> None:
    # Cannot insert second projection_control row or point to nonexistent generation
    with pytest.raises(IntegrityError):
        db_session.execute(
            text("INSERT INTO projection_control (id, active_generation_id) VALUES (2, 1)")
        )
    db_session.rollback()

    with pytest.raises(IntegrityError):
        db_session.execute(
            text("UPDATE projection_control SET active_generation_id = 99999 WHERE id = 1")
        )
    db_session.rollback()

    # store_day_totals net formula check
    with pytest.raises(IntegrityError):
        db_session.execute(
            text(
                "INSERT INTO store_day_totals (generation_id, store_id, business_date, gross_sales_minor, returns_minor, voids_minor, adjustments_minor, net_total_minor) "
                "VALUES (1, 'STORE-UTC', :d, 1000, 200, 0, 0, 999)"
            ),
            {"d": date(2026, 12, 8)},
        )
    db_session.rollback()

    # store_day_entries adjustment date semantics check
    now = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)
    eid = uuid.uuid4()
    db_session.execute(
        text(
            "INSERT INTO event_log (event_id, payload_hash, event_type, occurred_at, received_at, decision_at, payload) "
            "VALUES (:eid, :ph, 'sale', :t, :t, :t, '{}'::jsonb)"
        ),
        {"eid": eid, "ph": "f" * 64, "t": now},
    )
    db_session.commit()

    with pytest.raises(IntegrityError):
        db_session.execute(
            text(
                "INSERT INTO store_day_entries (generation_id, event_id, store_id, economic_business_date, posting_business_date, entry_type, amount_minor, is_adjustment) "
                "VALUES (1, :eid, 'STORE-UTC', :d, :d, 'ADJUSTMENT', 500, true)"
            ),
            {"eid": eid, "d": date(2026, 12, 8)},
        )
    db_session.rollback()
