"""Core ledger journal, mutexes, idempotency, and generation-aware projection foundations."""

from __future__ import annotations

import os

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision = "0002_ledger_core"
down_revision = "0001_initial_clock_and_stores"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "writer_gate",
        sa.Column("id", sa.SmallInteger(), server_default=sa.text("1"), nullable=False),
        sa.CheckConstraint("id = 1", name=op.f("ck_writer_gate_singleton_id")),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_writer_gate")),
    )
    op.execute(sa.text("INSERT INTO writer_gate (id) VALUES (1)"))

    op.create_table(
        "aggregate_mutexes",
        sa.Column("aggregate_type", sa.String(length=16), nullable=False),
        sa.Column("aggregate_id", sa.String(length=128), nullable=False),
        sa.CheckConstraint(
            "aggregate_type IN ('sale_ref', 'store', 'giftcard', 'loyalty')",
            name=op.f("ck_aggregate_mutexes_valid_aggregate_type"),
        ),
        sa.PrimaryKeyConstraint("aggregate_type", "aggregate_id", name="pk_aggregate_mutexes"),
    )

    op.create_table(
        "store_streams",
        sa.Column("store_id", sa.String(length=64), nullable=False),
        sa.Column("last_store_seq", sa.BigInteger(), server_default=sa.text("0"), nullable=False),
        sa.CheckConstraint("last_store_seq >= 0", name=op.f("ck_store_streams_non_negative_seq")),
        sa.ForeignKeyConstraint(
            ["store_id"],
            ["stores.store_id"],
            name=op.f("fk_store_streams_store_id_stores"),
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("store_id", name=op.f("pk_store_streams")),
    )

    op.create_table(
        "projection_generations",
        sa.Column("generation_id", sa.BigInteger(), sa.Identity(always=False), nullable=False),
        sa.Column("status", sa.String(length=16), nullable=False),
        sa.Column("totals_sha256", sa.String(length=64), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("clock_timestamp()"),
            nullable=False,
        ),
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint(
            "status IN ('BUILDING', 'ACTIVE', 'RETIRED', 'FAILED')",
            name=op.f("ck_projection_generations_valid_generation_status"),
        ),
        sa.PrimaryKeyConstraint("generation_id", name=op.f("pk_projection_generations")),
    )
    op.execute(
        sa.text(
            "INSERT INTO projection_generations (generation_id, status, completed_at) "
            "VALUES (1, 'ACTIVE', clock_timestamp())"
        )
    )
    op.execute(
        sa.text(
            "SELECT setval(pg_get_serial_sequence('projection_generations', 'generation_id'), 1, true)"
        )
    )

    op.create_table(
        "projection_control",
        sa.Column("id", sa.SmallInteger(), server_default=sa.text("1"), nullable=False),
        sa.Column("active_generation_id", sa.BigInteger(), nullable=False),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("clock_timestamp()"),
            nullable=False,
        ),
        sa.CheckConstraint("id = 1", name=op.f("ck_projection_control_singleton_id")),
        sa.ForeignKeyConstraint(
            ["active_generation_id"],
            ["projection_generations.generation_id"],
            name=op.f("fk_projection_control_active_generation_id_projection_generations"),
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_projection_control")),
    )
    op.execute(sa.text("INSERT INTO projection_control (id, active_generation_id) VALUES (1, 1)"))

    op.create_table(
        "event_batches",
        sa.Column("batch_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("received_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("decision_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("item_count", sa.Integer(), nullable=False),
        sa.Column("request_fingerprint", sa.String(length=64), nullable=False),
        sa.Column("replica_id", sa.String(length=64), nullable=False),
        sa.CheckConstraint("item_count > 0", name=op.f("ck_event_batches_positive_item_count")),
        sa.CheckConstraint(
            "char_length(request_fingerprint) = 64",
            name=op.f("ck_event_batches_fingerprint_len"),
        ),
        sa.PrimaryKeyConstraint("batch_id", name=op.f("pk_event_batches")),
    )

    op.create_table(
        "event_log",
        sa.Column("ledger_seq", sa.BigInteger(), sa.Identity(always=True), nullable=False),
        sa.Column("event_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("payload_hash", sa.String(length=64), nullable=False),
        sa.Column("event_type", sa.String(length=64), nullable=False),
        sa.Column("batch_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("store_id", sa.String(length=64), nullable=True),
        sa.Column("terminal_id", sa.String(length=64), nullable=True),
        sa.Column("occurred_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("received_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("decision_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("economic_business_date", sa.Date(), nullable=True),
        sa.Column("store_timezone", sa.String(length=64), nullable=True),
        sa.Column("store_cutoff_minute", sa.Integer(), nullable=True),
        sa.Column("store_seq", sa.BigInteger(), nullable=True),
        sa.Column("schema_version", sa.Integer(), server_default=sa.text("1"), nullable=False),
        sa.Column("payload", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.CheckConstraint(
            "char_length(payload_hash) = 64",
            name=op.f("ck_event_log_payload_hash_len"),
        ),
        sa.CheckConstraint(
            "schema_version >= 1",
            name=op.f("ck_event_log_positive_schema_version"),
        ),
        sa.CheckConstraint(
            "store_seq IS NULL OR (store_id IS NOT NULL AND store_seq >= 1)",
            name=op.f("ck_event_log_store_seq_requires_store"),
        ),
        sa.CheckConstraint(
            "economic_business_date IS NULL OR (store_timezone IS NOT NULL AND store_cutoff_minute IS NOT NULL)",
            name=op.f("ck_event_log_business_date_requires_tz_snapshot"),
        ),
        sa.CheckConstraint(
            "store_cutoff_minute IS NULL OR (store_cutoff_minute >= 0 AND store_cutoff_minute < 1440)",
            name=op.f("ck_event_log_store_cutoff_range"),
        ),
        sa.ForeignKeyConstraint(
            ["batch_id"],
            ["event_batches.batch_id"],
            name=op.f("fk_event_log_batch_id_event_batches"),
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["store_id"],
            ["stores.store_id"],
            name=op.f("fk_event_log_store_id_stores"),
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("ledger_seq", name=op.f("pk_event_log")),
        sa.UniqueConstraint("event_id", name="uq_event_log_event_id"),
        sa.UniqueConstraint("event_id", "ledger_seq", name="uq_event_log_event_id_ledger_seq"),
    )
    op.create_index(
        "uq_event_log_store_seq",
        "event_log",
        ["store_id", "store_seq"],
        unique=True,
        postgresql_where=sa.text("store_seq IS NOT NULL"),
    )
    op.create_index(
        "ix_event_log_event_type_ledger_seq",
        "event_log",
        ["event_type", "ledger_seq"],
        unique=False,
    )
    op.create_index(
        "ix_event_log_store_occurred_at",
        "event_log",
        ["store_id", "occurred_at"],
        unique=False,
    )

    op.create_table(
        "event_outcomes",
        sa.Column("generation_id", sa.BigInteger(), nullable=False),
        sa.Column("event_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("event_ledger_seq", sa.BigInteger(), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("reason_code", sa.String(length=64), nullable=True),
        sa.Column("sale_ref_id", sa.String(length=128), nullable=True),
        sa.Column("posting_business_date", sa.Date(), nullable=True),
        sa.Column("resolved_by_ledger_seq", sa.BigInteger(), nullable=True),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("clock_timestamp()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "status IN ('ACCEPTED', 'PENDING_REFERENCE', 'REJECTED')",
            name=op.f("ck_event_outcomes_valid_status"),
        ),
        sa.ForeignKeyConstraint(
            ["event_id", "event_ledger_seq"],
            ["event_log.event_id", "event_log.ledger_seq"],
            name="fk_event_outcomes_event_log_identity",
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["generation_id"],
            ["projection_generations.generation_id"],
            name=op.f("fk_event_outcomes_generation_id_projection_generations"),
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("generation_id", "event_id", name="pk_event_outcomes"),
    )
    op.create_index(
        "ix_event_outcomes_pending_sale_ref",
        "event_outcomes",
        ["generation_id", "sale_ref_id", "event_ledger_seq"],
        unique=False,
        postgresql_where=sa.text("status = 'PENDING_REFERENCE'"),
    )
    op.create_index("ix_event_outcomes_event_id", "event_outcomes", ["event_id"], unique=False)

    op.create_table(
        "api_idempotency",
        sa.Column("scope", sa.String(length=64), nullable=False),
        sa.Column("idempotency_key", sa.String(length=128), nullable=False),
        sa.Column("request_hash", sa.String(length=64), nullable=False),
        sa.Column("event_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("response_status", sa.Integer(), nullable=False),
        sa.Column("response_body", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("clock_timestamp()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "char_length(request_hash) = 64",
            name=op.f("ck_api_idempotency_request_hash_len"),
        ),
        sa.CheckConstraint(
            "response_status >= 100 AND response_status < 600",
            name=op.f("ck_api_idempotency_http_status_range"),
        ),
        sa.ForeignKeyConstraint(
            ["event_id"],
            ["event_log.event_id"],
            name=op.f("fk_api_idempotency_event_id_event_log"),
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("scope", "idempotency_key", name="pk_api_idempotency"),
    )

    op.create_table(
        "store_business_days",
        sa.Column("generation_id", sa.BigInteger(), nullable=False),
        sa.Column("store_id", sa.String(length=64), nullable=False),
        sa.Column("business_date", sa.Date(), nullable=False),
        sa.Column("status", sa.String(length=16), server_default=sa.text("'OPEN'"), nullable=False),
        sa.Column("close_event_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("closed_at", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint(
            "status IN ('OPEN', 'CLOSED')",
            name=op.f("ck_store_business_days_valid_day_status"),
        ),
        sa.CheckConstraint(
            "(status = 'OPEN' AND close_event_id IS NULL AND closed_at IS NULL) "
            "OR (status = 'CLOSED' AND close_event_id IS NOT NULL AND closed_at IS NOT NULL)",
            name=op.f("ck_store_business_days_closed_fields_consistent"),
        ),
        sa.ForeignKeyConstraint(
            ["close_event_id"],
            ["event_log.event_id"],
            name=op.f("fk_store_business_days_close_event_id_event_log"),
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["generation_id"],
            ["projection_generations.generation_id"],
            name=op.f("fk_store_business_days_generation_id_projection_generations"),
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["store_id"],
            ["stores.store_id"],
            name=op.f("fk_store_business_days_store_id_stores"),
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint(
            "generation_id", "store_id", "business_date", name="pk_store_business_days"
        ),
    )

    op.create_table(
        "store_day_totals",
        sa.Column("generation_id", sa.BigInteger(), nullable=False),
        sa.Column("store_id", sa.String(length=64), nullable=False),
        sa.Column("business_date", sa.Date(), nullable=False),
        sa.Column(
            "gross_sales_minor", sa.BigInteger(), server_default=sa.text("0"), nullable=False
        ),
        sa.Column("returns_minor", sa.BigInteger(), server_default=sa.text("0"), nullable=False),
        sa.Column("voids_minor", sa.BigInteger(), server_default=sa.text("0"), nullable=False),
        sa.Column(
            "adjustments_minor", sa.BigInteger(), server_default=sa.text("0"), nullable=False
        ),
        sa.Column("net_total_minor", sa.BigInteger(), server_default=sa.text("0"), nullable=False),
        sa.Column("is_closed", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        sa.CheckConstraint(
            "gross_sales_minor >= 0", name=op.f("ck_store_day_totals_non_negative_gross_sales")
        ),
        sa.CheckConstraint(
            "returns_minor >= 0", name=op.f("ck_store_day_totals_non_negative_returns")
        ),
        sa.CheckConstraint(
            "voids_minor >= 0", name=op.f("ck_store_day_totals_non_negative_voids")
        ),
        sa.CheckConstraint(
            "net_total_minor = gross_sales_minor - returns_minor - voids_minor + adjustments_minor",
            name=op.f("ck_store_day_totals_net_total_formula"),
        ),
        sa.ForeignKeyConstraint(
            ["generation_id"],
            ["projection_generations.generation_id"],
            name=op.f("fk_store_day_totals_generation_id_projection_generations"),
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["store_id"],
            ["stores.store_id"],
            name=op.f("fk_store_day_totals_store_id_stores"),
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint(
            "generation_id", "store_id", "business_date", name="pk_store_day_totals"
        ),
    )

    op.create_table(
        "store_day_entries",
        sa.Column("entry_id", sa.BigInteger(), sa.Identity(always=True), nullable=False),
        sa.Column("generation_id", sa.BigInteger(), nullable=False),
        sa.Column("event_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("store_id", sa.String(length=64), nullable=False),
        sa.Column("economic_business_date", sa.Date(), nullable=False),
        sa.Column("posting_business_date", sa.Date(), nullable=False),
        sa.Column("entry_type", sa.String(length=16), nullable=False),
        sa.Column("amount_minor", sa.BigInteger(), nullable=False),
        sa.Column("is_adjustment", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        sa.Column("related_sale_id", sa.String(length=128), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("clock_timestamp()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "entry_type IN ('SALE', 'RETURN', 'VOID', 'ADJUSTMENT')",
            name=op.f("ck_store_day_entries_valid_entry_type"),
        ),
        sa.CheckConstraint("amount_minor <> 0", name=op.f("ck_store_day_entries_non_zero_amount")),
        sa.CheckConstraint(
            "(is_adjustment = false AND entry_type IN ('SALE', 'RETURN', 'VOID') "
            "AND posting_business_date = economic_business_date) "
            "OR (is_adjustment = true AND entry_type = 'ADJUSTMENT' "
            "AND posting_business_date > economic_business_date)",
            name=op.f("ck_store_day_entries_adjustment_date_semantics"),
        ),
        sa.ForeignKeyConstraint(
            ["event_id"],
            ["event_log.event_id"],
            name=op.f("fk_store_day_entries_event_id_event_log"),
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["generation_id"],
            ["projection_generations.generation_id"],
            name=op.f("fk_store_day_entries_generation_id_projection_generations"),
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["store_id"],
            ["stores.store_id"],
            name=op.f("fk_store_day_entries_store_id_stores"),
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("entry_id", name=op.f("pk_store_day_entries")),
        sa.UniqueConstraint("generation_id", "event_id", name="uq_store_day_entries_gen_event"),
    )
    op.create_index(
        "ix_store_day_entries_gen_store_posting_date",
        "store_day_entries",
        ["generation_id", "store_id", "posting_business_date"],
        unique=False,
    )
    op.create_index(
        "ix_store_day_entries_gen_store_econ_date",
        "store_day_entries",
        ["generation_id", "store_id", "economic_business_date"],
        unique=False,
    )

    op.create_table(
        "sales",
        sa.Column("generation_id", sa.BigInteger(), nullable=False),
        sa.Column("sale_id", sa.String(length=128), nullable=False),
        sa.Column("store_id", sa.String(length=64), nullable=False),
        sa.Column("original_amount_minor", sa.BigInteger(), nullable=False),
        sa.Column(
            "accepted_returns_minor", sa.BigInteger(), server_default=sa.text("0"), nullable=False
        ),
        sa.Column("sale_event_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("void_event_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.CheckConstraint(
            "original_amount_minor > 0", name=op.f("ck_sales_positive_original_amount")
        ),
        sa.CheckConstraint(
            "accepted_returns_minor >= 0 AND accepted_returns_minor <= original_amount_minor",
            name=op.f("ck_sales_accepted_returns_within_sale"),
        ),
        sa.CheckConstraint(
            "void_event_id IS NULL OR accepted_returns_minor = 0",
            name=op.f("ck_sales_void_excludes_returns"),
        ),
        sa.ForeignKeyConstraint(
            ["generation_id"],
            ["projection_generations.generation_id"],
            name=op.f("fk_sales_generation_id_projection_generations"),
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["sale_event_id"],
            ["event_log.event_id"],
            name=op.f("fk_sales_sale_event_id_event_log"),
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["store_id"],
            ["stores.store_id"],
            name=op.f("fk_sales_store_id_stores"),
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["void_event_id"],
            ["event_log.event_id"],
            name=op.f("fk_sales_void_event_id_event_log"),
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("generation_id", "sale_id", name="pk_sales"),
    )
    op.create_index("ix_sales_gen_store", "sales", ["generation_id", "store_id"], unique=False)

    op.create_table(
        "return_identities",
        sa.Column("generation_id", sa.BigInteger(), nullable=False),
        sa.Column("return_id", sa.String(length=128), nullable=False),
        sa.Column("original_sale_id", sa.String(length=128), nullable=False),
        sa.Column("store_id", sa.String(length=64), nullable=False),
        sa.Column("amount_minor", sa.BigInteger(), nullable=False),
        sa.Column("event_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.CheckConstraint(
            "amount_minor > 0", name=op.f("ck_return_identities_positive_return_amount")
        ),
        sa.ForeignKeyConstraint(
            ["event_id"],
            ["event_log.event_id"],
            name=op.f("fk_return_identities_event_id_event_log"),
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["generation_id"],
            ["projection_generations.generation_id"],
            name=op.f("fk_return_identities_generation_id_projection_generations"),
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["store_id"],
            ["stores.store_id"],
            name=op.f("fk_return_identities_store_id_stores"),
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("generation_id", "return_id", name="pk_return_identities"),
    )
    op.create_index(
        "ix_return_identities_gen_sale",
        "return_identities",
        ["generation_id", "original_sale_id"],
        unique=False,
    )

    op.create_table(
        "void_identities",
        sa.Column("generation_id", sa.BigInteger(), nullable=False),
        sa.Column("void_id", sa.String(length=128), nullable=False),
        sa.Column("target_sale_id", sa.String(length=128), nullable=False),
        sa.Column("store_id", sa.String(length=64), nullable=False),
        sa.Column("event_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.ForeignKeyConstraint(
            ["event_id"],
            ["event_log.event_id"],
            name=op.f("fk_void_identities_event_id_event_log"),
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["generation_id"],
            ["projection_generations.generation_id"],
            name=op.f("fk_void_identities_generation_id_projection_generations"),
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["store_id"],
            ["stores.store_id"],
            name=op.f("fk_void_identities_store_id_stores"),
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("generation_id", "void_id", name="pk_void_identities"),
    )
    op.create_index(
        "ix_void_identities_gen_sale",
        "void_identities",
        ["generation_id", "target_sale_id"],
        unique=False,
    )

    # Append-only immutability triggers on event_log
    op.execute(
        sa.text(
            """
            CREATE OR REPLACE FUNCTION prevent_event_log_mutation()
            RETURNS trigger AS $$
            BEGIN
                RAISE EXCEPTION 'event_log is append-only; % is prohibited', TG_OP
                    USING ERRCODE = '42501';
            END;
            $$ LANGUAGE plpgsql;
            """
        )
    )
    op.execute(
        sa.text(
            """
            CREATE TRIGGER trg_event_log_prevent_update_delete
            BEFORE UPDATE OR DELETE ON event_log
            FOR EACH ROW
            EXECUTE FUNCTION prevent_event_log_mutation();
            """
        )
    )
    op.execute(
        sa.text(
            """
            CREATE TRIGGER trg_event_log_prevent_truncate
            BEFORE TRUNCATE ON event_log
            FOR EACH STATEMENT
            EXECUTE FUNCTION prevent_event_log_mutation();
            """
        )
    )

    # Restricted non-owner runtime role for API replicas and scheduler
    runtime_password = os.environ.get("RUNTIME_DB_PASSWORD", "ledger_runtime_dev")
    op.execute(
        sa.text("SELECT set_config('app.runtime_pwd', :pwd, true)").bindparams(
            pwd=runtime_password
        )
    )
    op.execute(
        sa.text(
            """
            DO $$
            DECLARE
                v_pwd text := current_setting('app.runtime_pwd');
            BEGIN
                IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ledger_runtime') THEN
                    EXECUTE format('CREATE ROLE ledger_runtime LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT PASSWORD %L', v_pwd);
                ELSE
                    EXECUTE format('ALTER ROLE ledger_runtime WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT PASSWORD %L', v_pwd);
                END IF;
            END
            $$;
            """
        )
    )

    op.execute(sa.text("GRANT USAGE ON SCHEMA public TO ledger_runtime"))
    op.execute(
        sa.text("GRANT SELECT ON alembic_version, stores, simulation_clock TO ledger_runtime")
    )
    op.execute(sa.text("GRANT SELECT, UPDATE ON writer_gate TO ledger_runtime"))
    op.execute(sa.text("GRANT SELECT, INSERT, UPDATE ON aggregate_mutexes TO ledger_runtime"))
    op.execute(sa.text("REVOKE ALL ON event_log FROM ledger_runtime, PUBLIC"))
    op.execute(sa.text("GRANT SELECT, INSERT ON event_log TO ledger_runtime"))
    op.execute(
        sa.text(
            "GRANT SELECT, INSERT, UPDATE, DELETE ON "
            "event_batches, event_outcomes, api_idempotency, store_streams, "
            "projection_generations, projection_control, store_business_days, "
            "store_day_totals, store_day_entries, sales, return_identities, void_identities "
            "TO ledger_runtime"
        )
    )
    op.execute(
        sa.text("GRANT USAGE, SELECT ON SEQUENCE event_log_ledger_seq_seq TO ledger_runtime")
    )
    op.execute(
        sa.text(
            "GRANT USAGE, SELECT, UPDATE ON SEQUENCE "
            "projection_generations_generation_id_seq, store_day_entries_entry_id_seq "
            "TO ledger_runtime"
        )
    )


def downgrade() -> None:
    op.execute(
        sa.text(
            """
            DO $$
            BEGIN
                IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ledger_runtime') THEN
                    REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA public FROM ledger_runtime;
                    REVOKE ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public FROM ledger_runtime;
                    REVOKE USAGE ON SCHEMA public FROM ledger_runtime;
                END IF;
            END
            $$;
            """
        )
    )

    op.execute(sa.text("DROP TRIGGER IF EXISTS trg_event_log_prevent_truncate ON event_log"))
    op.execute(sa.text("DROP TRIGGER IF EXISTS trg_event_log_prevent_update_delete ON event_log"))
    op.execute(sa.text("DROP FUNCTION IF EXISTS prevent_event_log_mutation()"))

    op.drop_table("void_identities")
    op.drop_table("return_identities")
    op.drop_table("sales")
    op.drop_table("store_day_entries")
    op.drop_table("store_day_totals")
    op.drop_table("store_business_days")
    op.drop_table("api_idempotency")
    op.drop_table("event_outcomes")
    op.drop_table("event_log")
    op.drop_table("event_batches")
    op.drop_table("projection_control")
    op.drop_table("projection_generations")
    op.drop_table("store_streams")
    op.drop_table("aggregate_mutexes")
    op.drop_table("writer_gate")
