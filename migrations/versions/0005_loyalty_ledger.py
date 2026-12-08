"""Loyalty PN-counter accounts, per-store components, and loyalty audit projection tables."""

from __future__ import annotations

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision = "0005_loyalty_ledger"
down_revision = "0004_lease_finalization_seq"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "loyalty_accounts",
        sa.Column("generation_id", sa.BigInteger(), nullable=False),
        sa.Column("account_id", sa.String(length=128), nullable=False),
        sa.Column(
            "opening_balance_points",
            sa.BigInteger(),
            server_default=sa.text("0"),
            nullable=False,
        ),
        sa.Column(
            "has_opening_balance",
            sa.Boolean(),
            server_default=sa.text("false"),
            nullable=False,
        ),
        sa.Column("opening_balance_event_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column(
            "total_earned_points",
            sa.BigInteger(),
            server_default=sa.text("0"),
            nullable=False,
        ),
        sa.Column(
            "total_burned_points",
            sa.BigInteger(),
            server_default=sa.text("0"),
            nullable=False,
        ),
        sa.Column(
            "current_balance_points",
            sa.BigInteger(),
            server_default=sa.text("0"),
            nullable=False,
        ),
        sa.Column("status", sa.String(length=24), server_default=sa.text("'ACTIVE'"), nullable=False),
        sa.Column("debt_points", sa.BigInteger(), server_default=sa.text("0"), nullable=False),
        sa.Column("created_event_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("last_event_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("clock_timestamp()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "opening_balance_points >= 0",
            name=op.f("ck_loyalty_accounts_non_negative_opening_balance"),
        ),
        sa.CheckConstraint(
            "(has_opening_balance = false AND opening_balance_points = 0 AND opening_balance_event_id IS NULL) "
            "OR (has_opening_balance = true AND opening_balance_points >= 0 AND opening_balance_event_id IS NOT NULL)",
            name=op.f("ck_loyalty_accounts_opening_balance_state_consistent"),
        ),
        sa.CheckConstraint(
            "total_earned_points >= 0",
            name=op.f("ck_loyalty_accounts_non_negative_total_earned"),
        ),
        sa.CheckConstraint(
            "total_burned_points >= 0",
            name=op.f("ck_loyalty_accounts_non_negative_total_burned"),
        ),
        sa.CheckConstraint(
            "current_balance_points = opening_balance_points + total_earned_points - total_burned_points",
            name=op.f("ck_loyalty_accounts_pn_counter_balance_equation"),
        ),
        sa.CheckConstraint(
            "debt_points >= 0",
            name=op.f("ck_loyalty_accounts_non_negative_debt"),
        ),
        sa.CheckConstraint(
            "status IN ('ACTIVE', 'NEGATIVE_BALANCE')",
            name=op.f("ck_loyalty_accounts_valid_loyalty_status"),
        ),
        sa.CheckConstraint(
            "(current_balance_points >= 0 AND status = 'ACTIVE' AND debt_points = 0) "
            "OR (current_balance_points < 0 AND status = 'NEGATIVE_BALANCE' AND debt_points = -current_balance_points)",
            name=op.f("ck_loyalty_accounts_negative_balance_status_consistent"),
        ),
        sa.ForeignKeyConstraint(
            ["created_event_id"],
            ["event_log.event_id"],
            name=op.f("fk_loyalty_accounts_created_event_id_event_log"),
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["generation_id"],
            ["projection_generations.generation_id"],
            name=op.f("fk_loyalty_accounts_generation_id_projection_generations"),
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["last_event_id"],
            ["event_log.event_id"],
            name=op.f("fk_loyalty_accounts_last_event_id_event_log"),
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["opening_balance_event_id"],
            ["event_log.event_id"],
            name=op.f("fk_loyalty_accounts_opening_balance_event_id_event_log"),
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("generation_id", "account_id", name="pk_loyalty_accounts"),
    )
    op.create_index(
        "ix_loyalty_accounts_gen_status",
        "loyalty_accounts",
        ["generation_id", "status"],
        unique=False,
    )

    op.create_table(
        "loyalty_components",
        sa.Column("generation_id", sa.BigInteger(), nullable=False),
        sa.Column("account_id", sa.String(length=128), nullable=False),
        sa.Column("store_id", sa.String(length=64), nullable=False),
        sa.Column("earned_points", sa.BigInteger(), server_default=sa.text("0"), nullable=False),
        sa.Column("burned_points", sa.BigInteger(), server_default=sa.text("0"), nullable=False),
        sa.Column("last_event_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("clock_timestamp()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "earned_points >= 0",
            name=op.f("ck_loyalty_components_non_negative_earned_points"),
        ),
        sa.CheckConstraint(
            "burned_points >= 0",
            name=op.f("ck_loyalty_components_non_negative_burned_points"),
        ),
        sa.ForeignKeyConstraint(
            ["generation_id", "account_id"],
            ["loyalty_accounts.generation_id", "loyalty_accounts.account_id"],
            name="fk_loyalty_components_account",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["generation_id"],
            ["projection_generations.generation_id"],
            name=op.f("fk_loyalty_components_generation_id_projection_generations"),
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["last_event_id"],
            ["event_log.event_id"],
            name=op.f("fk_loyalty_components_last_event_id_event_log"),
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("generation_id", "account_id", "store_id", name="pk_loyalty_components"),
    )
    op.create_index(
        "ix_loyalty_components_gen_store",
        "loyalty_components",
        ["generation_id", "store_id"],
        unique=False,
    )

    op.create_table(
        "loyalty_audit",
        sa.Column("audit_id", sa.BigInteger(), sa.Identity(always=True), nullable=False),
        sa.Column("generation_id", sa.BigInteger(), nullable=False),
        sa.Column("account_id", sa.String(length=128), nullable=False),
        sa.Column("event_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("audit_type", sa.String(length=32), nullable=False),
        sa.Column("points", sa.BigInteger(), nullable=False),
        sa.Column("balance_after_points", sa.BigInteger(), nullable=False),
        sa.Column(
            "debt_after_points", sa.BigInteger(), server_default=sa.text("0"), nullable=False
        ),
        sa.Column("store_id", sa.String(length=64), nullable=True),
        sa.Column("terminal_id", sa.String(length=64), nullable=True),
        sa.Column("reason_code", sa.String(length=64), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("clock_timestamp()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "debt_after_points >= 0",
            name=op.f("ck_loyalty_audit_non_negative_debt_after"),
        ),
        sa.CheckConstraint(
            "audit_type IN ('OPENING_BALANCE_SET', 'EARN', 'OFFLINE_BURN', 'ONLINE_BURN', "
            "'NEGATIVE_BALANCE_FLAGGED', 'NEGATIVE_BALANCE_CLEARED')",
            name=op.f("ck_loyalty_audit_valid_loyalty_audit_type"),
        ),
        sa.ForeignKeyConstraint(
            ["event_id"],
            ["event_log.event_id"],
            name=op.f("fk_loyalty_audit_event_id_event_log"),
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["generation_id"],
            ["projection_generations.generation_id"],
            name=op.f("fk_loyalty_audit_generation_id_projection_generations"),
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("audit_id", name=op.f("pk_loyalty_audit")),
    )
    op.create_index(
        "ix_loyalty_audit_gen_acc_id",
        "loyalty_audit",
        ["generation_id", "account_id", "audit_id"],
        unique=False,
    )

    op.execute(
        sa.text(
            "GRANT SELECT, INSERT, UPDATE, DELETE ON loyalty_accounts, loyalty_components, loyalty_audit TO ledger_runtime"
        )
    )
    op.execute(
        sa.text("GRANT USAGE, SELECT, UPDATE ON SEQUENCE loyalty_audit_audit_id_seq TO ledger_runtime")
    )


def downgrade() -> None:
    op.execute(
        sa.text(
            """
            DO $$
            BEGIN
                IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ledger_runtime') THEN
                    REVOKE ALL PRIVILEGES ON TABLE loyalty_accounts, loyalty_components, loyalty_audit FROM ledger_runtime;
                    REVOKE ALL PRIVILEGES ON SEQUENCE loyalty_audit_audit_id_seq FROM ledger_runtime;
                END IF;
            END
            $$;
            """
        )
    )
    op.drop_table("loyalty_audit")
    op.drop_table("loyalty_components")
    op.drop_table("loyalty_accounts")
