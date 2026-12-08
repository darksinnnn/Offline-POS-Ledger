"""Gift-card, terminal-bound lease, and gift-card audit projection tables."""

from __future__ import annotations

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision = "0003_gift_cards"
down_revision = "0002_ledger_core"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "gift_cards",
        sa.Column("generation_id", sa.BigInteger(), nullable=False),
        sa.Column("card_id", sa.String(length=128), nullable=False),
        sa.Column("current_balance_minor", sa.BigInteger(), nullable=False),
        sa.Column("max_exposure_minor", sa.BigInteger(), nullable=False),
        sa.Column("max_store_allowance_minor", sa.BigInteger(), nullable=False),
        sa.Column("status", sa.String(length=16), server_default=sa.text("'ACTIVE'"), nullable=False),
        sa.Column(
            "overspend_minor", sa.BigInteger(), server_default=sa.text("0"), nullable=False
        ),
        sa.Column("created_event_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("last_event_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("clock_timestamp()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "max_exposure_minor >= 0",
            name=op.f("ck_gift_cards_non_negative_max_exposure"),
        ),
        sa.CheckConstraint(
            "max_store_allowance_minor >= 0",
            name=op.f("ck_gift_cards_non_negative_max_store_allowance"),
        ),
        sa.CheckConstraint(
            "current_balance_minor + max_exposure_minor >= 0",
            name=op.f("ck_gift_cards_balance_within_max_exposure"),
        ),
        sa.CheckConstraint(
            "overspend_minor >= 0",
            name=op.f("ck_gift_cards_non_negative_overspend"),
        ),
        sa.CheckConstraint(
            "status IN ('ACTIVE', 'OVERSPENT')",
            name=op.f("ck_gift_cards_valid_card_status"),
        ),
        sa.CheckConstraint(
            "(current_balance_minor >= 0 AND status = 'ACTIVE' AND overspend_minor = 0) "
            "OR (current_balance_minor < 0 AND status = 'OVERSPENT' AND overspend_minor = -current_balance_minor)",
            name=op.f("ck_gift_cards_overspend_status_consistent"),
        ),
        sa.ForeignKeyConstraint(
            ["created_event_id"],
            ["event_log.event_id"],
            name=op.f("fk_gift_cards_created_event_id_event_log"),
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["generation_id"],
            ["projection_generations.generation_id"],
            name=op.f("fk_gift_cards_generation_id_projection_generations"),
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["last_event_id"],
            ["event_log.event_id"],
            name=op.f("fk_gift_cards_last_event_id_event_log"),
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("generation_id", "card_id", name="pk_gift_cards"),
    )
    op.create_index("ix_gift_cards_gen_status", "gift_cards", ["generation_id", "status"], unique=False)

    op.create_table(
        "gift_card_leases",
        sa.Column("generation_id", sa.BigInteger(), nullable=False),
        sa.Column("lease_id", sa.String(length=128), nullable=False),
        sa.Column("card_id", sa.String(length=128), nullable=False),
        sa.Column("store_id", sa.String(length=64), nullable=False),
        sa.Column("terminal_id", sa.String(length=64), nullable=False),
        sa.Column("original_allowance_minor", sa.BigInteger(), nullable=False),
        sa.Column("remaining_allowance_minor", sa.BigInteger(), nullable=False),
        sa.Column(
            "cumulative_redeemed_minor",
            sa.BigInteger(),
            server_default=sa.text("0"),
            nullable=False,
        ),
        sa.Column("issued_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("reconciliation_deadline", sa.DateTime(timezone=True), nullable=False),
        sa.Column("status", sa.String(length=32), server_default=sa.text("'ACTIVE'"), nullable=False),
        sa.Column("release_reason", sa.String(length=32), nullable=True),
        sa.Column("issued_event_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("released_event_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("released_at", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint(
            "original_allowance_minor > 0",
            name=op.f("ck_gift_card_leases_positive_original_allowance"),
        ),
        sa.CheckConstraint(
            "remaining_allowance_minor >= 0 AND remaining_allowance_minor <= original_allowance_minor",
            name=op.f("ck_gift_card_leases_remaining_within_original"),
        ),
        sa.CheckConstraint(
            "cumulative_redeemed_minor >= 0 AND "
            "cumulative_redeemed_minor + remaining_allowance_minor <= original_allowance_minor",
            name=op.f("ck_gift_card_leases_redeemed_within_original"),
        ),
        sa.CheckConstraint(
            "expires_at > issued_at",
            name=op.f("ck_gift_card_leases_expires_after_issued"),
        ),
        sa.CheckConstraint(
            "reconciliation_deadline > expires_at",
            name=op.f("ck_gift_card_leases_deadline_after_expires"),
        ),
        sa.CheckConstraint(
            "status IN ('ACTIVE', 'AWAITING_RECONCILIATION', 'RELEASED')",
            name=op.f("ck_gift_card_leases_valid_lease_status"),
        ),
        sa.CheckConstraint(
            "release_reason IS NULL OR release_reason IN ('EXPIRED', 'RECONCILED')",
            name=op.f("ck_gift_card_leases_valid_release_reason"),
        ),
        sa.CheckConstraint(
            "(status <> 'RELEASED' AND release_reason IS NULL AND released_event_id IS NULL AND released_at IS NULL) "
            "OR (status = 'RELEASED' AND remaining_allowance_minor = 0 AND release_reason IS NOT NULL AND released_event_id IS NOT NULL AND released_at IS NOT NULL)",
            name=op.f("ck_gift_card_leases_release_fields_consistent"),
        ),
        sa.ForeignKeyConstraint(
            ["generation_id", "card_id"],
            ["gift_cards.generation_id", "gift_cards.card_id"],
            name="fk_gift_card_leases_card",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["generation_id"],
            ["projection_generations.generation_id"],
            name=op.f("fk_gift_card_leases_generation_id_projection_generations"),
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["issued_event_id"],
            ["event_log.event_id"],
            name=op.f("fk_gift_card_leases_issued_event_id_event_log"),
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["released_event_id"],
            ["event_log.event_id"],
            name=op.f("fk_gift_card_leases_released_event_id_event_log"),
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["store_id"],
            ["stores.store_id"],
            name=op.f("fk_gift_card_leases_store_id_stores"),
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("generation_id", "lease_id", name="pk_gift_card_leases"),
    )
    op.create_index(
        "uq_gift_card_leases_live_card_terminal",
        "gift_card_leases",
        ["generation_id", "card_id", "store_id", "terminal_id"],
        unique=True,
        postgresql_where=sa.text("status <> 'RELEASED'"),
    )
    op.create_index(
        "ix_gift_card_leases_gen_card_status",
        "gift_card_leases",
        ["generation_id", "card_id", "status"],
        unique=False,
    )
    op.create_index(
        "ix_gift_card_leases_unreleased_deadline",
        "gift_card_leases",
        ["generation_id", "reconciliation_deadline"],
        unique=False,
        postgresql_where=sa.text("status <> 'RELEASED'"),
    )

    op.create_table(
        "gift_card_audit",
        sa.Column("audit_id", sa.BigInteger(), sa.Identity(always=True), nullable=False),
        sa.Column("generation_id", sa.BigInteger(), nullable=False),
        sa.Column("card_id", sa.String(length=128), nullable=False),
        sa.Column("event_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("audit_type", sa.String(length=32), nullable=False),
        sa.Column("amount_minor", sa.BigInteger(), nullable=False),
        sa.Column("balance_after_minor", sa.BigInteger(), nullable=False),
        sa.Column(
            "overspend_minor", sa.BigInteger(), server_default=sa.text("0"), nullable=False
        ),
        sa.Column("lease_id", sa.String(length=128), nullable=True),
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
            "overspend_minor >= 0",
            name=op.f("ck_gift_card_audit_non_negative_overspend"),
        ),
        sa.CheckConstraint(
            "audit_type IN ('CARD_CREATED', 'CARD_LOADED', 'ONLINE_REDEEM', 'OFFLINE_REDEEM', "
            "'OVERSPENT', 'OVERSPEND_CLEARED', 'LEASE_ISSUED', 'LEASE_RELEASED', 'OFFLINE_EXCEPTION')",
            name=op.f("ck_gift_card_audit_valid_audit_type"),
        ),
        sa.ForeignKeyConstraint(
            ["event_id"],
            ["event_log.event_id"],
            name=op.f("fk_gift_card_audit_event_id_event_log"),
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["generation_id"],
            ["projection_generations.generation_id"],
            name=op.f("fk_gift_card_audit_generation_id_projection_generations"),
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("audit_id", name=op.f("pk_gift_card_audit")),
    )
    op.create_index(
        "ix_gift_card_audit_gen_card_id",
        "gift_card_audit",
        ["generation_id", "card_id", "audit_id"],
        unique=False,
    )

    op.execute(
        sa.text(
            "GRANT SELECT, INSERT, UPDATE, DELETE ON gift_cards, gift_card_leases, gift_card_audit TO ledger_runtime"
        )
    )
    op.execute(
        sa.text("GRANT USAGE, SELECT, UPDATE ON SEQUENCE gift_card_audit_audit_id_seq TO ledger_runtime")
    )


def downgrade() -> None:
    op.execute(
        sa.text(
            """
            DO $$
            BEGIN
                IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ledger_runtime') THEN
                    REVOKE ALL PRIVILEGES ON TABLE gift_cards, gift_card_leases, gift_card_audit FROM ledger_runtime;
                    REVOKE ALL PRIVILEGES ON SEQUENCE gift_card_audit_audit_id_seq FROM ledger_runtime;
                END IF;
            END
            $$;
            """
        )
    )
    op.drop_table("gift_card_audit")
    op.drop_table("gift_card_leases")
    op.drop_table("gift_cards")
