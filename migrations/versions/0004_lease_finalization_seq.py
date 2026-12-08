"""Add terminal-local lease sequence tracking and finalized_seq high-watermark."""

from __future__ import annotations

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision = "0004_lease_finalization_seq"
down_revision = "0003_gift_cards"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("gift_card_leases", sa.Column("finalized_seq", sa.BigInteger(), nullable=True))
    op.execute(
        sa.text(
            "UPDATE gift_card_leases SET finalized_seq = 0 "
            "WHERE release_reason = 'RECONCILED' AND finalized_seq IS NULL"
        )
    )
    op.create_check_constraint(
        op.f("ck_gift_card_leases_non_negative_finalized_seq"),
        "gift_card_leases",
        "finalized_seq IS NULL OR finalized_seq >= 0",
    )
    op.create_check_constraint(
        op.f("ck_gift_card_leases_reconciled_requires_finalized_seq"),
        "gift_card_leases",
        "(release_reason IS DISTINCT FROM 'RECONCILED') OR (finalized_seq IS NOT NULL)",
    )

    op.create_table(
        "gift_card_lease_sequences",
        sa.Column("generation_id", sa.BigInteger(), nullable=False),
        sa.Column("lease_id", sa.String(length=128), nullable=False),
        sa.Column("terminal_seq", sa.BigInteger(), nullable=False),
        sa.Column("event_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("outcome_status", sa.String(length=32), nullable=False),
        sa.Column(
            "recorded_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("clock_timestamp()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "terminal_seq >= 1",
            name=op.f("ck_gift_card_lease_sequences_positive_terminal_seq"),
        ),
        sa.CheckConstraint(
            "outcome_status IN ('ACCEPTED', 'REJECTED')",
            name=op.f("ck_gift_card_lease_sequences_valid_outcome_status"),
        ),
        sa.ForeignKeyConstraint(
            ["event_id"],
            ["event_log.event_id"],
            name=op.f("fk_gift_card_lease_sequences_event_id_event_log"),
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["generation_id"],
            ["projection_generations.generation_id"],
            name=op.f("fk_gift_card_lease_sequences_generation_id_projection_generations"),
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["generation_id", "lease_id"],
            ["gift_card_leases.generation_id", "gift_card_leases.lease_id"],
            name="fk_gift_card_lease_sequences_lease",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("generation_id", "lease_id", "terminal_seq", name="pk_gift_card_lease_sequences"),
    )

    op.execute(
        sa.text("GRANT SELECT, INSERT, UPDATE, DELETE ON gift_card_lease_sequences TO ledger_runtime")
    )


def downgrade() -> None:
    op.execute(
        sa.text(
            """
            DO $$
            BEGIN
                IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ledger_runtime') THEN
                    REVOKE ALL PRIVILEGES ON TABLE gift_card_lease_sequences FROM ledger_runtime;
                END IF;
            END
            $$;
            """
        )
    )
    op.drop_table("gift_card_lease_sequences")
    op.drop_constraint(
        op.f("ck_gift_card_leases_reconciled_requires_finalized_seq"),
        "gift_card_leases",
        type_="check",
    )
    op.drop_constraint(
        op.f("ck_gift_card_leases_non_negative_finalized_seq"),
        "gift_card_leases",
        type_="check",
    )
    op.drop_column("gift_card_leases", "finalized_seq")
