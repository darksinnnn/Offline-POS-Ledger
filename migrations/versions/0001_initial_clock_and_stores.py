"""Initial stores configuration and disabled simulation_clock control row."""

from __future__ import annotations

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision = "0001_initial_clock_and_stores"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "stores",
        sa.Column("store_id", sa.String(length=64), nullable=False),
        sa.Column("timezone", sa.String(length=64), nullable=False),
        sa.Column("cutoff_minute", sa.Integer(), server_default=sa.text("120"), nullable=False),
        sa.Column("enabled", sa.Boolean(), server_default=sa.text("true"), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("clock_timestamp()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "cutoff_minute >= 0 AND cutoff_minute < 1440",
            name=op.f("ck_stores_cutoff_minute_range"),
        ),
        sa.PrimaryKeyConstraint("store_id", name=op.f("pk_stores")),
    )

    op.create_table(
        "simulation_clock",
        sa.Column("id", sa.SmallInteger(), server_default=sa.text("1"), nullable=False),
        sa.Column("enabled", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        sa.Column("simulated_now", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("clock_timestamp()"),
            nullable=False,
        ),
        sa.CheckConstraint("id = 1", name=op.f("ck_simulation_clock_singleton_id")),
        sa.CheckConstraint(
            "NOT enabled OR simulated_now IS NOT NULL",
            name=op.f("ck_simulation_clock_enabled_requires_time"),
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_simulation_clock")),
    )

    # Seed disabled singleton simulation_clock row
    op.execute(
        sa.text(
            "INSERT INTO simulation_clock (id, enabled, simulated_now) "
            "VALUES (1, false, NULL)"
        )
    )

    # Seed minimal store master configuration (UTC + non-UTC IANA timezones)
    stores_table = sa.table(
        "stores",
        sa.column("store_id", sa.String),
        sa.column("timezone", sa.String),
        sa.column("cutoff_minute", sa.Integer),
        sa.column("enabled", sa.Boolean),
    )
    op.bulk_insert(
        stores_table,
        [
            {"store_id": "STORE-UTC", "timezone": "UTC", "cutoff_minute": 120, "enabled": True},
            {
                "store_id": "STORE-NYC",
                "timezone": "America/New_York",
                "cutoff_minute": 120,
                "enabled": True,
            },
            {
                "store_id": "STORE-BLR",
                "timezone": "Asia/Kolkata",
                "cutoff_minute": 120,
                "enabled": True,
            },
        ],
    )


def downgrade() -> None:
    op.drop_table("simulation_clock")
    op.drop_table("stores")
