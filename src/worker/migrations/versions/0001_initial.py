"""Початкова схема: events, hourly_aggregates, daily_aggregates"""

import sqlalchemy as sa
from alembic import op

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "events",
        sa.Column("event_id", sa.String(64), primary_key=True),
        sa.Column("event_type", sa.String(100), nullable=False, index=True),
        sa.Column("user_id", sa.String(200), nullable=False),
        sa.Column("timestamp", sa.DateTime(timezone=True), nullable=False),
        sa.Column("received_at", sa.DateTime(timezone=True), nullable=False, index=True),
        sa.Column("browser", sa.String(50)),
        sa.Column("os", sa.String(50)),
        sa.Column("country", sa.String(50)),
        sa.Column("properties", sa.JSON, nullable=False),
    )
    op.create_table(
        "hourly_aggregates",
        sa.Column("hour", sa.DateTime(timezone=True), primary_key=True),
        sa.Column("event_type", sa.String(100), primary_key=True),
        sa.Column("count", sa.Integer, nullable=False),
    )
    op.create_table(
        "daily_aggregates",
        sa.Column("day", sa.Date, primary_key=True),
        sa.Column("event_type", sa.String(100), primary_key=True),
        sa.Column("count", sa.Integer, nullable=False),
        sa.Column("unique_users", sa.Integer, nullable=False),
    )


def downgrade() -> None:
    op.drop_table("daily_aggregates")
    op.drop_table("hourly_aggregates")
    op.drop_table("events")
