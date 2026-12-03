"""Add outbox_events table for transactional outbox pattern.

Revision ID: 002_add_outbox
Revises: 001_baseline
Create Date: 2026-11-27

No data migration needed — this is a new table.
"""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import UUID, JSONB

revision = "002_add_outbox"
down_revision = "001_baseline"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "outbox_events",
        sa.Column("id", UUID(as_uuid=True), primary_key=True, server_default=sa.text("uuid_generate_v4()")),
        sa.Column("topic", sa.String(255), nullable=False),
        sa.Column("idempotency_key", sa.String(255), nullable=False, unique=True),
        sa.Column("payload", JSONB, nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=True),
    )
    # Partial index for unpublished events — only rows the publisher needs to scan
    op.execute(
        "CREATE INDEX ix_outbox_unpublished ON outbox_events (created_at) "
        "WHERE published_at IS NULL"
    )
    op.create_index("ix_outbox_idempotency_key", "outbox_events", ["idempotency_key"])


def downgrade() -> None:
    op.drop_index("ix_outbox_idempotency_key", table_name="outbox_events")
    op.execute("DROP INDEX IF EXISTS ix_outbox_unpublished")
    op.drop_table("outbox_events")
