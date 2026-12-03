"""Add chunk_ref_counts table for content-addressable deduplication GC.

Revision ID: 003_chunk_ref_counts
Revises: 002_add_outbox
Create Date: 2026-11-27

No data migration needed — new table starts empty. Existing chunks will not
have ref counts until their owning files are modified; this is acceptable
because the GC worker only acts on ref_count=0 entries.

Also fixes uploads.file_id FK from CASCADE to SET NULL (aligns model with
migration; a soft-deleted file should nullify the upload FK, not cascade-delete
the upload row which would destroy upload audit history).
"""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB

revision = "003_chunk_ref_counts"
down_revision = "002_add_outbox"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "chunk_ref_counts",
        sa.Column("content_hash", sa.String(64), primary_key=True),
        sa.Column("ref_count", sa.Integer, nullable=False, server_default="1"),
        sa.Column("storage_nodes", JSONB, nullable=False, server_default=sa.text("'[]'")),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("gc_eligible_at", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint("ref_count >= 0", name="ck_chunk_ref_counts_non_negative"),
    )
    # Fast lookup of GC-eligible chunks (ref_count = 0)
    op.execute(
        "CREATE INDEX ix_chunk_ref_counts_gc_eligible ON chunk_ref_counts (gc_eligible_at) "
        "WHERE ref_count = 0 AND gc_eligible_at IS NOT NULL"
    )

    # Fix uploads.file_id FK: CASCADE -> SET NULL
    op.drop_constraint("uploads_file_id_fkey", "uploads", type_="foreignkey")
    op.create_foreign_key(
        "uploads_file_id_fkey", "uploads", "files",
        ["file_id"], ["id"], ondelete="SET NULL",
    )


def downgrade() -> None:
    op.drop_constraint("uploads_file_id_fkey", "uploads", type_="foreignkey")
    op.create_foreign_key(
        "uploads_file_id_fkey", "uploads", "files",
        ["file_id"], ["id"], ondelete="CASCADE",
    )
    op.execute("DROP INDEX IF EXISTS ix_chunk_ref_counts_gc_eligible")
    op.drop_table("chunk_ref_counts")
