"""Baseline schema — creates all tables from scratch.

Revision ID: 001_baseline
Revises: (none)
Create Date: 2026-11-27
"""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import UUID, JSONB

revision = "001_baseline"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute('CREATE EXTENSION IF NOT EXISTS "uuid-ossp"')

    op.create_table(
        "users",
        sa.Column("id", UUID(as_uuid=True), primary_key=True, server_default=sa.text("uuid_generate_v4()")),
        sa.Column("email", sa.String(255), nullable=False, unique=True),
        sa.Column("username", sa.String(100), nullable=False, unique=True),
        sa.Column("hashed_password", sa.String(255), nullable=False),
        sa.Column("is_active", sa.Boolean, nullable=False, server_default=sa.true()),
        sa.Column("role", sa.String(50), nullable=False, server_default="user"),
        sa.Column("storage_quota_bytes", sa.BigInteger, nullable=False, server_default="10737418240"),
        sa.Column("storage_used_bytes", sa.BigInteger, nullable=False, server_default="0"),
        sa.Column("storage_quota_reserved_bytes", sa.BigInteger, nullable=False, server_default="0"),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now()),
        sa.CheckConstraint("storage_used_bytes >= 0", name="ck_users_used_non_negative"),
        sa.CheckConstraint("storage_quota_bytes > 0", name="ck_users_quota_positive"),
        sa.CheckConstraint("storage_quota_reserved_bytes >= 0", name="ck_users_reserved_non_negative"),
    )
    op.create_index("ix_users_email", "users", ["email"])
    op.create_index("ix_users_username", "users", ["username"])

    op.create_table(
        "user_sessions",
        sa.Column("id", UUID(as_uuid=True), primary_key=True, server_default=sa.text("uuid_generate_v4()")),
        sa.Column("user_id", UUID(as_uuid=True), sa.ForeignKey("users.id", ondelete="CASCADE"), nullable=False),
        sa.Column("refresh_token_jti", sa.String(255), nullable=False, unique=True),
        sa.Column("is_revoked", sa.Boolean, nullable=False, server_default=sa.false()),
        sa.Column("user_agent", sa.String(500)),
        sa.Column("ip_address", sa.String(50)),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now()),
    )
    op.create_index("ix_user_sessions_user_id", "user_sessions", ["user_id"])
    op.create_index("ix_user_sessions_jti", "user_sessions", ["refresh_token_jti"])

    op.create_table(
        "files",
        sa.Column("id", UUID(as_uuid=True), primary_key=True, server_default=sa.text("uuid_generate_v4()")),
        sa.Column("owner_id", UUID(as_uuid=True), sa.ForeignKey("users.id", ondelete="CASCADE"), nullable=False),
        sa.Column("name", sa.String(500), nullable=False),
        sa.Column("content_type", sa.String(255)),
        sa.Column("size_bytes", sa.BigInteger, nullable=False, server_default="0"),
        sa.Column("content_hash", sa.String(64)),
        sa.Column("status", sa.String(20), nullable=False, server_default="active"),
        sa.Column("version", sa.Integer, nullable=False, server_default="1"),
        sa.Column("current_version_id", UUID(as_uuid=True), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now()),
        sa.CheckConstraint("size_bytes >= 0", name="ck_files_size_non_negative"),
        sa.CheckConstraint("version >= 1", name="ck_files_version_positive"),
        sa.CheckConstraint("status IN ('active','deleted','corrupted')", name="ck_files_status_valid"),
    )
    op.create_index("ix_files_owner_id", "files", ["owner_id"])
    op.create_index("ix_files_content_hash", "files", ["content_hash"])

    op.create_table(
        "file_versions",
        sa.Column("id", UUID(as_uuid=True), primary_key=True, server_default=sa.text("uuid_generate_v4()")),
        sa.Column("file_id", UUID(as_uuid=True), sa.ForeignKey("files.id", ondelete="CASCADE"), nullable=False),
        sa.Column("version_number", sa.Integer, nullable=False),
        sa.Column("size_bytes", sa.BigInteger, nullable=False, server_default="0"),
        sa.Column("content_hash", sa.String(64)),
        sa.Column("created_by", UUID(as_uuid=True), sa.ForeignKey("users.id"), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now()),
        sa.Column("chunk_manifest", JSONB),
        sa.UniqueConstraint("file_id", "version_number", name="uq_file_versions_file_version"),
        sa.CheckConstraint("size_bytes >= 0", name="ck_file_versions_size_non_negative"),
        sa.CheckConstraint("version_number >= 1", name="ck_file_versions_version_positive"),
    )
    op.create_index("ix_file_versions_file_id", "file_versions", ["file_id"])

    # Deferred FK so file and file_version can be inserted in same transaction
    op.execute(
        "ALTER TABLE files ADD CONSTRAINT fk_files_current_version "
        "FOREIGN KEY (current_version_id) REFERENCES file_versions(id) "
        "DEFERRABLE INITIALLY DEFERRED"
    )

    op.create_table(
        "chunks",
        sa.Column("id", UUID(as_uuid=True), primary_key=True, server_default=sa.text("uuid_generate_v4()")),
        sa.Column("version_id", UUID(as_uuid=True), sa.ForeignKey("file_versions.id", ondelete="CASCADE"), nullable=False),
        sa.Column("chunk_index", sa.Integer, nullable=False),
        sa.Column("content_hash", sa.String(64), nullable=False),
        sa.Column("size_bytes", sa.Integer, nullable=False),
        sa.Column("storage_nodes", JSONB),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now()),
        sa.UniqueConstraint("version_id", "chunk_index", name="uq_chunks_version_index"),
        sa.CheckConstraint("size_bytes > 0", name="ck_chunks_size_positive"),
        sa.CheckConstraint("chunk_index >= 0", name="ck_chunks_index_non_negative"),
    )
    op.create_index("ix_chunks_version_id", "chunks", ["version_id"])
    op.create_index("ix_chunks_content_hash", "chunks", ["content_hash"])

    op.create_table(
        "uploads",
        sa.Column("id", UUID(as_uuid=True), primary_key=True, server_default=sa.text("uuid_generate_v4()")),
        sa.Column("file_id", UUID(as_uuid=True), sa.ForeignKey("files.id", ondelete="SET NULL"), nullable=True),
        sa.Column("owner_id", UUID(as_uuid=True), sa.ForeignKey("users.id"), nullable=False),
        sa.Column("filename", sa.String(500), nullable=False),
        sa.Column("content_type", sa.String(255)),
        sa.Column("total_size_bytes", sa.BigInteger, nullable=False),
        sa.Column("total_chunks", sa.Integer, nullable=False),
        sa.Column("uploaded_chunks", sa.Integer, nullable=False, server_default="0"),
        sa.Column("status", sa.String(20), nullable=False, server_default="initiated"),
        sa.Column("chunk_manifest", JSONB, server_default=sa.text("'{}'")),
        sa.Column("expires_at", sa.DateTime(timezone=True)),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now()),
        sa.CheckConstraint("total_size_bytes > 0", name="ck_uploads_size_positive"),
        sa.CheckConstraint("total_chunks > 0", name="ck_uploads_chunks_positive"),
        sa.CheckConstraint("uploaded_chunks >= 0", name="ck_uploads_uploaded_non_negative"),
        sa.CheckConstraint(
            "status IN ('initiated','in_progress','completed','failed','expired')",
            name="ck_uploads_status_valid",
        ),
    )
    op.create_index("ix_uploads_owner_id", "uploads", ["owner_id"])
    op.create_index("ix_uploads_file_id", "uploads", ["file_id"])


def downgrade() -> None:
    op.drop_table("uploads")
    op.drop_table("chunks")
    op.execute("ALTER TABLE files DROP CONSTRAINT IF EXISTS fk_files_current_version")
    op.drop_table("file_versions")
    op.drop_table("files")
    op.drop_table("user_sessions")
    op.drop_table("users")
