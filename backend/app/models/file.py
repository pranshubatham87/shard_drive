import uuid
from datetime import datetime, timezone
from sqlalchemy import Column, String, Boolean, DateTime, BigInteger, Integer, ForeignKey, Text
from sqlalchemy.dialects.postgresql import UUID, JSONB
from sqlalchemy.orm import relationship
import enum

from app.db.base import Base


class FileStatus(str, enum.Enum):
    active = "active"
    deleted = "deleted"
    corrupted = "corrupted"


class UploadStatus(str, enum.Enum):
    initiated = "initiated"
    in_progress = "in_progress"
    completed = "completed"
    failed = "failed"
    expired = "expired"


class File(Base):
    __tablename__ = "files"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    owner_id = Column(UUID(as_uuid=True), ForeignKey("users.id", ondelete="CASCADE"), nullable=False, index=True)
    name = Column(String(500), nullable=False)
    content_type = Column(String(255))
    size_bytes = Column(BigInteger, default=0)
    content_hash = Column(String(64), index=True)  # SHA-256
    status = Column(String(20), default=FileStatus.active.value, nullable=False)
    version = Column(Integer, default=1, nullable=False)  # optimistic locking
    current_version_id = Column(UUID(as_uuid=True), ForeignKey("file_versions.id"), nullable=True)
    created_at = Column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))
    updated_at = Column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc), onupdate=lambda: datetime.now(timezone.utc))

    owner = relationship("User", back_populates="files")
    versions = relationship("FileVersion", back_populates="file", foreign_keys="FileVersion.file_id", cascade="all, delete-orphan")
    current_version = relationship("FileVersion", foreign_keys=[current_version_id], post_update=True)
    upload = relationship("Upload", back_populates="file", uselist=False)


class FileVersion(Base):
    __tablename__ = "file_versions"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    file_id = Column(UUID(as_uuid=True), ForeignKey("files.id", ondelete="CASCADE"), nullable=False, index=True)
    version_number = Column(Integer, nullable=False)
    size_bytes = Column(BigInteger, default=0)
    content_hash = Column(String(64))
    created_by = Column(UUID(as_uuid=True), ForeignKey("users.id"), nullable=False)
    created_at = Column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))
    chunk_manifest = Column(JSONB)  # list of chunk ids in order

    file = relationship("File", back_populates="versions", foreign_keys=[file_id])
    chunks = relationship("Chunk", back_populates="version", cascade="all, delete-orphan")


class Chunk(Base):
    __tablename__ = "chunks"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    version_id = Column(UUID(as_uuid=True), ForeignKey("file_versions.id", ondelete="CASCADE"), nullable=False, index=True)
    chunk_index = Column(Integer, nullable=False)
    content_hash = Column(String(64), nullable=False, index=True)  # content-addressable
    size_bytes = Column(Integer, nullable=False)
    storage_nodes = Column(JSONB)  # list of node URLs where this chunk is stored
    created_at = Column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))

    version = relationship("FileVersion", back_populates="chunks")


class ChunkRefCount(Base):
    """
    Content-addressable deduplication reference counter.
    One row per unique chunk hash across the entire system.
    ref_count tracks how many FileVersion rows reference this hash.
    When ref_count reaches 0 the chunk bytes are eligible for GC by the health worker.
    """
    __tablename__ = "chunk_ref_counts"

    content_hash = Column(String(64), primary_key=True)
    ref_count = Column(Integer, nullable=False, default=1)
    storage_nodes = Column(JSONB, nullable=False)
    created_at = Column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))
    gc_eligible_at = Column(DateTime(timezone=True), nullable=True)


class Upload(Base):
    __tablename__ = "uploads"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    file_id = Column(UUID(as_uuid=True), ForeignKey("files.id", ondelete="SET NULL"), nullable=True, index=True)
    owner_id = Column(UUID(as_uuid=True), ForeignKey("users.id"), nullable=False)
    filename = Column(String(500), nullable=False)
    content_type = Column(String(255))
    total_size_bytes = Column(BigInteger)
    total_chunks = Column(Integer)
    uploaded_chunks = Column(Integer, default=0)
    status = Column(String(20), default=UploadStatus.initiated.value, nullable=False)
    chunk_manifest = Column(JSONB, default=dict)  # chunk_index -> chunk_id
    expires_at = Column(DateTime(timezone=True))
    created_at = Column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))
    updated_at = Column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc), onupdate=lambda: datetime.now(timezone.utc))

    file = relationship("File", back_populates="upload")
