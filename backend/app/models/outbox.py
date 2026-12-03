import uuid
from datetime import datetime, timezone
from sqlalchemy import Column, String, DateTime, Text, Index
from sqlalchemy.dialects.postgresql import UUID, JSONB

from app.db.base import Base


class OutboxEvent(Base):
    """
    Transactional outbox: events written in the same DB transaction as the
    business operation. The outbox_publisher worker reads and publishes to Kafka,
    then sets published_at. Guarantees at-least-once delivery even if the
    publisher crashes between publish and mark-published.
    """
    __tablename__ = "outbox_events"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    topic = Column(String(255), nullable=False)
    # Idempotency key — prevents the consumer from processing the same logical event twice.
    # Callers set this to a stable value (e.g. upload_id + chunk_index).
    idempotency_key = Column(String(255), nullable=False, unique=True)
    payload = Column(JSONB, nullable=False)
    created_at = Column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc), nullable=False)
    published_at = Column(DateTime(timezone=True), nullable=True)

    __table_args__ = (
        # Partial index — only unpublished rows need fast lookup
        Index("ix_outbox_unpublished", "created_at", postgresql_where=Column("published_at").is_(None)),
    )
