"""
Outbox helper used by services to enqueue Kafka events within a DB transaction.

Usage inside a service that already holds an open DB session:
    await write_outbox_event(db, topic="chunk-replication", idempotency_key=key, payload={...})
    # ... other DB mutations ...
    await db.commit()  # outbox row committed atomically with business data
"""
import logging
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.dialects.postgresql import insert as pg_insert

from app.models.outbox import OutboxEvent

logger = logging.getLogger(__name__)


async def write_outbox_event(
    db: AsyncSession,
    *,
    topic: str,
    idempotency_key: str,
    payload: dict,
) -> None:
    """
    Insert an outbox row using ON CONFLICT DO NOTHING so that retrying the
    same operation (e.g. duplicate chunk upload) doesn't create duplicate events.
    The row is not yet published — the outbox_publisher worker will do that.
    """
    stmt = (
        pg_insert(OutboxEvent)
        .values(
            topic=topic,
            idempotency_key=idempotency_key,
            payload=payload,
        )
        .on_conflict_do_nothing(index_elements=["idempotency_key"])
    )
    await db.execute(stmt)
    logger.debug("outbox_event_enqueued", extra={"topic": topic, "key": idempotency_key})
