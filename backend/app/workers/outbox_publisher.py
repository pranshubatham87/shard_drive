"""
Outbox publisher: polls outbox_events for unpublished rows, publishes to Kafka,
then marks them published. Implements at-least-once delivery.

If the publisher crashes after Kafka publish but before marking published,
the event will be re-published on next run. Consumers must be idempotent.
"""
import asyncio
import json
import logging
from datetime import datetime, timezone

from aiokafka import AIOKafkaProducer
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.db.session import AsyncSessionLocal
from app.models.outbox import OutboxEvent

logger = logging.getLogger(__name__)

POLL_INTERVAL_SECONDS = 2
BATCH_SIZE = 100


async def publish_pending_events(db: AsyncSession, producer: AIOKafkaProducer) -> int:
    """
    Fetch up to BATCH_SIZE unpublished events, publish each to Kafka,
    then mark them published. Returns number of events published.
    """
    result = await db.execute(
        select(OutboxEvent)
        .where(OutboxEvent.published_at.is_(None))
        .order_by(OutboxEvent.created_at)
        .limit(BATCH_SIZE)
        .with_for_update(skip_locked=True)  # skip rows locked by concurrent publishers
    )
    events = result.scalars().all()

    if not events:
        return 0

    published_ids = []
    for event in events:
        try:
            await producer.send_and_wait(
                event.topic,
                value=json.dumps(event.payload).encode(),
                key=event.idempotency_key.encode(),
            )
            published_ids.append(event.id)
            logger.info("outbox_event_published", extra={
                "id": str(event.id),
                "topic": event.topic,
                "key": event.idempotency_key,
            })
        except Exception as exc:
            # Stop processing this batch on Kafka error; unpublished rows
            # will be retried on the next poll cycle.
            logger.error("outbox_kafka_send_failed", extra={
                "id": str(event.id),
                "topic": event.topic,
                "error": str(exc),
            })
            break

    if published_ids:
        await db.execute(
            update(OutboxEvent)
            .where(OutboxEvent.id.in_(published_ids))
            .values(published_at=datetime.now(timezone.utc))
        )
        await db.commit()

    return len(published_ids)


async def run_outbox_publisher():
    producer = AIOKafkaProducer(
        bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
        # Idempotent producer: exactly-once per partition (Kafka broker deduplication)
        enable_idempotence=True,
    )
    await producer.start()
    logger.info("outbox_publisher_started")

    try:
        while True:
            try:
                async with AsyncSessionLocal() as db:
                    count = await publish_pending_events(db, producer)
                    if count > 0:
                        logger.info("outbox_batch_published", extra={"count": count})
            except Exception as exc:
                logger.error("outbox_publisher_error", extra={"error": str(exc)})

            await asyncio.sleep(POLL_INTERVAL_SECONDS)
    finally:
        await producer.stop()
        logger.info("outbox_publisher_stopped")
