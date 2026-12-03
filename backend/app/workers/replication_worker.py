"""
Background worker: consumes chunk-replication Kafka events and ensures
each chunk meets the configured replication factor.
"""
import asyncio
import json
import logging
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from app.core.config import settings
from app.services.storage import retrieve_chunk_from_node, store_chunk_on_node, verify_chunk_on_node, select_nodes_for_chunk

logger = logging.getLogger(__name__)

MAX_RETRIES = 3


async def handle_replication_event(event: dict, producer: AIOKafkaProducer):
    chunk_hash = event.get("chunk_hash")
    current_nodes = event.get("stored_on", [])

    if not chunk_hash:
        logger.error("replication_event_missing_chunk_hash", extra={"event": event})
        return

    target_nodes = select_nodes_for_chunk(settings.STORAGE_NODES, chunk_hash, settings.REPLICATION_FACTOR)
    missing_nodes = [n for n in target_nodes if n not in current_nodes]

    if not missing_nodes:
        return

    # Idempotency: the event's stored_on is a snapshot from creation time.
    # On a duplicate delivery the chunk may already be on the target nodes.
    # Pre-verify to avoid redundant stores; only fetch data for truly absent nodes.
    actually_missing = []
    for node in missing_nodes:
        already = await verify_chunk_on_node(node, chunk_hash)
        if already:
            logger.info("chunk_already_present_skip_store", extra={"chunk_hash": chunk_hash, "node": node})
        else:
            actually_missing.append(node)

    if not actually_missing:
        return

    # Fetch chunk data from any available node
    data = None
    for node in current_nodes:
        data = await retrieve_chunk_from_node(node, chunk_hash)
        if data:
            break

    if data is None:
        logger.error("replication_source_unavailable", extra={"chunk_hash": chunk_hash, "nodes": current_nodes})
        await _send_to_dlq(producer, event, reason="source_unavailable")
        return

    for node in actually_missing:
        ok = await store_chunk_on_node(node, chunk_hash, data)
        if ok:
            verified = await verify_chunk_on_node(node, chunk_hash)
            if verified:
                logger.info("chunk_replicated", extra={"chunk_hash": chunk_hash, "node": node})
            else:
                logger.warning("chunk_replication_verification_failed", extra={"chunk_hash": chunk_hash, "node": node})
        else:
            logger.warning("chunk_replication_node_failed", extra={"chunk_hash": chunk_hash, "node": node})


async def _send_to_dlq(producer: AIOKafkaProducer, event: dict, reason: str):
    try:
        payload = {**event, "dlq_reason": reason}
        await producer.send(
            settings.KAFKA_DLQ_TOPIC,
            json.dumps(payload).encode(),
        )
        logger.info("event_sent_to_dlq", extra={"topic": settings.KAFKA_DLQ_TOPIC, "reason": reason})
    except Exception as exc:
        logger.error("dlq_send_failed", extra={"error": str(exc)})


async def run_replication_worker():
    consumer = AIOKafkaConsumer(
        settings.KAFKA_REPLICATION_TOPIC,
        bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
        group_id="replication-worker",
        auto_offset_reset="earliest",
        value_deserializer=lambda m: json.loads(m.decode()),
        enable_auto_commit=False,
    )
    producer = AIOKafkaProducer(bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS)

    await consumer.start()
    await producer.start()
    logger.info("replication_worker_started")

    try:
        async for msg in consumer:
            attempt = 0
            last_exc = None
            while attempt < MAX_RETRIES:
                try:
                    await handle_replication_event(msg.value, producer)
                    await consumer.commit()
                    last_exc = None
                    break
                except Exception as exc:
                    last_exc = exc
                    attempt += 1
                    logger.warning(
                        "replication_event_retry",
                        extra={"attempt": attempt, "error": str(exc)},
                    )
                    await asyncio.sleep(2 ** attempt)

            if last_exc is not None:
                logger.error("replication_event_exhausted_retries", extra={"error": str(last_exc)})
                await _send_to_dlq(producer, msg.value, reason=str(last_exc))
                await consumer.commit()
    finally:
        await consumer.stop()
        await producer.stop()
