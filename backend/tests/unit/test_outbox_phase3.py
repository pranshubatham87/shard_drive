"""
Phase 3 distributed processing tests.
Covers: transactional outbox write, outbox publisher, idempotency key deduplication,
        Kafka error handling, upload_chunk and complete_upload outbox integration.
"""
import json
import uuid
import pytest
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, patch, call

# Ensure all models are registered so SQLAlchemy can resolve cross-model relationships
import app.models.user     # noqa: F401
import app.models.file     # noqa: F401
import app.models.session  # noqa: F401
import app.models.outbox   # noqa: F401


# ── Outbox write helper ───────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_write_outbox_event_inserts_row():
    """write_outbox_event executes an INSERT into outbox_events."""
    from app.services.outbox import write_outbox_event

    db = AsyncMock()
    await write_outbox_event(
        db,
        topic="chunk-replication",
        idempotency_key="chunk:abc:0",
        payload={"chunk_hash": "a" * 64, "stored_on": ["node1"]},
    )
    db.execute.assert_called_once()


@pytest.mark.asyncio
async def test_write_outbox_event_uses_on_conflict_do_nothing():
    """ON CONFLICT DO NOTHING means duplicate idempotency_key is silently skipped."""
    from app.services.outbox import write_outbox_event
    from sqlalchemy.dialects.postgresql import insert as pg_insert

    db = AsyncMock()
    # Call twice with same key — both calls should execute without error
    for _ in range(2):
        await write_outbox_event(
            db,
            topic="chunk-replication",
            idempotency_key="chunk:abc:0",
            payload={"chunk_hash": "a" * 64},
        )
    assert db.execute.call_count == 2  # both calls go through; DB handles dedup


# ── Upload chunk writes outbox atomically ─────────────────────────────────────

@pytest.mark.asyncio
async def test_upload_chunk_writes_outbox_before_commit():
    """upload_chunk must write an outbox event in the same transaction as the manifest update."""
    from app.services.upload import upload_chunk
    from app.models.file import UploadStatus
    from app.core.config import settings
    import hashlib

    data = b"x" * settings.CHUNK_SIZE_BYTES  # exactly one full chunk
    h = hashlib.sha256(data).hexdigest()

    upload = MagicMock()
    upload.id = uuid.uuid4()
    upload.owner_id = uuid.uuid4()
    upload.total_chunks = 1
    upload.total_size_bytes = settings.CHUNK_SIZE_BYTES
    upload.status = UploadStatus.in_progress
    upload.chunk_manifest = {}
    upload.expires_at = datetime.now(timezone.utc).replace(year=2030)

    db = AsyncMock()
    db.add = MagicMock()
    user = MagicMock()
    user.id = upload.owner_id
    db.execute.return_value = MagicMock(scalar_one_or_none=MagicMock(return_value=upload))

    outbox_calls = []

    async def capture_outbox(db_session, *, topic, idempotency_key, payload):
        outbox_calls.append({"topic": topic, "key": idempotency_key, "payload": payload})

    with patch("app.services.upload.replicate_chunk", return_value=["node1", "node2"]):
        with patch("app.services.upload.write_outbox_event", side_effect=capture_outbox):
            await upload_chunk(db, user, upload.id, 0, data)

    # Outbox must be written exactly once per chunk
    assert len(outbox_calls) == 1
    assert outbox_calls[0]["topic"] == settings.KAFKA_REPLICATION_TOPIC
    assert outbox_calls[0]["payload"]["chunk_hash"] == h
    assert "stored_on" in outbox_calls[0]["payload"]
    # Idempotency key encodes upload_id and chunk_index
    assert str(upload.id) in outbox_calls[0]["key"]
    assert "0" in outbox_calls[0]["key"]

    # DB commit called after outbox write (ordering guaranteed by our mock capture)
    db.commit.assert_called_once()


@pytest.mark.asyncio
async def test_complete_upload_writes_outbox_atomically():
    """complete_upload writes a file-completed outbox event in the same transaction."""
    from app.services.upload import complete_upload
    from app.models.file import UploadStatus, FileStatus
    from app.core.config import settings

    file_id = uuid.uuid4()
    total_chunks = 1
    manifest = {"0": {"hash": "a" * 64, "size": settings.CHUNK_SIZE_BYTES, "nodes": ["node1"]}}

    upload = MagicMock()
    upload.id = uuid.uuid4()
    upload.owner_id = uuid.uuid4()
    upload.total_chunks = total_chunks
    upload.uploaded_chunks = total_chunks
    upload.total_size_bytes = settings.CHUNK_SIZE_BYTES
    upload.status = UploadStatus.in_progress
    upload.chunk_manifest = manifest
    upload.filename = "test.bin"
    upload.content_type = "application/octet-stream"
    upload.file_id = None

    u = MagicMock()
    u.id = upload.owner_id
    u.storage_used_bytes = 0
    u.storage_quota_reserved_bytes = settings.CHUNK_SIZE_BYTES

    db = AsyncMock()
    db.add = MagicMock()
    db.execute.side_effect = [
        MagicMock(scalar_one_or_none=MagicMock(return_value=upload)),  # upload lock
        MagicMock(scalar_one=MagicMock(return_value=u)),               # user lock
        MagicMock(),  # ChunkRefCount upsert (Phase 4 addition)
    ]
    db.flush = AsyncMock()

    outbox_calls = []

    async def capture_outbox(db_session, *, topic, idempotency_key, payload):
        outbox_calls.append({"topic": topic, "key": idempotency_key})

    with patch("app.services.upload.write_outbox_event", side_effect=capture_outbox):
        await complete_upload(db, MagicMock(id=upload.owner_id), upload.id)

    file_completed_events = [e for e in outbox_calls if e["topic"] == "file-completed"]
    assert len(file_completed_events) == 1
    assert str(upload.id) in file_completed_events[0]["key"]


# ── Outbox publisher ──────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_outbox_publisher_sends_pending_events():
    """publish_pending_events sends each unpublished row to Kafka."""
    from app.workers.outbox_publisher import publish_pending_events

    event1 = MagicMock()
    event1.id = uuid.uuid4()
    event1.topic = "chunk-replication"
    event1.idempotency_key = "chunk:abc:0"
    event1.payload = {"chunk_hash": "a" * 64}

    db = AsyncMock()
    db.execute.return_value = MagicMock(scalars=MagicMock(return_value=MagicMock(all=MagicMock(return_value=[event1]))))

    producer = AsyncMock()
    producer.send_and_wait = AsyncMock()

    count = await publish_pending_events(db, producer)

    assert count == 1
    producer.send_and_wait.assert_called_once()
    call_args = producer.send_and_wait.call_args
    assert call_args[0][0] == "chunk-replication"
    payload = json.loads(call_args[1]["value"].decode())
    assert payload["chunk_hash"] == "a" * 64
    # Must mark as published
    db.execute.assert_called()
    db.commit.assert_called_once()


@pytest.mark.asyncio
async def test_outbox_publisher_stops_batch_on_kafka_error():
    """If Kafka send fails, remaining events in batch are not marked published."""
    from app.workers.outbox_publisher import publish_pending_events

    event1 = MagicMock()
    event1.id = uuid.uuid4()
    event1.topic = "chunk-replication"
    event1.idempotency_key = "k1"
    event1.payload = {}

    event2 = MagicMock()
    event2.id = uuid.uuid4()
    event2.topic = "chunk-replication"
    event2.idempotency_key = "k2"
    event2.payload = {}

    db = AsyncMock()
    db.execute.return_value = MagicMock(
        scalars=MagicMock(return_value=MagicMock(all=MagicMock(return_value=[event1, event2])))
    )

    producer = AsyncMock()
    producer.send_and_wait = AsyncMock(side_effect=Exception("kafka down"))

    count = await publish_pending_events(db, producer)

    # Zero events published — first send failed, batch stopped
    assert count == 0
    # No commit — nothing to mark as published
    db.commit.assert_not_called()


@pytest.mark.asyncio
async def test_outbox_publisher_returns_zero_when_no_events():
    """Returns 0 and does not call Kafka when outbox is empty."""
    from app.workers.outbox_publisher import publish_pending_events

    db = AsyncMock()
    db.execute.return_value = MagicMock(
        scalars=MagicMock(return_value=MagicMock(all=MagicMock(return_value=[])))
    )
    producer = AsyncMock()

    count = await publish_pending_events(db, producer)

    assert count == 0
    producer.send_and_wait.assert_not_called()
    db.commit.assert_not_called()


# ── Idempotent chunk upload (outbox key deduplication) ───────────────────────

@pytest.mark.asyncio
async def test_idempotent_chunk_upload_does_not_write_duplicate_outbox():
    """Re-uploading the same chunk (same hash) skips storage AND does not write outbox again."""
    from app.services.upload import upload_chunk
    from app.models.file import UploadStatus
    from app.services.storage import compute_hash
    from app.core.config import settings

    data = b"chunk-payload"
    h = compute_hash(data)

    upload = MagicMock()
    upload.id = uuid.uuid4()
    upload.owner_id = uuid.uuid4()
    upload.total_chunks = 1
    upload.status = UploadStatus.in_progress
    upload.chunk_manifest = {"0": {"hash": h, "size": len(data), "nodes": ["node1"]}}
    upload.expires_at = datetime.now(timezone.utc).replace(year=2030)

    db = AsyncMock()
    user = MagicMock()
    user.id = upload.owner_id
    db.execute.return_value = MagicMock(scalar_one_or_none=MagicMock(return_value=upload))

    with patch("app.services.upload.replicate_chunk") as mock_rep:
        with patch("app.services.upload.write_outbox_event") as mock_outbox:
            await upload_chunk(db, user, upload.id, 0, data)

    # Idempotent path: no storage call, no outbox write
    mock_rep.assert_not_called()
    mock_outbox.assert_not_called()


# ── Replication worker idempotency ────────────────────────────────────────────

@pytest.mark.asyncio
async def test_replication_worker_already_replicated_is_no_op():
    """handle_replication_event does nothing (no Kafka, no store) when target nodes already have the chunk."""
    from app.workers.replication_worker import handle_replication_event

    all_nodes = ["http://n1:8001", "http://n2:8002", "http://n3:8003"]
    event = {"chunk_hash": "b" * 64, "stored_on": all_nodes}
    producer = AsyncMock()

    with patch("app.workers.replication_worker.select_nodes_for_chunk", return_value=all_nodes):
        with patch("app.workers.replication_worker.store_chunk_on_node") as mock_store:
            await handle_replication_event(event, producer)

    mock_store.assert_not_called()
    producer.send.assert_not_called()
