"""
Upload service.

Key design decisions:
- Quota is reserved atomically with a SELECT FOR UPDATE on the user row at initiation,
  and released/committed at completion or expiry.
- Chunk manifest updates use SELECT FOR UPDATE on the Upload row to prevent lost updates
  from concurrent chunk uploads.
- complete_upload() is idempotent: if already completed it returns the existing file.
- File hash is defined as SHA-256 of the concatenation of ordered chunk SHA-256 hashes
  (content-manifest hash, not byte-level SHA-256). This is documented explicitly.
  Rationale: computing true SHA-256 requires streaming all bytes through the API, which
  defeats chunked upload. The manifest hash provides integrity at the chunk level.
"""
import uuid
from datetime import datetime, timedelta, timezone
from typing import Optional

from fastapi import HTTPException, status
from sqlalchemy import select, update, func, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.exceptions import (
    QuotaExceededError, UploadExpiredError, StorageUnavailableError,
    ChunkIntegrityError, ConflictError,
)
from app.models.file import Upload, UploadStatus, File, FileVersion, Chunk, FileStatus, ChunkRefCount
from app.models.user import User
from app.schemas.upload import InitiateUploadRequest, InitiateUploadResponse, CompleteUploadResponse
from app.services.storage import compute_hash, replicate_chunk, select_nodes_for_chunk
from app.services.outbox import write_outbox_event
from app.core.metrics import (
    UPLOADS_INITIATED, UPLOADS_COMPLETED, BYTES_STORED,
    CHUNKS_STORED, ACTIVE_UPLOADS,
)

import logging

logger = logging.getLogger(__name__)

MAX_FILENAME_LEN = 500
MAX_TOTAL_CHUNKS = 10_000


async def initiate_upload(db: AsyncSession, user: User, data: InitiateUploadRequest) -> InitiateUploadResponse:
    # Validate inputs
    if not data.filename or len(data.filename) > MAX_FILENAME_LEN:
        raise HTTPException(status_code=400, detail="Invalid filename")
    if data.total_size_bytes <= 0:
        raise HTTPException(status_code=400, detail="total_size_bytes must be positive")
    if data.total_chunks <= 0 or data.total_chunks > MAX_TOTAL_CHUNKS:
        raise HTTPException(status_code=400, detail=f"total_chunks must be 1–{MAX_TOTAL_CHUNKS}")
    # Verify chunk count is consistent with declared size
    expected_chunks = (data.total_size_bytes + settings.CHUNK_SIZE_BYTES - 1) // settings.CHUNK_SIZE_BYTES
    if data.total_chunks != expected_chunks:
        raise HTTPException(
            status_code=400,
            detail=f"total_chunks {data.total_chunks} inconsistent with total_size_bytes "
                   f"{data.total_size_bytes} at chunk_size {settings.CHUNK_SIZE_BYTES} "
                   f"(expected {expected_chunks} chunks)",
        )

    # Enforce concurrent upload limit
    active_count = await db.execute(
        select(func.count()).where(
            Upload.owner_id == user.id,
            Upload.status.in_(["initiated", "in_progress"]),
        )
    )
    if active_count.scalar() >= settings.MAX_CONCURRENT_UPLOADS_PER_USER:
        raise HTTPException(
            status_code=429,
            detail=f"Maximum {settings.MAX_CONCURRENT_UPLOADS_PER_USER} concurrent uploads allowed",
        )

    # Atomic quota reservation: lock user row, check and reserve in one transaction
    locked_user = await db.execute(
        select(User).where(User.id == user.id).with_for_update()
    )
    u = locked_user.scalar_one()

    available = u.storage_quota_bytes - u.storage_used_bytes - (u.storage_quota_reserved_bytes or 0)
    if data.total_size_bytes > available:
        UPLOADS_INITIATED.labels(outcome="quota_exceeded").inc()
        raise QuotaExceededError().to_http()

    upload = Upload(
        owner_id=u.id,
        filename=data.filename,
        content_type=data.content_type,
        total_size_bytes=data.total_size_bytes,
        total_chunks=data.total_chunks,
        status=UploadStatus.initiated,
        chunk_manifest={},
        expires_at=datetime.now(timezone.utc) + timedelta(hours=settings.UPLOAD_EXPIRY_HOURS),
    )
    db.add(upload)
    u.storage_quota_reserved_bytes = (u.storage_quota_reserved_bytes or 0) + data.total_size_bytes
    await db.commit()
    await db.refresh(upload)

    UPLOADS_INITIATED.labels(outcome="ok").inc()
    ACTIVE_UPLOADS.inc()

    logger.info("upload_initiated", extra={
        "upload_id": str(upload.id),
        "user_id": str(u.id),
        "size": data.total_size_bytes,
        "chunks": data.total_chunks,
    })

    return InitiateUploadResponse(
        upload_id=upload.id,
        chunk_size_bytes=settings.CHUNK_SIZE_BYTES,
        expires_at=upload.expires_at,
    )


async def upload_chunk(
    db: AsyncSession, user: User, upload_id: uuid.UUID, chunk_index: int, chunk_data: bytes
) -> dict:
    if len(chunk_data) == 0:
        raise HTTPException(status_code=400, detail="Empty chunk")
    if len(chunk_data) > settings.MAX_CHUNK_SIZE_BYTES:
        raise HTTPException(status_code=413, detail=f"Chunk exceeds maximum size {settings.MAX_CHUNK_SIZE_BYTES}")

    # Lock the upload row to prevent concurrent manifest corruption
    result = await db.execute(
        select(Upload)
        .where(Upload.id == upload_id, Upload.owner_id == user.id)
        .with_for_update()
    )
    upload = result.scalar_one_or_none()
    if not upload:
        raise HTTPException(status_code=404, detail="Upload not found")
    if upload.status not in (UploadStatus.initiated, UploadStatus.in_progress):
        raise HTTPException(status_code=400, detail=f"Upload is {upload.status.value}, not in progress")
    if upload.expires_at.replace(tzinfo=timezone.utc) < datetime.now(timezone.utc):
        upload.status = UploadStatus.expired
        await db.commit()
        raise UploadExpiredError().to_http()
    if chunk_index < 0 or chunk_index >= upload.total_chunks:
        raise HTTPException(status_code=400, detail=f"chunk_index {chunk_index} out of range 0–{upload.total_chunks - 1}")

    # Validate chunk size: all chunks except the last must equal CHUNK_SIZE_BYTES
    is_last_chunk = (chunk_index == upload.total_chunks - 1)
    if not is_last_chunk and len(chunk_data) != settings.CHUNK_SIZE_BYTES:
        raise HTTPException(
            status_code=400,
            detail=f"Non-final chunk must be exactly {settings.CHUNK_SIZE_BYTES} bytes",
        )

    chunk_hash = compute_hash(chunk_data)

    # Idempotency: if this chunk was already uploaded with the same hash, skip storage
    manifest = dict(upload.chunk_manifest or {})
    existing = manifest.get(str(chunk_index))
    if existing and existing.get("hash") == chunk_hash:
        logger.info("chunk_upload_skipped_duplicate", extra={
            "upload_id": str(upload_id), "chunk_index": chunk_index
        })
        return {"chunk_index": chunk_index, "hash": chunk_hash, "stored_on": existing["nodes"]}

    # Store on nodes — do this BEFORE updating DB; partial writes are reconciled by health worker
    target_nodes = select_nodes_for_chunk(settings.STORAGE_NODES, chunk_hash, settings.REPLICATION_FACTOR)
    stored_on = await replicate_chunk(chunk_hash, chunk_data, target_nodes)
    if not stored_on:
        raise StorageUnavailableError().to_http()

    # Update manifest atomically (we hold the FOR UPDATE lock on this row)
    manifest[str(chunk_index)] = {"hash": chunk_hash, "size": len(chunk_data), "nodes": stored_on}
    upload.chunk_manifest = manifest
    upload.uploaded_chunks = len(manifest)
    upload.status = UploadStatus.in_progress

    # Write outbox event in the same transaction — guarantees delivery even if
    # the process crashes after commit (the publisher will read it later).
    await write_outbox_event(
        db,
        topic=settings.KAFKA_REPLICATION_TOPIC,
        idempotency_key=f"chunk:{upload_id}:{chunk_index}",
        payload={"chunk_hash": chunk_hash, "stored_on": stored_on, "upload_id": str(upload_id)},
    )
    await db.commit()

    CHUNKS_STORED.inc()

    logger.info("chunk_uploaded", extra={
        "upload_id": str(upload_id),
        "chunk_index": chunk_index,
        "hash": chunk_hash,
        "nodes": stored_on,
    })
    return {"chunk_index": chunk_index, "hash": chunk_hash, "stored_on": stored_on}


async def complete_upload(db: AsyncSession, user: User, upload_id: uuid.UUID) -> CompleteUploadResponse:
    # Lock both upload and user rows in a consistent order (upload first, then user)
    upload_result = await db.execute(
        select(Upload)
        .where(Upload.id == upload_id, Upload.owner_id == user.id)
        .with_for_update()
    )
    upload = upload_result.scalar_one_or_none()
    if not upload:
        raise HTTPException(status_code=404, detail="Upload not found")

    # Idempotency: already completed
    if upload.status == UploadStatus.completed and upload.file_id is not None:
        file_result = await db.execute(select(File).where(File.id == upload.file_id))
        existing_file = file_result.scalar_one()
        return CompleteUploadResponse(
            file_id=existing_file.id,
            name=existing_file.name,
            size_bytes=existing_file.size_bytes,
            content_hash=existing_file.content_hash,
            version=existing_file.version,
        )

    if upload.status == UploadStatus.expired:
        raise UploadExpiredError().to_http()
    if upload.status == UploadStatus.failed:
        raise HTTPException(status_code=400, detail="Upload failed and cannot be completed")

    # Verify all chunks are present
    manifest = upload.chunk_manifest or {}
    if len(manifest) != upload.total_chunks:
        missing = [i for i in range(upload.total_chunks) if str(i) not in manifest]
        raise HTTPException(status_code=400, detail=f"Missing chunk indexes: {missing[:10]}")

    # Verify chunk ordering and compute file manifest hash
    try:
        ordered_hashes = [manifest[str(i)]["hash"] for i in range(upload.total_chunks)]
    except KeyError as e:
        raise HTTPException(status_code=400, detail=f"Corrupt manifest: missing chunk {e}")

    # File hash = SHA-256 of the ordered concatenation of chunk hashes (documented manifest hash)
    file_hash = compute_hash("".join(ordered_hashes).encode())
    total_size = sum(manifest[str(i)]["size"] for i in range(upload.total_chunks))

    # Verify declared total size matches actual
    if total_size != upload.total_size_bytes:
        raise HTTPException(
            status_code=400,
            detail=f"Declared size {upload.total_size_bytes} != actual {total_size}",
        )

    # Create file + version + chunks in one transaction.
    # IDs are assigned explicitly so they're available before flush/INSERT.
    file_id = uuid.uuid4()
    version_id = uuid.uuid4()

    file = File(
        id=file_id,
        owner_id=user.id,
        name=upload.filename,
        content_type=upload.content_type,
        size_bytes=total_size,
        content_hash=file_hash,
        status=FileStatus.active,
        version=1,
    )
    db.add(file)

    version = FileVersion(
        id=version_id,
        file_id=file_id,
        version_number=1,
        size_bytes=total_size,
        content_hash=file_hash,
        created_by=user.id,
        chunk_manifest=manifest,
    )
    db.add(version)

    for idx_str, chunk_info in manifest.items():
        db.add(Chunk(
            id=uuid.uuid4(),
            version_id=version_id,
            chunk_index=int(idx_str),
            content_hash=chunk_info["hash"],
            size_bytes=chunk_info["size"],
            storage_nodes=chunk_info["nodes"],
        ))

    file.current_version_id = version_id
    upload.file_id = file_id
    upload.status = UploadStatus.completed

    # Lock user for quota update (consistent lock order: upload already locked above)
    user_result = await db.execute(
        select(User).where(User.id == user.id).with_for_update()
    )
    u = user_result.scalar_one()
    u.storage_used_bytes = (u.storage_used_bytes or 0) + total_size
    u.storage_quota_reserved_bytes = max(0, (u.storage_quota_reserved_bytes or 0) - upload.total_size_bytes)

    # Upsert chunk ref counts — exactly one increment per unique content hash.
    # ref_count tracks how many distinct file versions reference a hash, so a
    # file with the same chunk repeated N times still contributes only +1.
    # Deletion uses set-deduplication too (file.py soft_delete_file), so both
    # sides must count in the same units to stay consistent.
    seen_hashes: set[str] = set()
    for chunk_info in manifest.values():
        h = chunk_info["hash"]
        if h in seen_hashes:
            continue
        seen_hashes.add(h)
        await db.execute(
            pg_insert(ChunkRefCount)
            .values(
                content_hash=h,
                ref_count=1,
                storage_nodes=chunk_info["nodes"],
            )
            .on_conflict_do_update(
                index_elements=["content_hash"],
                set_={"ref_count": ChunkRefCount.ref_count + 1, "gc_eligible_at": None},
            )
        )

    # Write outbox event atomically with file creation
    await write_outbox_event(
        db,
        topic="file-completed",
        idempotency_key=f"complete:{upload_id}",
        payload={"file_id": str(file_id), "upload_id": str(upload_id), "user_id": str(user.id), "size_bytes": total_size},
    )
    await db.commit()

    UPLOADS_COMPLETED.inc()
    ACTIVE_UPLOADS.dec()
    BYTES_STORED.inc(total_size)

    logger.info("upload_completed", extra={
        "upload_id": str(upload_id),
        "file_id": str(file_id),
        "user_id": str(user.id),
        "size": total_size,
        "hash": file_hash,
    })

    return CompleteUploadResponse(
        file_id=file_id,
        name=file.name,
        size_bytes=total_size,
        content_hash=file_hash,
        version=1,
    )


async def expire_stale_uploads(db: AsyncSession) -> int:
    """
    Background sweeper: finds uploads that passed their expiry deadline without being
    completed and releases their reserved quota back to the owner.

    Runs periodically from the health worker. Uses skip_locked so concurrent workers
    don't block each other, and batches to 100 rows to bound transaction size.

    Returns the number of uploads expired in this call.
    """
    now = datetime.now(timezone.utc)
    result = await db.execute(
        select(Upload)
        .where(
            Upload.status.in_(["initiated", "in_progress"]),
            Upload.expires_at < now,
        )
        .with_for_update(skip_locked=True)
        .limit(100)
    )
    uploads = result.scalars().all()
    if not uploads:
        return 0

    # Group by owner to acquire each user lock only once per batch
    from collections import defaultdict
    by_owner: dict = defaultdict(list)
    for upload in uploads:
        by_owner[upload.owner_id].append(upload)

    for owner_id, owner_uploads in by_owner.items():
        user_result = await db.execute(
            select(User).where(User.id == owner_id).with_for_update()
        )
        u = user_result.scalar_one_or_none()
        if u is None:
            continue
        total_reserved = sum(up.total_size_bytes or 0 for up in owner_uploads)
        u.storage_quota_reserved_bytes = max(
            0, (u.storage_quota_reserved_bytes or 0) - total_reserved
        )
        for upload in owner_uploads:
            upload.status = UploadStatus.expired

    await db.commit()
    logger.info("expire_stale_uploads", extra={"count": len(uploads)})
    return len(uploads)


async def get_upload_status(db: AsyncSession, user: User, upload_id: uuid.UUID):
    result = await db.execute(
        select(Upload).where(Upload.id == upload_id, Upload.owner_id == user.id)
    )
    upload = result.scalar_one_or_none()
    if not upload:
        raise HTTPException(status_code=404, detail="Upload not found")
    return upload
