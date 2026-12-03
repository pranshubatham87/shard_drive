import uuid
from collections import Counter
from datetime import datetime, timezone
from typing import Optional, List
from fastapi import HTTPException, status
from sqlalchemy import select, func, update, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.models.file import File, FileVersion, Chunk, FileStatus, UploadStatus, ChunkRefCount
from app.models.user import User
from app.services.storage import retrieve_chunk

import logging

logger = logging.getLogger(__name__)


async def list_files(db: AsyncSession, user: User, page: int = 1, page_size: int = 20):
    offset = (page - 1) * page_size
    total_result = await db.execute(
        select(func.count()).where(File.owner_id == user.id, File.status == FileStatus.active)
    )
    total = total_result.scalar()

    files_result = await db.execute(
        select(File)
        .where(File.owner_id == user.id, File.status == FileStatus.active)
        .order_by(File.updated_at.desc())
        .offset(offset)
        .limit(page_size)
    )
    files = files_result.scalars().all()
    return files, total


async def get_file(db: AsyncSession, user: User, file_id: uuid.UUID) -> File:
    result = await db.execute(
        select(File).where(File.id == file_id, File.owner_id == user.id, File.status == FileStatus.active)
    )
    file = result.scalar_one_or_none()
    if not file:
        raise HTTPException(status_code=404, detail="File not found")
    return file


async def stream_file_download(db: AsyncSession, user: User, file_id: uuid.UUID):
    file = await get_file(db, user, file_id)

    version_result = await db.execute(
        select(FileVersion)
        .options(selectinload(FileVersion.chunks))
        .where(FileVersion.id == file.current_version_id)
    )
    version = version_result.scalar_one_or_none()
    if not version:
        raise HTTPException(status_code=404, detail="File version not found")

    chunks = sorted(version.chunks, key=lambda c: c.chunk_index)
    return file, chunks


async def get_file_versions(db: AsyncSession, user: User, file_id: uuid.UUID) -> List[FileVersion]:
    file = await get_file(db, user, file_id)
    result = await db.execute(
        select(FileVersion)
        .where(FileVersion.file_id == file.id)
        .order_by(FileVersion.version_number.desc())
    )
    return result.scalars().all()


async def restore_file_version(db: AsyncSession, user: User, file_id: uuid.UUID, version_id: uuid.UUID) -> File:
    file = await get_file(db, user, file_id)

    version_result = await db.execute(
        select(FileVersion).where(FileVersion.id == version_id, FileVersion.file_id == file.id)
    )
    version = version_result.scalar_one_or_none()
    if not version:
        raise HTTPException(status_code=404, detail="Version not found")

    # Optimistic locking: include current version in WHERE; if another writer
    # changed the row between our SELECT and this UPDATE, rowcount=0 → 409.
    old_version = file.version
    result = await db.execute(
        update(File)
        .where(File.id == file.id, File.version == old_version)
        .values(
            current_version_id=version.id,
            content_hash=version.content_hash,
            size_bytes=version.size_bytes,
            version=old_version + 1,
            updated_at=datetime.now(timezone.utc),
        )
        .returning(File.id)
    )
    updated_id = result.scalar_one_or_none()
    if updated_id is None:
        raise HTTPException(status_code=409, detail="Concurrent modification detected, please retry")

    await db.commit()
    await db.refresh(file)
    return file


async def soft_delete_file(db: AsyncSession, user: User, file_id: uuid.UUID) -> None:
    file = await get_file(db, user, file_id)
    old_version = file.version
    file_size = file.size_bytes  # snapshot before the update

    # Optimistic lock: RETURNING File.id — None if another writer already changed the row
    result = await db.execute(
        update(File)
        .where(File.id == file.id, File.version == old_version)
        .values(
            status=FileStatus.deleted,
            version=old_version + 1,
            updated_at=datetime.now(timezone.utc),
        )
        .returning(File.id)
    )
    if result.scalar_one_or_none() is None:
        raise HTTPException(status_code=409, detail="Concurrent modification detected")

    # Collect all chunk hashes referenced by every version of this file.
    # Count per-version occurrences: a hash in 2 versions was incremented twice
    # (complete_upload uses seen_hashes per-version), so it must be decremented twice.
    versions_result = await db.execute(
        select(FileVersion).where(FileVersion.file_id == file.id).options(selectinload(FileVersion.chunks))
    )
    versions = versions_result.scalars().all()

    # hash_counts[h] = number of file versions that reference this hash
    hash_counts: Counter = Counter()
    for v in versions:
        version_hashes = {c.content_hash for c in v.chunks}  # unique within one version
        hash_counts.update(version_hashes)

    # Decrement ref counts by the actual per-version contribution, then GC-stamp zeros.
    for h, count in hash_counts.items():
        await db.execute(
            update(ChunkRefCount)
            .where(ChunkRefCount.content_hash == h)
            .values(ref_count=ChunkRefCount.ref_count - count)
        )
    if hash_counts:
        # Mark newly-zeroed rows as GC-eligible
        await db.execute(
            update(ChunkRefCount)
            .where(
                ChunkRefCount.content_hash.in_(list(hash_counts)),
                ChunkRefCount.ref_count == 0,
                ChunkRefCount.gc_eligible_at.is_(None),
            )
            .values(gc_eligible_at=datetime.now(timezone.utc))
        )

    # Atomically reclaim storage quota (SELECT FOR UPDATE prevents lost updates
    # if two requests modify quota simultaneously)
    user_result = await db.execute(
        select(User).where(User.id == user.id).with_for_update()
    )
    u = user_result.scalar_one()
    u.storage_used_bytes = max(0, (u.storage_used_bytes or 0) - file_size)

    await db.commit()
    logger.info("file_soft_deleted", extra={"file_id": str(file_id), "user_id": str(user.id), "chunks": len(hash_counts)})
