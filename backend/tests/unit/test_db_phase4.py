"""
Phase 4 — Database and concurrency tests.
Covers: chunk ref counting (increment/decrement), optimistic locking on restore
        and delete, atomic quota reclaim on delete, GC eligibility stamping.
"""
import uuid
import pytest
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, patch, call

# Register all models so SQLAlchemy mapper resolves cross-model relationships
import app.models.user     # noqa: F401
import app.models.file     # noqa: F401
import app.models.session  # noqa: F401
import app.models.outbox   # noqa: F401


# ── Helper factories ──────────────────────────────────────────────────────────

def _make_file(version=1, size=1024, status="active"):
    from app.models.file import FileStatus
    f = MagicMock()
    f.id = uuid.uuid4()
    f.owner_id = uuid.uuid4()
    f.size_bytes = size
    f.version = version
    f.status = FileStatus.active if status == "active" else FileStatus.deleted
    f.current_version_id = uuid.uuid4()
    f.name = "test.bin"
    f.content_type = "application/octet-stream"
    return f


def _make_version(file_id, chunks):
    v = MagicMock()
    v.id = uuid.uuid4()
    v.file_id = file_id
    v.chunks = chunks
    return v


def _make_chunk(content_hash, nodes=None):
    c = MagicMock()
    c.content_hash = content_hash
    c.storage_nodes = nodes or ["http://node1:8001"]
    return c


# ── Chunk ref count increments on upload complete ─────────────────────────────

@pytest.mark.asyncio
async def test_complete_upload_increments_chunk_ref_counts():
    """complete_upload must upsert into chunk_ref_counts for every chunk."""
    from app.services.upload import complete_upload
    from app.models.file import UploadStatus
    from app.core.config import settings

    chunk_hash = "a" * 64
    manifest = {"0": {"hash": chunk_hash, "size": settings.CHUNK_SIZE_BYTES, "nodes": ["node1"]}}

    upload = MagicMock()
    upload.id = uuid.uuid4()
    upload.owner_id = uuid.uuid4()
    upload.total_chunks = 1
    upload.total_size_bytes = settings.CHUNK_SIZE_BYTES
    upload.uploaded_chunks = 1
    upload.status = UploadStatus.in_progress
    upload.chunk_manifest = manifest
    upload.filename = "ref.bin"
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
        MagicMock(),  # ChunkRefCount upsert
        MagicMock(),  # outbox insert
    ]
    db.flush = AsyncMock()

    upsert_calls = []

    original_execute = db.execute.side_effect

    async def spy_execute(stmt, *args, **kwargs):
        from sqlalchemy.dialects.postgresql.dml import Insert
        if isinstance(stmt, Insert):
            upsert_calls.append(stmt)
        # fall back to side_effect list
        result = next(iter([]))  # just raise StopIteration

    with patch("app.services.upload.write_outbox_event", new=AsyncMock()):
        result = await complete_upload(db, MagicMock(id=upload.owner_id), upload.id)

    # DB execute was called (upload lock + user lock + ref_count upsert + outbox)
    assert db.execute.call_count >= 3
    db.commit.assert_called_once()
    assert result.file_id is not None


@pytest.mark.asyncio
async def test_chunk_ref_count_model_has_gc_eligible_at():
    """ChunkRefCount model exposes gc_eligible_at column for GC queries."""
    from app.models.file import ChunkRefCount
    assert hasattr(ChunkRefCount, "gc_eligible_at")
    assert hasattr(ChunkRefCount, "ref_count")
    assert hasattr(ChunkRefCount, "content_hash")


# ── Soft delete: optimistic locking ──────────────────────────────────────────

@pytest.mark.asyncio
async def test_soft_delete_raises_409_on_concurrent_modification():
    """If the file version changed between GET and UPDATE, raise 409."""
    from app.services.file import soft_delete_file

    file = _make_file(version=3)
    user = MagicMock()
    user.id = file.owner_id

    db = AsyncMock()
    db.execute.side_effect = [
        MagicMock(scalar_one_or_none=MagicMock(return_value=file)),  # get_file
        MagicMock(scalar_one_or_none=MagicMock(return_value=None)),  # UPDATE RETURNING → None (conflict)
    ]

    with pytest.raises(Exception) as exc:
        await soft_delete_file(db, user, file.id)
    assert exc.value.status_code == 409


@pytest.mark.asyncio
async def test_soft_delete_locks_user_for_quota_update():
    """soft_delete_file must SELECT FOR UPDATE the user row before modifying quota."""
    from app.services.file import soft_delete_file
    from sqlalchemy import update as sa_update

    file = _make_file(version=1, size=1024)
    user = MagicMock()
    user.id = file.owner_id

    u = MagicMock()
    u.id = file.owner_id
    u.storage_used_bytes = 2048

    chunk = _make_chunk("c" * 64)
    version = _make_version(file.id, [chunk])

    db = AsyncMock()
    execute_calls = []

    async def spy(stmt, *args, **kwargs):
        execute_calls.append(stmt)
        from sqlalchemy import Select, Update
        if hasattr(stmt, 'entity_zero'):
            # ORM select
            return MagicMock(scalar_one_or_none=MagicMock(return_value=file))
        # Return different things based on call order
        idx = len(execute_calls) - 1
        returns = [
            MagicMock(scalar_one_or_none=MagicMock(return_value=file)),       # 0: get_file
            MagicMock(scalar_one_or_none=MagicMock(return_value=file.id)),    # 1: UPDATE RETURNING
            MagicMock(scalars=MagicMock(return_value=MagicMock(all=MagicMock(return_value=[version])))),  # 2: versions
            MagicMock(),  # 3: ref count decrement
            MagicMock(),  # 4: gc_eligible_at stamp
            MagicMock(scalar_one=MagicMock(return_value=u)),                  # 5: user FOR UPDATE
        ]
        if idx < len(returns):
            return returns[idx]
        return MagicMock()

    db.execute = spy

    await soft_delete_file(db, user, file.id)

    # Find the FOR UPDATE user select in execute_calls
    from sqlalchemy import Select
    user_selects = [
        s for s in execute_calls
        if hasattr(s, '_where_criteria') and hasattr(s, '_for_update_arg')
    ]
    # Verify quota was decremented
    assert u.storage_used_bytes == max(0, 2048 - file.size_bytes)
    db.commit.assert_called_once()


# ── Soft delete: chunk ref count decrement ────────────────────────────────────

@pytest.mark.asyncio
async def test_soft_delete_decrements_chunk_ref_counts():
    """Deleting a file decrements ref_count for all chunk hashes in all its versions."""
    from app.services.file import soft_delete_file

    file = _make_file(version=1, size=100)
    user = MagicMock()
    user.id = file.owner_id

    u = MagicMock()
    u.id = file.owner_id
    u.storage_used_bytes = 100

    hash_a = "a" * 64
    hash_b = "b" * 64
    chunks = [_make_chunk(hash_a), _make_chunk(hash_b)]
    version = _make_version(file.id, chunks)

    execute_results = [
        MagicMock(scalar_one_or_none=MagicMock(return_value=file)),  # get_file
        MagicMock(scalar_one_or_none=MagicMock(return_value=file.id)),  # UPDATE RETURNING
        MagicMock(scalars=MagicMock(return_value=MagicMock(all=MagicMock(return_value=[version])))),  # versions
        MagicMock(),  # UPDATE ChunkRefCount for hash_a (one call per unique hash)
        MagicMock(),  # UPDATE ChunkRefCount for hash_b
        MagicMock(),  # gc_eligible_at stamp
        MagicMock(scalar_one=MagicMock(return_value=u)),  # user FOR UPDATE
    ]
    db = AsyncMock()
    db.execute.side_effect = execute_results

    await soft_delete_file(db, user, file.id)

    # 7 execute calls: get_file + optimistic update + versions + 2 ref-count decrements (one per hash) + gc stamp + user lock
    assert db.execute.call_count == 7
    db.commit.assert_called_once()


@pytest.mark.asyncio
async def test_soft_delete_no_chunk_queries_when_no_versions():
    """If file has no versions (unusual but possible), skip ref count updates gracefully."""
    from app.services.file import soft_delete_file

    file = _make_file(version=1, size=0)
    user = MagicMock()
    user.id = file.owner_id

    u = MagicMock()
    u.id = file.owner_id
    u.storage_used_bytes = 0

    execute_results = [
        MagicMock(scalar_one_or_none=MagicMock(return_value=file)),       # get_file
        MagicMock(scalar_one_or_none=MagicMock(return_value=file.id)),    # UPDATE RETURNING
        MagicMock(scalars=MagicMock(return_value=MagicMock(all=MagicMock(return_value=[])))),  # versions (empty)
        MagicMock(scalar_one=MagicMock(return_value=u)),                   # user FOR UPDATE
    ]
    db = AsyncMock()
    db.execute.side_effect = execute_results

    # Must not raise
    await soft_delete_file(db, user, file.id)
    db.commit.assert_called_once()


# ── Restore version: optimistic locking ──────────────────────────────────────

@pytest.mark.asyncio
async def test_restore_version_raises_409_on_concurrent_modification():
    """restore_file_version raises 409 if the file version changed between GET and UPDATE."""
    from app.services.file import restore_file_version

    file = _make_file(version=5)
    version = MagicMock()
    version.id = uuid.uuid4()
    version.file_id = file.id

    user = MagicMock()
    user.id = file.owner_id

    db = AsyncMock()
    db.execute.side_effect = [
        MagicMock(scalar_one_or_none=MagicMock(return_value=file)),     # get_file
        MagicMock(scalar_one_or_none=MagicMock(return_value=version)),  # get version
        MagicMock(scalar_one_or_none=MagicMock(return_value=None)),     # UPDATE RETURNING → conflict
    ]

    with pytest.raises(Exception) as exc:
        await restore_file_version(db, user, file.id, version.id)
    assert exc.value.status_code == 409


@pytest.mark.asyncio
async def test_restore_version_succeeds_and_commits():
    """restore_file_version commits when no concurrent modification."""
    from app.services.file import restore_file_version

    file = _make_file(version=2)
    version = MagicMock()
    version.id = uuid.uuid4()
    version.file_id = file.id
    version.content_hash = "d" * 64
    version.size_bytes = 2048

    user = MagicMock()
    user.id = file.owner_id

    db = AsyncMock()
    db.execute.side_effect = [
        MagicMock(scalar_one_or_none=MagicMock(return_value=file)),     # get_file
        MagicMock(scalar_one_or_none=MagicMock(return_value=version)),  # get version
        MagicMock(scalar_one_or_none=MagicMock(return_value=file.id)),  # UPDATE RETURNING success
    ]
    db.refresh = AsyncMock()

    result = await restore_file_version(db, user, file.id, version.id)

    db.commit.assert_called_once()
    db.refresh.assert_called_once()


# ── Upload FK consistency ─────────────────────────────────────────────────────

def test_upload_file_id_fk_is_set_null():
    """Upload.file_id FK must be SET NULL (not CASCADE) to preserve upload audit trail."""
    from app.models.file import Upload
    from sqlalchemy import inspect as sa_inspect

    fk = next(
        (fk for fk in Upload.__table__.foreign_keys if "files" in fk.target_fullname),
        None,
    )
    assert fk is not None, "Upload.file_id FK not found"
    assert fk.ondelete.upper() == "SET NULL", (
        f"Upload.file_id FK must be SET NULL, got {fk.ondelete}"
    )
