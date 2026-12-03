"""
Phase 1 upload service tests.
Covers: quota validation, chunk size validation, idempotent completion,
        manifest consistency, concurrent completion protection.
"""
import uuid
import pytest
from unittest.mock import AsyncMock, MagicMock, patch
from datetime import datetime, timezone, timedelta
from fastapi import HTTPException

from app.schemas.upload import InitiateUploadRequest
from app.core.config import settings


def _make_user(used=0, quota=10 * 1024**3, reserved=0):
    u = MagicMock()
    u.id = uuid.uuid4()
    u.storage_used_bytes = used
    u.storage_quota_bytes = quota
    u.storage_quota_reserved_bytes = reserved
    return u


def _make_upload(status="in_progress", chunks=3, manifest=None, file_id=None, expires_hours=1):
    up = MagicMock()
    up.id = uuid.uuid4()
    up.owner_id = uuid.uuid4()
    up.total_chunks = chunks
    up.uploaded_chunks = chunks
    up.total_size_bytes = chunks * settings.CHUNK_SIZE_BYTES
    up.status = MagicMock()
    up.status.value = status
    up.file_id = file_id
    up.expires_at = datetime.now(timezone.utc) + timedelta(hours=expires_hours)
    up.filename = "test.bin"
    up.content_type = "application/octet-stream"
    up.chunk_manifest = manifest or {
        str(i): {"hash": f"hash{i:064x}", "size": settings.CHUNK_SIZE_BYTES, "nodes": ["node1"]}
        for i in range(chunks)
    }
    return up


# ── initiate_upload ───────────────────────────────────────────

@pytest.mark.asyncio
async def test_initiate_upload_quota_exceeded():
    from app.services.upload import initiate_upload

    user = _make_user(used=9 * 1024**3, quota=10 * 1024**3, reserved=0)
    import math
    total_size = 2 * 1024**3  # 2 GB over remaining 1 GB
    correct_chunks = math.ceil(total_size / settings.CHUNK_SIZE_BYTES)
    data = InitiateUploadRequest(
        filename="big.bin",
        content_type="application/octet-stream",
        total_size_bytes=total_size,
        total_chunks=correct_chunks,
    )
    db = AsyncMock()
    # Simulate: active upload count = 0, locked user has the same values
    db.execute.side_effect = [
        MagicMock(scalar=MagicMock(return_value=0)),  # active upload count
        MagicMock(scalar_one=MagicMock(return_value=user)),  # locked user
    ]

    with pytest.raises(HTTPException) as exc:
        await initiate_upload(db, user, data)
    assert exc.value.status_code == 413


@pytest.mark.asyncio
async def test_initiate_upload_reserved_quota_counted():
    """Reserved bytes from other in-progress uploads reduce available quota."""
    from app.services.upload import initiate_upload

    # 8 GB used, 1.5 GB reserved → only 0.5 GB available of 10 GB
    user = _make_user(used=8 * 1024**3, quota=10 * 1024**3, reserved=int(1.5 * 1024**3))
    data = InitiateUploadRequest(
        filename="medium.bin",
        content_type="application/octet-stream",
        total_size_bytes=600 * 1024**2,  # 600 MB > 500 MB available
        total_chunks=120,
    )
    db = AsyncMock()
    db.execute.side_effect = [
        MagicMock(scalar=MagicMock(return_value=0)),
        MagicMock(scalar_one=MagicMock(return_value=user)),
    ]

    with pytest.raises(HTTPException) as exc:
        await initiate_upload(db, user, data)
    assert exc.value.status_code == 413


@pytest.mark.asyncio
async def test_initiate_upload_chunk_count_validation():
    """total_chunks must be consistent with total_size_bytes and CHUNK_SIZE_BYTES."""
    from app.services.upload import initiate_upload

    user = _make_user()
    # 10 MB file should need 2 chunks at 5 MB/chunk — declare 5 (wrong)
    data = InitiateUploadRequest(
        filename="test.bin",
        content_type="application/octet-stream",
        total_size_bytes=10 * 1024 * 1024,
        total_chunks=5,  # Wrong: should be 2
    )
    db = AsyncMock()
    db.execute.return_value = MagicMock(scalar=MagicMock(return_value=0))

    with pytest.raises(HTTPException) as exc:
        await initiate_upload(db, user, data)
    assert exc.value.status_code == 400
    assert "inconsistent" in exc.value.detail


@pytest.mark.asyncio
async def test_initiate_upload_concurrent_limit():
    """Cannot exceed MAX_CONCURRENT_UPLOADS_PER_USER simultaneous sessions."""
    from app.services.upload import initiate_upload

    user = _make_user()
    data = InitiateUploadRequest(
        filename="test.bin",
        content_type="application/octet-stream",
        total_size_bytes=settings.CHUNK_SIZE_BYTES,
        total_chunks=1,
    )
    db = AsyncMock()
    # active count = limit
    db.execute.return_value = MagicMock(scalar=MagicMock(return_value=settings.MAX_CONCURRENT_UPLOADS_PER_USER))

    with pytest.raises(HTTPException) as exc:
        await initiate_upload(db, user, data)
    assert exc.value.status_code == 429


# ── upload_chunk ──────────────────────────────────────────────

@pytest.mark.asyncio
async def test_upload_chunk_empty_data_rejected():
    from app.services.upload import upload_chunk

    db = AsyncMock()
    user = _make_user()
    with pytest.raises(HTTPException) as exc:
        await upload_chunk(db, user, uuid.uuid4(), 0, b"")
    assert exc.value.status_code == 400


@pytest.mark.asyncio
async def test_upload_chunk_oversized_rejected():
    from app.services.upload import upload_chunk

    db = AsyncMock()
    user = _make_user()
    oversized = b"x" * (settings.MAX_CHUNK_SIZE_BYTES + 1)
    with pytest.raises(HTTPException) as exc:
        await upload_chunk(db, user, uuid.uuid4(), 0, oversized)
    assert exc.value.status_code == 413


@pytest.mark.asyncio
async def test_upload_chunk_invalid_index_rejected():
    from app.services.upload import upload_chunk

    upload = _make_upload(chunks=3)
    upload.status.value = "in_progress"
    # Patch the status check correctly
    from app.models.file import UploadStatus
    upload.status = UploadStatus.in_progress

    db = AsyncMock()
    user = _make_user()
    user.id = upload.owner_id
    db.execute.return_value = MagicMock(scalar_one_or_none=MagicMock(return_value=upload))

    with pytest.raises(HTTPException) as exc:
        await upload_chunk(db, user, upload.id, chunk_index=99, chunk_data=b"x" * 100)
    assert exc.value.status_code == 400


@pytest.mark.asyncio
async def test_upload_chunk_idempotent_same_hash():
    """Re-uploading the same chunk with same hash skips storage and returns cached nodes."""
    from app.services.upload import upload_chunk
    from app.models.file import UploadStatus
    from app.services.storage import compute_hash

    data = b"chunk-data"
    h = compute_hash(data)

    # Use a single-chunk upload so index 0 is the last chunk (no size check)
    upload = _make_upload(chunks=1)
    upload.status = UploadStatus.in_progress
    upload.chunk_manifest = {"0": {"hash": h, "size": len(data), "nodes": ["node1"]}}

    db = AsyncMock()
    user = _make_user()
    user.id = upload.owner_id
    db.execute.return_value = MagicMock(scalar_one_or_none=MagicMock(return_value=upload))

    with patch("app.services.upload.replicate_chunk") as mock_rep:
        result = await upload_chunk(db, user, upload.id, 0, data)
    mock_rep.assert_not_called()
    assert result["hash"] == h


# ── complete_upload ───────────────────────────────────────────

@pytest.mark.asyncio
async def test_complete_upload_idempotent():
    """Calling complete twice returns the same file, doesn't charge quota twice."""
    from app.services.upload import complete_upload
    from app.models.file import UploadStatus, FileStatus

    file_id = uuid.uuid4()
    upload = _make_upload()
    upload.status = UploadStatus.completed
    upload.file_id = file_id

    existing_file = MagicMock()
    existing_file.id = file_id
    existing_file.name = "test.bin"
    existing_file.size_bytes = settings.CHUNK_SIZE_BYTES * 3
    existing_file.content_hash = "abc" * 21 + "a"
    existing_file.version = 1

    db = AsyncMock()
    user = _make_user()
    user.id = upload.owner_id
    db.execute.side_effect = [
        MagicMock(scalar_one_or_none=MagicMock(return_value=upload)),   # upload lock
        MagicMock(scalar_one=MagicMock(return_value=existing_file)),     # existing file
    ]

    result = await complete_upload(db, user, upload.id)
    assert result.file_id == file_id
    # No commit should happen on idempotent path (no mutations needed)
    db.commit.assert_not_called()


@pytest.mark.asyncio
async def test_complete_upload_missing_chunks_rejected():
    from app.services.upload import complete_upload
    from app.models.file import UploadStatus

    upload = _make_upload(chunks=5)
    upload.status = UploadStatus.in_progress
    upload.uploaded_chunks = 3
    upload.chunk_manifest = {str(i): {"hash": f"h{i}", "size": 100, "nodes": []} for i in range(3)}

    db = AsyncMock()
    user = _make_user()
    user.id = upload.owner_id
    db.execute.return_value = MagicMock(scalar_one_or_none=MagicMock(return_value=upload))

    with pytest.raises(HTTPException) as exc:
        await complete_upload(db, user, upload.id)
    assert exc.value.status_code == 400
    assert "Missing" in exc.value.detail


# ── rate_limit ────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_rate_limit_lua_script_used():
    """Confirm Lua eval (atomic) is called, not plain INCR+EXPIRE."""
    from app.core.rate_limit import check_rate_limit

    mock_redis = AsyncMock()
    mock_redis.eval = AsyncMock(return_value=1)

    request = MagicMock()
    request.state.client_ip = "10.0.0.1"

    with patch("app.core.rate_limit.get_redis", return_value=mock_redis):
        await check_rate_limit(request)
    mock_redis.eval.assert_called_once()
    # INCR must NOT be called directly (would be non-atomic)
    mock_redis.incr.assert_not_called()


@pytest.mark.asyncio
async def test_rate_limit_uses_state_client_ip_not_client_host():
    """Rate limit key must use request.state.client_ip, not request.client.host."""
    from app.core.rate_limit import check_rate_limit

    mock_redis = AsyncMock()
    mock_redis.eval = AsyncMock(return_value=1)

    request = MagicMock()
    request.state.client_ip = "203.0.113.1"  # real client behind proxy
    request.client.host = "10.0.0.1"          # proxy IP

    with patch("app.core.rate_limit.get_redis", return_value=mock_redis):
        await check_rate_limit(request)

    call_args = mock_redis.eval.call_args
    # Key argument (index 2 in positional) should use the real client IP
    key_arg = call_args[0][2]  # eval(script, numkeys, key, ...)
    assert "203.0.113.1" in key_arg
    assert "10.0.0.1" not in key_arg


@pytest.mark.asyncio
async def test_rate_limit_redis_failure_does_not_crash():
    """If Redis is down, rate-limit fails open (non-fatal)."""
    from app.core.rate_limit import check_rate_limit

    mock_redis = AsyncMock()
    mock_redis.eval = AsyncMock(side_effect=ConnectionError("redis down"))

    request = MagicMock()
    request.state.client_ip = "1.2.3.4"

    with patch("app.core.rate_limit.get_redis", return_value=mock_redis):
        # Must not raise
        await check_rate_limit(request)
