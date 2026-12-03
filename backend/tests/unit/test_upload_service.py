"""
Unit tests for upload service logic — no real DB or storage nodes needed.
"""
import pytest
from unittest.mock import AsyncMock, MagicMock, patch
from datetime import datetime, timezone, timedelta
import uuid

from app.schemas.upload import InitiateUploadRequest


@pytest.mark.asyncio
async def test_initiate_upload_quota_exceeded():
    from fastapi import HTTPException
    from app.services.upload import initiate_upload

    user = MagicMock()
    user.id = uuid.uuid4()
    user.storage_used_bytes = 9 * 1024 * 1024 * 1024
    user.storage_quota_bytes = 10 * 1024 * 1024 * 1024
    user.storage_quota_reserved_bytes = 0

    import math
    from app.core.config import settings
    total_size = 2 * 1024 * 1024 * 1024  # 2GB — would exceed quota
    correct_chunks = math.ceil(total_size / settings.CHUNK_SIZE_BYTES)
    data = InitiateUploadRequest(
        filename="big.bin",
        content_type="application/octet-stream",
        total_size_bytes=total_size,
        total_chunks=correct_chunks,
    )

    db = AsyncMock()
    # active upload count=0, locked user has same values
    db.execute.side_effect = [
        MagicMock(scalar=MagicMock(return_value=0)),
        MagicMock(scalar_one=MagicMock(return_value=user)),
    ]
    with pytest.raises(HTTPException) as exc_info:
        await initiate_upload(db, user, data)
    assert exc_info.value.status_code == 413


@pytest.mark.asyncio
async def test_upload_chunk_invalid_index():
    from fastapi import HTTPException
    from app.services.upload import upload_chunk

    upload = MagicMock()
    upload.owner_id = uuid.uuid4()
    upload.status = "in_progress"
    upload.total_chunks = 10
    upload.expires_at = datetime.now(timezone.utc) + timedelta(hours=1)
    upload.chunk_manifest = {}

    db = AsyncMock()
    db.execute = AsyncMock(return_value=MagicMock(scalar_one_or_none=MagicMock(return_value=upload)))

    user = MagicMock()
    user.id = upload.owner_id

    with pytest.raises(HTTPException) as exc_info:
        await upload_chunk(db, user, uuid.uuid4(), chunk_index=99, chunk_data=b"data")
    assert exc_info.value.status_code == 400
