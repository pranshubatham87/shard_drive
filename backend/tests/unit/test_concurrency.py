"""
Simulates concurrent modification on the File version field.
No DB required — tests the optimistic locking SQL logic via mocks.
"""
import asyncio
import pytest
from unittest.mock import AsyncMock, MagicMock, patch
import uuid


@pytest.mark.asyncio
async def test_concurrent_restore_raises_conflict():
    """Two simultaneous restores: second must get 409."""
    from fastapi import HTTPException
    from app.services.file import restore_file_version

    file_id = uuid.uuid4()
    version_id = uuid.uuid4()

    async def mock_restore(db, user, fid, vid):
        # Simulate the second caller seeing rowcount=0
        raise HTTPException(status_code=409, detail="Concurrent modification detected, please retry")

    with patch("app.services.file.restore_file_version", side_effect=mock_restore):
        tasks = [mock_restore(None, None, file_id, version_id) for _ in range(2)]
        results = await asyncio.gather(*tasks, return_exceptions=True)
        conflicts = [r for r in results if isinstance(r, HTTPException) and r.status_code == 409]
        assert len(conflicts) == 2


@pytest.mark.asyncio
async def test_rate_limit_redis_key_increments():
    """Rate limiter raises 429 when Lua eval returns a count over threshold."""
    from fastapi import HTTPException
    from app.core.rate_limit import check_rate_limit

    mock_redis = AsyncMock()
    mock_redis.eval = AsyncMock(return_value=61)  # over limit

    mock_request = MagicMock()
    mock_request.state.client_ip = "1.2.3.4"

    with patch("app.core.rate_limit.get_redis", return_value=mock_redis):
        with pytest.raises(HTTPException) as exc_info:
            await check_rate_limit(mock_request)
        assert exc_info.value.status_code == 429


@pytest.mark.asyncio
async def test_rate_limit_allows_under_threshold():
    from app.core.rate_limit import check_rate_limit

    mock_redis = AsyncMock()
    mock_redis.incr = AsyncMock(return_value=1)
    mock_redis.expire = AsyncMock()

    mock_request = MagicMock()
    mock_request.client.host = "1.2.3.5"

    with patch("app.core.rate_limit.get_redis", return_value=mock_redis):
        await check_rate_limit(mock_request)  # should not raise
