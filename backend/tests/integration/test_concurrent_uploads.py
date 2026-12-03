"""
Concurrent upload safety tests.

Fires multiple requests simultaneously using asyncio.gather to verify that:
- The app handles concurrent requests without crashing or mixing up responses
- Each response is correct and independent
- Security headers and request IDs are present on every concurrent response

These tests do NOT require a real database — the service layer is patched.
They test that the HTTP middleware stack and async request handling are safe
under concurrency, not that the database locking works (that is covered by
the unit-level concurrency tests in tests/unit/test_concurrency.py).
"""
import asyncio
import uuid
import hashlib
from datetime import datetime, timezone, timedelta
from unittest.mock import patch, MagicMock

import pytest

pytestmark = pytest.mark.asyncio


def _make_initiate_response(upload_id=None):
    from app.schemas.upload import InitiateUploadResponse
    return InitiateUploadResponse(
        upload_id=upload_id or uuid.uuid4(),
        chunk_size_bytes=5 * 1024 * 1024,
        expires_at=datetime.now(timezone.utc) + timedelta(hours=24),
    )


class TestConcurrentRequests:
    async def test_concurrent_health_checks(self, async_client):
        """10 simultaneous health check requests all return 200."""
        tasks = [async_client.get("/health") for _ in range(10)]
        responses = await asyncio.gather(*tasks)
        assert all(r.status_code == 200 for r in responses)

    async def test_concurrent_initiate_requests_independent(self, async_client):
        """10 simultaneous initiate requests each get a distinct upload_id."""
        upload_ids = [uuid.uuid4() for _ in range(10)]

        call_count = 0

        async def mock_initiate(db, user, data):
            nonlocal call_count
            uid = upload_ids[call_count % len(upload_ids)]
            call_count += 1
            return _make_initiate_response(uid)

        payload = {
            "filename": "test.bin",
            "total_size_bytes": 5 * 1024 * 1024,
            "total_chunks": 1,
            "content_type": "application/octet-stream",
        }
        with patch("app.api.v1.endpoints.uploads.initiate_upload", side_effect=mock_initiate):
            tasks = [
                async_client.post("/api/v1/uploads/initiate", json=payload)
                for _ in range(10)
            ]
            responses = await asyncio.gather(*tasks)

        assert all(r.status_code == 201 for r in responses)
        returned_ids = {r.json()["upload_id"] for r in responses}
        assert len(returned_ids) == 10

    async def test_concurrent_chunk_uploads_all_succeed(self, async_client):
        """10 chunks for 10 different upload sessions upload simultaneously."""
        upload_id = uuid.uuid4()
        chunk_data = b"x" * 100

        async def mock_upload_chunk(db, user, uid, idx, data):
            return {
                "chunk_index": idx,
                "hash": hashlib.sha256(data).hexdigest(),
                "stored_on": ["http://storage-node-1:8001"],
            }

        with patch("app.api.v1.endpoints.uploads.upload_chunk", side_effect=mock_upload_chunk):
            tasks = [
                async_client.put(
                    f"/api/v1/uploads/{uuid.uuid4()}/chunks/{i}",
                    files={"chunk": (f"c{i}.bin", chunk_data, "application/octet-stream")},
                )
                for i in range(10)
            ]
            responses = await asyncio.gather(*tasks)

        assert all(r.status_code == 200 for r in responses)

    async def test_concurrent_responses_all_have_unique_request_ids(self, async_client):
        """Each concurrent response must carry a distinct X-Request-ID."""
        tasks = [async_client.get("/health") for _ in range(20)]
        responses = await asyncio.gather(*tasks)
        ids = [r.headers.get("x-request-id") for r in responses]
        assert all(ids), "Some responses are missing X-Request-ID"
        assert len(set(ids)) == 20, "Concurrent requests must have unique request IDs"

    async def test_concurrent_responses_all_have_security_headers(self, async_client):
        """Security headers must be present on every response under load."""
        tasks = [async_client.get("/health") for _ in range(10)]
        responses = await asyncio.gather(*tasks)
        for resp in responses:
            assert resp.headers.get("x-content-type-options") == "nosniff"
            assert resp.headers.get("x-frame-options") == "DENY"

    async def test_concurrent_errors_do_not_bleed_state(self, async_client):
        """Failed requests mixed with successful ones return independent status codes."""
        from fastapi import HTTPException

        call_n = 0

        async def mock_initiate(db, user, data):
            nonlocal call_n
            call_n += 1
            if call_n % 2 == 0:
                raise HTTPException(status_code=404, detail="not found")
            return _make_initiate_response()

        payload = {
            "filename": "test.bin",
            "total_size_bytes": 5 * 1024 * 1024,
            "total_chunks": 1,
            "content_type": "application/octet-stream",
        }
        with patch("app.api.v1.endpoints.uploads.initiate_upload", side_effect=mock_initiate):
            tasks = [
                async_client.post("/api/v1/uploads/initiate", json=payload)
                for _ in range(6)
            ]
            responses = await asyncio.gather(*tasks)

        status_codes = [r.status_code for r in responses]
        assert 201 in status_codes
        assert 404 in status_codes
        # Errors must not affect the successful responses
        for resp in responses:
            assert resp.status_code in (201, 404)
            assert resp.headers.get("x-content-type-options") == "nosniff"
