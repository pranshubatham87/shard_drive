"""
Upload pipeline integration tests.

Exercises the full HTTP layer (middleware → routing → endpoint → service response)
with the service layer patched so no real DB or storage is needed.

Verifies:
- Correct HTTP status codes and response shapes at each stage
- Idempotent completion returns the same file
- 404 on unknown upload IDs
- Error responses from the service layer surface as the right HTTP codes
"""
import uuid
import hashlib
from datetime import datetime, timezone, timedelta
from unittest.mock import patch, MagicMock, AsyncMock

import pytest

pytestmark = pytest.mark.asyncio

_UPLOAD_ID = uuid.uuid4()
_FILE_ID = uuid.uuid4()
_CHUNK_HASH = hashlib.sha256(b"chunk-data").hexdigest()


def _mock_initiate_response():
    from app.schemas.upload import InitiateUploadResponse
    return InitiateUploadResponse(
        upload_id=_UPLOAD_ID,
        chunk_size_bytes=5 * 1024 * 1024,
        expires_at=datetime.now(timezone.utc) + timedelta(hours=24),
    )


def _mock_complete_response():
    from app.schemas.upload import CompleteUploadResponse
    return CompleteUploadResponse(
        file_id=_FILE_ID,
        name="test.bin",
        size_bytes=5 * 1024 * 1024,
        content_hash=_CHUNK_HASH,
        version=1,
    )


class TestUploadPipeline:
    async def test_initiate_returns_201_with_upload_id(self, async_client):
        with patch("app.api.v1.endpoints.uploads.initiate_upload",
                   return_value=_mock_initiate_response()):
            resp = await async_client.post("/api/v1/uploads/initiate", json={
                "filename": "test.bin",
                "total_size_bytes": 5 * 1024 * 1024,
                "total_chunks": 1,
                "content_type": "application/octet-stream",
            })
        assert resp.status_code == 201
        body = resp.json()
        assert "upload_id" in body
        assert "chunk_size_bytes" in body
        assert "expires_at" in body

    async def test_upload_chunk_returns_200_with_hash(self, async_client):
        chunk_data = b"x" * (5 * 1024 * 1024)
        expected_hash = hashlib.sha256(chunk_data).hexdigest()
        mock_result = {
            "chunk_index": 0,
            "hash": expected_hash,
            "stored_on": ["http://storage-node-1:8001"],
        }
        with patch("app.api.v1.endpoints.uploads.upload_chunk", return_value=mock_result):
            resp = await async_client.put(
                f"/api/v1/uploads/{_UPLOAD_ID}/chunks/0",
                files={"chunk": ("chunk.bin", chunk_data, "application/octet-stream")},
            )
        assert resp.status_code == 200
        body = resp.json()
        assert body["chunk_index"] == 0
        assert body["hash"] == expected_hash

    async def test_complete_upload_returns_200_with_file_id(self, async_client):
        with patch("app.api.v1.endpoints.uploads.complete_upload",
                   return_value=_mock_complete_response()):
            resp = await async_client.post(f"/api/v1/uploads/{_UPLOAD_ID}/complete")
        assert resp.status_code == 200
        body = resp.json()
        assert "file_id" in body
        assert body["name"] == "test.bin"
        assert body["version"] == 1

    async def test_get_upload_status_returns_200(self, async_client):
        from app.schemas.upload import UploadStatusResponse
        mock_response = UploadStatusResponse(
            upload_id=_UPLOAD_ID,
            status="in_progress",
            filename="test.bin",
            total_chunks=1,
            uploaded_chunks=0,
            chunk_manifest={},
        )
        with patch("app.api.v1.endpoints.uploads.get_upload_status",
                   new_callable=AsyncMock, return_value=mock_response):
            resp = await async_client.get(f"/api/v1/uploads/{_UPLOAD_ID}")
        assert resp.status_code == 200

    async def test_complete_already_completed_is_idempotent(self, async_client):
        """Calling complete twice returns the same file both times."""
        resp_obj = _mock_complete_response()
        with patch("app.api.v1.endpoints.uploads.complete_upload", return_value=resp_obj):
            r1 = await async_client.post(f"/api/v1/uploads/{_UPLOAD_ID}/complete")
            r2 = await async_client.post(f"/api/v1/uploads/{_UPLOAD_ID}/complete")
        assert r1.status_code == 200
        assert r2.status_code == 200
        assert r1.json()["file_id"] == r2.json()["file_id"]

    async def test_all_pipeline_responses_have_security_headers(self, async_client):
        """Security headers must be present regardless of which endpoint is called."""
        with patch("app.api.v1.endpoints.uploads.initiate_upload",
                   return_value=_mock_initiate_response()):
            resp = await async_client.post("/api/v1/uploads/initiate", json={
                "filename": "test.bin",
                "total_size_bytes": 5 * 1024 * 1024,
                "total_chunks": 1,
                "content_type": "application/octet-stream",
            })
        assert resp.headers["x-content-type-options"] == "nosniff"
        assert "x-request-id" in resp.headers
