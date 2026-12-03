"""
Failure injection tests.

Verifies that the API degrades gracefully when downstream services are
unavailable or return errors:

- Storage node unavailable → 503
- Quota exceeded → 413
- Upload expired → 410
- DB / internal error → 500 with generic message (no internal details leaked)
- Rate limit exceeded → 429
- Malformed JSON → 422
- Missing required fields → 422

None of these tests require a real database or storage layer.
"""
import uuid
from unittest.mock import patch, AsyncMock

import pytest
from fastapi import HTTPException

pytestmark = pytest.mark.asyncio


class TestServiceLayerErrors:
    async def test_storage_unavailable_returns_503(self, async_client):
        with patch("app.api.v1.endpoints.uploads.upload_chunk",
                   side_effect=HTTPException(status_code=503, detail="Storage unavailable")):
            resp = await async_client.put(
                f"/api/v1/uploads/{uuid.uuid4()}/chunks/0",
                files={"chunk": ("c.bin", b"data", "application/octet-stream")},
            )
        assert resp.status_code == 503

    async def test_quota_exceeded_returns_413(self, async_client):
        with patch("app.api.v1.endpoints.uploads.initiate_upload",
                   side_effect=HTTPException(status_code=413, detail="Quota exceeded")):
            resp = await async_client.post("/api/v1/uploads/initiate", json={
                "filename": "big.bin",
                "total_size_bytes": 5 * 1024 * 1024,
                "total_chunks": 1,
                "content_type": "application/octet-stream",
            })
        assert resp.status_code == 413

    async def test_upload_not_found_returns_404(self, async_client):
        with patch("app.api.v1.endpoints.uploads.get_upload_status",
                   side_effect=HTTPException(status_code=404, detail="Upload not found")):
            resp = await async_client.get(f"/api/v1/uploads/{uuid.uuid4()}")
        assert resp.status_code == 404

    async def test_upload_expired_returns_410(self, async_client):
        with patch("app.api.v1.endpoints.uploads.upload_chunk",
                   side_effect=HTTPException(status_code=410, detail="Upload expired")):
            resp = await async_client.put(
                f"/api/v1/uploads/{uuid.uuid4()}/chunks/0",
                files={"chunk": ("c.bin", b"data", "application/octet-stream")},
            )
        assert resp.status_code == 410

    async def test_internal_error_returns_500_without_leaking_details(self, app_with_overrides):
        """Unhandled exceptions must return 500 with a generic message only.

        Uses raise_server_exceptions=False so Starlette's ServerErrorMiddleware re-raise
        (which propagates through httpx's ASGI transport by default) is suppressed and
        we receive the actual 500 response body instead.
        """
        from httpx import AsyncClient, ASGITransport
        async with AsyncClient(
            transport=ASGITransport(app=app_with_overrides, raise_app_exceptions=False),
            base_url="http://test",
        ) as client:
            with patch("app.api.v1.endpoints.uploads.initiate_upload",
                       side_effect=RuntimeError("secret internal error message")):
                resp = await client.post("/api/v1/uploads/initiate", json={
                    "filename": "test.bin",
                    "total_size_bytes": 5 * 1024 * 1024,
                    "total_chunks": 1,
                    "content_type": "application/octet-stream",
                })
        assert resp.status_code == 500
        body = resp.json()
        # Internal details must not be exposed
        assert "secret" not in body.get("detail", "").lower()
        assert "runtime" not in body.get("detail", "").lower()


class TestInputValidationErrors:
    async def test_malformed_json_returns_422(self, async_client):
        resp = await async_client.post(
            "/api/v1/uploads/initiate",
            content=b"not json at all",
            headers={"Content-Type": "application/json"},
        )
        assert resp.status_code == 422

    async def test_missing_filename_returns_422(self, async_client):
        resp = await async_client.post("/api/v1/uploads/initiate", json={
            "total_size_bytes": 1024,
            "total_chunks": 1,
        })
        assert resp.status_code == 422

    async def test_negative_chunk_index_returns_422(self, async_client):
        resp = await async_client.put(
            f"/api/v1/uploads/{uuid.uuid4()}/chunks/-1",
            files={"chunk": ("c.bin", b"data", "application/octet-stream")},
        )
        # FastAPI path validation returns 422; some Starlette versions return 400
        assert resp.status_code in (400, 422)

    async def test_non_uuid_upload_id_returns_422(self, async_client):
        resp = await async_client.get("/api/v1/uploads/not-a-valid-uuid")
        assert resp.status_code == 422


class TestRateLimit:
    async def test_rate_limit_exceeded_returns_429(self, async_client):
        """When the rate-limit dependency raises 429, the endpoint returns 429."""
        from app.core.rate_limit import check_rate_limit
        from app.main import app

        # Replace the no-op rate-limit override with one that raises
        app.dependency_overrides[check_rate_limit] = lambda: (_ for _ in ()).throw(
            HTTPException(status_code=429, detail="Rate limit exceeded")
        )
        try:
            resp = await async_client.post("/api/v1/uploads/initiate", json={
                "filename": "test.bin",
                "total_size_bytes": 5 * 1024 * 1024,
                "total_chunks": 1,
                "content_type": "application/octet-stream",
            })
            assert resp.status_code == 429
        finally:
            # Restore the no-op
            app.dependency_overrides[check_rate_limit] = lambda: None

    async def test_error_responses_still_have_security_headers(self, async_client):
        """Security headers must be present even on error responses."""
        with patch("app.api.v1.endpoints.uploads.initiate_upload",
                   side_effect=HTTPException(status_code=503, detail="down")):
            resp = await async_client.post("/api/v1/uploads/initiate", json={
                "filename": "f.bin",
                "total_size_bytes": 5 * 1024 * 1024,
                "total_chunks": 1,
                "content_type": "application/octet-stream",
            })
        assert resp.status_code == 503
        assert resp.headers.get("x-content-type-options") == "nosniff"
        assert "x-request-id" in resp.headers
