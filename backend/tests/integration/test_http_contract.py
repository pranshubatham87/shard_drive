"""
HTTP contract tests — run against the full FastAPI app with mocked DB and auth.

These tests verify that:
- All middleware is wired correctly (security headers, request ID, body size limit)
- Auth enforcement is in place on protected endpoints
- Schema validation rejects malformed input before it reaches the service layer
- Health endpoints are always available without auth
- Password strength validation fires at the HTTP layer

No real database or storage is needed.
"""
import uuid
import pytest


pytestmark = pytest.mark.asyncio


# ---------------------------------------------------------------------------
# Security headers — must appear on every response regardless of status code
# ---------------------------------------------------------------------------

class TestSecurityHeaders:
    async def test_200_response_has_security_headers(self, async_client):
        resp = await async_client.get("/health")
        assert resp.status_code == 200
        assert resp.headers["x-content-type-options"] == "nosniff"
        assert resp.headers["x-frame-options"] == "DENY"
        assert "max-age=63072000" in resp.headers["strict-transport-security"]
        assert resp.headers["content-security-policy"] == "default-src 'none'"
        assert "geolocation=()" in resp.headers["permissions-policy"]

    async def test_404_response_has_security_headers(self, async_client):
        resp = await async_client.get("/nonexistent-path")
        assert resp.status_code == 404
        assert resp.headers.get("x-content-type-options") == "nosniff"

    async def test_422_response_has_security_headers(self, async_client):
        resp = await async_client.post("/api/v1/auth/register", json={"bad": "data"})
        assert resp.status_code == 422
        assert resp.headers.get("x-content-type-options") == "nosniff"


# ---------------------------------------------------------------------------
# X-Request-ID — echoed on every response
# ---------------------------------------------------------------------------

class TestRequestID:
    async def test_generates_request_id_when_absent(self, async_client):
        resp = await async_client.get("/health")
        assert "x-request-id" in resp.headers
        rid = resp.headers["x-request-id"]
        assert len(rid) == 36  # UUID4 format

    async def test_propagates_caller_request_id(self, async_client):
        resp = await async_client.get("/health", headers={"X-Request-ID": "caller-trace-abc"})
        assert resp.headers["x-request-id"] == "caller-trace-abc"

    async def test_different_requests_get_unique_ids(self, async_client):
        ids = {(await async_client.get("/health")).headers["x-request-id"] for _ in range(5)}
        assert len(ids) == 5

    async def test_long_request_id_truncated(self, async_client):
        long_id = "z" * 300
        resp = await async_client.get("/health", headers={"X-Request-ID": long_id})
        assert len(resp.headers["x-request-id"]) == 128


# ---------------------------------------------------------------------------
# Body size limit — MaxBodySizeMiddleware
# ---------------------------------------------------------------------------

class TestBodySizeLimit:
    async def test_oversized_body_rejected_413(self, async_client):
        from app.core.config import settings
        oversized = b"x" * (settings.MAX_REQUEST_BODY_BYTES + 1)
        resp = await async_client.post(
            "/api/v1/uploads/initiate",
            content=oversized,
            headers={"Content-Length": str(len(oversized)), "Content-Type": "application/json"},
        )
        assert resp.status_code == 413

    async def test_body_within_limit_passes_to_next_handler(self, async_client):
        # A small valid-JSON body is not rejected by the size middleware
        resp = await async_client.post(
            "/api/v1/auth/register",
            json={"email": "a@b.com", "username": "u", "password": "Weak"},  # will 422 on schema
        )
        assert resp.status_code != 413  # size middleware didn't block it


# ---------------------------------------------------------------------------
# Health endpoints — always accessible without auth
# ---------------------------------------------------------------------------

class TestHealthEndpoints:
    async def test_health_200(self, async_client):
        resp = await async_client.get("/health")
        assert resp.status_code == 200
        assert resp.json()["status"] == "ok"

    async def test_liveness_200(self, async_client):
        resp = await async_client.get("/health/live")
        assert resp.status_code == 200
        assert resp.json()["status"] == "alive"


# ---------------------------------------------------------------------------
# Auth enforcement — protected endpoints require a Bearer token
# ---------------------------------------------------------------------------

class TestAuthEnforcement:
    async def _client_no_auth(self):
        """AsyncClient with rate-limit bypassed but auth enforcement intact."""
        from httpx import AsyncClient, ASGITransport
        from app.main import app
        from app.core.rate_limit import check_rate_limit
        app.dependency_overrides[check_rate_limit] = lambda: None
        client = AsyncClient(transport=ASGITransport(app=app), base_url="http://test")
        return client, app

    async def test_initiate_upload_without_token_is_rejected(self):
        """Without an Authorization header the HTTPBearer scheme rejects the request."""
        client, app = await self._client_no_auth()
        from app.core.rate_limit import check_rate_limit
        try:
            async with client:
                resp = await client.post("/api/v1/uploads/initiate", json={})
            assert resp.status_code in (401, 403)
        finally:
            app.dependency_overrides.pop(check_rate_limit, None)

    async def test_upload_chunk_without_token_is_rejected(self):
        client, app = await self._client_no_auth()
        from app.core.rate_limit import check_rate_limit
        try:
            async with client:
                resp = await client.put(f"/api/v1/uploads/{uuid.uuid4()}/chunks/0")
            assert resp.status_code in (401, 403)
        finally:
            app.dependency_overrides.pop(check_rate_limit, None)

    async def test_complete_upload_without_token_is_rejected(self):
        client, app = await self._client_no_auth()
        from app.core.rate_limit import check_rate_limit
        try:
            async with client:
                resp = await client.post(f"/api/v1/uploads/{uuid.uuid4()}/complete")
            assert resp.status_code in (401, 403)
        finally:
            app.dependency_overrides.pop(check_rate_limit, None)


# ---------------------------------------------------------------------------
# Password strength validation at HTTP layer
# ---------------------------------------------------------------------------

class TestPasswordStrengthHTTP:
    async def test_password_too_short_returns_422(self, async_client):
        resp = await async_client.post("/api/v1/auth/register", json={
            "email": "a@b.com", "username": "u1", "password": "Ab1"
        })
        assert resp.status_code == 422

    async def test_password_no_uppercase_returns_422(self, async_client):
        resp = await async_client.post("/api/v1/auth/register", json={
            "email": "a@b.com", "username": "u2", "password": "nouppercase1"
        })
        assert resp.status_code == 422

    async def test_password_no_digit_returns_422(self, async_client):
        resp = await async_client.post("/api/v1/auth/register", json={
            "email": "a@b.com", "username": "u3", "password": "NoDigitHere"
        })
        assert resp.status_code == 422

    async def test_valid_password_passes_schema(self, async_client):
        from unittest.mock import patch, AsyncMock, MagicMock
        import uuid as _uuid
        mock_user = MagicMock()
        mock_user.id = _uuid.uuid4()
        mock_user.email = "valid@example.com"
        mock_user.username = "validuser4"
        # register_user is async — must use AsyncMock so it can be awaited
        with patch("app.api.v1.endpoints.auth.register_user",
                   new_callable=AsyncMock, return_value=mock_user):
            resp = await async_client.post("/api/v1/auth/register", json={
                "email": "valid@example.com", "username": "validuser4", "password": "ValidPass1"
            })
        assert resp.status_code == 201


# ---------------------------------------------------------------------------
# Upload schema validation at HTTP layer
# ---------------------------------------------------------------------------

class TestUploadSchemaValidation:
    async def test_initiate_missing_fields_returns_422(self, async_client):
        resp = await async_client.post("/api/v1/uploads/initiate", json={})
        assert resp.status_code == 422

    async def test_initiate_negative_size_is_rejected(self, async_client):
        # Schema allows any int; service validates the value and raises 400
        resp = await async_client.post("/api/v1/uploads/initiate", json={
            "filename": "file.bin",
            "total_size_bytes": -1,
            "total_chunks": 1,
            "content_type": "application/octet-stream",
        })
        assert resp.status_code in (400, 422)

    async def test_initiate_invalid_upload_id_returns_422(self, async_client):
        resp = await async_client.get("/api/v1/uploads/not-a-uuid")
        assert resp.status_code == 422
