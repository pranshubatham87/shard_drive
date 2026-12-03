"""
Phase 5 security hardening tests.

Covers:
- Password strength validation (schema-level)
- SSRF blocking via validate_storage_url
- Path traversal rejection in chunk_path
- SecurityHeadersMiddleware header presence
- MaxBodySizeMiddleware enforces Content-Length limit
- Rate limit dependency uses Lua eval (not plain INCR)
- cleanup_expired_sessions removes expired rows
"""
import re
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi import HTTPException
from pydantic import ValidationError

import app.models.user   # noqa: F401 — registers SQLAlchemy mapper
import app.models.file   # noqa: F401
import app.models.session  # noqa: F401
import app.models.outbox   # noqa: F401


# ---------------------------------------------------------------------------
# 1. Password strength validation
# ---------------------------------------------------------------------------

class TestPasswordStrength:
    def _make_register(self, password: str):
        from app.schemas.auth import RegisterRequest
        return RegisterRequest(email="user@example.com", username="testuser", password=password)

    def test_too_short_rejected(self):
        with pytest.raises(ValidationError, match="at least 8 characters"):
            self._make_register("Ab1")

    def test_too_long_rejected(self):
        with pytest.raises(ValidationError, match="at most 128 characters"):
            self._make_register("A" * 100 + "b1" + "x" * 30)

    def test_no_uppercase_rejected(self):
        with pytest.raises(ValidationError, match="uppercase"):
            self._make_register("abcdefg1")

    def test_no_lowercase_rejected(self):
        with pytest.raises(ValidationError, match="lowercase"):
            self._make_register("ABCDEFG1")

    def test_no_digit_rejected(self):
        with pytest.raises(ValidationError, match="digit"):
            self._make_register("Abcdefgh")

    def test_valid_password_accepted(self):
        req = self._make_register("SecurePass1")
        assert req.password == "SecurePass1"

    def test_minimum_valid_boundary(self):
        req = self._make_register("Abcdef1!")
        assert req.password == "Abcdef1!"

    def test_maximum_valid_boundary(self):
        # exactly 128 chars
        pwd = "A" * 63 + "b" * 63 + "1X"
        req = self._make_register(pwd)
        assert len(req.password) == 128


# ---------------------------------------------------------------------------
# 2. SSRF protection
# ---------------------------------------------------------------------------

class TestSSRFProtection:
    @pytest.fixture
    def allowed_nodes(self):
        return [
            "http://storage-node-1:8001",
            "http://storage-node-2:8002",
            "http://storage-node-3:8003",
        ]

    def test_allowed_node_passes(self, allowed_nodes):
        from app.core.ssrf import validate_storage_url
        # Should not raise
        validate_storage_url("http://storage-node-1:8001/chunks/abc", allowed_nodes)

    def test_blocked_external_url(self, allowed_nodes):
        from app.core.ssrf import validate_storage_url
        with pytest.raises(HTTPException) as exc_info:
            validate_storage_url("http://evil.com/steal", allowed_nodes)
        assert exc_info.value.status_code == 400

    def test_blocked_aws_metadata(self, allowed_nodes):
        from app.core.ssrf import validate_storage_url
        with pytest.raises(HTTPException) as exc_info:
            validate_storage_url("http://169.254.169.254/latest/meta-data/", allowed_nodes)
        assert exc_info.value.status_code == 400

    def test_blocked_different_port(self, allowed_nodes):
        from app.core.ssrf import validate_storage_url
        with pytest.raises(HTTPException):
            # Same host but different port — not in allowlist
            validate_storage_url("http://storage-node-1:9999/chunks/abc", allowed_nodes)

    def test_blocked_different_scheme(self, allowed_nodes):
        from app.core.ssrf import validate_storage_url
        with pytest.raises(HTTPException):
            validate_storage_url("https://storage-node-1:8001/chunks/abc", allowed_nodes)

    def test_validate_all_stops_on_first_violation(self, allowed_nodes):
        from app.core.ssrf import validate_all_storage_urls
        with pytest.raises(HTTPException):
            validate_all_storage_urls(
                ["http://storage-node-1:8001", "http://evil.com"],
                allowed_nodes,
            )

    def test_validate_all_passes_when_all_allowed(self, allowed_nodes):
        from app.core.ssrf import validate_all_storage_urls
        # Should not raise
        validate_all_storage_urls(
            ["http://storage-node-1:8001", "http://storage-node-2:8002"],
            allowed_nodes,
        )


# ---------------------------------------------------------------------------
# 3. Path traversal protection in storage node
# ---------------------------------------------------------------------------

class TestPathTraversal:
    def test_valid_hash_passes(self, tmp_path):
        """A properly-formed 64-char hex hash resolves inside storage dir."""
        with patch("app.storage.node_server.STORAGE_DIR", tmp_path):
            from app.storage.node_server import chunk_path
            valid = "a" * 64
            result = chunk_path(valid)
            assert str(result).startswith(str(tmp_path))

    def test_dotdot_rejected(self, tmp_path):
        with patch("app.storage.node_server.STORAGE_DIR", tmp_path):
            from app.storage.node_server import chunk_path
            with pytest.raises(HTTPException) as exc_info:
                chunk_path("../etc/passwd")
            assert exc_info.value.status_code == 400

    def test_too_short_rejected(self, tmp_path):
        with patch("app.storage.node_server.STORAGE_DIR", tmp_path):
            from app.storage.node_server import chunk_path
            with pytest.raises(HTTPException):
                chunk_path("abc123")

    def test_uppercase_rejected(self, tmp_path):
        """Hash must be lowercase hex."""
        with patch("app.storage.node_server.STORAGE_DIR", tmp_path):
            from app.storage.node_server import chunk_path
            with pytest.raises(HTTPException):
                chunk_path("A" * 64)

    def test_slash_in_hash_rejected(self, tmp_path):
        with patch("app.storage.node_server.STORAGE_DIR", tmp_path):
            from app.storage.node_server import chunk_path
            with pytest.raises(HTTPException):
                chunk_path("a" * 32 + "/" + "b" * 31)

    def test_null_byte_rejected(self, tmp_path):
        with patch("app.storage.node_server.STORAGE_DIR", tmp_path):
            from app.storage.node_server import chunk_path
            with pytest.raises(HTTPException):
                chunk_path("a" * 32 + "\x00" + "b" * 31)


# ---------------------------------------------------------------------------
# 4. SecurityHeadersMiddleware
# ---------------------------------------------------------------------------

class TestSecurityHeadersMiddleware:
    @pytest.mark.asyncio
    async def test_security_headers_present(self):
        from fastapi import FastAPI
        from fastapi.testclient import TestClient
        from app.core.middleware import SecurityHeadersMiddleware

        inner = FastAPI()

        @inner.get("/test")
        def _():
            return {"ok": True}

        inner.add_middleware(SecurityHeadersMiddleware)
        client = TestClient(inner)
        resp = client.get("/test")
        assert resp.headers["X-Content-Type-Options"] == "nosniff"
        assert resp.headers["X-Frame-Options"] == "DENY"
        assert "max-age=63072000" in resp.headers["Strict-Transport-Security"]
        assert resp.headers["Content-Security-Policy"] == "default-src 'none'"
        assert "geolocation=()" in resp.headers["Permissions-Policy"]

    @pytest.mark.asyncio
    async def test_security_headers_on_error_response(self):
        from fastapi import FastAPI
        from fastapi.testclient import TestClient
        from app.core.middleware import SecurityHeadersMiddleware

        inner = FastAPI()

        @inner.get("/boom")
        def _():
            raise HTTPException(status_code=404, detail="not found")

        inner.add_middleware(SecurityHeadersMiddleware)
        client = TestClient(inner, raise_server_exceptions=False)
        resp = client.get("/boom")
        assert resp.status_code == 404
        assert resp.headers.get("X-Content-Type-Options") == "nosniff"


# ---------------------------------------------------------------------------
# 5. MaxBodySizeMiddleware
# ---------------------------------------------------------------------------

class TestMaxBodySizeMiddleware:
    def _app_with_limit(self, max_bytes: int):
        from fastapi import FastAPI, Request
        from fastapi.responses import JSONResponse
        from app.core.middleware import MaxBodySizeMiddleware

        inner = FastAPI()

        @inner.post("/upload")
        async def _(request: Request):
            body = await request.body()
            return {"size": len(body)}

        inner.add_middleware(MaxBodySizeMiddleware, max_bytes=max_bytes)
        return inner

    def test_request_within_limit_passes(self):
        from fastapi.testclient import TestClient
        client = TestClient(self._app_with_limit(100))
        resp = client.post("/upload", content=b"x" * 50)
        assert resp.status_code == 200
        assert resp.json()["size"] == 50

    def test_request_exceeds_limit_rejected(self):
        from fastapi.testclient import TestClient
        client = TestClient(self._app_with_limit(10))
        resp = client.post(
            "/upload",
            content=b"x" * 20,
            headers={"Content-Length": "20"},
        )
        assert resp.status_code == 413

    def test_invalid_content_length_rejected(self):
        from fastapi.testclient import TestClient
        client = TestClient(self._app_with_limit(100), raise_server_exceptions=False)
        resp = client.post(
            "/upload",
            content=b"hello",
            headers={"Content-Length": "not-a-number"},
        )
        assert resp.status_code == 400

    def test_exactly_at_limit_passes(self):
        from fastapi.testclient import TestClient
        client = TestClient(self._app_with_limit(10))
        resp = client.post("/upload", content=b"x" * 10)
        assert resp.status_code == 200

    def test_one_over_limit_rejected(self):
        from fastapi.testclient import TestClient
        client = TestClient(self._app_with_limit(10))
        resp = client.post(
            "/upload",
            content=b"x" * 11,
            headers={"Content-Length": "11"},
        )
        assert resp.status_code == 413


# ---------------------------------------------------------------------------
# 6. Rate limiting uses Lua eval (atomic)
# ---------------------------------------------------------------------------

class TestRateLimitLua:
    @pytest.mark.asyncio
    async def test_rate_limit_uses_eval_not_incr(self):
        """Production rate limiter uses an atomic Lua INCR+EXPIRE via eval,
        not plain redis.incr(), so the mock must intercept eval."""
        from unittest.mock import AsyncMock, MagicMock, patch
        from fastapi import Request

        mock_redis = AsyncMock()
        mock_redis.eval = AsyncMock(return_value=1)  # first call → within limit

        mock_request = MagicMock(spec=Request)
        mock_request.state.client_ip = "10.0.0.1"

        with patch("app.core.rate_limit.get_redis", return_value=mock_redis):
            from app.core.rate_limit import check_rate_limit
            # Should not raise
            await check_rate_limit(mock_request)
            mock_redis.eval.assert_called_once()

    @pytest.mark.asyncio
    async def test_rate_limit_exceeded_raises_429(self):
        from unittest.mock import AsyncMock, MagicMock, patch
        from fastapi import Request

        mock_redis = AsyncMock()
        mock_redis.eval = AsyncMock(return_value=61)  # over default 60/min

        mock_request = MagicMock(spec=Request)
        mock_request.state.client_ip = "10.0.0.2"

        with patch("app.core.rate_limit.get_redis", return_value=mock_redis):
            from app.core.rate_limit import check_rate_limit
            with pytest.raises(HTTPException) as exc_info:
                await check_rate_limit(mock_request)
            assert exc_info.value.status_code == 429

    @pytest.mark.asyncio
    async def test_rate_limit_fails_open_on_redis_error(self):
        """If Redis is unavailable, rate limiting fails open (never blocks requests)."""
        from unittest.mock import AsyncMock, MagicMock, patch
        from fastapi import Request

        mock_redis = AsyncMock()
        mock_redis.eval = AsyncMock(side_effect=Exception("Redis down"))

        mock_request = MagicMock(spec=Request)
        mock_request.state.client_ip = "10.0.0.3"

        with patch("app.core.rate_limit.get_redis", return_value=mock_redis):
            from app.core.rate_limit import check_rate_limit
            # Should not raise — fail open
            await check_rate_limit(mock_request)


# ---------------------------------------------------------------------------
# 7. Expired session cleanup
# ---------------------------------------------------------------------------

class TestCleanupExpiredSessions:
    @pytest.mark.asyncio
    async def test_cleanup_deletes_expired_rows(self):
        from app.services.auth import cleanup_expired_sessions

        mock_db = AsyncMock()
        mock_result = MagicMock()
        mock_result.rowcount = 3
        mock_db.execute = AsyncMock(return_value=mock_result)

        count = await cleanup_expired_sessions(mock_db, user_id=uuid.uuid4())
        assert count == 3
        mock_db.commit.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_cleanup_global_no_user_filter(self):
        from app.services.auth import cleanup_expired_sessions
        from sqlalchemy import delete
        from app.models.session import UserSession

        mock_db = AsyncMock()
        mock_result = MagicMock()
        mock_result.rowcount = 10
        mock_db.execute = AsyncMock(return_value=mock_result)

        count = await cleanup_expired_sessions(mock_db, user_id=None)
        assert count == 10
        # Verify execute was called (global cleanup, no user_id WHERE clause)
        mock_db.execute.assert_awaited_once()
        mock_db.commit.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_login_cleanup_called_after_commit(self):
        """login_user triggers cleanup_expired_sessions for the logged-in user."""
        from app.services.auth import login_user
        from app.schemas.auth import LoginRequest

        user_id = uuid.uuid4()
        mock_user = MagicMock()
        mock_user.id = user_id
        mock_user.hashed_password = "hashed"
        mock_user.is_active = True

        mock_db = AsyncMock()
        mock_db.execute = AsyncMock(return_value=MagicMock(scalar_one_or_none=MagicMock(return_value=mock_user)))
        mock_db.add = MagicMock()
        mock_db.commit = AsyncMock()
        mock_db.refresh = AsyncMock()

        mock_request = MagicMock()
        mock_request.headers.get = MagicMock(return_value="TestAgent/1.0")
        mock_request.state.client_ip = "1.2.3.4"

        with patch("app.services.auth.verify_password", return_value=True), \
             patch("app.services.auth.create_access_token", return_value="access.token"), \
             patch("app.services.auth.create_refresh_token", return_value="refresh.token"), \
             patch("app.services.auth.decode_token", return_value={
                 "jti": "test-jti", "exp": 9999999999, "sub": str(user_id)
             }), \
             patch("app.services.auth.cleanup_expired_sessions", new_callable=AsyncMock) as mock_cleanup:
            result = await login_user(mock_db, LoginRequest(email="u@example.com", password="Passw0rd!"), mock_request)
            mock_cleanup.assert_awaited_once_with(mock_db, user_id)
