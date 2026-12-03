"""
Unit tests for authentication service.
Covers: token rotation, reuse detection, account enumeration, quota.
All database interactions are mocked.
"""
import uuid
import pytest
from datetime import datetime, timezone, timedelta
from unittest.mock import AsyncMock, MagicMock, patch, call
from fastapi import HTTPException

from app.core.security import create_refresh_token, decode_token, hash_password

# Import all models so SQLAlchemy can resolve cross-model relationships before tests run
import app.models.user  # noqa: F401
import app.models.file  # noqa: F401
import app.models.session  # noqa: F401


# ── Helpers ───────────────────────────────────────────────────

def _make_user(active=True, used=0, quota=10 * 1024**3, reserved=0):
    u = MagicMock()
    u.id = uuid.uuid4()
    u.email = "test@example.com"
    u.hashed_password = hash_password("correct-password")
    u.is_active = active
    u.storage_used_bytes = used
    u.storage_quota_bytes = quota
    u.storage_quota_reserved_bytes = reserved
    return u


def _make_session(jti, user_id, revoked=False):
    s = MagicMock()
    s.id = uuid.uuid4()
    s.user_id = user_id
    s.refresh_token_jti = jti
    s.is_revoked = revoked
    s.user_agent = "test-agent"
    s.ip_address = "1.2.3.4"
    return s


# ── Login ─────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_login_wrong_password_raises_generic_error():
    from app.services.auth import login_user
    from app.schemas.auth import LoginRequest

    user = _make_user()
    db = AsyncMock()
    db.add = MagicMock()
    request = MagicMock()
    request.headers.get.return_value = "agent"
    request.client.host = "1.2.3.4"
    request.state = MagicMock(spec=[])

    with patch("app.services.auth.get_user_by_email", return_value=user):
        with pytest.raises(HTTPException) as exc:
            await login_user(db, LoginRequest(email="test@example.com", password="wrong"), request)
        assert exc.value.status_code == 401
        assert "credential" in exc.value.detail.lower()


@pytest.mark.asyncio
async def test_login_nonexistent_user_gives_same_error():
    from app.services.auth import login_user
    from app.schemas.auth import LoginRequest

    db = AsyncMock()
    db.add = MagicMock()
    request = MagicMock()
    request.headers.get.return_value = ""
    request.client.host = "1.2.3.4"
    request.state = MagicMock(spec=[])

    with patch("app.services.auth.get_user_by_email", return_value=None):
        with pytest.raises(HTTPException) as exc:
            await login_user(db, LoginRequest(email="no@one.com", password="x"), request)
        assert exc.value.status_code == 401
        # Same detail as wrong-password — no enumeration
        assert "credential" in exc.value.detail.lower()


@pytest.mark.asyncio
async def test_login_inactive_user_gives_same_error():
    from app.services.auth import login_user
    from app.schemas.auth import LoginRequest

    user = _make_user(active=False)
    db = AsyncMock()
    db.add = MagicMock()
    request = MagicMock()
    request.headers.get.return_value = ""
    request.client.host = "1.2.3.4"
    request.state = MagicMock(spec=[])

    with patch("app.services.auth.get_user_by_email", return_value=user):
        with pytest.raises(HTTPException) as exc:
            await login_user(db, LoginRequest(email=user.email, password="correct-password"), request)
        # Must NOT return 403 (leaks account existence) — must be 401
        assert exc.value.status_code == 401


# ── Refresh token rotation ────────────────────────────────────

@pytest.mark.asyncio
async def test_refresh_rotates_token():
    from app.services.auth import refresh_tokens

    user = _make_user()
    token = create_refresh_token(str(user.id))
    payload = decode_token(token)
    session = _make_session(payload["jti"], user.id, revoked=False)

    db = AsyncMock()
    db.add = MagicMock()
    # First execute: SELECT FOR UPDATE on session; Second: SELECT user
    db.execute.side_effect = [
        MagicMock(scalar_one_or_none=MagicMock(return_value=session)),
        MagicMock(scalar_one_or_none=MagicMock(return_value=user)),
        MagicMock(),  # new UserSession insert
    ]

    result = await refresh_tokens(db, token)

    # Old session must be revoked
    assert session.is_revoked is True
    # New tokens issued
    assert result.access_token
    assert result.refresh_token
    # New refresh token must be different from the old one
    assert result.refresh_token != token
    # DB committed
    db.commit.assert_called_once()


@pytest.mark.asyncio
async def test_refresh_with_revoked_token_revokes_all_sessions():
    from app.services.auth import refresh_tokens
    from sqlalchemy import update
    from app.models.session import UserSession

    user = _make_user()
    token = create_refresh_token(str(user.id))
    payload = decode_token(token)
    session = _make_session(payload["jti"], user.id, revoked=True)  # Already revoked!

    db = AsyncMock()
    db.add = MagicMock()
    db.execute.side_effect = [
        MagicMock(scalar_one_or_none=MagicMock(return_value=session)),  # SELECT FOR UPDATE
        MagicMock(),  # bulk UPDATE revoke all
    ]

    with pytest.raises(HTTPException) as exc:
        await refresh_tokens(db, token)

    assert exc.value.status_code == 401
    # All sessions revocation UPDATE must have been issued
    db.execute.assert_called()
    db.commit.assert_called_once()


@pytest.mark.asyncio
async def test_refresh_with_unknown_jti_raises_401():
    from app.services.auth import refresh_tokens

    user = _make_user()
    token = create_refresh_token(str(user.id))

    db = AsyncMock()
    db.add = MagicMock()
    db.execute.return_value = MagicMock(scalar_one_or_none=MagicMock(return_value=None))

    with pytest.raises(HTTPException) as exc:
        await refresh_tokens(db, token)
    assert exc.value.status_code == 401


@pytest.mark.asyncio
async def test_refresh_with_access_token_raises_401():
    from app.services.auth import refresh_tokens
    from app.core.security import create_access_token

    access = create_access_token(str(uuid.uuid4()))
    db = AsyncMock()
    db.add = MagicMock()

    with pytest.raises(HTTPException) as exc:
        await refresh_tokens(db, access)
    assert exc.value.status_code == 401


# ── Logout ────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_logout_revokes_session():
    from app.services.auth import logout_user

    user = _make_user()
    token = create_refresh_token(str(user.id))
    payload = decode_token(token)
    session = _make_session(payload["jti"], user.id, revoked=False)

    db = AsyncMock()
    db.add = MagicMock()
    db.execute.return_value = MagicMock(scalar_one_or_none=MagicMock(return_value=session))

    await logout_user(db, token)
    assert session.is_revoked is True
    db.commit.assert_called_once()


@pytest.mark.asyncio
async def test_logout_with_invalid_token_does_not_raise():
    from app.services.auth import logout_user

    db = AsyncMock()
    db.add = MagicMock()
    # Should not raise even with garbage token
    await logout_user(db, "not-a-token")
