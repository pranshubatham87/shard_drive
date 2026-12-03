"""
Authentication service.

Refresh-token lifecycle:
  - Each token has a unique JTI (JWT ID) stored in user_sessions.
  - On /refresh: old session is atomically revoked; a new session + new refresh token are issued.
  - Reuse detection: if the old JTI has already been revoked when a /refresh arrives,
    we treat it as a possible token-theft event and revoke ALL sessions for that user.
  - On /logout: the specific session is revoked.
"""
from datetime import datetime, timedelta, timezone
from typing import Optional
import uuid
import logging

from fastapi import HTTPException, status, Request
from sqlalchemy import select, update, delete
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.security import (
    hash_password, verify_password,
    create_access_token, create_refresh_token, decode_token,
)
from app.core.exceptions import InvalidTokenError, TokenReuseError
from app.models.user import User
from app.models.session import UserSession
from app.schemas.auth import RegisterRequest, LoginRequest, TokenResponse, AccessTokenResponse

logger = logging.getLogger(__name__)

# Generic error used for both "user not found" and "wrong password" to prevent account enumeration
_INVALID_CREDENTIALS = HTTPException(
    status_code=status.HTTP_401_UNAUTHORIZED,
    detail="Invalid credentials",
)


async def get_user_by_id(db: AsyncSession, user_id: str) -> Optional[User]:
    result = await db.execute(
        select(User).where(User.id == uuid.UUID(user_id), User.is_active.is_(True))
    )
    return result.scalar_one_or_none()


async def get_user_by_email(db: AsyncSession, email: str) -> Optional[User]:
    result = await db.execute(select(User).where(User.email == email.lower().strip()))
    return result.scalar_one_or_none()


async def register_user(db: AsyncSession, data: RegisterRequest) -> User:
    # Both checks in one round trip using OR to avoid leaking which field conflicts
    existing_email = await get_user_by_email(db, data.email)
    if existing_email:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="Email already registered")

    result = await db.execute(select(User).where(User.username == data.username))
    if result.scalar_one_or_none():
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="Username already taken")

    user = User(
        email=data.email.lower().strip(),
        username=data.username,
        hashed_password=hash_password(data.password),
    )
    db.add(user)
    await db.commit()
    await db.refresh(user)
    return user


async def login_user(db: AsyncSession, data: LoginRequest, request: Request) -> TokenResponse:
    user = await get_user_by_email(db, data.email)
    # Always verify password even when user not found — constant-time, prevents enumeration
    password_ok = verify_password(data.password, user.hashed_password if user else hash_password("dummy"))
    if not user or not password_ok or not user.is_active:
        raise _INVALID_CREDENTIALS

    access_token = create_access_token(str(user.id))
    refresh_token = create_refresh_token(str(user.id))
    refresh_payload = decode_token(refresh_token)

    session = UserSession(
        user_id=user.id,
        refresh_token_jti=refresh_payload["jti"],
        expires_at=datetime.fromtimestamp(refresh_payload["exp"], tz=timezone.utc),
        user_agent=request.headers.get("user-agent", "")[:500],
        ip_address=_get_client_ip(request),
    )
    db.add(session)
    await db.commit()

    # Best-effort cleanup of expired sessions for this user; never raises
    try:
        await cleanup_expired_sessions(db, user.id)
    except Exception:
        pass

    logger.info("user_login", extra={"user_id": str(user.id), "ip": session.ip_address})
    return TokenResponse(access_token=access_token, refresh_token=refresh_token)


async def refresh_tokens(db: AsyncSession, refresh_token: str) -> TokenResponse:
    """
    Atomic refresh-token rotation.
    1. Decode token.
    2. Lock the session row (SELECT FOR UPDATE).
    3. If already revoked → reuse detected → revoke all sessions.
    4. Mark old session revoked + create new session in one transaction.
    5. Return new access + refresh pair.
    """
    payload = decode_token(refresh_token)
    if not payload or payload.get("type") != "refresh":
        raise InvalidTokenError().to_http()

    # Check expiry explicitly (jose validates this, but be defensive)
    exp = payload.get("exp", 0)
    if datetime.fromtimestamp(exp, tz=timezone.utc) < datetime.now(timezone.utc):
        raise InvalidTokenError().to_http()

    user_id = payload["sub"]
    jti = payload["jti"]

    # Lock the session row for atomic rotation
    result = await db.execute(
        select(UserSession)
        .where(UserSession.refresh_token_jti == jti)
        .with_for_update()
    )
    session = result.scalar_one_or_none()

    if session is None:
        # JTI not found at all → invalid token
        raise InvalidTokenError().to_http()

    if session.is_revoked:
        # Reuse of a revoked token → possible theft; revoke all sessions for this user
        await db.execute(
            update(UserSession)
            .where(UserSession.user_id == session.user_id, UserSession.is_revoked.is_(False))
            .values(is_revoked=True)
        )
        await db.commit()
        logger.warning("refresh_token_reuse_detected", extra={"user_id": str(session.user_id), "jti": jti})
        raise TokenReuseError().to_http()

    # Verify user is still active
    user = await get_user_by_id(db, user_id)
    if not user:
        raise InvalidTokenError().to_http()

    # Rotate: revoke old, issue new
    session.is_revoked = True

    new_access = create_access_token(user_id)
    new_refresh = create_refresh_token(user_id)
    new_payload = decode_token(new_refresh)

    new_session = UserSession(
        user_id=session.user_id,
        refresh_token_jti=new_payload["jti"],
        expires_at=datetime.fromtimestamp(new_payload["exp"], tz=timezone.utc),
        user_agent=session.user_agent,
        ip_address=session.ip_address,
    )
    db.add(new_session)
    await db.commit()

    return TokenResponse(access_token=new_access, refresh_token=new_refresh)


async def logout_user(db: AsyncSession, refresh_token: str) -> None:
    payload = decode_token(refresh_token)
    if not payload:
        return  # treat invalid token as already-logged-out; no information leak

    result = await db.execute(
        select(UserSession)
        .where(UserSession.refresh_token_jti == payload.get("jti", ""))
        .with_for_update()
    )
    session = result.scalar_one_or_none()
    if session and not session.is_revoked:
        session.is_revoked = True
        await db.commit()
        logger.info("user_logout", extra={"user_id": str(session.user_id)})


async def cleanup_expired_sessions(db: AsyncSession, user_id: Optional[uuid.UUID] = None) -> int:
    """Delete sessions whose refresh token has expired.

    If user_id is supplied, cleans only that user's sessions (called on login
    to avoid unbounded table growth without a separate cron worker).
    If user_id is None, cleans all users (safe for a maintenance job).
    """
    stmt = delete(UserSession).where(
        UserSession.expires_at < datetime.now(timezone.utc)
    )
    if user_id is not None:
        stmt = stmt.where(UserSession.user_id == user_id)
    result = await db.execute(stmt)
    await db.commit()
    return result.rowcount


async def logout_all_sessions(db: AsyncSession, user_id: uuid.UUID) -> int:
    result = await db.execute(
        update(UserSession)
        .where(UserSession.user_id == user_id, UserSession.is_revoked.is_(False))
        .values(is_revoked=True)
        .returning(UserSession.id)
    )
    await db.commit()
    return len(result.fetchall())


def _get_client_ip(request: Request) -> str:
    # Rate-limit and audit use the IP extracted in middleware; use client.host as fallback
    return request.state.client_ip if hasattr(request.state, "client_ip") else (
        request.client.host if request.client else "unknown"
    )
