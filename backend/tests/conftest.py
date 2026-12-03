"""
Shared pytest fixtures for all test suites.

Note: ENABLE_TELEMETRY is set to false at import time so that importing
app.main does not activate the OpenTelemetry FastAPI instrumentor, which
has an incompatibility with include_router() in the installed package versions.

Provides:
- auth_token(user_id)   — valid JWT access token for a given user UUID
- mock_user()           — a minimal User-like object with predictable attrs
- async_client()        — AsyncClient wired to the FastAPI app with DB and
                          auth overridden so tests run without a real database
"""
import os
import uuid
from unittest.mock import AsyncMock, MagicMock

# Disable OTel instrumentation before any app import to avoid a version
# incompatibility between opentelemetry-instrumentation-fastapi and
# the installed FastAPI/Starlette when routes use include_router().
os.environ.setdefault("ENABLE_TELEMETRY", "false")

import pytest
from httpx import AsyncClient, ASGITransport

from app.core.security import create_access_token
from app.db.session import get_db
from app.core.dependencies import get_current_user
from app.core.rate_limit import check_rate_limit


def make_mock_user(user_id: uuid.UUID | None = None) -> MagicMock:
    """Return a MagicMock that quacks like a User model instance."""
    u = MagicMock()
    u.id = user_id or uuid.uuid4()
    u.email = "test@example.com"
    u.username = "testuser"
    u.is_active = True
    u.storage_quota_bytes = 10 * 1024 * 1024 * 1024  # 10 GB
    u.storage_used_bytes = 0
    u.storage_quota_reserved_bytes = 0
    return u


def make_access_token(user_id: uuid.UUID | None = None) -> str:
    uid = user_id or uuid.uuid4()
    return create_access_token(str(uid))


@pytest.fixture
def mock_user() -> MagicMock:
    return make_mock_user()


@pytest.fixture
def access_token(mock_user) -> str:
    return make_access_token(mock_user.id)


@pytest.fixture
def mock_db() -> AsyncMock:
    db = AsyncMock()
    db.execute = AsyncMock(return_value=MagicMock())
    db.commit = AsyncMock()
    db.rollback = AsyncMock()
    db.refresh = AsyncMock()
    db.add = MagicMock()
    db.close = AsyncMock()
    return db


@pytest.fixture
def app_with_overrides(mock_user, mock_db):
    """Return the FastAPI app with DB and auth dependencies overridden."""
    from app.main import app

    async def _override_db():
        yield mock_db

    async def _override_auth():
        return mock_user

    async def _override_rate_limit():
        return None

    app.dependency_overrides[get_db] = _override_db
    app.dependency_overrides[get_current_user] = _override_auth
    app.dependency_overrides[check_rate_limit] = _override_rate_limit
    yield app
    app.dependency_overrides.clear()


@pytest.fixture
async def async_client(app_with_overrides):
    """AsyncClient backed by the app with mocked DB and auth."""
    async with AsyncClient(
        transport=ASGITransport(app=app_with_overrides),
        base_url="http://test",
    ) as client:
        yield client


@pytest.fixture
async def async_client_no_auth():
    """AsyncClient with no auth or rate-limit overrides — tests enforcement."""
    from app.main import app
    from app.db.session import get_db as _get_db

    async def _override_db():
        yield AsyncMock()

    app.dependency_overrides[_get_db] = _override_db
    app.dependency_overrides[check_rate_limit] = lambda: None
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
    ) as client:
        yield client
    app.dependency_overrides.clear()
