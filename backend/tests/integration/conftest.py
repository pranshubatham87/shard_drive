"""
Integration test configuration.

Tests marked @pytest.mark.integration require a live PostgreSQL database.
They are skipped automatically when the TEST_DATABASE_URL environment variable
is not set, so the CI pipeline can run them separately from unit tests.

Usage:
    # Run all tests (skips DB-backed integration tests):
    pytest tests/

    # Run DB-backed integration tests (requires a running PostgreSQL):
    TEST_DATABASE_URL=postgresql+asyncpg://... pytest tests/ -m integration
"""
import os
import pytest
from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker, AsyncSession
from sqlalchemy.pool import NullPool


def pytest_configure(config):
    config.addinivalue_line(
        "markers",
        "integration: mark test as requiring a live database (skipped by default)",
    )


def pytest_collection_modifyitems(config, items):
    """Skip @pytest.mark.integration tests when no TEST_DATABASE_URL is set."""
    if os.getenv("TEST_DATABASE_URL"):
        return  # DB available — run everything

    skip_no_db = pytest.mark.skip(reason="TEST_DATABASE_URL not set — skipping DB-backed integration test")
    for item in items:
        if item.get_closest_marker("integration"):
            item.add_marker(skip_no_db)


@pytest.fixture(scope="session", autouse=True)
def patch_db_engine_nullpool():
    """Swap the global async engine for a NullPool engine during integration tests.

    asyncpg's connection pool attaches internal Futures to whichever event loop
    first acquired the connection. Under pytest-asyncio each test can run in a
    fresh loop, causing "Future attached to a different loop" on the second
    request of test_register_duplicate_email (which triggers an IntegrityError
    that leaves a connection in a dirty pool state).

    NullPool creates a brand-new connection per request and closes it
    immediately on release, so there is no pool state to carry over between
    tests or between requests within the same test.
    """
    db_url = os.getenv("TEST_DATABASE_URL")
    if not db_url:
        yield
        return

    import app.db.session as db_session

    test_engine = create_async_engine(db_url, poolclass=NullPool)
    test_session_factory = async_sessionmaker(
        test_engine, class_=AsyncSession, expire_on_commit=False
    )

    original_engine = db_session.engine
    original_factory = db_session.AsyncSessionLocal

    db_session.engine = test_engine
    db_session.AsyncSessionLocal = test_session_factory

    yield

    db_session.engine = original_engine
    db_session.AsyncSessionLocal = original_factory
