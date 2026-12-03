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
