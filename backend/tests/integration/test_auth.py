"""
DB-backed auth integration tests.

These tests exercise the full auth stack against a real PostgreSQL database.
They are skipped unless TEST_DATABASE_URL is set in the environment.

Passwords meet the Phase 5 strength requirements:
  ≥8 chars, uppercase, lowercase, digit.
"""
import pytest
from httpx import AsyncClient, ASGITransport
from app.main import app


@pytest.mark.integration
@pytest.mark.asyncio
async def test_register_and_login():
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        resp = await client.post("/api/v1/auth/register", json={
            "email": "test@example.com",
            "username": "testuser",
            "password": "Securepass1",
        })
        assert resp.status_code == 201
        data = resp.json()
        assert data["email"] == "test@example.com"

        resp = await client.post("/api/v1/auth/login", json={
            "email": "test@example.com",
            "password": "Securepass1",
        })
        assert resp.status_code == 200
        tokens = resp.json()
        assert "access_token" in tokens
        assert "refresh_token" in tokens

        resp = await client.post("/api/v1/auth/refresh", json={"refresh_token": tokens["refresh_token"]})
        assert resp.status_code == 200
        assert "access_token" in resp.json()

        resp = await client.post("/api/v1/auth/logout", json={"refresh_token": tokens["refresh_token"]})
        assert resp.status_code == 204


@pytest.mark.integration
@pytest.mark.asyncio
async def test_register_duplicate_email():
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        payload = {"email": "dup@example.com", "username": "dup1", "password": "Duppass1"}
        await client.post("/api/v1/auth/register", json=payload)
        resp = await client.post("/api/v1/auth/register", json={**payload, "username": "dup2"})
        assert resp.status_code == 409


@pytest.mark.integration
@pytest.mark.asyncio
async def test_login_wrong_password():
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        await client.post("/api/v1/auth/register", json={
            "email": "wrong@example.com", "username": "wronguser", "password": "Correct1"
        })
        resp = await client.post("/api/v1/auth/login", json={
            "email": "wrong@example.com", "password": "Incorrect1"
        })
        assert resp.status_code == 401
