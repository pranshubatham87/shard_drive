import pytest
from app.core.security import hash_password, verify_password, create_access_token, create_refresh_token, decode_token


def test_password_hash_and_verify():
    plain = "my-secret-password"
    hashed = hash_password(plain)
    assert hashed != plain
    assert verify_password(plain, hashed)
    assert not verify_password("wrong-password", hashed)


def test_access_token_round_trip():
    user_id = "12345678-1234-1234-1234-123456789012"
    token = create_access_token(user_id)
    payload = decode_token(token)
    assert payload is not None
    assert payload["sub"] == user_id
    assert payload["type"] == "access"


def test_refresh_token_round_trip():
    user_id = "12345678-1234-1234-1234-123456789012"
    token = create_refresh_token(user_id)
    payload = decode_token(token)
    assert payload is not None
    assert payload["sub"] == user_id
    assert payload["type"] == "refresh"


def test_invalid_token_returns_none():
    assert decode_token("not.a.valid.token") is None
    assert decode_token("") is None
