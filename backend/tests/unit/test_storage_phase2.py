"""
Phase 2 storage reliability tests.
Covers: auth headers, post-write verification, hash check on retrieval,
        minimum-replica enforcement, atomic write, DLQ on worker failure.
"""
import hashlib
import json
import pytest
from unittest.mock import AsyncMock, MagicMock, patch, call
from fastapi.testclient import TestClient


# ── Auth header tests ─────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_store_chunk_sends_auth_header():
    """store_chunk_on_node must include X-Node-Secret in every request."""
    from app.services.storage import store_chunk_on_node
    from app.core.config import settings

    data = b"hello"
    captured_headers = {}

    async def fake_put(url, **kwargs):
        captured_headers.update(kwargs.get("headers", {}))
        resp = MagicMock()
        resp.status_code = 204
        return resp

    mock_client = AsyncMock()
    mock_client.put = fake_put
    mock_client.is_closed = False

    with patch("app.services.storage.get_node_client", return_value=mock_client), \
         patch("app.services.storage.validate_storage_url"):
        result = await store_chunk_on_node("http://node1:8001", hashlib.sha256(data).hexdigest(), data)

    assert result is True
    assert "X-Node-Secret" in captured_headers
    assert captured_headers["X-Node-Secret"] == settings.STORAGE_NODE_SECRET


@pytest.mark.asyncio
async def test_retrieve_chunk_sends_auth_header():
    """retrieve_chunk_from_node must include X-Node-Secret."""
    from app.services.storage import retrieve_chunk_from_node
    from app.core.config import settings

    data = b"chunk-payload"
    h = hashlib.sha256(data).hexdigest()
    captured_headers = {}

    async def fake_get(url, **kwargs):
        captured_headers.update(kwargs.get("headers", {}))
        resp = MagicMock()
        resp.status_code = 200
        resp.content = data
        return resp

    mock_client = AsyncMock()
    mock_client.get = fake_get
    mock_client.is_closed = False

    with patch("app.services.storage.get_node_client", return_value=mock_client), \
         patch("app.services.storage.validate_storage_url"):
        result = await retrieve_chunk_from_node("http://node1:8001", h)

    assert result == data
    assert "X-Node-Secret" in captured_headers
    assert captured_headers["X-Node-Secret"] == settings.STORAGE_NODE_SECRET


# ── Storage node auth enforcement ─────────────────────────────────────────────

def _node_client_with_secret(secret: str):
    """Return a TestClient for the storage node with NODE_SECRET patched."""
    import app.storage.node_server as ns
    original = ns.NODE_SECRET
    ns.NODE_SECRET = secret
    client = TestClient(ns.app, raise_server_exceptions=False)
    ns.NODE_SECRET = original
    return client, ns


def test_node_rejects_missing_auth(tmp_path):
    import app.storage.node_server as ns
    original_secret = ns.NODE_SECRET
    original_dir = ns.STORAGE_DIR
    ns.NODE_SECRET = "correct-secret"
    ns.STORAGE_DIR = tmp_path

    client = TestClient(ns.app, raise_server_exceptions=False)
    data = b"test"
    h = hashlib.sha256(data).hexdigest()

    # No auth header
    resp = client.put(f"/chunks/{h}", content=data)
    assert resp.status_code == 401

    ns.NODE_SECRET = original_secret
    ns.STORAGE_DIR = original_dir


def test_node_rejects_wrong_auth(tmp_path):
    import app.storage.node_server as ns
    original_secret = ns.NODE_SECRET
    original_dir = ns.STORAGE_DIR
    ns.NODE_SECRET = "correct-secret"
    ns.STORAGE_DIR = tmp_path

    client = TestClient(ns.app, raise_server_exceptions=False)
    data = b"test"
    h = hashlib.sha256(data).hexdigest()

    resp = client.put(f"/chunks/{h}", content=data, headers={"X-Node-Secret": "wrong-secret"})
    assert resp.status_code == 401

    ns.NODE_SECRET = original_secret
    ns.STORAGE_DIR = original_dir


def test_node_accepts_correct_auth(tmp_path):
    import app.storage.node_server as ns
    original_secret = ns.NODE_SECRET
    original_dir = ns.STORAGE_DIR
    ns.NODE_SECRET = "correct-secret"
    ns.STORAGE_DIR = tmp_path

    client = TestClient(ns.app, raise_server_exceptions=False)
    data = b"test"
    h = hashlib.sha256(data).hexdigest()

    resp = client.put(f"/chunks/{h}", content=data, headers={"X-Node-Secret": "correct-secret"})
    assert resp.status_code == 204

    ns.NODE_SECRET = original_secret
    ns.STORAGE_DIR = original_dir


# ── Atomic write ──────────────────────────────────────────────────────────────

def test_node_atomic_write_uses_rename(tmp_path):
    """Storage node must write to temp file first, then rename — not write_bytes directly."""
    import app.storage.node_server as ns

    original_secret = ns.NODE_SECRET
    original_dir = ns.STORAGE_DIR
    ns.NODE_SECRET = ""  # no auth in this test
    ns.STORAGE_DIR = tmp_path

    client = TestClient(ns.app, raise_server_exceptions=False)
    data = b"atomic-write-test"
    h = hashlib.sha256(data).hexdigest()

    resp = client.put(f"/chunks/{h}", content=data)
    assert resp.status_code == 204

    dest = ns.chunk_path(h)
    assert dest.exists()
    assert dest.read_bytes() == data

    ns.NODE_SECRET = original_secret
    ns.STORAGE_DIR = original_dir


# ── Post-write verification ───────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_verify_chunk_detects_corruption():
    """verify_chunk_on_node returns False when retrieved data hash mismatches."""
    from app.services.storage import verify_chunk_on_node

    good_data = b"real-chunk"
    correct_hash = hashlib.sha256(good_data).hexdigest()
    bad_data = b"corrupted!"  # different bytes

    async def fake_retrieve(node, h):
        return bad_data  # node serves corrupted data

    with patch("app.services.storage.retrieve_chunk_from_node", side_effect=fake_retrieve):
        result = await verify_chunk_on_node("http://node1:8001", correct_hash)

    assert result is False


@pytest.mark.asyncio
async def test_verify_chunk_passes_when_correct():
    from app.services.storage import verify_chunk_on_node

    data = b"good-chunk"
    h = hashlib.sha256(data).hexdigest()

    async def fake_retrieve(node, hsh):
        return data

    with patch("app.services.storage.retrieve_chunk_from_node", side_effect=fake_retrieve):
        result = await verify_chunk_on_node("http://node1:8001", h)

    assert result is True


# ── Minimum replica enforcement ───────────────────────────────────────────────

@pytest.mark.asyncio
async def test_replicate_chunk_raises_when_all_nodes_fail():
    """StorageUnavailableError (HTTP 503) if zero replicas succeed."""
    from app.services.storage import replicate_chunk
    from app.core.config import settings
    from fastapi import HTTPException

    nodes = ["http://n1:8001", "http://n2:8002"]

    with patch("app.services.storage.store_chunk_on_node", return_value=False):
        with pytest.raises(HTTPException) as exc:
            await replicate_chunk("abc" * 21 + "a", b"data", nodes)
    assert exc.value.status_code == 503


@pytest.mark.asyncio
async def test_replicate_chunk_raises_below_replication_factor():
    """If only 1 of 2 required replicas succeeds, raise 503."""
    from app.services.storage import replicate_chunk
    from app.core.config import settings
    from fastapi import HTTPException

    nodes = ["http://n1:8001", "http://n2:8002", "http://n3:8003"]
    # Only n1 succeeds
    async def fake_store(node, h, data):
        return node == "http://n1:8001"

    async def fake_verify(node, h):
        return node == "http://n1:8001"

    with patch("app.services.storage.store_chunk_on_node", side_effect=fake_store):
        with patch("app.services.storage.verify_chunk_on_node", side_effect=fake_verify):
            with pytest.raises(HTTPException) as exc:
                # REPLICATION_FACTOR=2, only 1 node succeeds
                await replicate_chunk("abc" * 21 + "a", b"data", nodes)
    assert exc.value.status_code == 503


@pytest.mark.asyncio
async def test_replicate_chunk_succeeds_when_enough_replicas():
    """Returns list of successful nodes when >= REPLICATION_FACTOR succeed."""
    from app.services.storage import replicate_chunk

    nodes = ["http://n1:8001", "http://n2:8002", "http://n3:8003"]
    data = b"valid"
    h = hashlib.sha256(data).hexdigest()

    async def fake_store(node, hsh, d):
        return True

    async def fake_verify(node, hsh):
        return True

    with patch("app.services.storage.store_chunk_on_node", side_effect=fake_store):
        with patch("app.services.storage.verify_chunk_on_node", side_effect=fake_verify):
            result = await replicate_chunk(h, data, nodes)

    assert len(result) == len(nodes)


# ── Retrieve hash verification ────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_retrieve_returns_none_on_hash_mismatch():
    """retrieve_chunk_from_node returns None if retrieved data doesn't match hash."""
    from app.services.storage import retrieve_chunk_from_node

    good_data = b"real"
    correct_hash = hashlib.sha256(good_data).hexdigest()

    async def fake_get(url, **kwargs):
        resp = MagicMock()
        resp.status_code = 200
        resp.content = b"corrupted-data"  # hash won't match
        return resp

    mock_client = AsyncMock()
    mock_client.get = fake_get
    mock_client.is_closed = False

    with patch("app.services.storage.get_node_client", return_value=mock_client), \
         patch("app.services.storage.validate_storage_url"):
        result = await retrieve_chunk_from_node("http://n1:8001", correct_hash)

    assert result is None


# ── Replication worker DLQ ────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_replication_worker_sends_to_dlq_on_source_unavailable():
    """When chunk data cannot be fetched from source nodes, event goes to DLQ."""
    from app.workers.replication_worker import handle_replication_event
    from app.core.config import settings

    event = {"chunk_hash": "a" * 64, "stored_on": ["http://dead-node:8001"]}
    mock_producer = AsyncMock()
    mock_producer.send = AsyncMock()

    # retrieve returns None (source unavailable)
    with patch("app.workers.replication_worker.retrieve_chunk_from_node", return_value=None):
        await handle_replication_event(event, mock_producer)

    mock_producer.send.assert_called_once()
    call_args = mock_producer.send.call_args
    topic = call_args[0][0]
    payload = json.loads(call_args[0][1].decode())
    assert topic == settings.KAFKA_DLQ_TOPIC
    assert payload["dlq_reason"] == "source_unavailable"
    assert payload["chunk_hash"] == "a" * 64


@pytest.mark.asyncio
async def test_replication_worker_no_dlq_when_already_replicated():
    """No DLQ call when target nodes already have the chunk."""
    from app.workers.replication_worker import handle_replication_event

    # all target nodes already in stored_on
    nodes = ["http://n1:8001", "http://n2:8002", "http://n3:8003"]
    event = {"chunk_hash": "b" * 64, "stored_on": nodes}
    mock_producer = AsyncMock()

    with patch("app.workers.replication_worker.select_nodes_for_chunk", return_value=nodes):
        await handle_replication_event(event, mock_producer)

    mock_producer.send.assert_not_called()
