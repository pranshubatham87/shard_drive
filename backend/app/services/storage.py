import hashlib
import httpx
import asyncio
import logging
import time
from typing import List, Optional
from app.core.config import settings

from app.core.ssrf import validate_storage_url
from app.core.metrics import STORAGE_NODE_ERRORS, REPLICATION_DURATION

logger = logging.getLogger(__name__)

# Shared client with connection pooling — avoids TCP handshake per request.
# Limits per-host to avoid overwhelming storage nodes.
_NODE_CLIENT: Optional[httpx.AsyncClient] = None


def _auth_header() -> dict:
    return {"X-Node-Secret": settings.STORAGE_NODE_SECRET}


async def get_node_client() -> httpx.AsyncClient:
    global _NODE_CLIENT
    if _NODE_CLIENT is None or _NODE_CLIENT.is_closed:
        _NODE_CLIENT = httpx.AsyncClient(
            timeout=httpx.Timeout(connect=5.0, read=30.0, write=30.0, pool=5.0),
            limits=httpx.Limits(max_connections=50, max_keepalive_connections=20),
        )
    return _NODE_CLIENT


async def store_chunk_on_node(node_url: str, chunk_hash: str, data: bytes) -> bool:
    validate_storage_url(node_url, settings.STORAGE_NODES)
    try:
        client = await get_node_client()
        resp = await client.put(
            f"{node_url}/chunks/{chunk_hash}",
            content=data,
            headers={"Content-Type": "application/octet-stream", **_auth_header()},
        )
        if resp.status_code not in (200, 201, 204):
            logger.warning("store_chunk_failed", extra={"node": node_url, "hash": chunk_hash, "status": resp.status_code})
            STORAGE_NODE_ERRORS.labels(node=node_url, operation="store").inc()
            return False
        return True
    except Exception as exc:
        logger.warning("store_chunk_error", extra={"node": node_url, "hash": chunk_hash, "error": str(exc)})
        STORAGE_NODE_ERRORS.labels(node=node_url, operation="store").inc()
        return False


async def verify_chunk_on_node(node_url: str, chunk_hash: str) -> bool:
    """Read chunk back from node and verify its hash. Returns False on mismatch or error."""
    data = await retrieve_chunk_from_node(node_url, chunk_hash)
    if data is None:
        return False
    actual = hashlib.sha256(data).hexdigest()
    if actual != chunk_hash:
        logger.error("chunk_hash_mismatch_after_write", extra={"node": node_url, "expected": chunk_hash, "actual": actual})
        return False
    return True


async def retrieve_chunk_from_node(node_url: str, chunk_hash: str) -> Optional[bytes]:
    validate_storage_url(node_url, settings.STORAGE_NODES)
    try:
        client = await get_node_client()
        resp = await client.get(
            f"{node_url}/chunks/{chunk_hash}",
            headers=_auth_header(),
        )
        if resp.status_code != 200:
            return None
        data = resp.content
        # Verify hash to detect silent corruption
        actual = hashlib.sha256(data).hexdigest()
        if actual != chunk_hash:
            logger.error(
                "chunk_corruption_on_retrieve",
                extra={"node": node_url, "expected": chunk_hash, "actual": actual},
            )
            STORAGE_NODE_ERRORS.labels(node=node_url, operation="retrieve").inc()
            return None
        return data
    except Exception as exc:
        logger.warning("retrieve_chunk_error", extra={"node": node_url, "hash": chunk_hash, "error": str(exc)})
        STORAGE_NODE_ERRORS.labels(node=node_url, operation="retrieve").inc()
        return None


async def delete_chunk_from_node(node_url: str, chunk_hash: str) -> bool:
    """Delete a chunk from a storage node. Returns True on success or 404 (already gone)."""
    validate_storage_url(node_url, settings.STORAGE_NODES)
    try:
        client = await get_node_client()
        resp = await client.delete(
            f"{node_url}/chunks/{chunk_hash}",
            headers=_auth_header(),
        )
        if resp.status_code not in (204, 404):
            logger.warning("delete_chunk_failed", extra={"node": node_url, "hash": chunk_hash, "status": resp.status_code})
            STORAGE_NODE_ERRORS.labels(node=node_url, operation="delete").inc()
            return False
        return True
    except Exception as exc:
        logger.warning("delete_chunk_error", extra={"node": node_url, "hash": chunk_hash, "error": str(exc)})
        STORAGE_NODE_ERRORS.labels(node=node_url, operation="delete").inc()
        return False


async def replicate_chunk(chunk_hash: str, data: bytes, nodes: List[str]) -> List[str]:
    """
    Write chunk to all target nodes concurrently, then verify each write.
    Raises StorageUnavailableError if fewer than REPLICATION_FACTOR nodes succeed.
    """
    from app.core.exceptions import StorageUnavailableError

    async def _store_and_verify(node: str) -> bool:
        ok = await store_chunk_on_node(node, chunk_hash, data)
        if not ok:
            return False
        verified = await verify_chunk_on_node(node, chunk_hash)
        if not verified:
            logger.warning("chunk_write_verification_failed", extra={"node": node, "hash": chunk_hash})
        return verified

    t0 = time.monotonic()
    tasks = [_store_and_verify(node) for node in nodes]
    results = await asyncio.gather(*tasks, return_exceptions=True)
    REPLICATION_DURATION.observe(time.monotonic() - t0)

    successful = [
        node for node, result in zip(nodes, results)
        if result is True
    ]

    if len(successful) < settings.REPLICATION_FACTOR:
        raise StorageUnavailableError(
            f"Only {len(successful)}/{settings.REPLICATION_FACTOR} replicas succeeded for chunk {chunk_hash}"
        ).to_http()

    return successful


async def retrieve_chunk(chunk_hash: str, storage_nodes: List[str]) -> bytes:
    """Try each node in order; each node validates hash on retrieval."""
    for node in storage_nodes:
        data = await retrieve_chunk_from_node(node, chunk_hash)
        if data is not None:
            return data
    raise RuntimeError(f"Chunk {chunk_hash} unavailable on all nodes: {storage_nodes}")


def compute_hash(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def select_nodes_for_chunk(all_nodes: List[str], chunk_hash: str, count: int) -> List[str]:
    idx = int(chunk_hash[:8], 16) % len(all_nodes)
    selected = []
    for i in range(count):
        selected.append(all_nodes[(idx + i) % len(all_nodes)])
    return selected
