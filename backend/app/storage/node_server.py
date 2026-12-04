"""
Minimal storage node: a standalone FastAPI app that stores/retrieves
raw chunk bytes on the local filesystem. Runs as a separate container.
"""
import os
import hashlib
import tempfile
from pathlib import Path
from fastapi import FastAPI, Request, HTTPException, Response, Header
from typing import Optional

STORAGE_DIR = Path(os.getenv("STORAGE_DIR", "/data/chunks"))
NODE_SECRET = os.getenv("STORAGE_NODE_SECRET", "")
ENVIRONMENT = os.getenv("ENVIRONMENT", "development")

if not NODE_SECRET and ENVIRONMENT == "production":
    import sys
    print("FATAL: STORAGE_NODE_SECRET must be set in production", file=sys.stderr)
    sys.exit(1)


from contextlib import asynccontextmanager

@asynccontextmanager
async def lifespan(app: FastAPI):
    STORAGE_DIR.mkdir(parents=True, exist_ok=True)
    yield

app = FastAPI(title="ShardDrive Storage Node", lifespan=lifespan)


_HEX_RE = __import__("re").compile(r"^[0-9a-f]{64}$")


def chunk_path(chunk_hash: str) -> Path:
    """Return the filesystem path for a chunk.

    Validates that chunk_hash is exactly 64 lowercase hex characters to prevent
    path traversal attacks (e.g. hash containing '..' or '/').
    Then asserts the resolved path is inside STORAGE_DIR as a second safeguard.
    """
    if not _HEX_RE.match(chunk_hash):
        raise HTTPException(status_code=400, detail="Invalid chunk hash format")
    candidate = STORAGE_DIR / chunk_hash[:2] / chunk_hash
    # Resolve symlinks and verify containment
    try:
        resolved = candidate.resolve()
        storage_resolved = STORAGE_DIR.resolve()
        if not str(resolved).startswith(str(storage_resolved)):
            raise HTTPException(status_code=400, detail="Invalid chunk hash format")
    except (OSError, ValueError):
        raise HTTPException(status_code=400, detail="Invalid chunk hash format")
    return candidate


def _require_auth(x_node_secret: Optional[str]):
    """Reject if the caller doesn't present the correct node secret."""
    if not NODE_SECRET:
        # Secret not configured — allow (dev mode); log a warning at startup
        return
    if x_node_secret != NODE_SECRET:
        raise HTTPException(status_code=401, detail="Invalid node secret")


@app.get("/health")
async def health():
    return {"status": "ok", "storage_dir": str(STORAGE_DIR)}


@app.put("/chunks/{chunk_hash}", status_code=204)
async def store_chunk(
    chunk_hash: str,
    request: Request,
    x_node_secret: Optional[str] = Header(default=None),
):
    _require_auth(x_node_secret)
    data = await request.body()

    # Verify integrity before persisting
    actual_hash = hashlib.sha256(data).hexdigest()
    if actual_hash != chunk_hash:
        raise HTTPException(status_code=400, detail="Chunk hash mismatch")

    dest = chunk_path(chunk_hash)
    dest.parent.mkdir(parents=True, exist_ok=True)

    # Atomic write: write to temp file in same directory, then rename.
    # os.replace is atomic on POSIX and best-effort on Windows.
    fd, tmp_path = tempfile.mkstemp(dir=dest.parent)
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(data)
        os.replace(tmp_path, dest)
    except Exception:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        raise


@app.get("/chunks/{chunk_hash}")
async def retrieve_chunk(
    chunk_hash: str,
    x_node_secret: Optional[str] = Header(default=None),
):
    _require_auth(x_node_secret)
    path = chunk_path(chunk_hash)
    if not path.exists():
        raise HTTPException(status_code=404, detail="Chunk not found")
    return Response(content=path.read_bytes(), media_type="application/octet-stream")


@app.delete("/chunks/{chunk_hash}", status_code=204)
async def delete_chunk(
    chunk_hash: str,
    x_node_secret: Optional[str] = Header(default=None),
):
    _require_auth(x_node_secret)
    path = chunk_path(chunk_hash)
    if path.exists():
        path.unlink()
