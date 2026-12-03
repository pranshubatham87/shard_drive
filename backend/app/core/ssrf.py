"""
SSRF protection: validates that any URL about to receive an HTTP request
from the API server is in the configured STORAGE_NODES allowlist.

Without this check, an attacker who can write to chunk.storage_nodes in the DB
(e.g. via a corrupt upload manifest) could make the API server issue requests
to internal metadata endpoints (AWS: 169.254.169.254, GCP: metadata.google.internal,
Docker socket via HTTP, etc.).
"""
import logging
from urllib.parse import urlparse
from fastapi import HTTPException

logger = logging.getLogger(__name__)


def validate_storage_url(url: str, allowed_nodes: list[str]) -> None:
    """
    Raise HTTP 400 if `url` is not in the configured allowlist.
    Allowlist comparison is on scheme+host+port (path is ignored so that
    /chunks/… sub-paths are still allowed).
    """
    def _origin(u: str) -> str:
        p = urlparse(u)
        return f"{p.scheme}://{p.netloc}".rstrip("/").lower()

    request_origin = _origin(url)
    allowed_origins = {_origin(n) for n in allowed_nodes}

    if request_origin not in allowed_origins:
        logger.error("ssrf_blocked", extra={"url": url, "allowed": list(allowed_origins)})
        raise HTTPException(status_code=400, detail="Storage node URL not in allowed list")


def validate_all_storage_urls(urls: list[str], allowed_nodes: list[str]) -> None:
    """Validate every URL in a list; raises on first violation."""
    for url in urls:
        validate_storage_url(url, allowed_nodes)
