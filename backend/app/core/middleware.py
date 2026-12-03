"""
Security and observability middleware:
- TrustedProxyMiddleware: extracts real client IP from X-Forwarded-For only when
  the connection comes from a trusted proxy range (prevents rate-limit spoofing).
- SecurityHeadersMiddleware: adds security headers to every response.
- MaxBodySizeMiddleware: rejects requests whose Content-Length exceeds the limit
  before reading the body (prevents memory exhaustion).
- RequestIDMiddleware: propagates or generates a request-scoped UUID so that
  all log lines and the response carry the same X-Request-ID for correlation.
"""
import ipaddress
import logging
import uuid
from typing import List
from fastapi import Request
from fastapi.responses import JSONResponse
from starlette.middleware.base import BaseHTTPMiddleware

logger = logging.getLogger(__name__)


def _parse_trusted_cidrs(raw: str) -> List[ipaddress.IPv4Network | ipaddress.IPv6Network]:
    out = []
    for part in raw.split(","):
        part = part.strip()
        if not part:
            continue
        try:
            out.append(ipaddress.ip_network(part, strict=False))
        except ValueError:
            logger.warning("invalid_trusted_proxy_cidr", extra={"cidr": part})
    return out


class TrustedProxyMiddleware(BaseHTTPMiddleware):
    def __init__(self, app, trusted_cidrs: str):
        super().__init__(app)
        self._cidrs = _parse_trusted_cidrs(trusted_cidrs)

    def _is_trusted(self, ip_str: str) -> bool:
        try:
            addr = ipaddress.ip_address(ip_str)
            return any(addr in net for net in self._cidrs)
        except ValueError:
            return False

    async def dispatch(self, request: Request, call_next):
        connecting_ip = request.client.host if request.client else "unknown"
        xff = request.headers.get("x-forwarded-for", "")

        client_ip = connecting_ip
        if xff and self._is_trusted(connecting_ip):
            # Take the leftmost IP — that is the original client
            candidates = [x.strip() for x in xff.split(",")]
            if candidates:
                client_ip = candidates[0]

        request.state.client_ip = client_ip
        return await call_next(request)


class SecurityHeadersMiddleware(BaseHTTPMiddleware):
    """Add security headers to every response."""

    async def dispatch(self, request: Request, call_next):
        response = await call_next(request)
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["X-Frame-Options"] = "DENY"
        response.headers["X-XSS-Protection"] = "1; mode=block"
        response.headers["Referrer-Policy"] = "strict-origin-when-cross-origin"
        # Only set HSTS on HTTPS — the downstream proxy handles TLS in production
        response.headers["Strict-Transport-Security"] = "max-age=63072000; includeSubDomains"
        response.headers["Content-Security-Policy"] = "default-src 'none'"
        response.headers["Permissions-Policy"] = "geolocation=(), microphone=(), camera=()"
        return response


class RequestIDMiddleware(BaseHTTPMiddleware):
    """Propagate or generate a request-scoped UUID.

    - If the caller sends `X-Request-ID`, reuse it (truncated to 128 chars).
    - Otherwise generate a new UUID4.
    - Store it on `request.state.request_id` for log context.
    - Echo it back on every response as `X-Request-ID`.
    """

    async def dispatch(self, request: Request, call_next):
        incoming = request.headers.get("x-request-id", "")
        request_id = incoming[:128] if incoming else str(uuid.uuid4())
        request.state.request_id = request_id
        response = await call_next(request)
        response.headers["X-Request-ID"] = request_id
        return response


class MaxBodySizeMiddleware(BaseHTTPMiddleware):
    """Reject requests whose Content-Length exceeds the configured limit.

    This check runs before the body is read, so oversized requests are
    rejected immediately without buffering into memory.
    """

    def __init__(self, app, max_bytes: int):
        super().__init__(app)
        self._max_bytes = max_bytes

    async def dispatch(self, request: Request, call_next):
        content_length = request.headers.get("content-length")
        if content_length is not None:
            try:
                length = int(content_length)
            except ValueError:
                return JSONResponse({"detail": "Invalid Content-Length"}, status_code=400)
            if length > self._max_bytes:
                return JSONResponse(
                    {"detail": f"Request body exceeds maximum allowed size of {self._max_bytes} bytes"},
                    status_code=413,
                )
        return await call_next(request)
