"""
ShardDrive API entrypoint.

Workers (health_worker, replication_worker) run as SEPARATE processes.
This file intentionally does NOT start any background tasks.
Database schema is managed exclusively by Alembic — create_all() is NOT called here.
"""
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor

from app.api.v1.router import api_router
from app.core.config import settings
from app.core.middleware import TrustedProxyMiddleware, SecurityHeadersMiddleware, MaxBodySizeMiddleware, RequestIDMiddleware
from app.core.telemetry import setup_tracing, setup_metrics, setup_logging
from app.db.redis import get_redis, close_redis
from app.db.session import engine

setup_logging()
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Verify Redis is reachable on startup
    try:
        redis = await get_redis()
        await redis.ping()
        logger.info("redis_connected")
    except Exception as e:
        logger.error("redis_unavailable_at_startup", extra={"error": str(e)})

    # Expose /metrics — must happen after app is constructed
    instrumentator.expose(app, endpoint="/metrics", include_in_schema=False)
    logger.info("sharddrive_api_started", extra={"environment": settings.ENVIRONMENT})
    yield
    await close_redis()
    await engine.dispose()
    logger.info("sharddrive_api_stopped")


app = FastAPI(
    title=settings.APP_NAME,
    description="Distributed File Storage & Synchronization Engine",
    version="1.0.0",
    lifespan=lifespan,
    # Disable default exception handlers — we install our own below
    docs_url="/docs" if settings.DEBUG else None,
    redoc_url="/redoc" if settings.DEBUG else None,
)

# Middleware order matters: outermost runs first on request, last on response.
# Registration is LIFO — the last add_middleware call wraps outermost.
# Desired order (outer→inner): MaxBodySize → TrustedProxy → SecurityHeaders → CORS → app
app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.CORS_ORIGINS,
    allow_credentials=True,
    allow_methods=["GET", "POST", "PUT", "DELETE", "OPTIONS"],
    allow_headers=["Authorization", "Content-Type", "X-Request-ID"],
)
app.add_middleware(SecurityHeadersMiddleware)
app.add_middleware(RequestIDMiddleware)
app.add_middleware(TrustedProxyMiddleware, trusted_cidrs=settings.TRUSTED_PROXIES)
app.add_middleware(MaxBodySizeMiddleware, max_bytes=settings.MAX_REQUEST_BODY_BYTES)

# Prometheus metrics
instrumentator = setup_metrics(app)

# OpenTelemetry tracing — disabled when ENABLE_TELEMETRY=false (e.g. in tests)
if settings.ENABLE_TELEMETRY:
    setup_tracing(settings.APP_NAME)
    FastAPIInstrumentor.instrument_app(app)


@app.exception_handler(Exception)
async def global_exception_handler(request: Request, exc: Exception):
    # Log with request context but never expose internals to caller
    logger.exception("unhandled_error", extra={
        "path": str(request.url.path),
        "method": request.method,
        "client_ip": getattr(request.state, "client_ip", "unknown"),
    })
    return JSONResponse(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        content={"detail": "Internal server error"},
    )


app.include_router(api_router)


@app.get("/health/live", tags=["ops"], include_in_schema=False)
async def liveness():
    """Kubernetes liveness probe — returns 200 if the process is alive."""
    return {"status": "alive"}


@app.get("/health/ready", tags=["ops"], include_in_schema=False)
async def readiness():
    """Kubernetes readiness probe — checks Redis connectivity."""
    checks: dict[str, str] = {}
    try:
        redis = await get_redis()
        await redis.ping()
        checks["redis"] = "ok"
    except Exception as e:
        checks["redis"] = f"error: {e}"
        return JSONResponse(status_code=503, content={"status": "not_ready", "checks": checks})
    return {"status": "ready", "checks": checks}


@app.get("/health", tags=["ops"], include_in_schema=False)
async def health():
    """Simple health check for load balancers."""
    return {"status": "ok", "app": settings.APP_NAME, "env": settings.ENVIRONMENT}
