"""
Rate limiting via Redis.

Two fixes over the original:
1. INCR and EXPIRE are run in a Lua script — atomic, no race between them.
2. Client IP is extracted from request.state.client_ip (set by TrustedProxyMiddleware),
   not request.client.host, which is the load-balancer IP.
"""
import logging
from fastapi import Request, HTTPException, status
from app.db.redis import get_redis
from app.core.config import settings

logger = logging.getLogger(__name__)

# Lua: increment key, set TTL only on first call, return current count
_LUA_RATE_LIMIT = """
local key = KEYS[1]
local limit = tonumber(ARGV[1])
local ttl = tonumber(ARGV[2])
local count = redis.call('INCR', key)
if count == 1 then
    redis.call('EXPIRE', key, ttl)
end
return count
"""


async def check_rate_limit(request: Request):
    # Use pre-extracted real client IP; fall back gracefully if middleware not installed
    client_ip = getattr(request.state, "client_ip", None) or (
        request.client.host if request.client else "unknown"
    )
    key = f"rl:{client_ip}"
    try:
        redis = await get_redis()
        count = await redis.eval(_LUA_RATE_LIMIT, 1, key, settings.RATE_LIMIT_PER_MINUTE, 60)
        if count > settings.RATE_LIMIT_PER_MINUTE:
            logger.warning("rate_limit_exceeded", extra={"ip": client_ip, "count": count})
            raise HTTPException(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                detail="Rate limit exceeded. Max 60 requests/minute.",
                headers={"Retry-After": "60"},
            )
    except HTTPException:
        raise
    except Exception as e:
        # Redis unavailable — fail open with a warning (rate limiting is not a hard dependency)
        logger.warning("rate_limit_redis_unavailable", extra={"error": str(e)})
