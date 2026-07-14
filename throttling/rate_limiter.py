"""
Distributed, per-(org, connector) API-call rate limiter.

The writer runs many Celery workers across containers, so a per-process counter
cannot enforce a shared "N calls per minute" budget. This limiter keeps the count
in Redis (the existing Celery broker) using a sliding-window log mutated by a single
atomic Lua script, so concurrent workers cannot race past the limit.

Fail-open: if Redis is unreachable the call is allowed. Availability of the write
path is preferred over strict throttling — a transient Redis outage must not stall
every destination write.
"""
import time
import uuid
import logging
from typing import Optional, Tuple

from redis_client import get_redis

logger = logging.getLogger(__name__)

WINDOW_SECONDS = 60  # "per minute"

# KEYS[1] = bucket key
# ARGV    = now_ms, window_ms, limit, cost, member
# Returns { allowed (0/1), retry_after_ms }
_SLIDING_WINDOW_LUA = """
local key    = KEYS[1]
local now    = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local limit  = tonumber(ARGV[3])
local cost   = tonumber(ARGV[4])
local member = ARGV[5]

-- Evict timestamps that have aged out of the window.
redis.call('ZREMRANGEBYSCORE', key, 0, now - window)

local used = redis.call('ZCARD', key)
if used + cost > limit then
    -- Over budget. Report how long until the oldest call ages out and frees a slot.
    local oldest = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
    local retry_ms = window
    if oldest[2] then
        retry_ms = (tonumber(oldest[2]) + window) - now
        if retry_ms < 0 then retry_ms = 0 end
    end
    return {0, retry_ms}
end

-- Under budget: record this call (one entry per token consumed) and refresh TTL.
for i = 1, cost do
    redis.call('ZADD', key, now, member .. ':' .. i)
end
redis.call('PEXPIRE', key, window)
return {1, 0}
"""


def throttle_key(org_id: str, connector_name: str) -> str:
    return f"throttle:{org_id}:{connector_name}"


class RedisRateLimiter:
    """Sliding-window rate limiter backed by a Redis sorted set."""

    def __init__(self):
        self._redis = get_redis()
        # register_script caches the SHA and uses EVALSHA after the first call.
        self._script = self._redis.register_script(_SLIDING_WINDOW_LUA)

    def acquire(
        self,
        key: str,
        limit: int,
        window_seconds: int = WINDOW_SECONDS,
        cost: int = 1,
    ) -> Tuple[bool, float]:
        """
        Try to consume `cost` tokens from `key`'s budget.

        Returns (allowed, retry_after_seconds). retry_after is 0 when allowed,
        otherwise the seconds until a slot frees. Fails open on any Redis error.
        """
        if limit <= 0:
            return True, 0.0

        now_ms = int(time.time() * 1000)
        window_ms = window_seconds * 1000
        member = f"{now_ms}-{uuid.uuid4().hex}"

        try:
            allowed, retry_ms = self._script(
                keys=[key],
                args=[now_ms, window_ms, limit, cost, member],
            )
        except Exception as e:  # Redis down / script error → fail open
            logger.warning(f"[throttle] limiter error for key={key}, failing open: {e}")
            return True, 0.0

        return bool(allowed), max(0.0, float(retry_ms) / 1000.0)


def check_rate_limit(auth_context: Optional[dict]) -> Tuple[bool, float]:
    """
    Resolve the rate-limit config off the auth_context and apply it.

    Expects auth_context to carry:
      - rate_limit: {"enabled": bool, "max_calls_per_minute": int}
      - org_id, connector_name (injected by tasks.py)

    Returns (allowed, retry_after_seconds). A no-op (allow) when throttling is
    disabled, unconfigured, or the keys needed to scope the budget are missing.
    """
    from . import get_rate_limiter  # local import to avoid import cycle

    cfg = (auth_context or {}).get("rate_limit") or {}
    if not cfg.get("enabled"):
        return True, 0.0

    try:
        limit = int(cfg.get("max_calls_per_minute") or 0)
    except (TypeError, ValueError):
        return True, 0.0
    if limit <= 0:
        return True, 0.0

    org_id = auth_context.get("org_id")
    connector_name = auth_context.get("connector_name")
    if not org_id or not connector_name:
        logger.warning("[throttle] missing org_id/connector_name; skipping throttle")
        return True, 0.0

    return get_rate_limiter().acquire(throttle_key(org_id, connector_name), limit)
