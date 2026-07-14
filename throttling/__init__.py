"""
Per-(org, connector) API-call throttling for the writer.

Public surface:
  - check_rate_limit(auth_context) -> (allowed, retry_after_seconds)
  - get_rate_limiter() -> process-wide RedisRateLimiter singleton
  - throttle_key(org_id, connector_name) -> str
"""
from threading import Lock

from .rate_limiter import (
    RedisRateLimiter,
    check_rate_limit,
    throttle_key,
)

_limiter = None
_lock = Lock()


def get_rate_limiter() -> RedisRateLimiter:
    """Lazily build a single RedisRateLimiter per process.

    Built lazily (not at import) so it is created AFTER Celery's prefork, giving
    each worker process its own Redis connection and script registration.
    """
    global _limiter
    if _limiter is None:
        with _lock:
            if _limiter is None:
                _limiter = RedisRateLimiter()
    return _limiter


__all__ = ["RedisRateLimiter", "check_rate_limit", "throttle_key", "get_rate_limiter"]
