"""
Tests for the per-(org, connector) throttle.

Covers:
  - RedisRateLimiter.acquire allow / deny / fail-open (Redis script mocked).
  - check_rate_limit config gating (disabled, bad limit, missing keys, allow, deny).
  - write_pipeline escalation: 429 results are transient and carry retry_after.

Uses unittest.mock — no real Redis.
"""
import sys
import types
from unittest.mock import MagicMock, patch

import pytest


# ── RedisRateLimiter ────────────────────────────────────────────────────────

def _limiter_with_script(script_return):
    """Build a RedisRateLimiter whose Lua script returns `script_return`."""
    from throttling.rate_limiter import RedisRateLimiter

    fake_redis = MagicMock()
    script = MagicMock(return_value=script_return)
    fake_redis.register_script.return_value = script
    with patch("throttling.rate_limiter.get_redis", return_value=fake_redis):
        limiter = RedisRateLimiter()
    return limiter, script


def test_acquire_allowed():
    limiter, script = _limiter_with_script([1, 0])
    allowed, retry_after = limiter.acquire("throttle:org:shopify", limit=20)
    assert allowed is True
    assert retry_after == 0.0
    script.assert_called_once()


def test_acquire_denied_returns_retry_after_seconds():
    limiter, _ = _limiter_with_script([0, 2500])  # 2500ms until a slot frees
    allowed, retry_after = limiter.acquire("throttle:org:shopify", limit=20)
    assert allowed is False
    assert retry_after == pytest.approx(2.5)


def test_acquire_zero_limit_is_noop():
    limiter, script = _limiter_with_script([1, 0])
    allowed, retry_after = limiter.acquire("k", limit=0)
    assert allowed is True and retry_after == 0.0
    script.assert_not_called()  # short-circuits before touching Redis


def test_acquire_fails_open_on_redis_error():
    limiter, script = _limiter_with_script([1, 0])
    script.side_effect = RuntimeError("redis down")
    allowed, retry_after = limiter.acquire("k", limit=20)
    assert allowed is True  # availability over strictness
    assert retry_after == 0.0


# ── check_rate_limit ─────────────────────────────────────────────────────────

def _auth(**over):
    base = {
        "org_id": "org-1",
        "connector_name": "shopify",
        "rate_limit": {"enabled": True, "max_calls_per_minute": 20},
    }
    base.update(over)
    return base


def test_check_disabled_is_noop():
    from throttling import check_rate_limit

    ctx = _auth(rate_limit={"enabled": False, "max_calls_per_minute": 20})
    with patch("throttling.get_rate_limiter") as gl:
        allowed, retry_after = check_rate_limit(ctx)
    assert allowed is True and retry_after == 0.0
    gl.assert_not_called()


def test_check_missing_config_is_noop():
    from throttling import check_rate_limit

    with patch("throttling.get_rate_limiter") as gl:
        allowed, _ = check_rate_limit({"org_id": "o", "connector_name": "c"})
    assert allowed is True
    gl.assert_not_called()


def test_check_missing_org_or_connector_is_noop():
    from throttling import check_rate_limit

    ctx = _auth(org_id=None)
    with patch("throttling.get_rate_limiter") as gl:
        allowed, _ = check_rate_limit(ctx)
    assert allowed is True
    gl.assert_not_called()


def test_check_allowed_delegates_to_limiter():
    from throttling import check_rate_limit

    limiter = MagicMock()
    limiter.acquire.return_value = (True, 0.0)
    with patch("throttling.get_rate_limiter", return_value=limiter):
        allowed, retry_after = check_rate_limit(_auth())
    assert allowed is True
    limiter.acquire.assert_called_once_with("throttle:org-1:shopify", 20)


def test_check_denied_propagates_retry_after():
    from throttling import check_rate_limit

    limiter = MagicMock()
    limiter.acquire.return_value = (False, 3.0)
    with patch("throttling.get_rate_limiter", return_value=limiter):
        allowed, retry_after = check_rate_limit(_auth())
    assert allowed is False
    assert retry_after == 3.0


# ── write_pipeline escalation ────────────────────────────────────────────────

def test_429_result_is_transient_and_carries_retry_after():
    from write_pipeline import _result_has_transient_error, _extract_retry_after

    result = {
        "status": "completed",
        "count": 2,
        "results": [
            {"status": "success", "code": 200},
            {"status": "error", "code": 429, "message": "rate_limited", "retry_after": 4.2},
        ],
    }
    assert _result_has_transient_error(result) is True
    assert _extract_retry_after(result) == pytest.approx(4.2)


def test_extract_retry_after_picks_max():
    from write_pipeline import _extract_retry_after

    result = {
        "results": [
            {"status": "error", "code": 429, "retry_after": 1.0},
            {"status": "error", "code": 429, "retry_after": 5.0},
        ],
    }
    assert _extract_retry_after(result) == 5.0


def test_extract_retry_after_none_when_absent():
    from write_pipeline import _extract_retry_after

    assert _extract_retry_after({"results": [{"status": "success", "code": 200}]}) is None


def test_transient_error_stores_retry_after():
    from write_pipeline import TransientWriteError

    err = TransientWriteError("rate limited", retry_after=7.5)
    assert err.retry_after == 7.5
    assert TransientWriteError("net error").retry_after is None
