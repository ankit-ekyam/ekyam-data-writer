"""Singleton Redis client (reuses the Celery broker connection URL).

Re-exports the shared client from core_lib so URL resolution / options stay
consistent across services. Reads REDIS_URL (falling back to CELERY_BROKER_URL,
then localhost). Used to track which Celery task_ids belong to a workflow_run so
the cancellation flow can revoke them when a run is cancelled.
"""
from core_lib.cache import get_redis

__all__ = ["get_redis"]
