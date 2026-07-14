import os
import random
import asyncio
import socket
import logging

from kafka.errors import KafkaError
from requests.exceptions import RequestException
from celery.exceptions import MaxRetriesExceededError

from celery_app import celery_app
from models.mongo_repository import MongoRepository
from write_pipeline import process_event, safe_mark_failed, TransientWriteError
from retry_replay import replay_failed_entity
from ekyam_logging import get_logger, set_log_context, clear_log_context

# Import all plugins so their @register decorators run in the Celery worker
from plugins.zoho.zoho_transformer import ZohoTransformerPlugin
from plugins.shopify.shopify_transformer import ShopifyTransformerPlugin
from plugins.netsuite.netsuite_transformer import NetsuiteTransformerPlugin
from plugins.fluent_commerce.fluent_transformer import FluentCommerceTransformerPlugin
from plugins.woocommerce.woocommerce_transformer import WooCommerceTransformerPlugin
from plugins.woocommerce.woocommerce_writer import WooCommerceWriterPlugin

logger = logging.getLogger(__name__)
log = get_logger(__name__)

# Network errors → Celery autoretry with backoff. Throttle is handled manually below.
_TRANSIENT = (KafkaError, ConnectionError, RequestException, socket.timeout)

# Throttle retries are just "budget full" — allow many more than the error cap of 3.
_THROTTLE_MAX_RETRIES = int(os.getenv("CELERY_THROTTLE_MAX_RETRIES", "20"))


@celery_app.task(
    name="tasks.write_entity_task",
    bind=True,
    autoretry_for=_TRANSIENT,
    max_retries=3,
    retry_backoff=True,
    retry_backoff_max=60,
    retry_jitter=True,
    rate_limit=os.getenv("CELERY_TASK_RATE_LIMIT", "10/s"),
)
def write_entity_task(
    self,
    *,
    destination: str,
    entity: str,
    ekyam_data: dict,
    template: dict,
    org_id: str,
    client_db_name: str,
    run_id: str,
    item_id: str = None,
    operation: str = "create",
    webhook_source: str = None,
    event_type: str = None,
    correlation_id: str = None,
    org_name: str = None,
):
    """
    Resolve connector credentials, then
    transform + push to the destination. Runs the async pipeline via asyncio.run
    because Celery's prefork pool executes tasks synchronously.
    """
    # Celery runs in a separate worker process: the contextvars stamped in the
    # Kafka handler do NOT cross the process boundary. Re-establish the per-org
    # logging context here so every failure logged during the actual destination
    # write (strategies, hooks, Mongo/Redis, ID mapping) is org-tagged for
    # cross-service tracing. Cleared in the finally below so it never leaks
    # into the next task this worker picks up.
    set_log_context(
        org_id=org_id,
        org_name=org_name,
        correlation_id=correlation_id,
        workflow_run_id=run_id,
        connector=destination,
        entity=entity,
        event_type=event_type,
    )
    async def _run():
        repo = MongoRepository()
        auth_context = await repo.get_auth_credentials(
            db_name=client_db_name, org_id=org_id, connector_name=destination
        )
        if not auth_context:
            # Terminal: without credentials the write can never succeed for this
            # entity. Record it FAILED and dead-letter the failure so it isn't silent.
            log.error(
                "No auth credentials for destination — dropping write",
                extra={
                    "destination": destination,
                    "entity": entity,
                    "item_id": item_id,
                    "to_dlq": "dlq.writer",
                },
            )
            safe_mark_failed(client_db_name, run_id, item_id, "No authentication credentials found", repo=repo)
            return

        auth_context["db_name"] = client_db_name
        auth_context["org_id"] = org_id
        auth_context["connector_name"] = destination

        return await process_event(
            destination=destination,
            entity=entity,
            ekyam_data=ekyam_data,
            auth_context=auth_context,
            run_id=run_id,
            template=template,
            operation=operation,
            item_id=item_id,
            webhook_source=webhook_source,
            event_type=event_type,
        )

    try:
        return asyncio.run(_run())
    except TransientWriteError as exc:
        # Honor the throttle's exact retry_after when given; else exponential backoff.
        if exc.retry_after is not None:
            base = max(1, int(exc.retry_after) + 1)
        else:
            base = min(60, 2 ** self.request.retries)
        # Jitter: when a slot frees, many throttled tasks would otherwise retry at the
        # exact same instant and stampede it (thundering herd) — burning retries and
        # under-using the budget. Spread them with up to +50% random delay.
        countdown = base + random.uniform(0, base * 0.5)
        logger.info(
            f"[throttle] retrying {destination}/{entity} item_id={item_id} "
            f"in {countdown}s (attempt {self.request.retries + 1})"
        )
        try:
            raise self.retry(exc=exc, countdown=countdown, max_retries=_THROTTLE_MAX_RETRIES)
        except MaxRetriesExceededError:
            # Out of retries while still throttled — mark the entity terminal so it isn't
            # left stuck in PROCESSING, then let the task fail. This is a real
            # dead-letter, so capture it with stack + org context and DLQ tag.
            log.exception(
                "throttle: gave up waiting for a rate-limit slot — dropping write",
                extra={
                    "destination": destination,
                    "entity": entity,
                    "item_id": item_id,
                    "max_retries": _THROTTLE_MAX_RETRIES,
                    "to_dlq": "dlq.writer",
                },
            )
            safe_mark_failed(
                client_db_name, run_id, item_id,
                f"rate-limit slot unavailable after {_THROTTLE_MAX_RETRIES} retries",
            )
            raise
    except Exception:
        # Any unexpected failure escaping the pipeline (not a transient retry) is a
        # real dead-letter for this entity. Capture it with stack + org context and
        # the DLQ tag so the most important failures are never silent, then re-raise
        # so Celery still records the task FAILURE / autoretries transient types.
        log.exception(
            "write task failed",
            extra={
                "destination": destination,
                "entity": entity,
                "item_id": item_id,
                "to_dlq": "dlq.writer",
            },
        )
        raise
    finally:
        # Reset context so it never leaks into the next task this worker process
        # picks up. A Celery retry re-enters write_entity_task and re-stamps fresh.
        clear_log_context()


@celery_app.task(name="tasks.bulk_retry_task", bind=True)
def bulk_retry_task(self, *, org_id: str, run_id: str, operation: str = "create"):
    
    task_id = getattr(self.request, "id", None)
    set_log_context(org_id=org_id, workflow_run_id=run_id)
    summary = {
        "run_id": run_id, "task_id": task_id,
        "total": 0, "succeeded": 0, "failed": 0, "skipped": 0,
    }
    log.info(
        f"[bulk_retry] START run_id={run_id} task_id={task_id} operation={operation}"
    )
    try:
        repo = MongoRepository()
        try:
            client_details = repo.get_client_details_by_org_id(org_id)
            db_name = client_details["client_db_name"]
        except Exception:
            # Can't resolve the org's DB — nothing can be retried. Make the
            # failure loud (with stack + org context) so it isn't a silent no-op.
            log.exception(
                f"[bulk_retry] could not resolve client DB for org_id={org_id} "
                f"run_id={run_id} — aborting",
                extra={"to_dlq": "dlq.writer"},
            )
            raise

       
        flipped = repo.reset_failed_writer_entities_to_processing(db_name, run_id)
        if not flipped:
            log.info(f"[bulk_retry] run_id={run_id} no FAILED writer records — nothing to retry")
            return summary
        repo.reopen_workflow_run(db_name, run_id)
        log.info(
            f"[bulk_retry] run_id={run_id} flipped {flipped} record(s) to PROCESSING"
        )

        # Replay in keyset-paginated pages so we never hold the whole (possibly
        # lakhs-large) set of failed records in memory — only one page at a time.
        batch_size = 500
        expected = flipped  # records flipped to PROCESSING = total we intend to replay
        log.info(
            f"[bulk_retry] run_id={run_id} replaying {expected} record(s) "
            f"in keyset pages of {batch_size}"
        )

        async def _run():
            after_id = None
            batch_no = 0
            while True:
                # Log the cursor position before each fetch so progress through
                # the keyset is visible even when a page is slow.
                log.info(
                    f"[bulk_retry] run_id={run_id} fetching page batch={batch_no + 1} "
                    f"(cursor after_id={after_id})"
                )
                items, after_id = repo.get_failed_writer_entities(
                    db_name, run_id, after_id=after_id, limit=batch_size
                )
                if not items:
                    log.info(
                        f"[bulk_retry] run_id={run_id} no more records — "
                        f"{batch_no} batch(es) processed in total"
                    )
                    break
                batch_no += 1
                log.info(
                    f"[bulk_retry] run_id={run_id} batch={batch_no} picked "
                    f"size={len(items)} (page last_id={after_id})"
                )
                for entity_id, _entity_type in items:
                    # Running position so we can see exactly where the task stands
                    # ("on record X of N"). INFO so it shows with --loglevel=info.
                    position = (
                        summary["succeeded"] + summary["failed"] + summary["skipped"] + 1
                    )
                    log.info(
                        f"[bulk_retry] run_id={run_id} processing {position}/{expected} "
                        f"entity_id={entity_id} (batch={batch_no})"
                    )
                    try:
                        result = await replay_failed_entity(
                            repo, org_id, run_id, entity_id, operation,
                            allowed_statuses=("FAILED", "PROCESSING"),
                        )
                        if result.ok:
                            summary["succeeded"] += 1
                        else:
                            # Pre-push terminal condition (not retryable, missing
                            # data/template/auth) — not a push failure. The replay
                            # already recorded the reason on the entity.
                            summary["skipped"] += 1
                            log.warning(
                                f"[bulk_retry] skipped entity_id={entity_id}: "
                                f"{result.get('code')} — {result.get('message')}"
                            )
                    except Exception:
                        # Push failed for this record; replay_failed_entity already
                        # marked the entity FAILED. Count it and keep going.
                        summary["failed"] += 1
                        log.exception(
                            f"[bulk_retry] retry push failed for entity_id={entity_id}",
                            extra={"item_id": entity_id, "to_dlq": "dlq.writer"},
                        )
                # Per-page heartbeat: where we stand overall, so a long run is
                # observable in the logs instead of going dark between batches.
                # All from the in-memory counters — no extra DB query.
                summary["total"] = (
                    summary["succeeded"] + summary["failed"] + summary["skipped"]
                )
                remaining = max(0, expected - summary["total"])
                log.info(
                    f"[bulk_retry] run_id={run_id} batch={batch_no} done — "
                    f"processed={summary['total']}/{expected} remaining={remaining} "
                    f"(succeeded={summary['succeeded']} → COMPLETED, "
                    f"failed={summary['failed']} → FAILED, "
                    f"skipped={summary['skipped']} → not-retryable)"
                )
            return batch_no

        total_batches = asyncio.run(_run())
        summary["total"] = (
            summary["succeeded"] + summary["failed"] + summary["skipped"]
        )
        log.info(
            f"[bulk_retry] COMPLETE run_id={run_id} task_id={task_id} "
            f"batches={total_batches} summary={summary}"
        )
        return summary
    except Exception:
        # Any failure that escapes the per-record handling (DB resolution, an
        # unexpected error in the loop scaffolding) aborts the whole task —
        # capture it with stack + org context so it's never silent.
        log.exception(
            f"[bulk_retry] FATAL run_id={run_id} task_id={task_id} — task aborted "
            f"(partial summary={summary})",
            extra={"to_dlq": "dlq.writer"},
        )
        raise
    finally:
        clear_log_context()
