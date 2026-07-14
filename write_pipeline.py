"""
Flow: process_event() forks on template.writer_strategy —
  - strategy engine ("rest"/"graphql"): transform → push_via_strategy
  - legacy plugin path: transform → push_to_destination

Status tracking:
  - The strategy engine writes COMPLETED/FAILED to workflow_run_entities itself,
    per record, and returns a result dict (it does NOT raise).
  - The legacy path raises on failure (and marks FAILED via push_to_destination).

Retry classification (for Celery):
  - Transient destination errors (network/timeout, HTTP 408/425/429/5xx) surface
    as TransientWriteError so the Celery task autoretries.
  - Permanent errors (validation, 4xx) are already recorded FAILED in Mongo and
    simply return — no retry, no Celery FAILURE noise.

NOTE: a retry re-runs the whole transformed batch for the message, re-pushing
records that already succeeded. Destination writes are idempotent upserts
(resolve_destination_id → adjust_operation), so this is safe.
"""
import json
import socket
import logging
from typing import Optional
from datetime import datetime, date
from decimal import Decimal

from bson import ObjectId
from bson.decimal128 import Decimal128
from kafka.errors import KafkaError
from requests.exceptions import RequestException

from models.mongo_repository import MongoRepository
from workflow_tracking import update_entity_and_notify
from plugins.registry import WRITER_PLUGINS, TRANSFORMER_PLUGINS
from plugins.strategies.strategy_router import StrategyRouter
from plugins.strategies.field_validator import FieldValidator, MissingMandatoryFieldError
from ekyam_logging import get_logger

logger = logging.getLogger(__name__)
log = get_logger(__name__)


def to_json_safe(obj):
    """
    Recursively convert BSON/Mongo types to JSON-serializable equivalents so a
    payload (e.g. a WriterConfig template with ObjectId _id fields) can be sent
    through Celery's JSON task serializer. Plain values pass through unchanged.
    """
    if isinstance(obj, ObjectId):
        return str(obj)
    if isinstance(obj, Decimal128):
        return float(obj.to_decimal())
    if isinstance(obj, Decimal):
        return float(obj)
    if isinstance(obj, (datetime, date)):
        return obj.isoformat()
    if isinstance(obj, bytes):
        return obj.decode("utf-8", errors="replace")
    if isinstance(obj, dict):
        return {k: to_json_safe(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [to_json_safe(v) for v in obj]
    return obj

# HTTP status codes worth retrying.
_TRANSIENT_HTTP = {408, 425, 429, 500, 502, 503, 504}
# Exception types that always mean "retry".
_TRANSIENT_EXC = (KafkaError, ConnectionError, RequestException, socket.timeout, TimeoutError)


class TransientWriteError(Exception):
    """Signals the Celery task should retry (network/timeout, HTTP 429/5xx)."""

    def __init__(self, message, retry_after=None):
        super().__init__(message)
        self.retry_after = retry_after


class PermanentWriteError(Exception):
    """A non-retryable write failure (validation, 4xx, misconfiguration)."""


def safe_mark_failed(
    db_name: str,
    run_id: str,
    entity_id: str,
    error: str,
    repo=None,  # kept for call-site compatibility; no longer used
    step: str = "writer",
) -> None:
    """
    Centralized helper to mark a workflow entity as FAILED.

    Delegates to update_entity_and_notify so the entity's Slack message
    (entityNotification) and the workflow status update are also handled.
    Silently swallows exceptions.
    """
    update_entity_and_notify(
        db_name=db_name,
        run_id=run_id,
        entity_id=entity_id,
        status="FAILED",
        step=step,
        error=error,
    )


def _is_transient_exc(exc: Exception) -> bool:
    """Classify a raised exception as transient (retry) or permanent."""
    if isinstance(exc, MissingMandatoryFieldError):
        return False
    if isinstance(exc, _TRANSIENT_EXC):
        return True
    code = getattr(exc, "status_code", None) or getattr(exc, "status", None)
    if isinstance(code, int):
        return code in _TRANSIENT_HTTP
    return False  # unknown → permanent (fail fast, don't hammer the destination)


def _result_has_transient_error(result) -> bool:
    """Scan a strategy execute() result dict for any transient error code."""
    if not isinstance(result, dict):
        return False
    if result.get("status") == "error":
        try:
            return int(result.get("code", 0)) in _TRANSIENT_HTTP
        except (TypeError, ValueError):
            return False
    for r in result.get("results", []) or []:
        if isinstance(r, dict) and r.get("status") == "error":
            try:
                if int(r.get("code", 0)) in _TRANSIENT_HTTP:
                    return True
            except (TypeError, ValueError):
                continue
    return False


def _extract_retry_after(result):
    """Largest retry_after (seconds) among throttled (429) records, or None."""
    if not isinstance(result, dict):
        return None
    candidates = []
    if result.get("status") == "error" and result.get("retry_after") is not None:
        candidates.append(result.get("retry_after"))
    for r in result.get("results", []) or []:
        if isinstance(r, dict) and r.get("retry_after") is not None:
            candidates.append(r.get("retry_after"))
    numeric = []
    for c in candidates:
        try:
            numeric.append(float(c))
        except (TypeError, ValueError):
            continue
    return max(numeric) if numeric else None


async def push_via_strategy(
    connector_name: str,
    entity: str,
    data,
    template: dict,
    auth_context: dict,
    run_id: str = None,
    operation: str = "create",
    item_id: str = None,
    webhook_source: str = None,
    event_type: str = None,
):
    """Push via the generic Strategy Router. Returns execute()'s result dict (does not raise)."""
    router = StrategyRouter()
    strategy = router.resolve(connector_name, template)
    return await strategy.execute(
        data=data,
        template=template,
        entity=entity,
        auth_context=auth_context,
        run_id=run_id,
        operation=operation,
        item_id=item_id,
        connector_name=connector_name,
        webhook_source=webhook_source,
        event_type=event_type,
    )


async def push_to_destination(
    connector_name: str,
    entity: str,
    data,
    template: dict,
    auth_context: dict,
    run_id: str = None,
    operation: str = "create",
    item_id: str = None,
    webhook_source: str = None,
    event_type: str = None,
):
    """Legacy plugin push. Marks FAILED and re-raises on error."""
    writer_cls = WRITER_PLUGINS.get(connector_name)
    if not writer_cls:
        raise PermanentWriteError(f"Writer plugin not found for destination: {connector_name}")

    writer = writer_cls()
    try:
        return await writer.push(
            data=data,
            template=template,
            entity=entity,
            auth_context=auth_context,
            run_id=run_id,
            operation=operation,
            item_id=item_id,
            connector_name=connector_name,
            webhook_source=webhook_source,
            event_type=event_type,
        )
    except Exception as e:
        # Legacy destination write failed. Capture the stack + org context. The
        # re-raise is reclassified by the caller into transient (Celery retry) vs
        # permanent (terminal); the DLQ tag here marks it as a captured write failure.
        db_name = auth_context.get("db_name") if auth_context else None
        log.exception(
            "legacy destination push failed",
            extra={
                "connector": connector_name,
                "entity": entity,
                "item_id": item_id,
                "to_dlq": "dlq.writer",
            },
        )
        safe_mark_failed(db_name, run_id, item_id, str(e), repo=MongoRepository())
        raise


async def process_event(
    destination: str,
    entity: str,
    ekyam_data: dict,
    auth_context: dict,
    run_id: str,
    template: dict,
    operation: str = "create",
    item_id: Optional[str] = None,
    webhook_source: str = None,
    event_type: str = None,
):
    # ---- FORK: New Strategy Engine vs Legacy Engine ---- #
    writer_strategy = template.get("writer_strategy") or template.get("writer", {}).get("strategy", "")

    if writer_strategy in ("rest", "graphql"):
        from plugins.strategies.convert_to_destination_standard import ConvertToDestinationStandard
        from plugins.utility import unwrap_ekyam_item

        logger.info(
            f"Executing new Strategy Engine based on '{writer_strategy}' writer_strategy for {destination}"
        )

        # Resolve mandatory_fields from any supported location, in priority order:
        #   1. template.mandatory_fields                                  (doc TOP level — canonical)
        #   2. writer.<strategy>.entities.<entity>.mandatory_fields       (Scayle-style)
        #   3. writer.field_mappings.<entity>.mandatory_fields            (inside field mappings)
        #   4. field_mappings.<entity>.mandatory_fields                   (flat field mappings)
        _writer = template.get("writer", {}) or {}
        _strat_entity = _writer.get(writer_strategy, {}).get("entities", {}).get(entity, {}) or {}
        _wfm_entity = (_writer.get("field_mappings", {}) or {}).get(entity, {}) or {}
        _fm_entity = (template.get("field_mappings", {}) or {}).get(entity, {}) or {}
        _mandatory = (
            template.get("mandatory_fields")
            or _strat_entity.get("mandatory_fields")
            or (_wfm_entity.get("mandatory_fields") if isinstance(_wfm_entity, dict) else None)
            or (_fm_entity.get("mandatory_fields") if isinstance(_fm_entity, dict) else None)
            or []
        )

        # Determine entity cfg for validation
        entity_cfg = {
            "mandatory_fields": _mandatory,
            "external_id_field": template.get("external_id_field") or _strat_entity.get("external_id_field", "item_id")
        }

        mappings = template.get("field_mappings") or template.get("writer", {}).get("field_mappings", {}).get(entity, {})

        # Merge post_processing from BOTH locations so neither is silently lost:
        #   - top-level template.post_processing            (legacy / connector base)
        #   - entity-level field_mappings[entity].post_processing  (edited via the API)
        # Entity-level wins on key conflicts, so API edits are always respected
        # while any top-level base rules still apply for keys the entity doesn't set.
        if isinstance(mappings, dict):
            top_pp = template.get("post_processing")
            entity_pp = mappings.get("post_processing")
            if isinstance(top_pp, dict) or isinstance(entity_pp, dict):
                merged = {}
                if isinstance(top_pp, dict):
                    merged.update(top_pp)
                if isinstance(entity_pp, dict):
                    merged.update(entity_pp)
                mappings["post_processing"] = merged

        if operation == "delete":
            raw_item = unwrap_ekyam_item(ekyam_data)
            external_id_field = entity_cfg.get("external_id_field", "item_id")
            extracted_id = (
                raw_item.get("item_id")
                or raw_item.get("item", {}).get("item_id")
                or raw_item.get("product_id")
                or raw_item.get("id")
                or "unknown"
            )
            transformed_items = [{external_id_field: extracted_id}]
            if not item_id:
                item_id = extracted_id
        else:
            converter = ConvertToDestinationStandard(
                connector_name=destination,
                entity_name=entity,
                entity_mappings=mappings,
                ekyam_standard_data=ekyam_data
            )
            transformed_items = await converter.convert_batch(ekyam_data)

            # Validate mandatory fields only for creations (updates may be partial payloads from webhooks)
            if operation == "create":
                for item in transformed_items:
                    try:
                        FieldValidator().validate(item, entity_cfg, entity, destination)
                    except Exception as e:
                        logger.warning(f"Validation warning before strategy push: {str(e)}")
                        # Optionally we could fail here, but letting the strategy handle it is safer during migration

        # Push using the decoupled strategy task
        result = await push_via_strategy(
            connector_name=destination,
            entity=entity,
            data=transformed_items,
            template=template,
            auth_context=auth_context,
            run_id=run_id,
            operation=operation,
            item_id=item_id,
            webhook_source=webhook_source,
            event_type=event_type,
        )

        # The strategy engine already wrote COMPLETED/FAILED per record. Only escalate
        # transient failures so Celery retries; permanent failures stay FAILED.
        # Escalate transient (429/5xx) results to a Celery retry, carrying the wait hint.
        if _result_has_transient_error(result):
            raise TransientWriteError(
                f"Transient destination error for {destination}/{entity} item_id={item_id}: {result}",
                retry_after=_extract_retry_after(result),
            )

        return result

    # ---- LEGACY ENGINE (Fallback) ---- #
    if destination not in TRANSFORMER_PLUGINS:
        available = list(TRANSFORMER_PLUGINS.keys())
        safe_mark_failed(
            auth_context.get("db_name") if auth_context else None,
            run_id, item_id,
            f"Transformer plugin not found for '{destination}'. Available: {available}",
            repo=MongoRepository(),
        )
        # Terminal drop: no transformer/writer for this destination. Dead-letter it.
        log.error(
            "Transformer plugin not found — dropping write",
            extra={
                "connector": destination,
                "entity": entity,
                "item_id": item_id,
                "available": available,
                "to_dlq": "dlq.writer",
            },
        )
        return {"status": "error", "code": 400, "message": f"No transformer plugin for {destination}"}

    transformer_cls = TRANSFORMER_PLUGINS[destination]
    transformer = transformer_cls()

    # For delete operations, skip transformation — only need the external ID
    if operation == "delete":
        from plugins.utility import unwrap_ekyam_item

        raw_item = unwrap_ekyam_item(ekyam_data)
        external_id_field = (
            template.get("writer", {})
            .get("rest", {})
            .get("entities", {})
            .get(entity, {})
            .get("external_id_field", "item_id")
        )
        extracted_id = (
            raw_item.get("item_id")
            or raw_item.get("item", {}).get("item_id")
            or raw_item.get("product_id")
            or raw_item.get("id")
            or "unknown"
        )
        transformed_items = [{external_id_field: extracted_id}]
        log.info("Built delete items", extra={"transformed_items": transformed_items})

        if not item_id:
            item_id = extracted_id
    else:
        transformed_items = await transformer.transform_batch(
            source_data=ekyam_data, template=template, entity=entity
        )
        log.info("Transformed items", extra={"transformed_items": transformed_items})

    try:
        result = await push_to_destination(
            connector_name=destination,
            entity=entity,
            data=transformed_items,
            template=template,
            auth_context=auth_context,
            run_id=run_id,
            operation=operation,
            item_id=item_id,
            webhook_source=webhook_source,
            event_type=event_type,
        )
    except Exception as e:
        # push_to_destination already marked FAILED. Escalate only transient errors.
        if _is_transient_exc(e):
            raise TransientWriteError(str(e)) from e
        # Permanent: terminal for this entity (no retry). Dead-letter it (org-tagged,
        # with stack) so the dropped write is queryable rather than silent.
        log.exception(
            "permanent write failure — dropping write",
            extra={
                "connector": destination,
                "entity": entity,
                "item_id": item_id,
                "to_dlq": "dlq.writer",
            },
        )
        return {"status": "error", "code": 400, "message": str(e)}

    # Legacy writers signal throttle (429) / transient 5xx in the result too — escalate to a retry.
    if _result_has_transient_error(result):
        raise TransientWriteError(
            f"Transient destination error for {destination}/{entity} item_id={item_id}: {result}",
            retry_after=_extract_retry_after(result),
        )
    return result
