"""Shared per-record retry replay.

Both the single-record retry endpoint (``POST /writer-retry`` in ``main.py``)
and the bulk-retry Celery worker (``tasks.retry_entity_task``) need to replay
one FAILED writer entity through ``process_event()``. The logic — fetch the
entity payload, template and auth, reconstruct the ``ekyam_data`` envelope and
push to the destination — is identical, so it lives here in one place.

``replay_failed_entity`` performs every step EXCEPT the destination push's own
exception handling: it lets exceptions from ``process_event`` propagate so each
caller can map them appropriately (the endpoint → HTTP 502; the Celery task →
transient-retry vs. terminal-failure classification, exactly like
``write_entity_task``). All *pre-push* terminal conditions (record not found,
not retryable, missing template/auth/data) are returned as a structured result
dict instead of raising.
"""
import logging

logger = logging.getLogger(__name__)


class ReplayResult(dict):
    """Lightweight structured result. Behaves as a dict for JSON responses.

    Keys: ok (bool), code (str), http_status (int), message (str).
    """

    @property
    def ok(self) -> bool:
        return bool(self.get("ok"))


def _result(ok: bool, code: str, http_status: int, message: str) -> ReplayResult:
    return ReplayResult(ok=ok, code=code, http_status=http_status, message=message)


async def replay_failed_entity(
    mongo_operation,
    org_id: str,
    run_id: str,
    entity_id: str,
    operation: str = "create",
    allowed_statuses=("FAILED",),
) -> ReplayResult:
    
    from write_pipeline import process_event

    retry_info = await mongo_operation.retry_details(org_id, run_id, entity_id)
    if not retry_info:
        return _result(
            False, "ENTITY_NOT_FOUND", 404,
            f"No workflow run entity found for run_id={run_id}, entity_id={entity_id}",
        )

    entityId, entity_type, current_step, db_name, org_name, status = retry_info

    if current_step != "writer" or status not in allowed_statuses:
        message = (
            f"This record can't be retried yet. Retry is only available for records "
            f"that failed during the writer step. This one is currently at the "
            f"'{current_step}' step with status '{status}'."
        )
        mongo_operation.update_entity_error(db_name, run_id, message, entity_id=entityId)
        return _result(False, "NOT_RETRYABLE", 400, message)

    run_info = await mongo_operation.get_run_destination(run_id, db_name)
    if not run_info:
        message = f"No workflow run found for run_id={run_id}"
        mongo_operation.update_entity_error(db_name, run_id, message, entity_id=entityId)
        return _result(False, "RUN_NOT_FOUND", 404, message)

    destination = run_info["destination"]
    workflow_id = run_info["workflow_id"]

    logger.info(
        f"[retry] entity={entityId} type={entity_type} destination={destination} "
        f"workflow_id={workflow_id}"
    )

    entity_doc = await mongo_operation.get_retry_data(entityId, entity_type, db_name)
    if not entity_doc:
        message = f"No entity data found for entityId={entityId}, type={entity_type}"
        mongo_operation.update_entity_error(db_name, run_id, message, entity_id=entityId)
        return _result(False, "ENTITY_DATA_NOT_FOUND", 404, message)

    template = mongo_operation.get_template(
        destination=destination,
        entity=entity_type,
        org_id=org_id,
        workflow_id=workflow_id,
    )
    if not template:
        message = f"No template found for {destination}/{entity_type}"
        mongo_operation.update_entity_error(db_name, run_id, message, entity_id=entityId)
        return _result(False, "NO_TEMPLATE", 500, message)

    auth_context = await mongo_operation.get_auth_credentials(
        db_name=db_name,
        org_id=org_id,
        connector_name=destination,
    )
    if not auth_context:
        message = f"No auth credentials found for {destination}"
        mongo_operation.update_entity_error(db_name, run_id, message, entity_id=entityId)
        return _result(False, "NO_AUTH", 500, message)

    auth_context["db_name"] = db_name
    auth_context["org_id"] = org_id
    auth_context["connector_name"] = destination

    ekyam_data = {
        "metadata": {
            "workflow_run_id": run_id,
            "workflow_id": workflow_id,
            "connector_name": destination,
            "entity_name": entity_type,
            "entity_id": entityId,
            "org_id": org_id,
            "org_name": org_name,
            "event_type": operation,
        },
        "payload": {
            "data": {
                "ekyam_standard": entity_doc.get("ekyam_standard", {}),
                "custom": entity_doc.get("custom", {}),
            }
        },
    }

    try:
        await process_event(
            destination=destination,
            entity=entity_type,
            ekyam_data=ekyam_data,
            auth_context=auth_context,
            run_id=run_id,
            template=template,
            operation=operation,
            item_id=entityId,
            webhook_source="",
            event_type=operation,
        )
    except Exception as e:
        # Record the error, then let it propagate so the caller can classify it
        # (transient → Celery retry; permanent → terminal failure / HTTP 502).
        mongo_operation.update_entity_error(
            db_name, run_id, f"Retry push failed for run_id={run_id}: {e}",
            entity_id=entityId,
        )
        raise

    return _result(True, "RETRIED", 200, "Retry triggered")
