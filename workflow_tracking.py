"""
Centralized workflow tracking for data_writer_service.

Replaces direct MongoRepository().update_workflow_entity_run() calls so that
every entity status change also:
  1. Finalises the run via _check_and_complete_run (mongo_repository), which
     marks the workflow COMPLETED/FAILED ONLY once every entity is terminal.
     A single failed entity does NOT flip the run to FAILED while siblings
     are still PROCESSING — the run stays active until all entities settle.
  2. Sends Slack notifications based on per-workflow settings in slack_config.

Notification behaviour:
  - Per-entity update    → entityNotification, coalesced per run and sent as
    batched messages (matching data_reader_service) rather than one message
    per entity, since the writer updates one entity per Kafka message
  - Workflow terminal    → workflowNotification + entityStatusNotification,
    sent once when every entity has reached a terminal status. The capstone is
    NOT sent inline by the finalizing worker: sibling workers may still be
    buffering their own just-finalised entities, and sending now would race
    those stragglers to land AFTER the workflow/summary. Instead it is
    registered as a pending capstone and sent by the idle flusher only once the
    run's entity buffer has fully drained and gone idle, guaranteeing every
    entity notification is enqueued first.

Delivery order per run: all entity notifications → workflow status → summary.
"""

import logging
import threading
import time

from models.mongo_repository import MongoRepository
from notification.slack.org_slack_service import (
    ENTITY_LINES_PER_MESSAGE,
    MAX_ENTITY_MESSAGES,
    OrgSlackService,
)

logger = logging.getLogger(__name__)

ERROR_PREFIX = "data_writer:"

# ──────────────────── Per-entity notification batching ────────────────────
# The writer updates entity status one record at a time (update_entity_and_notify
# is called per entity from every plugin/strategy), so notifying immediately
# would fan out into one Slack message per entity and trip Slack's rate limit
# (429) on a large catalog sync. To match data_reader_service — which notifies a
# whole page of entity ids at once — we coalesce entity ids per run into a buffer
# and flush them as batched messages via OrgSlackService._send_entity_notifications
# (which packs many ids into a few messages).
#
# A buffer flushes when it reaches ENTITY_BATCH_FLUSH_SIZE (a full set of batched
# messages, no truncation), when the run reaches a terminal status, or after it
# has been idle for ENTITY_BATCH_IDLE_SECONDS (drained by a background thread so a
# trailing partial batch still gets sent).
ENTITY_BATCH_FLUSH_SIZE = ENTITY_LINES_PER_MESSAGE * MAX_ENTITY_MESSAGES
ENTITY_BATCH_IDLE_SECONDS = 3.0

_buffer_lock = threading.Lock()
# (db_name, run_id) -> {"entity_ids": [str, ...], "last_add": monotonic_ts}
_entity_buffers: dict = {}
# (db_name, run_id) -> {"ready_at": monotonic_ts}
# A run whose terminal status has been claimed, waiting for its entity buffer to
# drain and go idle before the workflow-status + summary capstone is sent.
_pending_capstones: dict = {}
_flusher_thread = None


def _flush_entity_buffer(db_name: str, run_id: str, entity_ids: list) -> None:
    """Send one batched entity notification for the given run. Never raises."""
    if not entity_ids:
        return
    try:
        db = _get_db(db_name)
        workflow_run = db["workflow_runs"].find_one({"runId": run_id})
        _notify(
            db,
            workflow_run,
            send_workflow=False,
            send_entity=True,
            send_entity_summary=False,
            entity_ids=entity_ids,
        )
    except Exception as ex:
        logger.warning(
            f"[workflow_tracking] entity batch flush failed run_id={run_id}: {ex}"
        )


def _send_capstone(db_name: str, run_id: str) -> None:
    """Send a run's terminal capstone (workflow status + summary). Never raises."""
    try:
        db = _get_db(db_name)
        workflow_run = db["workflow_runs"].find_one({"runId": run_id})
        _notify(
            db,
            workflow_run,
            send_workflow=True,
            send_entity=False,
            send_entity_summary=True,
        )
    except Exception as ex:
        logger.warning(
            f"[workflow_tracking] capstone send failed run_id={run_id}: {ex}"
        )


def _flusher_loop() -> None:
    """Drain idle entity buffers, then send any capstone whose run has gone idle.

    A pending capstone fires only once its run's entity buffer is fully drained
    and idle (ready_at tracks the buffer's last_add + idle window, refreshed on
    every entity added). Entity flushes are enqueued before capstones in the
    same pass, so per run the order is: all entity notifications → capstone
    (workflow status → summary).
    """
    while True:
        time.sleep(ENTITY_BATCH_IDLE_SECONDS)
        now = time.monotonic()
        ready_buffers = []
        ready_capstones = []
        with _buffer_lock:
            for key, buf in list(_entity_buffers.items()):
                if now - buf["last_add"] >= ENTITY_BATCH_IDLE_SECONDS:
                    ready_buffers.append((key, buf["entity_ids"]))
                    del _entity_buffers[key]
            for key, cap in list(_pending_capstones.items()):
                # Wait until the run's entity buffer has fully drained (not in
                # _entity_buffers after the sweep above) and the idle window has
                # elapsed, so every entity notification — including a concurrent
                # straggler that keeps pushing ready_at forward — is enqueued
                # before the capstone.
                if key in _entity_buffers:
                    continue
                if now >= cap["ready_at"]:
                    ready_capstones.append(key)
                    del _pending_capstones[key]
        for (db_name, run_id), entity_ids in ready_buffers:
            _flush_entity_buffer(db_name, run_id, entity_ids)
        for db_name, run_id in ready_capstones:
            _send_capstone(db_name, run_id)


def _ensure_flusher() -> None:
    """Start the idle-flusher thread once per process (lazily, thread-safe)."""
    global _flusher_thread
    if _flusher_thread is not None and _flusher_thread.is_alive():
        return
    with _buffer_lock:
        if _flusher_thread is None or not _flusher_thread.is_alive():
            t = threading.Thread(
                target=_flusher_loop, name="slack-entity-flush", daemon=True
            )
            t.start()
            _flusher_thread = t


def _buffer_entity_notification(db_name: str, run_id: str, entity_id) -> None:
    """Append an entity id to its run's buffer; flush inline once it fills up."""
    to_flush = None
    with _buffer_lock:
        key = (db_name, run_id)
        buf = _entity_buffers.get(key)
        if buf is None:
            buf = {"entity_ids": [], "last_add": time.monotonic()}
            _entity_buffers[key] = buf
        buf["entity_ids"].append(str(entity_id))
        buf["last_add"] = time.monotonic()
        # If this run's terminal capstone is already pending, push it back so it
        # still lands after this just-buffered entity (covers a straggler that
        # arrives in the window between finalisation and the capstone firing).
        cap = _pending_capstones.get(key)
        if cap is not None:
            cap["ready_at"] = buf["last_add"] + ENTITY_BATCH_IDLE_SECONDS
        if len(buf["entity_ids"]) >= ENTITY_BATCH_FLUSH_SIZE:
            to_flush = buf["entity_ids"]
            del _entity_buffers[key]
    if to_flush:
        _flush_entity_buffer(db_name, run_id, to_flush)
    _ensure_flusher()


def _register_capstone(db_name: str, run_id: str) -> None:
    """Mark a finalised run's capstone as pending, to be sent once idle.

    ready_at is seeded from the run's current entity-buffer activity (or now,
    if nothing is buffered) plus the idle window, so the capstone waits for the
    buffer to drain. Each subsequent buffered entity pushes ready_at forward.
    """
    with _buffer_lock:
        key = (db_name, run_id)
        buf = _entity_buffers.get(key)
        base = buf["last_add"] if buf else time.monotonic()
        _pending_capstones[key] = {"ready_at": base + ENTITY_BATCH_IDLE_SECONDS}
    _ensure_flusher()


def _prefix_error(error: str) -> str:
    if not error:
        return error
    return error if error.startswith(ERROR_PREFIX) else f"{ERROR_PREFIX} {error}"


def _get_db(db_name: str):
    """Return a synchronous PyMongo database handle for the org DB."""
    repo = MongoRepository()
    return repo.mongo_connect(db_name)


def _notify(db, workflow_run, send_workflow=True, send_entity=True, send_entity_summary=False, entity_ids=None):
    """Fire-and-forget Slack notification. Never raises.

    entity_ids: when provided, the entityNotification is limited to only
    those entities (e.g. the one just updated) instead of every entity
    in the run.
    """
    try:
        if not workflow_run:
            return
        workflow_id = workflow_run.get("workflowId")
        if not workflow_id:
            return
        OrgSlackService(db).notify_async(
            workflow_id,
            workflow_run,
            send_workflow=send_workflow,
            send_entity=send_entity,
            send_entity_summary=send_entity_summary,
            entity_ids=entity_ids,
        )
    except Exception as ex:
        logger.warning(f"[workflow_tracking] Slack dispatch failed: {ex}")


def update_entity_and_notify(
    db_name: str,
    run_id: str,
    entity_id: str,
    status: str,
    step: str = None,
    current_step: str = None,
    error: str = None,
    metadata: dict = None,
) -> None:
    """
    Update a single entity's status then send Slack notifications.

    Drop-in replacement for MongoRepository().update_workflow_entity_run():
    accepts both `step` and `current_step` (alias) so existing call sites
    can switch to this function by name only.

    - Always updates workflow_run_entities.
    - Sends the entity's status to Slack on every update, if the workflow's
      entityNotification setting is enabled (checked inside OrgSlackService).
    - Does NOT flip the run to FAILED on a single entity failure: the run
      stays active (RUNNING/PROCESSING/PENDING) while any entity is still
      processing.
    - When _check_and_complete_run (called inside update_workflow_entity_run)
      sees every entity terminal, it flips the run to FAILED (if any entity
      failed) or COMPLETED, and this sends the workflow status + entity
      summary ONCE (per-entity messages were already sent above, so they are
      not resent).

    Silently swallows all exceptions — tracking must never crash the writer.
    """
    if not (db_name and run_id and entity_id):
        return

    resolved_step = step or current_step or "data_writer:writer"

    try:
        db = _get_db(db_name)

        # ── 1. Update entity status ──────────────────────────────────
        # Finalisation (counter sync, terminal status flip, atomic one-time
        # notification claim) happens inside via _check_and_complete_run.
        # finalized_status is the run's final status when THIS call won the
        # claim, else None.
        repo = MongoRepository()
        _, finalized_status = repo.update_workflow_entity_run(
            db_name=db_name,
            run_id=run_id,
            entity_id=str(entity_id),
            status=status,
            current_step=resolved_step,
            error=_prefix_error(error) if error else None,
            metadata=metadata or {},
        )

        # ── 2. Run status is NOT flipped here ────────────────────────
        # A single entity failing must NOT mark the whole run FAILED while
        # its siblings are still PROCESSING — the run stays in its active
        # status (RUNNING/PROCESSING/PENDING) until EVERY entity reaches a
        # terminal state. _check_and_complete_run (called inside
        # update_workflow_entity_run above) performs the only run-level
        # status transition: once no entity is left processing it flips the
        # run to FAILED if any entity failed, else COMPLETED.

        # ── 2b. Buffer the per-entity message ────────────────────────
        # Coalesce entity ids per run and flush them as batched messages
        # (matching data_reader_service, which notifies a whole page of
        # entity ids at once) instead of one Slack message per entity.
        _buffer_entity_notification(db_name, run_id, entity_id)

        # ── 3. Terminal capstone (deferred) ──────────────────────────
        # Completion detection lives solely in _check_and_complete_run;
        # only the call that won its atomic claim registers the capstone.
        # We do NOT send it inline: sibling workers may still be buffering
        # their own just-finalised entities (their status is already in
        # Mongo — that is why the run counts as finalised — but they have
        # not reached the buffer step yet), and sending now would race those
        # stragglers to land AFTER the workflow/summary. Registering a pending
        # capstone lets the idle flusher send it only once the run's entity
        # buffer has drained and gone idle, so every entity notification is
        # enqueued first.
        if finalized_status:
            _register_capstone(db_name, run_id)

    except Exception as ex:
        logger.error(f"[update_entity_and_notify] run_id={run_id} entity_id={entity_id}: {ex}")
