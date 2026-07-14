"""
Org-aware Slack notification service for data_writer_service.

Reads slack_config from the org's MongoDB database and sends notifications
based on per-workflow notification settings.

Three notification flags per workflow:
  - workflowNotification      → workflow-level status card
  - entityNotification        → one message per entity in the run
  - entityStatusNotification  → aggregate counts (total / completed / failed / skipped / processing)
"""

import logging
import queue
import threading

import requests

logger = logging.getLogger(__name__)

SLACK_POST_MESSAGE_URL = "https://slack.com/api/chat.postMessage"


# ──────────────────── Ordered delivery dispatcher ────────────────────
# A single background thread drains this FIFO queue and posts to Slack one
# job at a time, so notifications arrive in the order they were enqueued
# (workflow RUNNING → entities → summary → workflow COMPLETED). The previous
# thread-per-message approach raced and delivered messages out of order.
_dispatch_queue: "queue.Queue" = queue.Queue()
_dispatch_lock = threading.Lock()
_dispatch_thread = None


def _dispatch_worker():
    while True:
        job = _dispatch_queue.get()
        try:
            job()
        except Exception as ex:
            logger.warning(f"[OrgSlackService] notification job failed: {ex}")
        finally:
            _dispatch_queue.task_done()


def _ensure_dispatcher():
    """Start the dispatcher thread once per process (lazily, thread-safe)."""
    global _dispatch_thread
    if _dispatch_thread is not None and _dispatch_thread.is_alive():
        return
    with _dispatch_lock:
        if _dispatch_thread is None or not _dispatch_thread.is_alive():
            t = threading.Thread(
                target=_dispatch_worker, name="slack-dispatch", daemon=True
            )
            t.start()
            _dispatch_thread = t

# Cross-pod dedup window. The same logical notification (channel + structured
# dedup id) is sent at most once within this window, even if the underlying
# work is reprocessed by another pod (Celery redelivery, Kafka rebalance).
SLACK_DEDUP_TTL_SECONDS = 3600

# Entity notifications are batched: each Slack message packs up to
# ENTITY_LINES_PER_MESSAGE entities, and the number of messages is capped at
# MAX_ENTITY_MESSAGES. This bounds a run to at most MAX_ENTITY_MESSAGES
# postMessage calls regardless of entity count, so a large catalog sync can't
# fan out into thousands of sequential calls and trip Slack's rate limit (429).
# Entities beyond the cap are folded into a trailing "…and N more" line.
ENTITY_LINES_PER_MESSAGE = 25
MAX_ENTITY_MESSAGES = 4

STATUS_ICON = {
    "PROCESSING": "🔄",
    "RUNNING": "▶️",
    "COMPLETED": "✅",
    "FAILED": "❌",
    "STOP": "⏹️",
    "SKIPPED": "⏭️",
    "PENDING": "⏳",
}


class OrgSlackService:
    """
    Sends Slack notifications using the org's own token and channel settings
    from the slack_config collection in the org database.
    """

    def __init__(self, db):
        self.db = db
        self._config = None

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _load_config(self):
        if self._config is None:
            self._config = self.db["slack_config"].find_one({}) or {}
        return self._config

    def _is_connected(self):
        return self._load_config().get("status") == "connected"

    def _get_token(self):
        return self._load_config().get("slackToken")

    def _get_notification_settings(self, workflow_id):
        config = self._load_config()
        for entry in config.get("workflowNotifications", []):
            if entry.get("workflowId") == workflow_id:
                return entry
        return None

    def _claim_dedup_key(self, channel_id, dedup_id):
        """
        Atomically claim a one-time send slot for this message in shared Redis.

        ``dedup_id`` is a compact, structured identity for the message (e.g.
        ``wf:<runId>:<status>``) — NOT the rendered text. Returns True if this
        caller won the claim (safe to post), False if the same id was already
        claimed within SLACK_DEDUP_TTL_SECONDS. Fails OPEN: if Redis is
        unreachable we return True and post anyway.
        """
        try:
            from redis_client import get_redis

            key = f"slack:dedup:{channel_id}:{dedup_id}"
            # SET NX EX → only the first caller across all pods gets True.
            won = get_redis().set(key, "1", nx=True, ex=SLACK_DEDUP_TTL_SECONDS)
            if not won:
                logger.info(f"[OrgSlackService] Duplicate Slack message suppressed (key={key})")
            return bool(won)
        except Exception as ex:
            logger.warning(
                f"[OrgSlackService] Redis dedup check failed — posting without dedup: {ex}"
            )
            return True

    def _post(self, token, channel_id, text, blocks=None, dedup_id=None):
        """Post a message via the Slack Web API (chat.postMessage) over HTTP.

        When ``dedup_id`` is given, the message is sent at most once per
        (channel, dedup_id) within SLACK_DEDUP_TTL_SECONDS across all pods.
        """
        if dedup_id is not None and not self._claim_dedup_key(channel_id, dedup_id):
            return
        try:
            payload = {"channel": channel_id, "text": text}
            if blocks:
                payload["blocks"] = blocks
            response = requests.post(
                SLACK_POST_MESSAGE_URL,
                json=payload,
                headers={"Authorization": f"Bearer {token}"},
                timeout=10,
            )
            result = response.json()
            if not result.get("ok"):
                logger.warning(f"[OrgSlackService] Slack API error: {result.get('error')}")
        except Exception as ex:
            logger.warning(f"[OrgSlackService] Slack post failed: {ex}")

    # ------------------------------------------------------------------
    # Message builders
    # ------------------------------------------------------------------

    def _send_workflow_status(self, token, channel_id, workflow_run):
        """workflowNotification — workflow-level status message."""
        status = workflow_run.get("status", "")
        icon = STATUS_ICON.get(status, "ℹ️")
        variables = workflow_run.get("variables") or {}
        source = variables.get("source") or workflow_run.get("source")
        destination = variables.get("destination") or workflow_run.get("destination")

        text = (
            f"{icon} *Workflow* `{workflow_run.get('workflowName')}` "
            f"| Run ID: `{workflow_run.get('runId')}` "
            f"| Status: `{status}` "
            f"| Trigger: `{workflow_run.get('triggerType')}` "
            f"| Source: `{source}` "
            f"| Destination: `{destination}`"
        )
        dedup_id = f"wf:{workflow_run.get('runId')}:{status}"
        self._post(token, channel_id, text=text, dedup_id=dedup_id)

    def _send_entity_notifications(self, token, channel_id, run_id, entity_ids=None):
        """entityNotification — entity-level status, batched into a few messages.

        Each Slack message packs up to ENTITY_LINES_PER_MESSAGE entities and the
        number of messages is capped at MAX_ENTITY_MESSAGES, so a large run can't
        fan out into thousands of postMessage calls (Slack 429). Entities beyond
        the cap are summarized as a trailing "…and N more" line.

        When entity_ids is provided, only those entities are notified
        (e.g. the entity whose status just changed), not every entity
        in the run. entityId may be stored as a string or a number
        depending on which service created the document, so both forms
        are matched.
        """
        query = {"runId": run_id}

        if entity_ids:
            possible_values = []
            for eid in entity_ids:
                if eid is None:
                    continue
                possible_values.append(eid)
                as_str = str(eid)
                if as_str not in possible_values:
                    possible_values.append(as_str)
                if as_str.isdigit() and int(as_str) not in possible_values:
                    possible_values.append(int(as_str))
            if not possible_values:
                return

            query["entityId"] = {"$in": possible_values}
        entities = list(self.db["workflow_run_entities"].find(query))
        if not entities:
            logger.warning(
                f"[OrgSlackService] No workflow_run_entities matched "
                f"run_id={run_id!r} entity_ids={entity_ids!r}; entity notification skipped"
            )
            return

        total = len(entities)
        max_shown = ENTITY_LINES_PER_MESSAGE * MAX_ENTITY_MESSAGES
        shown = entities[:max_shown]
        remaining = total - len(shown)

        for start in range(0, len(shown), ENTITY_LINES_PER_MESSAGE):
            chunk = shown[start:start + ENTITY_LINES_PER_MESSAGE]
            first_line, last_line = start + 1, start + len(chunk)

            lines = [
                f"{STATUS_ICON.get(e.get('status', ''), 'ℹ️')} `{e.get('entityId')}` "
                f"| Type: `{e.get('entityType')}` "
                f"| Step: `{e.get('currentStep')}` "
                f"| Status: `{e.get('status', '')}`"
                for e in chunk
            ]

            is_last_chunk = (start + ENTITY_LINES_PER_MESSAGE) >= len(shown)
            if is_last_chunk and remaining > 0:
                lines.append(f"…and {remaining} more (see Entity Summary)")

            header = f"*Entities* (run `{run_id}`) — {first_line}–{last_line} of {total}"
            text = header + "\n" + "\n".join(lines)

            # Compact, stable dedup id: same chunk + same statuses dedups on
            # reprocessing; a status change re-sends.
            ids = [str(e.get("entityId")) for e in chunk]
            status_fp = "".join((e.get("status", "") or "?")[:1] for e in chunk)
            dedup_id = f"entgrp:{run_id}:{first_line}-{last_line}:{ids[0]}:{ids[-1]}:{status_fp}"

            self._post(token, channel_id, text=text, dedup_id=dedup_id)

    def _send_entity_status_summary(self, token, channel_id, run_id, workflow_run):
        """entityStatusNotification — aggregate entity counts for the run."""
        pipeline = [
            {"$match": {"runId": run_id}},
            {"$group": {"_id": "$status", "count": {"$sum": 1}}},
        ]
        counts = {
            r["_id"]: r["count"]
            for r in self.db["workflow_run_entities"].aggregate(pipeline)
        }
        total = sum(counts.values())

        latest = self.db["workflow_run_entities"].find_one(
            {"runId": run_id}, sort=[("updatedAt", -1)]
        )
        current_step = (latest or {}).get("currentStep") or "N/A"

        text = (
            f"📊 *Entity Summary* `{workflow_run.get('workflowName')}` "
            f"| Step: `{current_step}` "
            f"| Total: `{total}` "
            f"| ✅ Completed: `{counts.get('COMPLETED', 0)}` "
            f"| ❌ Failed: `{counts.get('FAILED', 0)}` "
            f"| ⏭️ Skipped: `{counts.get('SKIPPED', 0)}` "
            f"| 🔄 Processing: `{counts.get('PROCESSING', 0)}`"
        )
        # Include the counts in the id so an unchanged summary dedups, but a
        # genuinely-updated summary (more entities done) still goes through.
        dedup_id = (
            f"sum:{run_id}:{total}:{counts.get('COMPLETED', 0)}:"
            f"{counts.get('FAILED', 0)}:{counts.get('SKIPPED', 0)}:"
            f"{counts.get('PROCESSING', 0)}"
        )
        self._post(token, channel_id, text=text, dedup_id=dedup_id)

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def notify(
        self,
        workflow_id,
        workflow_run,
        send_workflow=True,
        send_entity=True,
        send_entity_summary=False,
        entity_ids=None,
    ):
        """
        Dispatch notifications for a workflow event.

        Args:
            workflow_id: Used to look up per-workflow notification settings.
            workflow_run: The full workflow_runs document.
            send_workflow: Allow workflowNotification to fire (default True).
            send_entity: Allow entityNotification to fire (default True).
            send_entity_summary: Allow entityStatusNotification to fire (default False,
                                 set True on terminal COMPLETED/FAILED events).
            entity_ids: When provided, the entityNotification covers only these
                        entities (e.g. the one just updated) rather than all.
        """
        if not self._is_connected():
            return

        settings = self._get_notification_settings(workflow_id)
        if not settings:
            return

        channel_id = settings.get("selectedChannelId")
        if not channel_id:
            return

        token = self._get_token()
        if not token:
            return

        run_id = workflow_run.get("runId")

        # Order within a single event: per-entity messages first, then the
        # workflow-status line, then the aggregate summary last — matching the
        # required delivery order: all entity notifications → workflow status
        # → summary.
        if send_entity and settings.get("entityNotification"):
            self._send_entity_notifications(token, channel_id, run_id, entity_ids)

        if send_workflow and settings.get("workflowNotification"):
            self._send_workflow_status(token, channel_id, workflow_run)

        if send_entity_summary and settings.get("entityStatusNotification"):
            self._send_entity_status_summary(token, channel_id, run_id, workflow_run)

    def notify_async(
        self,
        workflow_id,
        workflow_run,
        send_workflow=True,
        send_entity=True,
        send_entity_summary=False,
        entity_ids=None,
    ):
        """Enqueue a notification for ordered, fire-and-forget delivery.

        All notifications go through a single background dispatcher thread and
        are sent in FIFO order, so they arrive in Slack in the order they were
        enqueued instead of racing each other as separate threads.
        """
        _ensure_dispatcher()
        _dispatch_queue.put(
            lambda: self.notify(
                workflow_id,
                workflow_run,
                send_workflow=send_workflow,
                send_entity=send_entity,
                send_entity_summary=send_entity_summary,
                entity_ids=entity_ids,
            )
        )
