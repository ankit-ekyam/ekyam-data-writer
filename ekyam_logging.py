"""
ekyam_logging — shared structured JSON logging for the Ekyam pipeline.

VENDORED MODULE: keep this file byte-for-byte identical across all services
(data_reader, data_writer, transformation, workflow, connector). It has no
third-party dependencies so it can be copied as-is.

What it does
------------
Emits ONE JSON object per log line to stdout, automatically enriched with the
per-request context (org_id, correlation_id, workflow_run_id, connector, ...)
via contextvars. Any ``logger.*`` call made while that context is set inherits
the org context — so you do NOT have to thread org_id through every function.
This is what lets a single OpenObserve query ``WHERE org_id = 'X'`` return a
coherent cross-service timeline (see PER_ORG_LOG_AGGREGATION_DESIGN.md).

Usage
-----
    from ekyam_logging import (
        configure_logging, get_logger, set_log_context, clear_log_context,
        normalize_workflow_id,
    )

    configure_logging(service="data-reader")          # once, at startup
    log = get_logger(__name__)

    # at a consumer/request entry point, stamp the context from Kafka metadata:
    wf_id, destination = normalize_workflow_id(meta.get("workflow_id"))
    set_log_context(
        org_id=meta.get("org_id"), org_name=meta.get("org_name"),
        correlation_id=meta.get("correlation_id"),
        workflow_run_id=meta.get("workflow_run_id"),
        connector=connector_name, entity=entity_name, event_type=event_type,
    )
    try:
        log.info("Processing batch", extra={"count": 50})
        ...
    except Exception:
        log.exception("batch failed", extra={"to_dlq": "dlq.reader"})  # error_type + stack auto-added
    finally:
        clear_log_context()
"""
import contextvars
import json
import logging
import sys
from datetime import datetime, timezone

_SERVICE = "unknown"
_ctx: "contextvars.ContextVar[dict]" = contextvars.ContextVar("ekyam_log_ctx", default={})

# LogRecord attributes that are built-in; anything else passed via extra={...}
# is treated as a structured field and merged into the JSON output.
_RESERVED = set(vars(logging.makeLogRecord({})).keys()) | {"taskName", "message", "asctime"}


def normalize_workflow_id(workflow_id):
    """Collapse the str-vs-{workflow_id, destination} ambiguity into a single
    shape. Returns (workflow_id_str, destination_str)."""
    if isinstance(workflow_id, dict):
        return (
            str(workflow_id.get("workflow_id", "") or ""),
            str(workflow_id.get("destination", "") or ""),
        )
    return str(workflow_id or ""), ""


def set_log_context(**fields):
    """Merge non-None fields into the current logging context (per thread/task)."""
    cur = dict(_ctx.get())
    for key, value in fields.items():
        if value is not None and value != "":
            cur[key] = value
    _ctx.set(cur)


def clear_log_context():
    """Reset the logging context. Call in a ``finally`` at the entry point."""
    _ctx.set({})


def get_log_context():
    """Return a copy of the current logging context (handy for threads)."""
    return dict(_ctx.get())


class JsonFormatter(logging.Formatter):
    """Render a LogRecord as a single-line JSON object with the canonical schema."""

    def format(self, record: logging.LogRecord) -> str:
        out = {
            "ts": datetime.fromtimestamp(record.created, tz=timezone.utc)
            .isoformat()
            .replace("+00:00", "Z"),
            "level": record.levelname,
            "service": _SERVICE,
            "logger": record.name,
            "msg": record.getMessage(),
        }

        # Propagated per-request context (org_id, correlation_id, ...).
        out.update(_ctx.get())

        # Exceptions become structured error_type + stack — the "why" of a failure.
        if record.exc_info:
            exc_type = record.exc_info[0]
            out["error_type"] = getattr(exc_type, "__name__", str(exc_type))
            out["stack"] = self.formatException(record.exc_info)

        # Arbitrary structured fields supplied via logger.x(..., extra={...}).
        for key, value in record.__dict__.items():
            if key not in _RESERVED and key not in out and not key.startswith("_"):
                out[key] = value

        return json.dumps(out, default=str, ensure_ascii=False)


def configure_logging(service: str, level: int = logging.INFO):
    """Install the JSON formatter on the root logger. Call once at startup.

    Replaces any pre-existing handlers (e.g. logging.basicConfig) so we don't
    double-emit, and quiets chatty third-party libraries.
    """
    global _SERVICE
    _SERVICE = service

    root = logging.getLogger()
    root.setLevel(level)
    for handler in list(root.handlers):
        root.removeHandler(handler)

    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    root.addHandler(handler)

    for noisy in ("kafka", "urllib3", "pymongo", "asyncio"):
        logging.getLogger(noisy).setLevel(logging.WARNING)


def get_logger(name: str = None) -> logging.Logger:
    """Return a logger; defaults to the service-named root logger."""
    return logging.getLogger(name or _SERVICE)
