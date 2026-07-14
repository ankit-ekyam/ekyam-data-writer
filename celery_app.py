import os

from celery import Celery
from celery.signals import worker_process_init
from dotenv import load_dotenv, find_dotenv

from ekyam_logging import configure_logging

# The Celery worker boots via `celery -A celery_app worker` and never imports
# main.py (where load_dotenv runs today). Load .env here so the worker process
# sees CELERY_*/MONGO/KAFKA config.
load_dotenv(find_dotenv())

celery_app = Celery(
    "data_writer",
    broker=os.getenv("CELERY_BROKER_URL", "redis://127.0.0.1:6379/0"),
    backend=os.getenv("CELERY_RESULT_BACKEND", "redis://127.0.0.1:6379/1"),
    include=["tasks"],
)

celery_app.conf.update(
    task_serializer="json",
    accept_content=["json"],
    result_serializer="json",
    timezone="UTC",
    enable_utc=True,
    task_acks_late=True,
    task_reject_on_worker_lost=True,
    worker_prefetch_multiplier=1,
    result_expires=3600,
    broker_connection_retry_on_startup=True,
    
    broker_transport_options={
        "visibility_timeout": int(os.getenv("CELERY_VISIBILITY_TIMEOUT", "43200")),  # 12h
    },
    task_default_queue="writer.default",
    task_routes={
        "tasks.write_entity_task": {"queue": "writer.write"},
        "tasks.bulk_retry_task": {"queue": "writer.retry"},
    },
)


@worker_process_init.connect
def _on_worker_process_init(**_):
    # The Celery worker is a SEPARATE process from the Kafka consumer (main.py):
    # it boots via `celery -A celery_app worker` and never imports main.py, so
    # the structured JSON logger installed there does NOT apply here. Install it
    # in each forked worker process so task logs are JSON and inherit the per-org
    # context re-stamped inside the tasks (see tasks.py set_log_context).
    configure_logging(service="data-writer")
