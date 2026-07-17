# 
# 
# 
import os
import json
import time
import asyncio
from bson import ObjectId
from typing import Optional, List
from celery_app import celery_app
from models.pydantic_models import *
from fastapi.responses import JSONResponse
from tasks import write_entity_task, bulk_retry_task
from write_pipeline import safe_mark_failed, to_json_safe
from redis_client import get_redis
from contextlib import asynccontextmanager
from dotenv import load_dotenv, find_dotenv
from authentication.aes_cipher import AESCipher
from messaging.kafka_manager import KafkaManager
from plugins.registry import TRANSFORMER_PLUGINS
from fastapi import FastAPI, Query, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from models.mongo_repository import MongoRepository
from plugins.zoho.zoho_transformer import ZohoTransformerPlugin
from plugins.shopify.shopify_transformer import ShopifyTransformerPlugin
from plugins.netsuite.netsuite_transformer import NetsuiteTransformerPlugin
from plugins.fluent_commerce.fluent_transformer import FluentCommerceTransformerPlugin
from write_pipeline import process_event, safe_mark_failed, TransientWriteError


dotenv_path = find_dotenv()
load_dotenv(dotenv_path)

# Configure logging to see Kafka consumer activity
import logging
from ekyam_logging import (
    configure_logging,
    get_logger,
    set_log_context,
    clear_log_context,
    normalize_workflow_id,
)

# Install the shared structured JSON logger once at process startup. This
# supersedes any prior logging.basicConfig (it removes existing root handlers)
# and quiets chatty dependencies (kafka, urllib3, ...).
configure_logging(service="data-writer")
log = get_logger(__name__)


async def handle_kafka_message(
    method: str, destination: str, entity: str, ekyam_data: dict
):
    """
    Handler function called by KafkaManager when a message is consumed.
    - method: extraction from topic name (in or out)
    - destination: extracted from topic name (e.g., fluent_commerce)
    - entity: extracted from topic name (e.g., order)
    - ekyam_data: the actual data payload from Kafka
    """
    if not ekyam_data:
        logging.error(f"Received empty message for {method}.{destination}.{entity}")
        return

    try:
        metadata = ekyam_data.get("metadata")
        if not metadata:
            logging.error(f"Message missing metadata: {ekyam_data}")
            return

        run_id = metadata.get("workflow_run_id")
        workflow_id = metadata.get("workflow_id")
        # Unwrap workflow_id if it's a nested dict like {"workflow_id": "..."}
        if isinstance(workflow_id, dict):
            workflow_id = workflow_id.get("workflow_id")
        # destination = metadata.get("workflow_id").get("destination") if metadata.get("workflow_id").get("destination") else metadata.get("webhook_source")
        destination = metadata.get("connector_name")
        log.info("Resolved destination from metadata", extra={"destination": destination})
        entity = metadata.get("entity_name")
        org_name = metadata.get("org_name")
        org_id = metadata.get("org_id")
        raw_workflow_id = metadata.get("workflow_id")
        if isinstance(raw_workflow_id, dict):
            connector_name = (
                raw_workflow_id.get("destination")
                or metadata.get("webhook_source")
                or destination
            )
        else:
            connector_name = metadata.get("webhook_source") or destination
        event_type = metadata.get("event_type", "create")
        webhook_source = (
            metadata.get("webhook_source") if metadata.get("webhook_source") else ""
        )
        item_id = metadata.get("entity_id")
        log.info("Resolved item_id from metadata", extra={"item_id": item_id})

        if not all([run_id, destination, entity, org_name, org_id, connector_name]):
            logging.error(f"Missing required metadata fields. Metadata: {metadata}")
            return

        # Stamp the per-org context so every downstream log line for this
        # message is automatically tagged for cross-service tracing.
        _wf_id, _destination = normalize_workflow_id(raw_workflow_id)
        set_log_context(
            org_id=org_id,
            org_name=org_name,
            correlation_id=metadata.get("correlation_id"),
            workflow_run_id=run_id,
            connector=connector_name,
            entity=entity,
            event_type=event_type,
        )

    except Exception as e:
        logging.error(f"Error processing message metadata: {e}. Payload: {ekyam_data}")
        return

    try:
        log.info(
            "Processing batch",
            extra={"destination": destination, "entity": entity, "item_id": item_id},
        )

        # step1 resolve client DB early (needed for failure tracking below)
        mongo_repo = MongoRepository()
        try:
            client_details = mongo_repo.get_client_db_name(org_id)
            client_db_name = client_details["client_db_name"]
        except Exception as e:
            logging.error(f"Failed to resolve client DB for org_id={org_id}: {e}")
            return

        # step1.5 drop messages for a cancelled run before doing any write work.
        if _is_run_cancelled(mongo_repo, client_db_name, run_id):
            logging.info(
                f"[CANCEL] run_id={run_id} cancelled — dropping message for "
                f"{destination}.{entity} item_id={item_id}"
            )
            return

        # step2 extracting template (prefer the per-workflow copy when workflow_id present)
        template = mongo_repo.get_template(
            destination=destination, entity=entity, org_id=org_id, workflow_id=workflow_id
        )

        # with open("zoho_config.json", "r") as f:
        #     template = json.load(f)

        if not template:
            # Terminal drop: no WriterConfig means we can't write this entity. Record
            # it FAILED and dead-letter the failure (org-tagged) so it isn't silent.
            log.error(
                "No template found — dropping write",
                extra={
                    "destination": destination,
                    "entity": entity,
                    "item_id": item_id,
                    "to_dlq": "dlq.writer",
                },
            )
            safe_mark_failed(client_db_name, run_id, item_id, "No template found", repo=mongo_repo)
            return

        # step3 enqueue the destination write onto Celery and return immediately so the
        # consumer keeps draining Kafka. Connector credentials are resolved INSIDE the
        # task (kept out of the broker message); the actual transform+push and per-record
        # status tracking happen in the Celery worker, with transient-error retry.
        task_id = f"{run_id}:{item_id}:{event_type}" if (run_id and item_id) else None

        # Track this task under its run so cancellation can revoke it later
        # (a run has many entity tasks; Celery can't revoke by run_id prefix).
        if task_id:
            try:
                r = get_redis()
                r.sadd(_cancel_set_key(run_id), task_id)
                r.expire(_cancel_set_key(run_id), _CANCEL_SET_TTL)
            except Exception as e:
                logging.warning(f"[CANCEL] failed to track task_id for run_id={run_id}: {e}")

        write_entity_task.apply_async(
            kwargs={
                "destination": destination,
                "entity": entity,
                # Sanitize Mongo/BSON types (ObjectId, datetime, Decimal) so the
                # JSON task serializer can encode the payload across the broker.
                "ekyam_data": to_json_safe(ekyam_data),
                "template": to_json_safe(template),
                "org_id": org_id,
                "client_db_name": client_db_name,
                "run_id": run_id,
                "item_id": item_id,
                "operation": event_type,
                "webhook_source": webhook_source,
                "event_type": event_type,
                # Threaded so the Celery worker (separate process) can re-stamp the
                # per-org logging context — contextvars don't cross the broker.
                "correlation_id": metadata.get("correlation_id"),
                "org_name": org_name,
            },
            task_id=task_id,
        )
    except Exception:
        # Structured failure capture: error_type + stack are added automatically
        # by the JSON formatter, tagged with the org context set above and the
        # dead-letter topic — so this failure is queryable by org_id.
        log.exception("batch processing failed", extra={"to_dlq": "dlq.writer"})
    finally:
        # Reset context so it never leaks into the next message.
        clear_log_context()


# --- Cancellation → Celery revoke -------------------------------------------
# A run has many entity tasks; we track their task_ids in a Redis set keyed by
# run_id at enqueue time. When a cancel event arrives, we revoke them all.
_CANCEL_SET_TTL = 86400  # 24h — runs complete well within this


def _cancel_set_key(run_id: str) -> str:
    return f"wf:cancel:{run_id}"


# --- Per-message cancellation check -----------------------------------------
# Querying workflow_runs.status on every Kafka message would be wasteful — a
# single run streams many messages. We cache the verdict per run_id:
#   * CANCELLED is terminal, so it's cached for the life of the process.
#   * "active" is cached for a short TTL, so we re-check periodically without a
#     Mongo round-trip per message.
# This process embeds both the Kafka consumer and the cancel endpoint, so a
# cancel call can populate _cancelled_runs directly for an instant local stop.
_CANCEL_CHECK_TTL = 5  # seconds to trust an "active" verdict before re-querying
_cancelled_runs: set = set()        # run_ids known cancelled (terminal — keep)
_run_active_until: dict = {}        # run_id -> monotonic ts the "active" cache expires


def _is_run_cancelled(mongo_repo, db_name: str, run_id: str) -> bool:
    if not run_id:
        return False
    if run_id in _cancelled_runs:
        return True
    now = time.monotonic()
    exp = _run_active_until.get(run_id)
    if exp is not None and exp > now:
        return False  # confirmed active within the TTL window — skip the query
    try:
        cancelled = mongo_repo.is_run_cancelled(db_name, run_id)
    except Exception as e:
        # Fail open: a transient DB hiccup must not block legitimate writes.
        logging.warning(f"[CANCEL] status check failed for run_id={run_id}: {e}")
        return False
    if cancelled:
        _cancelled_runs.add(run_id)
        _run_active_until.pop(run_id, None)
        return True
    # Opportunistically drop stale negative-cache entries so the dict can't grow
    # unbounded in a long-lived consumer.
    if len(_run_active_until) > 1000:
        for rid in [k for k, v in _run_active_until.items() if v <= now]:
            _run_active_until.pop(rid, None)
    _run_active_until[run_id] = now + _CANCEL_CHECK_TTL
    return False


def _revoke_run_tasks(run_id: str) -> None:
    """Revoke every Celery task enqueued for a cancelled run. Issued from this
    process; the broadcast reaches all worker containers. terminate=True SIGTERMs
    tasks already executing (prefork pool only)."""
    try:
        r = get_redis()
        key = _cancel_set_key(run_id)
        task_ids = list(r.smembers(key))
        if task_ids:
            celery_app.control.revoke(task_ids, terminate=True, signal="SIGTERM")
            logging.info(f"[CANCEL] revoked {len(task_ids)} task(s) for run_id={run_id}")
        r.delete(key)
    except Exception as e:
        logging.error(f"[CANCEL] failed to revoke tasks for run_id={run_id}: {e}")


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Create KafkaManager with the message handler
    manager = KafkaManager(message_handler=handle_kafka_message)

    task = asyncio.create_task(manager.run())

    yield

    manager.stop_all()
    # Wait for the consumer task to finish
    try:
        await task
    except asyncio.CancelledError:
        pass
    log.info("Consumer stopped.")


app = FastAPI(
                title="Data Writer Service APIs",
                description="APIs for managing Data Writer Service",
                contact={"name": "Vaibhav Oberoi", "email": "vaibhav@ekyam.ai"},
                version="1.0.0",
                root_path=os.getenv("ROOT_PATH", "/e/api/data-writer"),
                lifespan=lifespan
)


# Add CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/health")
async def health_check():
    return {"status": "ok"}


@app.post("/cancel-workflow-run/{run_id}", tags=["Cancel Workflow Run"])
async def cancel_workflow_run(run_id: str):
    """Cancel a workflow run in the writer.

    Called by workflow-service after it marks the run CANCELLED in Mongo.
    Two layers stop the run:
      1. Revoke every Celery write task already enqueued for it (broadcast to
         all worker containers via ``_revoke_run_tasks``).
      2. Record the run_id locally so this consumer drops any further messages
         for it immediately, without waiting on the per-message DB check.
    """
    _revoke_run_tasks(run_id)
    _cancelled_runs.add(run_id)
    _run_active_until.pop(run_id, None)
    return {"status": "cancelled", "workflow_run_id": run_id}


@app.get("/verify_endpoint")
async def writer_config(endpoint: str = Query(...)):
    try:
        if endpoint == "/orders":
            template_json = []
            template_path = "/app/fluent_commerce_template.json"
            with open(template_path, "r") as f:
                template_json.append(json.load(f))
            field_mapping = template_json[0]["writer"]["field_mappings"]["orders"][
                "root"
            ]
            return {
                "entity": "orders",
                "field_mapping": field_mapping,
                "status_code": 200,
            }

        return {
            "status": "error",
            "message": f"Unsupported endpoint: {endpoint}",
            "status_code": 400,
        }

    except Exception as e:
        return {"status": "error", "message": str(e), "status_code": 500}


@app.get("/fetch-all-entities", tags=["Fetch All Entities of a Connector"])
async def fetch_all_entities(org_id: str, connector_name: str):
    try:
        # STEP 1: Find the organization in the Organization collection
        log.info("STEP 1: Fetching organization record", extra={"org_id": org_id})
        mongo_operations = MongoRepository()
        instance_db = mongo_operations.mongo_connect()

        org_record = instance_db["Organization"].find_one(
            {"_id": ObjectId(org_id)},
            {"_id": 0, "database": 1}
        )

        if not org_record:
            log.error("STEP 1 FAILED: Organization not found", extra={"org_id": org_id})
            raise HTTPException(status_code=404, detail=f"Organization not found for org_id: {org_id}")

        encrypted_db_name = org_record.get("database")
        if not encrypted_db_name:
            log.error("STEP 1 FAILED: No database field found", extra={"org_id": org_id})
            raise HTTPException(status_code=404, detail=f"No database field found for org_id: {org_id}")

        log.info("STEP 1 COMPLETED: Organization record fetched", extra={"org_id": org_id})

        # STEP 2: Decrypt the database string
        log.info("STEP 2: Decrypting database name", extra={"org_id": org_id})
        aes_cipher = AESCipher()
        decrypted_db_name = aes_cipher.decrypt(encrypted_db_name)
        log.info("STEP 2 COMPLETED: Database name decrypted", extra={"org_id": org_id})

        # STEP 3: Create a DB connection using the decrypted db name
        log.info("STEP 3: Connecting to database", extra={"db_name": decrypted_db_name})
        org_db = mongo_operations.mongo_connect(decrypted_db_name)
        log.info("STEP 3 COMPLETED: Connected to database", extra={"db_name": decrypted_db_name})

        validate_connector_name(org_db, connector_name)

        # STEP 4: Query WriterConfig collection for entity names and endpoints
        log.info("STEP 4: Fetching entities from WriterConfig", extra={"connector_name": connector_name})
        writer_config_cursor = org_db["WriterConfig"].find(
            {"connector_name": connector_name},
            {"_id": 0, "entity_name": 1, "endpoint": 1}
        )

        # STEP 5: Build the response list
        entities_list = [{"entity_name": doc.get("entity_name"), "endpoint": "/"+doc.get("endpoint")} for doc in writer_config_cursor]

        if not entities_list:
            log.error("STEP 4 FAILED: No entities found", extra={"connector_name": connector_name})
            raise HTTPException(status_code=404, detail=f"No entities found for connector_name: {connector_name}")

        log.info("STEP 5 COMPLETED: Found entities", extra={"connector_name": connector_name, "count": len(entities_list)})

        return JSONResponse(
            status_code=200,
            content={"data": entities_list}
        )

    except Exception as ex:
        log.exception("Failed to fetch entities", extra={"org_id": org_id, "connector_name": connector_name})
        raise HTTPException(status_code=500, detail=str(ex))


@app.get("/fetch-entity-mappings", tags=["Fetch Entity Mappings"])
async def fetch_entity_mappings(org_id: str, connector_name: str, entity_names: List[str] = Query(...)):
    try:
        # STEP 1: Find the organization in the Organization collection
        log.info("STEP 1: Fetching organization record", extra={"org_id": org_id})
        mongo_operations = MongoRepository()
        instance_db = mongo_operations.mongo_connect()

        org_record = instance_db["Organization"].find_one(
            {"_id": ObjectId(org_id)},
            {"_id": 0, "database": 1}
        )

        if not org_record:
            log.error("STEP 1 FAILED: Organization not found", extra={"org_id": org_id})
            raise HTTPException(status_code=404, detail=f"Organization not found for org_id: {org_id}")

        encrypted_db_name = org_record.get("database")
        if not encrypted_db_name:
            log.error("STEP 1 FAILED: No database field found", extra={"org_id": org_id})
            raise HTTPException(status_code=404, detail=f"No database field found for org_id: {org_id}")

        log.info("STEP 1 COMPLETED: Organization record fetched", extra={"org_id": org_id})

        # STEP 2: Decrypt the database string
        log.info("STEP 2: Decrypting database name", extra={"org_id": org_id})
        aes_cipher = AESCipher()
        decrypted_db_name = aes_cipher.decrypt(encrypted_db_name)
        log.info("STEP 2 COMPLETED: Database name decrypted", extra={"org_id": org_id})

        # STEP 3: Create a DB connection using the decrypted db name
        log.info("STEP 3: Connecting to database", extra={"db_name": decrypted_db_name})
        org_db = mongo_operations.mongo_connect(decrypted_db_name)
        log.info("STEP 3 COMPLETED: Connected to database", extra={"db_name": decrypted_db_name})

        # Build a common filter query for both collections
        filter_query = {
            "connector_name": connector_name,
            "entity_name": {"$in": entity_names}
        }

        validate_connector_name(org_db, connector_name)
        for name in entity_names:
            validate_entity_name(org_db, connector_name, name)


        # Build a common filter query for both collections
        filter_query = {
            "connector_name": connector_name,
            "entity_name": {"$in": entity_names}
        }

        log.info("STEP 4: Fetching mappings from ReadConfig", extra={"connector_name": connector_name, "entity_names": entity_names})
        read_config_cursor = org_db["ReadConfig"].find(
            filter_query,
            {"_id": 0, "entity_name": 1, "mappings": 1,"is_active":1}
        )

        # STEP 4: Query WriterConfig collection for mappings
        log.info("STEP 4: Fetching mappings from WriterConfig", extra={"connector_name": connector_name, "entity_names": entity_names})
        writer_config_cursor = org_db["WriterConfig"].find(
            filter_query,
            {"_id": 0, "entity_name": 1, "field_mappings": 1, "writer.field_mappings": 1}
        )


        # writer_config_cursor = org_db["WriterConfig"].find(
        #     {"connector.machine_name": connector_name, "entity_name": {"$in": entity_names}},
        #     {"_id": 0, "entity_name": 1, "writer.field_mappings": 1}
        # )


        # STEP 5: Set enabled to true for the fetched entities
        log.info("STEP 5: Enabling entities", extra={"connector_name": connector_name, "entity_names": entity_names})
        org_db["WriterConfig"].update_many(
            filter_query,
            {"$set": {"enabled": True}}
        )
        log.info("STEP 5 COMPLETED: Entities enabled successfully")


        org_db["ReadConfig"].update_many(
            filter_query,
            {"$set": {"is_active": True}}
        )
        log.info("STEP 6 COMPLETED: Entities is_active successfully")


        # STEP 6: Build and return the response list
        # Build a lookup of ekyam_standard mappings from ReadConfig, keyed by entity_name
        read_config_lookup = {}
        for doc in read_config_cursor:
            entity = doc.get("entity_name")
            if entity:
                read_config_lookup[entity] = doc.get("mappings", {})

        # Combine ekyam_standard (from ReadConfig) and writer mappings (from WriterConfig) per entity
        mappings_list = []
        for doc in writer_config_cursor:
            entity = doc.get("entity_name")
            writer_mappings = doc.get("writer", {}).get("field_mappings") or ({entity: doc["field_mappings"]} if doc.get("field_mappings") else {})
            ekyam_standard_mappings = read_config_lookup.get(entity, {})
            mappings_list.append({
                "entity_name": entity,
                "ekyam_standard_mappings": ekyam_standard_mappings,
                "writer_mappings": writer_mappings,
            })

        log.info("STEP 6: Constructed mappings list", extra={"connector_name": connector_name, "entity_names": entity_names, "total_mappings": len(mappings_list)})

        if not mappings_list:
            log.error("STEP 4 FAILED: No mappings found", extra={"connector_name": connector_name, "entity_names": entity_names})
            raise HTTPException(status_code=404, detail=f"No mappings found for connector_name: {connector_name}, entity_names: {entity_names}")

        log.info("STEP 6 COMPLETED: Constructed response", extra={"count": len(mappings_list)})

        return JSONResponse(
            status_code=200,
            content={"data": mappings_list}
        )

    except Exception as ex:
        log.exception("Failed to fetch entity mappings", extra={"org_id": org_id, "connector_name": connector_name})
        raise HTTPException(status_code=500, detail=str(ex))


@app.patch("/disable-entity", tags=["Disable Entity"])
async def disable_entity(org_id: str, connector_name: str, entity_name: str):
    try:
        # STEP 1: Find the organization in the Organization collection
        log.info("STEP 1: Fetching organization record", extra={"org_id": org_id})
        mongo_operations = MongoRepository()
        instance_db = mongo_operations.mongo_connect()

        org_record = instance_db["Organization"].find_one(
            {"_id": ObjectId(org_id)},
            {"_id": 0, "database": 1}
        )

        if not org_record:
            log.error("STEP 1 FAILED: Organization not found", extra={"org_id": org_id})
            raise HTTPException(status_code=404, detail=f"Organization not found for org_id: {org_id}")

        encrypted_db_name = org_record.get("database")
        if not encrypted_db_name:
            log.error("STEP 1 FAILED: No database field found", extra={"org_id": org_id})
            raise HTTPException(status_code=404, detail=f"No database field found for org_id: {org_id}")

        log.info("STEP 1 COMPLETED: Organization record fetched", extra={"org_id": org_id})

        # STEP 2: Decrypt the database string
        log.info("STEP 2: Decrypting database name", extra={"org_id": org_id})
        aes_cipher = AESCipher()
        decrypted_db_name = aes_cipher.decrypt(encrypted_db_name)
        log.info("STEP 2 COMPLETED: Database name decrypted", extra={"org_id": org_id})

        # STEP 3: Create a DB connection using the decrypted db name
        log.info("STEP 3: Connecting to database", extra={"db_name": decrypted_db_name})
        org_db = mongo_operations.mongo_connect(decrypted_db_name)
        log.info("STEP 3 COMPLETED: Connected to database", extra={"db_name": decrypted_db_name})

        validate_connector_name(org_db, connector_name)
        validate_entity_name(org_db, connector_name, entity_name)

        # STEP 4: Update the WriterConfig document to set enabled to False
        log.info("STEP 4: Disabling entity", extra={"entity_name": entity_name, "connector_name": connector_name})
        result = org_db["WriterConfig"].update_one(
            {"connector_name": connector_name, "entity_name": entity_name},
            {"$set": {"enabled": False}}
        )

        if result.matched_count == 0:
            log.error("STEP 4 FAILED: Entity not found", extra={"entity_name": entity_name, "connector_name": connector_name})
            raise HTTPException(status_code=404, detail=f"Entity '{entity_name}' not found for connector: {connector_name}")

        log.info("STEP 4 COMPLETED: Entity disabled successfully", extra={"entity_name": entity_name})

        # STEP 5: Send success response
        return JSONResponse(
            status_code=200,
            content={"message": f"Entity '{entity_name}' disabled successfully"}
        )

    except Exception as ex:
        log.exception("Failed to disable entity", extra={"org_id": org_id, "connector_name": connector_name, "entity_name": entity_name})
        raise HTTPException(status_code=500, detail=str(ex))


@app.get("/fetch-enabled-entities", tags=["Fetch Enabled Entities"])
async def fetch_enabled_entities(org_id: str, connector_name: str):
    try:
        # STEP 1: Find the organization in the Organization collection
        log.info("STEP 1: Fetching organization record", extra={"org_id": org_id})
        mongo_operations = MongoRepository()
        instance_db = mongo_operations.mongo_connect()

        org_record = instance_db["Organization"].find_one(
            {"_id": ObjectId(org_id)},
            {"_id": 0, "database": 1}
        )

        if not org_record:
            log.error("STEP 1 FAILED: Organization not found", extra={"org_id": org_id})
            raise HTTPException(status_code=404, detail=f"Organization not found for org_id: {org_id}")

        encrypted_db_name = org_record.get("database")
        if not encrypted_db_name:
            log.error("STEP 1 FAILED: No database field found", extra={"org_id": org_id})
            raise HTTPException(status_code=404, detail=f"No database field found for org_id: {org_id}")

        log.info("STEP 1 COMPLETED: Organization record fetched", extra={"org_id": org_id})

        # STEP 2: Decrypt the database string
        log.info("STEP 2: Decrypting database name", extra={"org_id": org_id})
        aes_cipher = AESCipher()
        decrypted_db_name = aes_cipher.decrypt(encrypted_db_name)
        log.info("STEP 2 COMPLETED: Database name decrypted", extra={"org_id": org_id})

        # STEP 3: Create a DB connection using the decrypted db name
        log.info("STEP 3: Connecting to database", extra={"db_name": decrypted_db_name})
        org_db = mongo_operations.mongo_connect(decrypted_db_name)
        log.info("STEP 3 COMPLETED: Connected to database", extra={"db_name": decrypted_db_name})

        validate_connector_name(org_db, connector_name)

        # STEP 4: Query WriterConfig for enabled entities
        log.info("STEP 4: Fetching enabled entities from WriterConfig", extra={"connector_name": connector_name})
        writer_config_cursor = org_db["WriterConfig"].find(
            {"connector_name": connector_name, "enabled": True},
            {"_id": 0, "entity_name": 1, "endpoint": 1, "field_mappings": 1, "writer.field_mappings": 1}
        )

        # STEP 5: Build the response list
        entities_list = [{"entity_name": doc.get("entity_name"), "endpoint": "/"+doc.get("endpoint"), "mappings": doc.get("writer", {}).get("field_mappings") or doc.get("field_mappings", {})} for doc in writer_config_cursor]

        if not entities_list:
            log.info("STEP 4: No enabled entities found", extra={"connector_name": connector_name})

        log.info("STEP 4 COMPLETED: Found enabled entities", extra={"connector_name": connector_name, "count": len(entities_list)})

        return JSONResponse(
            status_code=200,
            content={"data": entities_list}
        )

    except Exception as ex:
        log.exception("Failed to fetch enabled entities", extra={"org_id": org_id, "connector_name": connector_name})
        raise HTTPException(status_code=500, detail=str(ex))


@app.patch("/update-entity-mappings", tags=["Update Entity Mappings"])
async def update_entity_mappings(payload: UpdateEntityMappingsPayload):
    try:
        payload = payload.model_dump()
        org_id = payload.get("org_id")
        connector_name = payload.get("connector_name")
        entity_name = payload.get("entity_name")
        mappings = payload.get("mappings")

        # STEP 1: Find the organization in the Organization collection
        log.info("STEP 1: Fetching organization record", extra={"org_id": org_id})
        mongo_operations = MongoRepository()
        instance_db = mongo_operations.mongo_connect()

        org_record = instance_db["Organization"].find_one(
            {"_id": ObjectId(org_id)},
            {"_id": 0, "database": 1}
        )

        if not org_record:
            log.error("STEP 1 FAILED: Organization not found", extra={"org_id": org_id})
            raise HTTPException(status_code=404, detail=f"Organization not found for org_id: {org_id}")

        encrypted_db_name = org_record.get("database")
        if not encrypted_db_name:
            log.error("STEP 1 FAILED: No database field found", extra={"org_id": org_id})
            raise HTTPException(status_code=404, detail=f"No database field found for org_id: {org_id}")

        log.info("STEP 1 COMPLETED: Organization record fetched", extra={"org_id": org_id})

        # STEP 2: Decrypt the database string
        log.info("STEP 2: Decrypting database name", extra={"org_id": org_id})
        aes_cipher = AESCipher()
        decrypted_db_name = aes_cipher.decrypt(encrypted_db_name)
        log.info("STEP 2 COMPLETED: Database name decrypted", extra={"org_id": org_id})

        # STEP 3: Create a DB connection using the decrypted db name
        log.info("STEP 3: Connecting to database", extra={"db_name": decrypted_db_name})
        org_db = mongo_operations.mongo_connect(decrypted_db_name)
        log.info("STEP 3 COMPLETED: Connected to database", extra={"db_name": decrypted_db_name})

        # STEP 4: Update mappings in the WriterConfig document
        log.info("STEP 4: Updating mappings", extra={"connector_name": connector_name, "entity_name": entity_name})
        result = org_db["WriterConfig"].update_one(
            {"connector_name": connector_name, "entity_name": entity_name},
            {"$set": {"writer.field_mappings": mappings}}
        )

        if result.matched_count == 0:
            log.error("STEP 4 FAILED: Entity not found", extra={"entity_name": entity_name, "connector_name": connector_name})
            raise HTTPException(status_code=404, detail=f"Entity '{entity_name}' not found for connector: {connector_name}")

        log.info("STEP 4 COMPLETED: Mappings updated", extra={"connector_name": connector_name, "entity_name": entity_name})

        # STEP 5: Send success response
        return JSONResponse(
            status_code=200,
            content={"message": f"Mappings updated successfully for {connector_name} {entity_name}"}
        )

    except Exception as ex:
        log.exception("Failed to update entity mappings", extra={"org_id": org_id, "connector_name": connector_name, "entity_name": entity_name})
        raise HTTPException(status_code=500, detail=str(ex))


@app.post("/writer-retry", tags=["writer retry"])
async def retry_mechanism(payload: RetryMechanismPayload):
    try:
        try:
            org_id = AESCipher().decrypt(payload.org_id)
        except Exception:
            org_id = payload.org_id  
        run_id = payload.run_id
        entity_id = payload.entity_id
        operation = payload.operation

        mongo_operation = MongoRepository()
        retry_info = await mongo_operation.retry_details(org_id, run_id, entity_id)
        if not retry_info:
            message = f"No workflow run entity found for run_id={run_id}, entity_id={entity_id}"
            return JSONResponse(status_code=404, content={"message": message})

        entityId, entity_type, current_step, db_name, org_name, status = retry_info

        if current_step != "writer" or status != "FAILED":
            message = f"This record can't be retried yet. Retry is only available for records that failed during the writer step. This one is currently at the '{current_step}' step with status '{status}'."
            mongo_operation.update_entity_error(db_name, run_id, message, entity_id=entityId)
            return JSONResponse(
                status_code=400,
                content={"message": message}
            )

        run_info = await mongo_operation.get_run_destination(run_id, db_name)
        if not run_info:
            message = f"No workflow run found for run_id={run_id}"
            mongo_operation.update_entity_error(db_name, run_id, message, entity_id=entityId)
            return JSONResponse(status_code=404, content={"message": message})

        destination = run_info["destination"]
        workflow_id = run_info["workflow_id"]

        logging.info(f"[retry] entity={entityId} type={entity_type} destination={destination} workflow_id={workflow_id}")

        entity_doc = await mongo_operation.get_retry_data(entityId, entity_type, db_name)
        if not entity_doc:
            message = f"No entity data found for entityId={entityId}, type={entity_type}"
            mongo_operation.update_entity_error(db_name, run_id, message, entity_id=entityId)
            return JSONResponse(status_code=404, content={"message": message})

        mongo_operation.update_workflow_entity_run(
            db_name=db_name,
            run_id=run_id,
            entity_id=entityId,
            status="PROCESSING",
            current_step="writer",
            error=None,
        )

        mongo_operation.reopen_workflow_run(db_name=db_name, run_id=run_id)
        logging.info(f"[retry] reset workflow_run_entity to PROCESSING: run_id={run_id} entity_id={entityId} entity_type={entity_type} org_id={org_id}")

        template = mongo_operation.get_template(
            destination=destination,
            entity=entity_type,
            org_id=org_id,
            workflow_id=workflow_id
        )
        if not template:
            message = f"No template found for {destination}/{entity_type}"
            mongo_operation.update_entity_error(db_name, run_id, message, entity_id=entityId)
            return JSONResponse(status_code=500, content=message)

        auth_context = await mongo_operation.get_auth_credentials(
            db_name=db_name,
            org_id=org_id,
            connector_name=destination
        )
        if not auth_context:
            message = f"No auth credentials found for {destination}"
            mongo_operation.update_entity_error(db_name, run_id, message, entity_id=entityId)
            return JSONResponse(status_code=500, content=message)
            
        auth_context["db_name"]        = db_name
        auth_context["org_id"]         = org_id
        auth_context["connector_name"] = destination

        ekyam_data = {
            "metadata": {
                "workflow_run_id": run_id,
                "workflow_id":     workflow_id,
                "connector_name":  destination,
                "entity_name":     entity_type,
                "entity_id":       entityId,
                "org_id":          org_id,
                "org_name":        org_name,
                "event_type":      operation
            },
            "payload": {
                "data": {
                    "ekyam_standard": entity_doc.get("ekyam_standard", {}),
                    "custom":         entity_doc.get("custom", {})
                }
            }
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
            message = f"Retry push failed for run_id={run_id}: {e}"
            mongo_operation.update_entity_error(db_name, run_id, message, entity_id=entityId)
            raise HTTPException(status_code=502, detail=message)

        return JSONResponse(
            status_code=200,
            content={"message": "Retry triggered", "run_id": run_id}
        )

    except HTTPException:
        # Preserve intended status codes (404 run/entity not found, 400 bad step, etc.)
        # instead of masking them as a generic 500.
        raise
    except Exception as e:
        log.exception("retry mechanism failed", extra={"org_id": org_id, "run_id": run_id})
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/retry-bulk", tags=["writer retry"])
async def retry_bulk(payload: BulkRetryPayload):
    """Retry every FAILED writer entity of a workflow run.

    Unlike ``/writer-retry`` (which replays one record synchronously in-request),
    this hands the whole run off to the ``bulk_retry_task`` Celery task and
    returns immediately — so a run with a very large number of failed records
    (tens/hundreds of thousands) can be replayed in the background without
    blocking the request. The task looks up the FAILED records itself; the
    caller only sends ``org_id`` + ``run_id``.
    """
    try:
        try:
            org_id = AESCipher().decrypt(payload.org_id)
        except Exception:
            org_id = payload.org_id

        task = bulk_retry_task.apply_async(
            kwargs={
                "org_id": org_id,
                "run_id": payload.run_id,
                "operation": payload.operation,
            }
        )

        logging.info(
            f"[retry-bulk] queued bulk retry for run_id={payload.run_id} task_id={task.id}"
        )
        return JSONResponse(
            status_code=202,
            content={
                "message": "Bulk retry queued",
                "run_id": payload.run_id,
                "task_id": task.id,
            },
        )
    except Exception as e:
        log.exception("bulk retry failed to enqueue", extra={"run_id": payload.run_id})
        raise HTTPException(status_code=500, detail=str(e))

