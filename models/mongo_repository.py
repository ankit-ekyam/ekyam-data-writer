import os
import datetime
import logging
from dotenv import load_dotenv, find_dotenv
from typing import Dict, Any, Optional
from authentication.aes_cipher import AESCipher
from core_lib.db import connect_mongo, resolve_org_client_details
from ekyam_logging import get_logger

# Load environment variables from .env file
dotenv_path = find_dotenv()
load_dotenv(dotenv_path)

logger = logging.getLogger(__name__)
log = get_logger(__name__)



_TERMINAL_ENTITY_STATUSES = {"COMPLETED", "PROCESSED", "FAILED", "SKIPPED"}
_ACTIVE_RUN_STATUSES = ["RUNNING", "PROCESSING", "PENDING"]


def _check_and_complete_run(db, run_id: str) -> Optional[str]:
    """
    After updating a workflow_run_entities doc, sync cached counters on the
    parent workflow_runs doc and flip its status to terminal if every entity
    has reached a terminal state.

    Returns the final status ("COMPLETED"/"FAILED") when THIS call won the
    atomic finalization claim (so the caller can send the one-time terminal
    notification), otherwise None.
    Failures are swallowed — tracking is best-effort.
    """
    try:
        entities_col = db["workflow_run_entities"]
        pipeline = [
            {"$match": {"runId": run_id}},
            {"$group": {"_id": "$status", "count": {"$sum": 1}}},
        ]
        counts: Dict[str, int] = {}
        total = 0
        for doc in entities_col.aggregate(pipeline):
            status = (doc["_id"] or "").lower()
            counts[status] = doc["count"]
            total += doc["count"]

        if total == 0:
            return

        now = datetime.datetime.utcnow()
        total_completed = counts.get("completed", 0) + counts.get("processed", 0)
        terminal_count = (
            total_completed
            + counts.get("failed", 0)
            + counts.get("skipped", 0)
        )

        # Always sync cached counters from the current aggregation, even
        # mid-run. Without this workflow_runs.completedEntities /
        # failedEntities / skippedEntities stay at 0 until every entity is
        # terminal — read-side progress shows 0% during partial-completion
        # phases of long-running writer pushes.
        db["workflow_runs"].update_one(
            {"runId": run_id},
            {
                "$set": {
                    "completedEntities": total_completed,
                    "failedEntities": counts.get("failed", 0),
                    "skippedEntities": counts.get("skipped", 0),
                    "updatedAt": now,
                }
            },
        )

        # Only flip the run's status to terminal when ALL entities are
        # terminal. The status guard preserves manual cancellation; "FAILED"
        # is allowed because a failed entity may have flagged the run FAILED
        # mid-run and it still needs completedAt/notified set. The atomic
        # `notified` claim guarantees exactly one caller gets the final
        # status back to send the one-time terminal notification.
        if terminal_count == total:
            final_status = "FAILED" if counts.get("failed", 0) > 0 else "COMPLETED"
            result = db["workflow_runs"].update_one(
                {
                    "runId": run_id,
                    "status": {"$in": _ACTIVE_RUN_STATUSES + ["FAILED"]},
                    "notified": {"$ne": True},
                },
                {
                    "$set": {
                        "status": final_status,
                        "notified": True,
                        "completedAt": now,
                        "updatedAt": now,
                    }
                },
            )
            logger.info(
                f"[check_and_complete_run] {run_id}: {final_status} ({total} entities)"
            )
            if result.matched_count == 1:
                return final_status
        return None
    except Exception as ex:
        logger.warning(
            f"[check_and_complete_run] {run_id}: failed — {ex}", exc_info=True
        )
        return None


class MongoRepository:
    def __init__(self):
        try:
            self.mongo_url = os.environ.get("MONGO_URI")
        except Exception as ex:
            raise Exception(f"Error in initializing mongo operations, error => {ex}")

    def mongo_connect(self, db_name=os.environ.get("INSTANCE_DB")):
        """
        This method connects to a MongoDB instance and logs GCP events in case of errors.

        :param db_name: The `db_name` parameter in the `mongo_connect` method is the name of the MongoDB
        database that you want to connect to. This parameter is set to the value retrieved from the `config`
        object using `config.get("INSTANCE_DB")`. If no value is provided, it will default to
        :return: The `mongo_connect` method is returning the MongoDB database instance (`self.db`) after
        connecting to the specified database (`db_name`).
        """
        # Shared cached client via core_lib; keep the fast-fail server-selection
        # timeout this service relies on.
        self.db = connect_mongo(
            self.mongo_url, db_name, serverSelectionTimeoutMS=5000
        )
        return self.db

    # def get_template(self, destination: str, entity: str, org_id: Optional[str] = None) -> Optional[Dict[str, Any]]:
    #     """
    #     Fetch the template from the WriterConfig collection.
    #     Logic:
    #     1. Try to find org-specific template for (destination, entity).
    #     2. Fallback to global template (organization_id: None) for (destination, entity).

    #     Args:
    #         destination: Target system (e.g., 'shopify').
    #         entity: Entity name (e.g., 'products').
    #         org_id: The organization ID (optional).

    #     Returns:
    #         The template dictionary or None if not found.
    #     """
    #     db_name = os.environ.get("WRITER_CONFIG_TEMPLATE", "writer_config_templates")

    #     collection_name = f"{destination}_{entity}"

    #     self.db = self.mongo_connect(db_name=db_name)
    #     collection = self.db.get_collection(collection_name)

    #     document = collection.find_one()
    #     return document

    def get_client_details_by_org_id(self, org_id: str):
        try:
            master_db = self.mongo_connect()  # defaults to INSTANCE_DB
            # Shared resolver: Organization lookup by _id, decrypt `database`,
            # returns {"client_db_name", "org_name"} (machineName).
            return resolve_org_client_details(master_db, org_id, lookup_field="_id")

        except Exception as ex:
            raise Exception(f"Error resolving client DB from org_id: {str(ex)}")

    def get_template(
        self,
        destination: str,
        entity: str,
        org_id: Optional[str] = None,
        workflow_id: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        """
        Fetch the template from the WriterConfig collection.
        Logic:
        1. If workflow_id is given, prefer the per-workflow copy keyed by
           (workflow_id, connector_name, entity_name).
        2. Fallback to the connector-level base (workflow_id == null) for
           (destination, entity) — keeps older workflows working.

        Args:
            destination: Target system (e.g., 'shopify').
            entity: Entity name (e.g., 'products').
            org_id: The organization ID (optional).
            workflow_id: The workflow this message belongs to (optional).

        Returns:
            The template dictionary or None if not found.
        """
        db_name = self.get_client_details_by_org_id(org_id)['client_db_name']

        self.db = self.mongo_connect(db_name=db_name)
        collection = self.db.get_collection("WriterConfig")

        # 1. Per-workflow copy takes precedence.
        if workflow_id:
            document = collection.find_one(
                {
                    "workflow_id": workflow_id,
                    "connector_name": destination,
                    "entity_name": entity,
                }
            )
            if document:
                return document

        # 2. Fallback to the connector-level base (workflow_id null/missing).
        document = collection.find_one(
            {"entity_name": entity, "connector_name": destination, "workflow_id": None}
        )
        if not document:
            return
            # self.update_workflow_entity_run(
            #     db_name=db_name,
            #     run_id=run_id,
            #     entity_id=entity_id,
            #     status="failed",
            #     error="Template not found",
            #     metadata={"entity_name": entity}
            # )
        return document

    async def get_auth_credentials(self, db_name, org_id, connector_name):
        """
        Fetch auth credentials for an organization and destination.

        Args:
            org_id: The organization ID.
            destination: The name of the destination system.

        Returns:
            Credentials dictionary or None.
        """
        log.info("Resolving auth credentials", extra={"db_name": db_name})
        self.db = self.mongo_connect(db_name=db_name)
        collection = self.db.get_collection("Connector")

        log.info("Looking up connector config", extra={"org_id": org_id, "connector_name": connector_name})
        query = {
            "organizationId": org_id,
            "machineName": connector_name,
            "deleted": {"$ne": True},
        }
        collection_db = collection.find_one(query, {"_id": 0})

        if not collection_db:
            log.warning(
                "No connector config found",
                extra={"org_id": org_id, "connector_name": connector_name},
            )
            return None

        headers = collection_db.get("headers", {})

        cipher = AESCipher()
        decrypted_headers = {}
        for key, value in headers.items():
            if isinstance(value, str):
                try:
                    decrypted = cipher.decrypt(value)
                    decrypted_headers[key] = decrypted
                except Exception:
                    decrypted_headers[key] = value
            else:
                decrypted_headers[key] = value

        # Throttle config rides along on the creds read — no extra round-trip.
        decrypted_headers["rate_limit"] = collection_db.get("rate_limit") or {}

        return decrypted_headers

    async def update_access_token(self, db_name: str, org_id: str, connector_name: str, new_access_token: str):
        """
        Encrypt and persist a refreshed access token back to the Connector document.
        """
        cipher = AESCipher()
        encrypted_token = cipher.encrypt(new_access_token)

        db = self.mongo_connect(db_name=db_name)
        collection = db.get_collection("Connector")
        result = collection.update_one(
            {"organizationId": org_id, "machineName": connector_name},
            {"$set": {"headers.accessToken": encrypted_token}},
        )
        if result.modified_count:
            logger.info(f"Persisted refreshed access token for org={org_id}, connector={connector_name}")
        else:
            logger.warning(f"Failed to persist access token — no matching Connector doc for org={org_id}, connector={connector_name}")

    def get_org_config(self, org_id: str) -> Optional[Dict[str, Any]]:
        """
        Fetch additional organization configuration.
        """
        collection = self.db.get_collection("Organization")
        query = {"organization_id": org_id}
        return collection.find_one(query, {"_id": 0})

    def get_client_db_name(self, org_id: str) -> Dict[str, str]:
        """
        Resolve client DB name from org_id by querying the master Organization collection.

        Connects to the master DB (INSTANCE_DB), looks up the Organization document
        by _id, and decrypts the encrypted 'database' field.

        Args:
            org_id: The organization ID string.

        Returns:
            Dict with 'client_db_name' (decrypted) and 'org_name' (machineName).
        """
        master_db = self.mongo_connect()  # defaults to INSTANCE_DB
        # Shared resolver: Organization lookup by _id, decrypt `database`,
        # returns {"client_db_name", "org_name"} (machineName).
        details = resolve_org_client_details(master_db, org_id, lookup_field="_id")
        logger.info(
            f"Resolved client DB for org_id={org_id}: {details.get('client_db_name')}"
        )
        return details

    def is_run_cancelled(self, db_name: str, run_id: str) -> bool:
        """Cheap check: has this workflow_run been cancelled?

        Projects only the ``status`` field (matched by the indexed ``runId``),
        so it stays light enough to call on the consumer's hot path. Callers
        should still cache the verdict — CANCELLED is terminal.
        """
        if not run_id:
            return False
        self.db = self.mongo_connect(db_name=db_name)
        doc = self.db["workflow_runs"].find_one(
            {"runId": run_id}, {"status": 1, "_id": 0}
        )
        return bool(doc and doc.get("status") == "CANCELLED")

    def update_workflow_run(
        self, db_name, run_id: str, entity_id: str, updates: Dict[str, Any]
    ) -> bool:
        """
        Generic method to insert a workflow run document.
        """
        self.db = self.mongo_connect(db_name=db_name)
        collection = self.db.get_collection("workflow_run_entities")
        try:
            if isinstance(entity_id, int):
                entity_id = str(entity_id)
            query = {"runId": run_id, "entityId": entity_id}
            log.info(
                "update_workflow_run",
                extra={"query": query, "entity_id_type": str(type(entity_id))},
            )
            result = collection.update_one(
                query,
                {"$set": {**updates, "updatedAt": datetime.datetime.utcnow()}},
            )
            logger.info(
                f"update_workflow_run: matched_count={result.matched_count}, modified_count={result.modified_count}"
            )
            return result.matched_count > 0
        except Exception as e:
            logger.error(f"Failed to update workflow entity run: {e}")
            return False

    def update_workflow_entity_run(
        self,
        db_name: str,
        run_id: str,
        entity_id: str,
        status: str,
        current_step: str = "writer",
        error: str = None,
        metadata: dict = None,
    ):
        """
        Update workflow entity run status.

        Returns (updated, finalized_status): `updated` is the entity update
        result; `finalized_status` is the run's final status when this call
        finalized the whole run via _check_and_complete_run, else None.
        """
        updates = {
            "status": status,
            "currentStep": current_step,
            "error": error,
            "metadata": metadata or {},
        }

        result = self.update_workflow_run(
            db_name=db_name, run_id=run_id, entity_id=entity_id, updates=updates
        )
        finalized_status = None
        if status and status.upper() in _TERMINAL_ENTITY_STATUSES:
            finalized_status = _check_and_complete_run(self.db, run_id)
        return result, finalized_status

    def create_id_map(
        self, db_name, entity_name, source_entity_id, zoho_item_id, connector_name, id_map_key=None
    ):
        log.info("Creating ID map", extra={"source_entity_id": source_entity_id})
        entity_id_map = {
            "products": "product_id",
            "customers": "customer_id",
            "variants": "variant_id",
            "locations": "location_id",
            "inventory": "inventory_id",
            "partners": "partner_id",
            "sales_channels": "channel_id",
            "orders": "order_id",
        }

        entity_id_field = entity_id_map.get(entity_name)
        self.db = self.mongo_connect(db_name=db_name)
        collection = self.db.get_collection(entity_name)

        possible_values = [source_entity_id]
        if isinstance(source_entity_id, str) and source_entity_id.isdigit():
            possible_values.append(int(source_entity_id))
        elif isinstance(source_entity_id, (int, float)):
            possible_values.append(str(int(source_entity_id)))

        if entity_name == "products":
            query = {
                "$or": [
                    {f"ekyam_standard.{entity_id_field}": {"$in": possible_values}},
                    {"custom.variants.id": {"$in": possible_values}},
                    {"custom.variants.inventory_item_id": {"$in": possible_values}},
                    {"ekyam_standard.variants.variant_id": {"$in": possible_values}},
                ]
            }
        else:
            query = {f"ekyam_standard.{entity_id_field}": {"$in": possible_values}}

        log.info("ID map query built", extra={"query": query})
        actual_key = id_map_key if id_map_key else connector_name
        update = {"$set": {f"custom.id_map.{actual_key}": zoho_item_id}}

        result = collection.update_one(
            query,
            update,
            upsert=False,  # IMPORTANT: do not create a new doc accidentally
        )
        log.info("ID map update result", extra={"modified_count": result.modified_count})
        return result.modified_count > 0

    def get_id_map(self, connector_name, item_id, db_name, entity_name, event_type):
        entity_id_map = {
            "products": "product_id",
            "customers": "customer_id",
            "variants": "variant_id",
            "locations": "location_id",
            "inventory": "inventory_id",
            "partners": "partner_id",
            "sales_channels": "channel_id",
            "orders": "order_id",
        }

        entity_id_field = entity_id_map.get(entity_name)

        self.db = self.mongo_connect(db_name=db_name)
        collection = self.db.get_collection(entity_name)

        # Build a type-agnostic query: MongoDB is strict about types,
        # so we query with both string and int representations to handle
        # cases where the stored type differs from the incoming type.
        possible_values = [item_id]
        if isinstance(item_id, str) and item_id.isdigit():
            possible_values.append(int(item_id))
        elif isinstance(item_id, (int, float)):
            possible_values.append(str(int(item_id)))

        if entity_name == "products":
            # For products, allow searching by ekyam_standard.product_id, by
            # ekyam_standard.sku (covers cases where a destination re-keys
            # product_id to its own GUID and the original source identifier
            # survives only as the SKU), or by variant-level ids on the same
            # parent doc.
            query = {
                "$or": [
                    {f"ekyam_standard.product_id": {"$in": possible_values}},
                    {f"ekyam_standard.sku": {"$in": possible_values}},
                    {"custom.variants.id": {"$in": possible_values}},
                    {"custom.variants.inventory_item_id": {"$in": possible_values}},
                    {"ekyam_standard.variants.variant_id": {"$in": possible_values}},
                ]
            }
        elif entity_name == "inventory":
            # For inventory webhooks (e.g. Shopify inventory_levels/update):
            # item_id IS the inventory_item_id. Look it up directly from the products
            # collection custom.id_map where we stored {connector}_inventory_{zoho_item_id}.
            zoho_item_id = self.get_zoho_item_id_from_inventory_item_id(
                db_name=db_name,
                inventory_item_id=item_id,
            )
            if zoho_item_id:
                logger.info(
                    f"[get_id_map] inventory_item_id={item_id} -> zoho_item_id={zoho_item_id} "
                    f"(resolved from products collection)"
                )
                return zoho_item_id
            logger.warning(
                f"[get_id_map] inventory_item_id={item_id} not found in products collection, "
                f"falling back to inventory collection"
            )
            query = {
                "$or": [
                    {f"ekyam_standard.{entity_id_field}": {"$in": possible_values}},
                    {"ekyam_standard.variant_id": {"$in": possible_values}}
                ]
            }
        elif entity_name == "variants":
            # Inventory records store Shopify inventory_item_id as variant_id.
            # Also allow SKU lookup so order item_parent_lookups can resolve via referenceKey.
            query = {
                "$or": [
                    {f"ekyam_standard.{entity_id_field}": {"$in": possible_values}},
                    {"ekyam_standard.inventory.item_id": {"$in": possible_values}},
                    {"ekyam_standard.sku": {"$in": possible_values}},
                ]
            }
        else:
            query = {f"ekyam_standard.{entity_id_field}": {"$in": possible_values}}

        logger.info(
            f"[get_id_map] Looking up {entity_name} | query: {query} | "
            f"connector: {connector_name} | item_id type: {type(item_id).__name__}"
        )

        # ❗ fetch full document (projection was the problem)
        doc = collection.find_one(query)

        if not doc:
            logger.warning(
                f"[get_id_map] No document found for {entity_name} with {entity_id_field}={item_id} "
                f"(type={type(item_id).__name__}). Check if stored value type matches."
            )
            return None

        id_map = doc.get("custom", {}).get("id_map", {})
        document = id_map.get(connector_name)

        if document is None:
            logger.warning(
                f"[get_id_map] Document found for {entity_name} {entity_id_field}={item_id}, "
                f"but no id_map entry for connector '{connector_name}'. "
                f"Available id_map keys: {list(id_map.keys())}"
            )
        else:
            logger.info(
                f"[get_id_map] Resolved {entity_name} {entity_id_field}={item_id} -> {document}"
            )

        return document

    def store_shopify_variant_for_item(
        self, db_name, item_id, shopify_variant_id, connector_name
    ):
        """
        Store shopify_variant_id against a Zoho item document using a per-variant key.

        Stores at custom.id_map.{connector_name}_variant_{item_id} so multi-variant
        products each retain their own Shopify variant mapping without overwriting each other.
        """
        self.db = self.mongo_connect(db_name=db_name)
        collection = self.db.get_collection("products")

        possible_values = [item_id]
        if isinstance(item_id, str) and item_id.isdigit():
            possible_values.append(int(item_id))
        elif isinstance(item_id, (int, float)):
            possible_values.append(str(int(item_id)))

        query = {
            "$or": [
                {"ekyam_standard.product_id": {"$in": possible_values}},
                {"custom.variants.id": {"$in": possible_values}},
                {"custom.variants.inventory_item_id": {"$in": possible_values}},
                {"ekyam_standard.variants.variant_id": {"$in": possible_values}},
            ]
        }
        update = {"$set": {f"custom.id_map.{connector_name}_variant_{item_id}": shopify_variant_id}}

        result = collection.update_one(query, update, upsert=False)
        logger.info(
            f"[store_shopify_variant_for_item] item_id={item_id} -> variant_id={shopify_variant_id} "
            f"| matched={result.matched_count}, modified={result.modified_count}"
        )
        return result.modified_count > 0

    def get_shopify_variant_for_item(
        self, db_name, item_id, connector_name
    ):
        """
        Retrieve the Shopify variant ID previously stored for a Zoho item.
        Looks up custom.id_map.{connector_name}_variant on the products document.
        """
        self.db = self.mongo_connect(db_name=db_name)
        collection = self.db.get_collection("products")

        possible_values = [item_id]
        if isinstance(item_id, str) and item_id.isdigit():
            possible_values.append(int(item_id))
        elif isinstance(item_id, (int, float)):
            possible_values.append(str(int(item_id)))

        query = {
            "$or": [
                {"ekyam_standard.product_id": {"$in": possible_values}},
                {"ekyam_standard.variants.variant_id": {"$in": possible_values}},
                {"custom.variants.id": {"$in": possible_values}},
                {"custom.variants.inventory_item_id": {"$in": possible_values}},
            ]
        }
        doc = collection.find_one(query, {f"custom.id_map.{connector_name}_variant_{item_id}": 1})

        if not doc:
            logger.warning(f"[get_shopify_variant_for_item] No product document found for item_id={item_id}")
            return None

        variant_id = doc.get("custom", {}).get("id_map", {}).get(f"{connector_name}_variant_{item_id}")
        if variant_id:
            logger.info(f"[get_shopify_variant_for_item] item_id={item_id} -> variant_id={variant_id}")
        else:
            logger.warning(f"[get_shopify_variant_for_item] No variant mapping for item_id={item_id}, connector={connector_name}")
        return variant_id

    def store_variant_id_map(
        self, db_name, source_entity_id, variant_id_map, connector_name
    ):
        """
        Store variant-level Zoho item_ids in the product document.

        Saves a mapping of {shopify_variant_id: zoho_item_id} at
        custom.id_map.{connector_name}_variants on the product document.

        Args:
            db_name: Client database name
            source_entity_id: Shopify product_id (the product document _id)
            variant_id_map: Dict of {shopify_variant_id: zoho_item_id}
            connector_name: Connector name (e.g., 'zoho')
        """
        self.db = self.mongo_connect(db_name=db_name)
        collection = self.db.get_collection("products")

        possible_values = [source_entity_id]
        if isinstance(source_entity_id, str) and source_entity_id.isdigit():
            possible_values.append(int(source_entity_id))
        elif isinstance(source_entity_id, (int, float)):
            possible_values.append(str(int(source_entity_id)))

        query = {
            "$or": [
                {"ekyam_standard.product_id": {"$in": possible_values}},
                {"_id": {"$in": [str(v) for v in possible_values]}},
            ]
        }
        update = {"$set": {f"custom.id_map.{connector_name}_variants": variant_id_map}}

        logger.info(
            f"[store_variant_id_map] Storing {len(variant_id_map)} variant mappings "
            f"for product {source_entity_id} | query={query}"
        )

        result = collection.update_one(query, update, upsert=False)
        logger.info(
            f"[store_variant_id_map] Result: matched={result.matched_count}, "
            f"modified={result.modified_count}"
        )
        return result.modified_count > 0

    def get_variant_id_map(self, db_name, source_entity_id, connector_name):
        """
        Retrieve variant-level Zoho item_ids from the product document.

        Returns:
            Dict of {shopify_variant_id: zoho_item_id} or empty dict
        """
        self.db = self.mongo_connect(db_name=db_name)
        collection = self.db.get_collection("products")

        possible_values = [source_entity_id]
        if isinstance(source_entity_id, str) and source_entity_id.isdigit():
            possible_values.append(int(source_entity_id))
        elif isinstance(source_entity_id, (int, float)):
            possible_values.append(str(int(source_entity_id)))

        query = {
            "$or": [
                {"ekyam_standard.product_id": {"$in": possible_values}},
                {"_id": {"$in": [str(v) for v in possible_values]}},
            ]
        }

        doc = collection.find_one(query, {f"custom.id_map.{connector_name}_variants": 1})

        if not doc:
            logger.warning(
                f"[get_variant_id_map] No product found for {source_entity_id}"
            )
            return {}

        variant_map = doc.get("custom", {}).get("id_map", {}).get(f"{connector_name}_variants", {})
        logger.info(
            f"[get_variant_id_map] Found {len(variant_map)} variant mappings "
            f"for product {source_entity_id}"
        )
        return variant_map

    def get_zoho_item_id_from_variant(self, db_name, variant_id, connector_name):
        """
        Look up the Zoho item_id dynamically strictly from a Shopify variant_id or inventory_item_id.
        Since Shopify inventory payloads don't always contain a product_id.
        """
        self.db = self.mongo_connect(db_name=db_name)
        collection = self.db.get_collection("products")

        possible_values = [variant_id]
        if isinstance(variant_id, str) and variant_id.isdigit():
            possible_values.append(int(variant_id))
        elif isinstance(variant_id, (int, float)):
            possible_values.append(str(int(variant_id)))

        query = {
            "$or": [
                {"custom.variants.id": {"$in": possible_values}},
                {"custom.variants.inventory_item_id": {"$in": possible_values}}
            ]
        }

        doc = collection.find_one(query, {f"custom.id_map.{connector_name}_variants": 1})
        if not doc:
            logger.warning(f"[get_zoho_item_id_from_variant] No product document found containing variant_id={variant_id}")
            return None

        variants_map = doc.get("custom", {}).get("id_map", {}).get(f"{connector_name}_variants", {})

        # Variants map keys are strings
        for p_val in possible_values:
            zoho_item_id = variants_map.get(str(p_val))
            if zoho_item_id:
                logger.info(f"[get_zoho_item_id_from_variant] Resolved variant {p_val} -> Zoho item {zoho_item_id}")
                return zoho_item_id

        logger.warning(f"[get_zoho_item_id_from_variant] Document found but variant mapping missing for {variant_id}")
        return None

    def create_inventory_id_map(
        self, db_name, inventory_item_id, zoho_item_id, connector_name
    ):
        """
        Store inventory_item_id → zoho_item_id mapping in the inventory collection.

        When a product is created in Zoho, this stores the zoho_item_id
        against the inventory document's variant_id (which is Shopify's inventory_item_id).
        This allows inventory webhooks to resolve the Zoho item ID later.

        Args:
            db_name: Client database name
            inventory_item_id: Shopify inventory_item_id (stored as variant_id in inventory ekyam_standard)
            zoho_item_id: The Zoho item_id returned from product creation
            connector_name: Connector name for the id_map key (e.g., 'zoho')
        """
        self.db = self.mongo_connect(db_name=db_name)
        collection = self.db.get_collection("inventory")

        # Type-agnostic query: inventory_item_id may be stored as int or string
        possible_values = [inventory_item_id]
        if isinstance(inventory_item_id, str) and inventory_item_id.isdigit():
            possible_values.append(int(inventory_item_id))
        elif isinstance(inventory_item_id, (int, float)):
            possible_values.append(str(int(inventory_item_id)))

        query = {"ekyam_standard.variant_id": {"$in": possible_values}}
        update = {"$set": {f"custom.id_map.{connector_name}": zoho_item_id}}

        logger.info(
            f"[create_inventory_id_map] Storing mapping: inventory_item_id={inventory_item_id} "
            f"-> zoho_item_id={zoho_item_id} | query={query}"
        )

        result = collection.update_one(query, update, upsert=False)
        logger.info(
            f"[create_inventory_id_map] Result: matched={result.matched_count}, "
            f"modified={result.modified_count}"
        )
        return result.modified_count > 0

    def store_inventory_adjustment_id(
        self, db_name, entity_name, source_entity_id, adjustment_id, connector_name
    ):
        """
        Store Zoho inventory_adjustment_id alongside the item's id_map entry.
        Stored at custom.id_map.{connector_name}_inv_adj so it can be retrieved on delete.
        """
        entity_id_map = {
            "products": "product_id",
            "customers": "customer_id",
            "variants": "variant_id",
            "items": "item_id",
        }

        entity_id_field = entity_id_map.get(entity_name)
        if not entity_id_field:
            return False

        self.db = self.mongo_connect(db_name=db_name)
        collection = self.db.get_collection(entity_name)
        query = {f"ekyam_standard.{entity_id_field}": source_entity_id}
        update = {"$set": {f"custom.id_map.{connector_name}_inv_adj": adjustment_id}}

        result = collection.update_one(query, update, upsert=False)
        logger.info(
            f"Stored inventory_adjustment_id={adjustment_id} for {entity_name} "
            f"source_id={source_entity_id}, modified={result.modified_count}"
        )
        return result.modified_count > 0

    def get_inventory_adjustment_id(
        self, db_name, entity_name, source_entity_id, connector_name
    ):
        """
        Retrieve the stored Zoho inventory_adjustment_id for an item.
        """
        entity_id_map = {
            "products": "product_id",
            "customers": "customer_id",
            "variants": "variant_id",
            "items": "item_id",
        }

        entity_id_field = entity_id_map.get(entity_name)
        if not entity_id_field:
            return None

        self.db = self.mongo_connect(db_name=db_name)
        collection = self.db.get_collection(entity_name)
        query = {f"ekyam_standard.{entity_id_field}": source_entity_id}
        doc = collection.find_one(query)

        if not doc:
            return None

        return doc.get("custom", {}).get("id_map", {}).get(f"{connector_name}_inv_adj")

    def get_zoho_item_id_from_inventory_item_id(self, db_name, inventory_item_id, connector_name=None):
        """
        Given a Shopify inventory_item_id (from a webhook), resolve the Zoho item_id.

        Searches the products collection custom.id_map for a key matching
        *_inventory_{zoho_item_id} whose value equals inventory_item_id.
        connector_name is optional: if provided, restricts search to that source connector's keys.
        Returns the zoho_item_id extracted from the matching key name.
        """
        self.db = self.mongo_connect(db_name=db_name)
        collection = self.db.get_collection("products")

        possible_values = [inventory_item_id]
        if isinstance(inventory_item_id, str) and inventory_item_id.isdigit():
            possible_values.append(int(inventory_item_id))
        elif isinstance(inventory_item_id, (int, float)):
            possible_values.append(str(int(inventory_item_id)))

        key_regex = f"^{connector_name}_inventory_" if connector_name else "_inventory_"

        results = list(collection.aggregate([
            {"$addFields": {"id_map_arr": {"$objectToArray": "$custom.id_map"}}},
            {"$match": {"id_map_arr": {"$elemMatch": {
                "k": {"$regex": key_regex},
                "v": {"$in": possible_values},
            }}}},
            {"$project": {"id_map_arr": 1}},
            {"$limit": 1},
        ]))

        if not results:
            logger.warning(
                f"[get_zoho_item_id_from_inventory_item_id] No product found with "
                f"inventory_item_id={inventory_item_id}"
            )
            return None

        for entry in results[0].get("id_map_arr", []):
            k = entry.get("k", "")
            if "_inventory_" in k and entry.get("v") in possible_values:
                zoho_item_id = k.split("_inventory_")[-1]
                logger.info(
                    f"[get_zoho_item_id_from_inventory_item_id] "
                    f"inventory_item_id={inventory_item_id} -> zoho_item_id={zoho_item_id}"
                )
                return zoho_item_id

        logger.warning(
            f"[get_zoho_item_id_from_inventory_item_id] Product found but no matching key "
            f"for inventory_item_id={inventory_item_id}"
        )
        return None

    async def retry_details(self, org_id, run_id, entity_id):
        client_details = self.get_client_details_by_org_id(org_id)
        db_name = client_details['client_db_name']
        org_name = client_details['org_name']
        self.db = self.mongo_connect(db_name=db_name)
        collection = self.db.get_collection("workflow_run_entities")
        doc = collection.find_one({"runId": run_id, "entityId": entity_id})
        if not doc:
            logger.warning(f"[retry_details] No workflow run entity found for run_id={run_id}, entity_id={entity_id}")
            return None

        return doc.get("entityId"), doc.get("entityType"), doc.get("currentStep"), db_name, org_name, doc.get("status")

    async def get_retry_data(self, entity_id, collection_name, db_name):
        self.db = self.mongo_connect(db_name=db_name)
        collection = self.db.get_collection(collection_name)

        # Fast path: most collections key documents by the raw business id.
        doc = collection.find_one({"_id": entity_id})
        if doc:
            return doc

        if collection_name == "products":
            # MongoDB is strict about types; query both string and int forms.
            possible_values = [entity_id]
            if isinstance(entity_id, str) and entity_id.isdigit():
                possible_values.append(int(entity_id))
            elif isinstance(entity_id, (int, float)):
                possible_values.append(str(int(entity_id)))

            query = {
                "$or": [
                    {"ekyam_standard.product_id": {"$in": possible_values}},
                    {"ekyam_standard.sku": {"$in": possible_values}},
                    {"custom.variants.id": {"$in": possible_values}},
                    {"custom.variants.inventory_item_id": {"$in": possible_values}},
                    {"ekyam_standard.variants.variant_id": {"$in": possible_values}},
                ]
            }
            doc = collection.find_one(query)

        if not doc:
            logger.warning(
                f"[get_retry_data] No entity found for entity_id={entity_id} in '{collection_name}'"
            )
            return None
        return doc

    async def get_run_destination(self, run_id: str, db_name: str) -> dict | None:
        """
        Query workflow_runs in the client DB to get destination connector and source.
        Returns: { destination, source, workflow_id } or None if not found.
        """
        log.info("Resolving run destination", extra={"run_id": run_id})
        client_db = self.mongo_connect(db_name=db_name)
        collection = client_db.get_collection("workflow_runs")
        doc = collection.find_one({"runId": run_id})
        if not doc:
            logger.warning(f"[get_run_destination] No workflow run found for run_id={run_id}")
            return None

        workflow_id = doc.get("workflowId")
        workflow_collection = client_db.get_collection("workflows")
        workflow_doc = workflow_collection.find_one({"workflow_id": workflow_id})
        if not workflow_doc:
            logger.warning(f"[get_run_destination] No workflow found for workflow_id={workflow_id}")
            return None
        return {
            "destination": workflow_doc.get("destination"),
            "source":      workflow_doc.get("source"),
            "workflow_id": workflow_id,
        }

    def create_workflow_run_entity(
        self,
        db_name: str,
        run_id: str,
        entity_id: str,
        entity_type: str,
    ) -> None:
        self.db = self.mongo_connect(db_name=db_name)
        collection = self.db.get_collection("workflow_run_entities")
        now = datetime.datetime.utcnow()
        collection.insert_one({
            "runId":       run_id,
            "entityId":    entity_id,
            "entityType":  entity_type,
            "status":      "PROCESSING",
            "currentStep": "writer",
            "error":       None,
            "skipReason":  None,
            "metadata":    {},
            "createdAt":   now,
            "updatedAt":   now,
        })
        

    def reopen_workflow_run(self, db_name: str, run_id: str) -> bool:
        self.db = self.mongo_connect(db_name=db_name)
        try:
            result = self.db["workflow_runs"].update_one(
                {"runId": run_id},
                {
                    "$set": {
                        "status": "PROCESSING",
                        "notified": False,
                        "updatedAt": datetime.datetime.utcnow(),
                    },
                    "$unset": {"completedAt": ""},
                },
            )
            logger.info(
                f"[reopen_workflow_run] {run_id}: matched={result.matched_count}, modified={result.modified_count}"
            )
            return result.matched_count > 0
        except Exception as e:
            logger.error(f"Failed to reopen workflow run {run_id}: {e}")
            return False

    def update_entity_error(
        self,
        db_name: str,
        run_id: str,
        error: str,
        entity_id: str = None,
    ) -> bool:
        self.db = self.mongo_connect(db_name=db_name)
        collection = self.db.get_collection("workflow_run_entities")

        query = {"runId": run_id}
        if entity_id is not None:
            query["entityId"] = entity_id

        collection.update_one(
            query,
            {"$set": {"status":"FAILED","updatedAt": datetime.datetime.utcnow(), "error":error}},
        )
        # self.db["workflow_runs"].update_one(
        #     {"runId": run_id},
        #     {"$set": {"error": error, "updatedAt": datetime.datetime.utcnow()}},
        # )

    def get_failed_writer_entities(
        self, db_name: str, run_id: str, after_id=None, limit: int = 500
    ):
        self.db = self.mongo_connect(db_name=db_name)
        collection = self.db.get_collection("workflow_run_entities")
        query = {
            "runId": run_id,
            "currentStep": "writer",
            "status": {"$in": ["FAILED", "PROCESSING"]},
        }
        if after_id is not None:
            query["_id"] = {"$gt": after_id}
        docs = list(
            collection.find(query, {"entityId": 1, "entityType": 1})
            .sort("_id", 1)
            .limit(int(limit))
        )
        items = [(d.get("entityId"), d.get("entityType")) for d in docs]
        last_id = docs[-1]["_id"] if docs else None
        return items, last_id

    def reset_failed_writer_entities_to_processing(self, db_name: str, run_id: str) -> int:
       
        self.db = self.mongo_connect(db_name=db_name)
        collection = self.db.get_collection("workflow_run_entities")
        result = collection.update_many(
            {"runId": run_id, "status": "FAILED", "currentStep": "writer"},
            {
                "$set": {
                    "status": "PROCESSING",
                    "error": None,
                    "updatedAt": datetime.datetime.utcnow(),
                }
            },
        )
        return result.modified_count




# obj = MongoRepository()
# obj.get_template('shopify', 'products', '69a5bbcf97ba576a2cc4da39')
