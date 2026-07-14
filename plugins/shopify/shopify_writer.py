import re
import logging
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any, Dict, List, Optional, Union
from ..registry import register_writer
from ..writer_strategy import IWriterPlugin
from models.mongo_repository import MongoRepository
from throttling import check_rate_limit
from workflow_tracking import update_entity_and_notify
from ekyam_logging import get_logger

logger = logging.getLogger(__name__)
log = get_logger(__name__)

BATCH_SIZE = 250
MAX_WORKERS = 10


def _build_retry_session(
    retries: int = 3,
    backoff_factor: float = 0.3,
    status_forcelist: tuple = (429, 500, 502, 503, 504),
) -> requests.Session:
    """Build a requests.Session with automatic retry + exponential backoff.
    Only retries idempotent methods (GET/PUT/DELETE). POST is excluded to avoid duplicates.
    """
    session = requests.Session()
    retry = Retry(
        total=retries,
        backoff_factor=backoff_factor,
        status_forcelist=status_forcelist,
        allowed_methods=["GET", "PUT", "DELETE"],
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


def _post_with_retry(session, url, retries=2, delay=0.5, check_fn=None, **kwargs):
    """POST with manual retry on ConnectionError only.

    Args:
        check_fn: Optional callable() -> requests.Response or None.
                  Called before each retry to check if the resource was already created.
                  If it returns a Response, that response is returned (no retry).
    """
    import time
    for attempt in range(1 + retries):
        try:
            return session.post(url, **kwargs)
        except (requests.exceptions.ConnectionError, ConnectionResetError) as e:
            if attempt == retries:
                raise
            logger.warning(f"POST {url} connection error (attempt {attempt + 1}/{1 + retries}): {e}")
            if check_fn:
                existing = check_fn()
                if existing is not None:
                    logger.info(f"POST {url}: resource already exists after connection error, skipping retry")
                    return existing
            time.sleep(delay * (attempt + 1))


@register_writer("shopify")
class ShopifyWriterPlugin(IWriterPlugin):
    """
    Writer plugin for pushing data to Shopify via REST API.
    Supports create, update, and delete operations.
    Logs execution status to MongoDB.
    """

    # Maps entity → (response_key, id_field) to extract the Shopify ID from API response after creation
    SHOPIFY_RESPONSE_ID_MAP = {
        "products": ("product", "id"),
        "customers": ("customer", "id"),
        "orders": ("order", "id"),
        "variants": ("variant", "id"),
        "collections": ("collection", "id"),
        "inventory_items": ("inventory_item", "id"),
    }

    # Maps entity → list of (field_in_data, lookup_entity) for post-write syncing
    REFERENCE_ID_FIELDS = {
        "products": [
            ("_categories", "collections"),  # categories → shopify custom collections
        ]
    }

    # Maps entity → list of ID field names used for URL interpolation
    SHOPIFY_ID_FIELDS = {
        "products": ["product_id", "id"],
        "customers": ["customer_id", "id"],
        "orders": ["order_id", "id"],
        "variants": ["variant_id", "id"],
        "collections": ["collection_id", "id"],
        "inventory_items": ["inventory_item_id", "id"],
    }

    def get_destination_name(self) -> str:
        return "shopify"

    async def push(
        self,
        data: Union[Dict[str, Any], List[Dict[str, Any]]],
        template: Dict[str, Any],
        entity: str,
        auth_context: Optional[Dict[str, Any]] = None,
        run_id: Optional[str] = None,
        operation: str = "create",
        item_id: Optional[str] = None,
        connector_name: str = None,
        webhook_source: str = None,
        event_type: str = None,
    ) -> Dict[str, Any]:

        try:
            if not auth_context:
                return self._error(400, "Missing Shopify auth_context")

            store_name = auth_context.get("storeName")
            if store_name:
                store_name = store_name.replace(".myshopify.com", "").strip("/")
            access_token = auth_context.get("accessToken")
            api_version = auth_context.get("apiVersion", "2024-01")

            if not store_name or not access_token:
                return self._error(
                    400,
                    "Invalid Shopify credentials. 'storeName' and 'accessToken' are required.",
                )

            base_template = template.get("api", {}).get("base_url", "")
            if not base_template:
                base_url = f"https://{store_name}.myshopify.com/admin/api/{api_version}"
            else:
                shop_domain = f"{store_name}.myshopify.com"
                base_url = (
                    base_template.replace("{shop_domain}", shop_domain)
                    .replace("{storeName}", store_name)
                    .replace("{apiVersion}", api_version)
                )

            base_url = base_url.rstrip("/")
            log.info("Shopify base URL resolved", extra={"store_name": store_name, "base_url": base_url})

            entity_cfg = (
                template.get("writer", {})
                .get("rest", {})
                .get("entities", {})
                .get(entity)
            )
            if not entity_cfg:
                return self._error(400, f"No configuration found for entity: {entity}")

            records = [data] if isinstance(data, dict) else data
            results = []

            headers = {
                "X-Shopify-Access-Token": access_token,
                "Content-Type": "application/json",
            }

            db_name = auth_context.get("db_name")
            session = _build_retry_session()

            for record in records:
                # Throttle gate before the outbound call(s). 429 here is transient → task retries, not FAILED.
                allowed, retry_after = check_rate_limit(auth_context)
                if not allowed:
                    results.append({"status": "error", "code": 429, "message": "rate_limited", "retry_after": retry_after})
                    continue
                res = self._push_single(
                    record=record,
                    base_url=base_url,
                    entity_cfg=entity_cfg,
                    entity=entity,
                    headers=headers,
                    run_id=run_id,
                    db_name=db_name,
                    operation=operation,
                    item_id=item_id,
                    connector_name=connector_name,
                    event_type=event_type,
                    session=session,
                )
                results.append(res)

            return {"status": "completed", "count": len(results), "results": results}

        except Exception as e:
            logger.exception("ShopifyWriterPlugin.push failed")
            return self._error(500, "Internal error in writer plugin", str(e))

    def _push_single(
        self,
        record: Dict[str, Any],
        base_url: str,
        entity_cfg: Dict[str, Any],
        entity: str,
        headers: Dict[str, str],
        run_id: Optional[str],
        db_name: Optional[str],
        operation: str = "create",
        item_id: Optional[str] = None,
        connector_name: str = None,
        event_type: str = None,
        session: requests.Session = None,
    ) -> Dict[str, Any]:

        entity_id = (
            record.get("id")
            or record.get("product_id")
            or record.get("name")
            or "unknown"
        )

        try:
            # --- Step 1: Always check for existing destination ID (upsert logic) ---
            resolved_destination_id = None
            if item_id:
                resolved_destination_id = MongoRepository().get_id_map(
                    db_name=db_name,
                    entity_name=entity,
                    item_id=item_id,
                    connector_name=connector_name,
                    event_type=event_type,
                )

            # Auto-switch from "create" to "update" if ID mapping already exists
            if resolved_destination_id and operation == "create":
                logger.info(
                    f"ID mapping already exists for {entity} item_id={item_id} -> {resolved_destination_id}. "
                    f"Switching operation from 'create' to 'update' to prevent duplicates."
                )
                operation = "update"
                event_type = "update"

            if resolved_destination_id:
                logger.info(
                    f"Resolved Shopify destination ID: {resolved_destination_id} for source ID: {item_id}"
                )
            elif event_type in ["update", "delete"]:
                logger.warning(
                    f"No Shopify destination ID found for {entity} item_id={item_id}, connector={connector_name}"
                )

            # Strip writer-only metadata before building the Shopify payload
            categories = record.pop("_categories", [])
            group_name = record.pop("_group_name", None)
            group_id = record.pop("_group_id", None)
            inventory_quantity = record.pop("_inventory_quantity", None)

            # --- Inventory flow ---
            if entity == "inventory":
                return self._handle_inventory(
                    record=record,
                    base_url=base_url,
                    entity_cfg=entity_cfg,
                    headers=headers,
                    item_id=item_id,
                    db_name=db_name,
                    connector_name=connector_name,
                    run_id=run_id,
                    session=session,
                )

            # --- Category-based delete: delete the Shopify variant, not the product ---
            # When a product was synced via the category flow, only shopify_variant is stored
            # in id_map (no shopify product ID). On delete, we must delete the variant.
            if event_type == "delete" and entity == "products" and not resolved_destination_id:
                shopify_variant_id = MongoRepository().get_shopify_variant_for_item(
                    db_name=db_name,
                    item_id=item_id,
                    connector_name=connector_name,
                )
                if shopify_variant_id:
                    return self._delete_variant(
                        shopify_variant_id=shopify_variant_id,
                        base_url=base_url,
                        headers=headers,
                        item_id=item_id,
                        db_name=db_name,
                        run_id=run_id,
                        session=session,
                    )

            # --- Category-based product flow ---
            # When group_name or categories are present, the group/category IS the Shopify product
            # and the current item becomes a variant within it.
            # if (group_name or categories) and entity == "products":
            if group_name and entity == "products":
                return self._handle_category_based_product(
                    record=record,
                    categories=categories,
                    group_name=group_name,
                    inventory_quantity=inventory_quantity,
                    base_url=base_url,
                    entity_cfg=entity_cfg,
                    entity=entity,
                    headers=headers,
                    item_id=item_id,
                    db_name=db_name,
                    connector_name=connector_name,
                    run_id=run_id,
                    event_type=event_type,
                    session=session,
                )

            # --- Step 2: Build URL and HTTP method from template ---
            url, method, payload_wrapper = self._build_request(
                entity_cfg=entity_cfg,
                base_url=base_url,
                entity=entity,
                operation=operation,
                data=record,
                item_id=item_id,
                connector_name=connector_name,
                resolved_destination_id=resolved_destination_id,
                event_type=event_type,
                db_name=db_name,
            )

            # --- Step 3: Prepare payload ---
            if method == "DELETE":
                payload = None
            else:
                payload = {payload_wrapper: record} if payload_wrapper else record

            # --- Step 4: Execute request ---
            logger.info(
                f"FINAL PAYLOAD for {entity} ({item_id}) -> URL: {url} | METHOD: {method} | DATA: {record}"
            )

            import json as _json
            _curl_headers = " ".join(f'-H "{k}: {v}"' for k, v in headers.items())
            _curl_data = f" -d '{_json.dumps(payload)}'" if payload else ""
            log.info("[SHOPIFY_CURL] equivalent request", extra={"method": method, "url": url})

            response = session.request(
                method, url, json=payload, headers=headers, timeout=30
            )

            try:
                response_json = response.json()
            except Exception:
                response_json = {"raw": response.text}

            # --- Step 5: Handle errors ---
            if response.status_code >= 400:
                error_msg = response_json.get("errors") or response.text
                logger.error(f"Shopify error [{response.status_code}]: {error_msg}")

                if run_id:
                    update_entity_and_notify(
                        run_id=run_id,
                        entity_id=item_id,
                        status="FAILED",
                        current_step="writer",
                        error=str(error_msg),
                        db_name=db_name,
                    )

                return self._error(
                    response.status_code, f"Error pushing {entity_id}", str(error_msg)
                )

            # --- Step 6: Success — store ID mapping for create operations ---
            if event_type != "update" and response.status_code in [200, 201]:
                response_key, id_field = self.SHOPIFY_RESPONSE_ID_MAP.get(
                    entity, ("product", "id")
                )
                shopify_item_id = response_json.get(response_key, {}).get(id_field)
                logger.info(
                    f"Extracted Shopify ID for {entity}: {response_key}.{id_field} = {shopify_item_id}"
                )

                if shopify_item_id and item_id:
                    MongoRepository().create_id_map(
                        db_name=db_name,
                        entity_name=entity,
                        source_entity_id=item_id,
                        zoho_item_id=shopify_item_id,  # Reusing the same field name for consistency
                        connector_name=connector_name,
                    )

                # For products, also store the first variant's Shopify ID so inventory
                # sync can resolve inventory_item_id via get_shopify_variant_for_item.
                if entity == "products" and item_id:
                    created_variants = response_json.get("product", {}).get("variants", [])
                    if created_variants:
                        shopify_variant_id = created_variants[0].get("id")
                        if shopify_variant_id:
                            MongoRepository().store_shopify_variant_for_item(
                                db_name=db_name,
                                item_id=item_id,
                                shopify_variant_id=shopify_variant_id,
                                connector_name=connector_name,
                            )
                            logger.info(
                                f"Stored variant mapping (non-category): item_id={item_id} "
                                f"→ shopify_variant_id={shopify_variant_id}"
                            )

            # --- Step 7: Log success ---
            if run_id:
                update_entity_and_notify(
                    run_id=run_id,
                    entity_id=item_id,
                    status="COMPLETED",
                    current_step="writer",
                    error=None,
                    db_name=db_name,
                )

            return {
                "status": "success",
                "entity_id": entity_id,
                "code": response.status_code,
                "data": response_json,
            }

        except Exception as e:
            logger.exception(f"Shopify push failed for {entity_id}")

            if run_id:
                update_entity_and_notify(
                    run_id=run_id,
                    entity_id=item_id,
                    status="FAILED",
                    current_step="writer",
                    error=str(e),
                    db_name=db_name,
                )

            return self._error(500, f"Push failed for {entity_id}", str(e))

    def _handle_category_based_product(
        self,
        record: Dict[str, Any],
        categories: List[Dict[str, Any]],
        base_url: str,
        entity_cfg: Dict[str, Any],
        entity: str,
        headers: Dict[str, str],
        item_id: Optional[str],
        db_name: Optional[str],
        connector_name: str,
        run_id: Optional[str],
        event_type: str,
        group_name: Optional[str] = None,
        inventory_quantity: Optional[int] = None,
        session: requests.Session = None,
    ) -> Dict[str, Any]:
        """
        Category-based product flow: the group/category IS the Shopify product,
        the item IS a variant within it.

        - Uses group_name (Zoho item group) as product title when available,
          falls back to categories[0].name for backward compatibility.
        - Searches Shopify for an existing product whose title matches
        - If found: adds the item as a new variant via POST /products/{id}/variants.json
        - If not found: creates a new Shopify product (with the item as variant inline)
        - Sets inventory on the variant if inventory_quantity is provided.

        Uses the Shopify API as the source of truth — no separate MongoDB collection needed.
        """
        # Use group_name (Zoho item group) as product title when available,
        # fall back to category name for backward compatibility
        product_title = group_name or (categories[0].get("name", "") if categories else "")
        if not product_title:
            return self._error(400, "Cannot determine product title: no group_name or category name")

        # Capture the item's own title BEFORE overriding — used as option1 to uniquely identify the variant
        item_title = record.get("title") or item_id or "Default"

        # Product title is the group/category name
        record["title"] = product_title
        entity_id = product_title

        # 1. Search Shopify for existing product with this product title
        resp = session.get(
            f"{base_url}/products.json",
            params={"title": product_title},
            headers=headers,
            timeout=30,
        )
        existing_products = resp.json().get("products", []) if resp.ok else []
        # Shopify title search is partial — filter for exact match
        existing_product = next(
            (p for p in existing_products if p.get("title", "").lower() == product_title.lower()),
            None,
        )

        # Check MongoDB for an existing variant mapping for this item (fastest path for updates)
        mapped_variant_id = None
        if item_id:
            mapped_variant_id = MongoRepository().get_shopify_variant_for_item(
                db_name=db_name,
                item_id=item_id,
                connector_name=connector_name,
            )

        if mapped_variant_id:
            # --- Fast update path: we know the exact Shopify variant ID ---
            logger.info(f"Found variant mapping item_id={item_id} → shopify_variant_id={mapped_variant_id}. Updating directly.")
            variants = record.get("variants", [])
            variant_data = (variants[0].copy() if variants else {
                "sku": record.get("sku"),
                "price": str(record.get("price", "0")),
            })
            variant_data["option1"] = item_title

            variant_resp = session.put(
                f"{base_url}/variants/{mapped_variant_id}.json",
                json={"variant": variant_data},
                headers=headers,
                timeout=30,
            )

            try:
                variant_resp_json = variant_resp.json()
            except Exception:
                variant_resp_json = {"raw": variant_resp.text}

            if variant_resp.status_code >= 400:
                error_msg = variant_resp_json.get("errors") or variant_resp.text
                logger.error(f"Shopify error updating variant [{variant_resp.status_code}]: {error_msg}")
                if run_id:
                    update_entity_and_notify(
                        run_id=run_id, entity_id=item_id, status="FAILED",
                        current_step="writer", error=str(error_msg), db_name=db_name,
                    )
                return self._error(variant_resp.status_code, f"Error updating variant for {entity_id}", str(error_msg))

            # Set inventory if quantity was provided
            if inventory_quantity is not None:
                updated_variant_id = variant_resp_json.get("variant", {}).get("id") or mapped_variant_id
                self._set_variant_inventory(
                    shopify_variant_id=updated_variant_id,
                    quantity=inventory_quantity,
                    base_url=base_url,
                    headers=headers,
                    session=session,
                )

            if run_id:
                update_entity_and_notify(
                    run_id=run_id, entity_id=item_id, status="COMPLETED",
                    current_step="writer", error=None, db_name=db_name,
                )
            return {
                "status": "success",
                "entity_id": entity_id,
                "code": variant_resp.status_code,
                "data": variant_resp_json,
            }

        if existing_product:
            # --- Product exists: add or update item as a variant ---
            shopify_product_id = existing_product["id"]
            logger.info(
                f"Found existing Shopify product {shopify_product_id} for category '{product_title}'. Adding item as variant."
            )

            # Extract variant payload: use first variant from record if present, else build from root
            variants = record.get("variants", [])
            variant_data = (variants[0].copy() if variants else {
                "sku": record.get("sku"),
                "price": str(record.get("price", "0")),
            })

            # Set option1 to item's title so each variant is uniquely distinguishable in Shopify
            variant_data["option1"] = item_title

            incoming_sku = variant_data.get("sku") or ""
            existing_variants = existing_product.get("variants", [])

            # Match by SKU (if non-empty) or by option1 (item title) for idempotency
            matched_variant = None
            if incoming_sku:
                matched_variant = next(
                    (v for v in existing_variants if v.get("sku") == incoming_sku), None
                )
            if matched_variant is None:
                matched_variant = next(
                    (v for v in existing_variants if v.get("option1") == item_title), None
                )

            if matched_variant:
                # Update the existing variant instead of creating a duplicate
                existing_variant_id = matched_variant["id"]
                logger.info(f"Updating existing variant {existing_variant_id} (option1='{item_title}') on product {shopify_product_id}.")
                variant_resp = session.put(
                    f"{base_url}/variants/{existing_variant_id}.json",
                    json={"variant": variant_data},
                    headers=headers,
                    timeout=30,
                )
            else:
                # No matching variant — create a new one
                def _check_variant_exists():
                    """Re-query product variants to see if the POST actually succeeded."""
                    r = session.get(f"{base_url}/products/{shopify_product_id}.json", headers=headers, timeout=30)
                    if not r.ok:
                        return None
                    for v in r.json().get("product", {}).get("variants", []):
                        if (incoming_sku and v.get("sku") == incoming_sku) or v.get("option1") == item_title:
                            return type("FakeResp", (), {"status_code": 200, "json": lambda s=v: {"variant": s}, "text": ""})()
                    return None

                variant_resp = _post_with_retry(
                    session,
                    f"{base_url}/products/{shopify_product_id}/variants.json",
                    json={"variant": variant_data},
                    headers=headers,
                    timeout=30,
                    check_fn=_check_variant_exists,
                )

            try:
                variant_resp_json = variant_resp.json()
            except Exception:
                variant_resp_json = {"raw": variant_resp.text}

            if variant_resp.status_code >= 400:
                error_msg = variant_resp_json.get("errors") or variant_resp.text
                logger.error(f"Shopify error adding variant [{variant_resp.status_code}]: {error_msg}")
                if run_id:
                    update_entity_and_notify(
                        run_id=run_id, entity_id=item_id, status="FAILED",
                        current_step="writer", error=str(error_msg), db_name=db_name,
                    )
                return self._error(variant_resp.status_code, f"Error adding variant for {entity_id}", str(error_msg))

            # Store item_id → shopify_variant_id mapping
            shopify_variant_id = variant_resp_json.get("variant", {}).get("id")
            if shopify_variant_id and item_id:
                MongoRepository().store_shopify_variant_for_item(
                    db_name=db_name,
                    item_id=item_id,
                    shopify_variant_id=shopify_variant_id,
                    connector_name=connector_name,
                )
                logger.info(f"Stored variant mapping: item_id={item_id} → shopify_variant_id={shopify_variant_id}")

            # Set inventory if quantity was provided
            if inventory_quantity is not None and shopify_variant_id:
                self._set_variant_inventory(
                    shopify_variant_id=shopify_variant_id,
                    quantity=inventory_quantity,
                    base_url=base_url,
                    headers=headers,
                    session=session,
                )

            if run_id:
                update_entity_and_notify(
                    run_id=run_id, entity_id=item_id, status="COMPLETED",
                    current_step="writer", error=None, db_name=db_name,
                )

            return {
                "status": "success",
                "entity_id": entity_id,
                "code": variant_resp.status_code,
                "data": variant_resp_json,
            }

        else:
            # --- Product doesn't exist: create new product (with variant inline) ---
            logger.info(f"No existing Shopify product for category '{product_title}'. Creating new product.")

            # Inject option1 into the first variant so Shopify creates a named option axis
            if record.get("variants"):
                record["variants"][0]["option1"] = item_title
            else:
                record.setdefault("variants", [{"option1": item_title, "price": str(record.get("price", "0"))}])

            # Declare the option so Shopify accepts additional variants later
            record["options"] = [{"name": "Title", "values": [item_title]}]

            url, method, payload_wrapper = self._build_request(
                entity_cfg=entity_cfg, base_url=base_url, entity=entity,
                operation="create", data=record, item_id=item_id,
                connector_name=connector_name, resolved_destination_id=None,
                event_type="create", db_name=db_name,
            )
            payload = {payload_wrapper: record} if payload_wrapper else record
            logger.info(f"Creating Shopify product | URL: {url} | DATA: {record}")

            import json as _json
            _curl_headers = " ".join(f'-H "{k}: {v}"' for k, v in headers.items())
            _curl_data = f" -d '{_json.dumps(payload)}'" if payload else ""
            log.info("[SHOPIFY_CURL] equivalent request", extra={"method": method, "url": url})

            def _check_product_exists():
                """Re-query Shopify to see if the product was already created."""
                r = session.get(f"{base_url}/products.json", params={"title": product_title}, headers=headers, timeout=30)
                if not r.ok:
                    return None
                for p in r.json().get("products", []):
                    if p.get("title", "").lower() == product_title.lower():
                        return type("FakeResp", (), {"status_code": 201, "json": lambda pr=p: {"product": pr}, "text": ""})()
                return None

            response = _post_with_retry(
                session, url, json=payload, headers=headers, timeout=30,
                check_fn=_check_product_exists,
            )

            try:
                response_json = response.json()
            except Exception:
                response_json = {"raw": response.text}

            if response.status_code >= 400:
                error_msg = response_json.get("errors") or response.text
                logger.error(f"Shopify error creating product [{response.status_code}]: {error_msg}")
                if run_id:
                    update_entity_and_notify(
                        run_id=run_id, entity_id=item_id, status="FAILED",
                        current_step="writer", error=str(error_msg), db_name=db_name,
                    )
                return self._error(response.status_code, f"Error creating product {entity_id}", str(error_msg))

            # Store item_id → shopify_product_id mapping
            shopify_product_id = response_json.get("product", {}).get("id")
            if shopify_product_id and item_id:
                MongoRepository().create_id_map(
                    db_name=db_name, entity_name=entity,
                    source_entity_id=item_id, zoho_item_id=shopify_product_id,
                    connector_name=connector_name,
                )
                logger.info(f"Stored product mapping: item_id={item_id} → shopify_product_id={shopify_product_id}")

            # Also store item_id → shopify_variant_id for the first created variant
            created_variants = response_json.get("product", {}).get("variants", [])
            shopify_variant_id = None
            if created_variants and item_id:
                shopify_variant_id = created_variants[0].get("id")
                if shopify_variant_id:
                    MongoRepository().store_shopify_variant_for_item(
                        db_name=db_name,
                        item_id=item_id,
                        shopify_variant_id=shopify_variant_id,
                        connector_name=connector_name,
                    )
                    logger.info(f"Stored variant mapping: item_id={item_id} → shopify_variant_id={shopify_variant_id}")

            # Set inventory if quantity was provided
            if inventory_quantity is not None and shopify_variant_id:
                self._set_variant_inventory(
                    shopify_variant_id=shopify_variant_id,
                    quantity=inventory_quantity,
                    base_url=base_url,
                    headers=headers,
                    session=session,
                )

            if run_id:
                update_entity_and_notify(
                    run_id=run_id, entity_id=item_id, status="COMPLETED",
                    current_step="writer", error=None, db_name=db_name,
                )

            return {
                "status": "success",
                "entity_id": entity_id,
                "code": response.status_code,
                "data": response_json,
            }

    def _delete_variant(
        self,
        shopify_variant_id: str,
        base_url: str,
        headers: Dict[str, str],
        item_id: Optional[str],
        db_name: Optional[str],
        run_id: Optional[str],
        session: requests.Session = None,
    ) -> Dict[str, Any]:
        """
        Delete a Shopify variant for items that were synced via the category-based flow.
        These items have no Shopify product ID mapping — only a variant ID mapping.
        """
        url = f"{base_url}/variants/{shopify_variant_id}.json"
        logger.info(f"Deleting Shopify variant {shopify_variant_id} for source item_id={item_id}")

        response = session.delete(url, headers=headers, timeout=30)

        try:
            response_json = response.json()
        except Exception:
            response_json = {"raw": response.text}

        if response.status_code >= 400:
            error_msg = response_json.get("errors") or response.text
            logger.error(f"Shopify error deleting variant {shopify_variant_id} [{response.status_code}]: {error_msg}")
            if run_id:
                update_entity_and_notify(
                    run_id=run_id, entity_id=item_id, status="FAILED",
                    current_step="writer", error=str(error_msg), db_name=db_name,
                )
            return self._error(response.status_code, f"Error deleting variant {shopify_variant_id}", str(error_msg))

        if run_id:
            update_entity_and_notify(
                run_id=run_id, entity_id=item_id, status="COMPLETED",
                current_step="writer", error=None, db_name=db_name,
            )
        return {
            "status": "success",
            "entity_id": item_id,
            "code": response.status_code,
            "data": response_json,
        }

    def _set_variant_inventory(
        self,
        shopify_variant_id: int,
        quantity: int,
        base_url: str,
        headers: Dict[str, str],
        session: requests.Session = None,
    ) -> Optional[Dict[str, Any]]:
        """
        Best-effort inventory setter for a Shopify variant after creation/update.

        1. GET /variants/{id}.json → inventory_item_id
        2. GET /locations.json → first active location_id
        3. POST /inventory_levels/set.json with absolute quantity

        Returns the API response dict on success, None on failure (logged, not fatal).
        """
        try:
            variant_resp = session.get(
                f"{base_url}/variants/{shopify_variant_id}.json",
                headers=headers,
                timeout=30,
            )
            if not variant_resp.ok:
                logger.warning(f"_set_variant_inventory: failed to fetch variant {shopify_variant_id}: {variant_resp.text}")
                return None

            inventory_item_id = variant_resp.json().get("variant", {}).get("inventory_item_id")
            if not inventory_item_id:
                logger.warning(f"_set_variant_inventory: no inventory_item_id in variant {shopify_variant_id}")
                return None

            loc_resp = session.get(f"{base_url}/locations.json", headers=headers, timeout=30)
            location_id = None
            if loc_resp.ok:
                locations = loc_resp.json().get("locations", [])
                active = [loc for loc in locations if loc.get("active", True)]
                location_id = active[0]["id"] if active else (locations[0]["id"] if locations else None)
            if not location_id:
                logger.warning("_set_variant_inventory: could not resolve location_id")
                return None

            payload = {
                "location_id": int(location_id),
                "inventory_item_id": int(inventory_item_id),
                "available": quantity,
            }
            inv_resp = _post_with_retry(
                session,
                f"{base_url}/inventory_levels/set.json",
                json=payload,
                headers=headers,
                timeout=30,
            )
            if inv_resp.ok:
                logger.info(f"_set_variant_inventory: set inventory={quantity} for variant {shopify_variant_id}")
                return inv_resp.json()
            else:
                logger.warning(f"_set_variant_inventory: failed [{inv_resp.status_code}]: {inv_resp.text}")
                return None

        except Exception as e:
            logger.warning(f"_set_variant_inventory: exception setting inventory: {e}")
            return None

    def _handle_inventory(
        self,
        record: Dict[str, Any],
        base_url: str,
        entity_cfg: Dict[str, Any],
        headers: Dict[str, str],
        item_id: Optional[str],
        db_name: Optional[str],
        connector_name: str,
        run_id: Optional[str],
        session: requests.Session = None,
    ) -> Dict[str, Any]:
        """
        Inventory update flow for Shopify:

        1. Pop `source_variant_id` from the record (set by transformer from variant_id[0]).
        2. Look up the Shopify variant_id via MongoDB id_map.
        3. Fetch Shopify inventory_item_id via GET /variants/{shopify_variant_id}.json.
        4. Resolve location_id — use value from record if present, else fetch first active location.
        5. POST to /inventory_levels/set.json (absolute quantity) or
           /inventory_levels/adjust.json (delta), depending on entity_cfg.adjust_endpoint presence
           and whether the record contains `available_adjustment` instead of `available`.
        """
        # --- Step 0: Only push confirmed adjustments — Shopify inventory is always live ---
        # Zoho statuses that represent a committed/applied adjustment (equivalent to "active" in Shopify terms).
        # Any other status (draft, pending, cancelled, etc.) is skipped.
        CONFIRMED_STATUSES = {"adjusted", "confirmed"}
        status = record.pop("status", None)
        if status not in CONFIRMED_STATUSES:
            logger.info(
                f"inventory: skipping Shopify push for item_id={item_id} — status '{status}' is not confirmed. "
                f"Only {CONFIRMED_STATUSES} adjustments are pushed (Shopify inventory changes are immediate)."
            )
            if run_id:
                update_entity_and_notify(
                    run_id=run_id, entity_id=item_id, status="SKIPPED",
                    current_step="writer", error=None, db_name=db_name,
                )
            return {"status": "skipped", "entity_id": item_id, "reason": f"adjustment status '{status}' not pushed to Shopify"}

        # --- Step 1: Extract source variant_id (not a real Shopify field) ---
        source_variant_id = record.pop("source_variant_id", None)
        if not source_variant_id:
            return self._error(400, "inventory: source_variant_id is missing from transformed record")

        # --- Step 2: Look up Shopify variant_id from MongoDB ---
        shopify_variant_id = MongoRepository().get_shopify_variant_for_item(
            db_name=db_name,
            item_id=str(source_variant_id),
            connector_name=connector_name,
        )
        if not shopify_variant_id:
            return self._error(
                404,
                f"inventory: no Shopify variant mapping found for source_variant_id={source_variant_id}. "
                "Ensure the variant was synced to Shopify before attempting inventory sync.",
            )

        # --- Step 3: Fetch inventory_item_id from Shopify variant ---
        variant_resp = session.get(
            f"{base_url}/variants/{shopify_variant_id}.json",
            headers=headers,
            timeout=30,
        )
        if not variant_resp.ok:
            return self._error(
                variant_resp.status_code,
                f"inventory: failed to fetch Shopify variant {shopify_variant_id}",
                variant_resp.text,
            )
        shopify_inventory_item_id = variant_resp.json().get("variant", {}).get("inventory_item_id")
        if not shopify_inventory_item_id:
            return self._error(
                500,
                f"inventory: inventory_item_id not found in Shopify variant {shopify_variant_id} response",
            )
        logger.info(
            f"Resolved inventory_item_id={shopify_inventory_item_id} "
            f"from variant {shopify_variant_id} (source_variant_id={source_variant_id})"
        )

        # --- Step 4: Resolve location_id ---
        location_id = record.get("location_id") or None
        if not location_id:
            loc_resp = session.get(f"{base_url}/locations.json", headers=headers, timeout=30)
            if loc_resp.ok:
                locations = loc_resp.json().get("locations", [])
                active = [loc for loc in locations if loc.get("active", True)]
                location_id = active[0]["id"] if active else (locations[0]["id"] if locations else None)
            if not location_id:
                return self._error(400, "inventory: could not resolve a Shopify location_id")
            logger.info(f"Using default Shopify location_id={location_id}")

        # --- Step 5: Build payload and choose endpoint ---
        # Use adjust endpoint when record has `available_adjustment` field, otherwise set absolute
        use_adjust = "available_adjustment" in record
        if use_adjust:
            endpoint = entity_cfg.get("adjust_endpoint", "/inventory_levels/adjust.json")
            payload = {
                "location_id": int(location_id),
                "inventory_item_id": int(shopify_inventory_item_id),
                "available_adjustment": record["available_adjustment"],
            }
        else:
            endpoint = entity_cfg.get("endpoint", "/inventory_levels/set.json")
            payload = {
                "location_id": int(location_id),
                "inventory_item_id": int(shopify_inventory_item_id),
                "available": record.get("available", 0),
            }

        url = f"{base_url}/{endpoint.lstrip('/')}"
        logger.info(f"INVENTORY PAYLOAD | URL: {url} | DATA: {payload}")

        if use_adjust:
            # Delta adjustments are NOT idempotent — no retry to avoid doubling
            response = session.post(url, json=payload, headers=headers, timeout=30)
        else:
            # Absolute set is idempotent — safe to retry
            response = _post_with_retry(session, url, json=payload, headers=headers, timeout=30)
        try:
            response_json = response.json()
        except Exception:
            response_json = {"raw": response.text}

        if response.status_code >= 400:
            error_msg = response_json.get("errors") or response.text
            logger.error(f"Shopify inventory error [{response.status_code}]: {error_msg}")
            if run_id:
                update_entity_and_notify(
                    run_id=run_id, entity_id=item_id, status="FAILED",
                    current_step="writer", error=str(error_msg), db_name=db_name,
                )
            return self._error(response.status_code, "Error updating Shopify inventory", str(error_msg))

        if run_id:
            update_entity_and_notify(
                run_id=run_id, entity_id=item_id, status="COMPLETED",
                current_step="writer", error=None, db_name=db_name,
            )

        return {
            "status": "success",
            "entity_id": item_id,
            "code": response.status_code,
            "data": response_json,
        }

    def _build_request(
        self,
        entity_cfg: Dict[str, Any],
        base_url: str,
        entity: str,
        operation: str = "create",
        data: Optional[Dict[str, Any]] = None,
        item_id: str = None,
        connector_name: str = None,
        resolved_destination_id: str = None,
        event_type: str = None,
        db_name: str = None,
    ) -> tuple:
        """
        Build the request URL, method, and payload_wrapper from template config.

        Supports operation-specific configs (operations.create, operations.update, etc.)
        with fallback to the legacy flat config.

        Returns (url, method, payload_wrapper) or raises on error.
        """
        # Try operation-specific config first, fall back to legacy flat config
        operations = entity_cfg.get("operations", {})
        op_cfg = operations.get(operation, {})
        endpoint = op_cfg.get("endpoint") or entity_cfg.get("endpoint")
        method = (op_cfg.get("method") or entity_cfg.get("method", "POST")).upper()
        payload_wrapper = op_cfg.get("payload_wrapper") or entity_cfg.get(
            "payload_wrapper", "product"
        )

        # Use pre-resolved destination ID (caller is responsible for resolving)
        mapped_shopify_id = resolved_destination_id
        logger.info(f"Mapped Shopify ID: {mapped_shopify_id} for Ekyam ID: {item_id}")

        # Interpolate {placeholder} in endpoint (e.g., /products/{product_id}.json)
        if endpoint and "{" in endpoint:
            id_fields = self.SHOPIFY_ID_FIELDS.get(entity, [])
            for match in re.finditer(r"\{(\w+)\}", endpoint):
                key = match.group(1)

                value = None
                # Priority 1: Mapped ID from get_id_map
                if key in id_fields and mapped_shopify_id:
                    value = mapped_shopify_id

                # Priority 2: Field in data dict
                if value is None and data:
                    value = data.get(key)
                    if value is None:
                        for alias in id_fields:
                            if alias != key:
                                value = data.get(alias)
                                if value is not None:
                                    break

                if value is not None and value != "":
                    endpoint = endpoint.replace(f"{{{key}}}", str(value))
            logger.info(f"Endpoint after interpolation: {endpoint}")

        url = f"{base_url}/{endpoint.lstrip('/')}"
        log.info("Built Shopify URL", extra={"url": url})
        return url, method, payload_wrapper

    def _error(self, code: int, message: str, details: Any = None) -> Dict[str, Any]:
        return {"status": "error", "code": code, "message": message, "details": details}
