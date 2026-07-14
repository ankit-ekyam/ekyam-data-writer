"""
Shopify-specific connector hooks.

Covers ALL Shopify business logic from ShopifyWriterPlugin:
  - Retry session with backoff (connection-safe retries)
  - POST with manual retry on ConnectionError (with existence check)
  - Title-based existence check for products (duplicate prevention)
  - Category-based product flow (group_name → variants)
  - Inventory flow (source_variant_id → Shopify variant → inventory_item_id → set/adjust)
  - Diff-based updates (_compare_and_extract_changes)
  - Delete variant (category flow)
  - Variant ID storage (store_shopify_variant_for_item)
  - Payload wrapper pattern
  - Confirmed status gate for inventory
"""

import json
import logging
import time
from typing import Any, Dict, List, Optional, Tuple

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from models.mongo_repository import MongoRepository
from plugins.strategies.context import HookResult, WriterContext
from plugins.strategies.hooks.base import IConnectorHooks

logger = logging.getLogger(__name__)


def _build_retry_session(
    retries: int = 3,
    backoff_factor: float = 0.3,
    status_forcelist: tuple = (429, 500, 502, 503, 504),
) -> requests.Session:
    """Build a requests.Session with automatic retry + exponential backoff.
    Only retries idempotent methods (GET/PUT/DELETE). POST excluded to avoid duplicates.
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
    check_fn: Optional callable that returns a Response if resource already exists.
    """
    for attempt in range(1 + retries):
        try:
            return session.post(url, **kwargs)
        except (requests.exceptions.ConnectionError, ConnectionResetError) as e:
            if attempt == retries:
                raise
            logger.warning(
                f"POST {url} connection error (attempt {attempt + 1}/{1 + retries}): {e}"
            )
            if check_fn:
                existing = check_fn()
                if existing is not None:
                    logger.info(f"POST {url}: resource exists after connection error, skipping retry")
                    return existing
            time.sleep(delay * (attempt + 1))


class ShopifyHooks(IConnectorHooks):
    """All Shopify-specific business logic."""

    # Maps entity → (response_key, id_field) to extract Shopify ID from API response
    SHOPIFY_RESPONSE_ID_MAP = {
        "products": ("product", "id"),
        "customers": ("customer", "id"),
        "orders": ("order", "id"),
        "variants": ("variant", "id"),
        "collections": ("collection", "id"),
        "inventory_items": ("inventory_item", "id"),
    }

    # ID field names for URL interpolation
    SHOPIFY_ID_FIELDS = {
        "products": ["product_id", "id"],
        "customers": ["customer_id", "id"],
        "orders": ["order_id", "id"],
        "variants": ["variant_id", "id"],
        "collections": ["collection_id", "id"],
        "inventory_items": ["inventory_item_id", "id"],
    }

    def _get_id_fields(self, entity: str) -> List[str]:
        return self.SHOPIFY_ID_FIELDS.get(entity, ["id"])

    def get_response_id_map(self) -> Dict[str, tuple]:
        """Shopify entity → (response_key, id_field) mapping for centralized ID extraction."""
        return self.SHOPIFY_RESPONSE_ID_MAP

    # ──────────────────────────────────────────────────
    # Diff utilities
    # ──────────────────────────────────────────────────

    def _compare_and_extract_changes(
        self, existing: Dict[str, Any], incoming: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Recursively compare incoming against existing. Returns only changed fields."""
        changes = {}
        for key, value in incoming.items():
            if key not in existing:
                changes[key] = value
                continue

            exist_val = existing[key]

            if isinstance(value, dict) and isinstance(exist_val, dict):
                nested_diff = self._compare_and_extract_changes(exist_val, value)
                if nested_diff:
                    changes[key] = nested_diff
            elif isinstance(value, list) and isinstance(exist_val, list):
                if len(value) != len(exist_val):
                    changes[key] = value
                else:
                    list_changed = False
                    for i, v in enumerate(value):
                        if isinstance(v, dict) and isinstance(exist_val[i], dict):
                            if self._compare_and_extract_changes(exist_val[i], v):
                                list_changed = True
                                break
                        elif str(v) != str(exist_val[i]):
                            list_changed = True
                            break
                    if list_changed:
                        changes[key] = value
            else:
                if str(value) != str(exist_val):
                    changes[key] = value

        return changes

    # ──────────────────────────────────────────────────
    # Hook: pre_process — intercept inventory and category flows
    # ──────────────────────────────────────────────────

    async def pre_process(self, ctx: WriterContext) -> HookResult:
        """Intercept inventory and category-based product flows before the main pipeline."""
        # Ensure a retry session exists
        if not ctx.session:
            ctx.session = _build_retry_session()

        # Strip writer-only metadata
        categories = ctx.record.pop("_categories", [])
        group_name = ctx.record.pop("_group_name", None)
        group_id = ctx.record.pop("_group_id", None)
        inventory_quantity = ctx.record.pop("_inventory_quantity", None)

        # Store in metadata for later use
        ctx.metadata["categories"] = categories
        ctx.metadata["group_name"] = group_name
        ctx.metadata["group_id"] = group_id
        ctx.metadata["inventory_quantity"] = inventory_quantity

        # --- Inventory flow: completely separate handler ---
        if ctx.entity == "inventory":
            result = await self._handle_inventory(ctx)
            return HookResult.skip(result)

        # --- Category-based delete: delete variant, not product ---
        if ctx.event_type == "delete" and ctx.entity == "products":
            # Check if this item was synced via category flow (variant-only mapping)
            resolved_id = ctx.resolved_destination_id
            if not resolved_id:
                shopify_variant_id = MongoRepository().get_shopify_variant_for_item(
                    db_name=ctx.db_name,
                    item_id=ctx.item_id,
                    connector_name=ctx.connector_name,
                )
                if shopify_variant_id:
                    result = self._delete_variant(
                        shopify_variant_id=shopify_variant_id,
                        base_url=ctx.base_url,
                        headers=ctx.headers,
                        item_id=ctx.item_id,
                        db_name=ctx.db_name,
                        run_id=ctx.run_id,
                        session=ctx.session,
                    )
                    return HookResult.skip(result)

        # --- Category-based product flow ---
        if group_name and ctx.entity == "products":
            result = self._handle_category_based_product(
                record=ctx.record,
                categories=categories,
                group_name=group_name,
                inventory_quantity=inventory_quantity,
                base_url=ctx.base_url,
                entity_cfg=ctx.entity_cfg,
                entity=ctx.entity,
                headers=ctx.headers,
                item_id=ctx.item_id,
                db_name=ctx.db_name,
                connector_name=ctx.connector_name,
                run_id=ctx.run_id,
                event_type=ctx.event_type,
                session=ctx.session,
            )
            return HookResult.skip(result)

        return HookResult.cont()

    # ──────────────────────────────────────────────────
    # Hook: before_request — title check + diff-based updates
    # ──────────────────────────────────────────────────

    async def before_request(self, ctx: WriterContext) -> HookResult:
        """Title-based existence check and diff preparation."""
        session = ctx.session or _build_retry_session()

        # --- Title-based existence check for products ---
        if (
            not ctx.resolved_destination_id
            and ctx.entity == "products"
            and ctx.operation == "create"
        ):
            search_title = ctx.record.get("title")
            if search_title:
                logger.info(f"Checking if product exists by title: {search_title}")
                resp = session.get(
                    f"{ctx.base_url}/products.json",
                    params={"title": search_title},
                    headers=ctx.headers,
                    timeout=30,
                )
                if resp.ok:
                    existing_prods = resp.json().get("products", [])
                    matched = next(
                        (p for p in existing_prods
                         if p.get("title", "").lower() == search_title.lower()),
                        None,
                    )
                    if matched:
                        ctx.resolved_destination_id = str(matched["id"])
                        ctx.operation = "update"
                        ctx.event_type = "update"
                        logger.info(
                            f"Product '{search_title}' exists on Shopify with ID "
                            f"{ctx.resolved_destination_id}. Switching to update."
                        )
                        if ctx.item_id:
                            MongoRepository().create_id_map(
                                db_name=ctx.db_name,
                                entity_name=ctx.entity,
                                source_entity_id=ctx.item_id,
                                zoho_item_id=ctx.resolved_destination_id,
                                connector_name=ctx.connector_name,
                            )

        return HookResult.cont()

    # ──────────────────────────────────────────────────
    # Hook: build_url — Shopify endpoint construction
    # ──────────────────────────────────────────────────

    def build_url(self, ctx: WriterContext) -> Tuple[str, str]:
        """Build URL from entity_cfg with Shopify ID interpolation."""
        entity_cfg = ctx.entity_cfg
        if not entity_cfg:
            raise ValueError(f"No entity config for entity: {ctx.entity}")

        operations = entity_cfg.get("operations", {})
        op_cfg = operations.get(ctx.operation, {})
        endpoint = op_cfg.get("endpoint") or entity_cfg.get("endpoint")
        method = (op_cfg.get("method") or entity_cfg.get("method", "POST")).upper()

        if endpoint and "{" in endpoint:
            endpoint = self._interpolate_endpoint(endpoint, ctx)

        url = f"{ctx.base_url}/{endpoint.lstrip('/')}"

        # Store payload_wrapper in metadata for build_payload
        payload_wrapper = op_cfg.get("payload_wrapper") or entity_cfg.get(
            "payload_wrapper", "product"
        )
        ctx.metadata["payload_wrapper"] = payload_wrapper

        return url, method

    # ──────────────────────────────────────────────────
    # Hook: build_payload — wrapper + diff-based updates
    # ──────────────────────────────────────────────────

    def build_payload(
        self, ctx: WriterContext, method: str
    ) -> Optional[Dict[str, Any]]:
        """Build payload with Shopify wrapper pattern and diff-based updates."""
        if method == "DELETE":
            return None

        wrapper = ctx.metadata.get("payload_wrapper", "product")
        session = ctx.session or _build_retry_session()

        # For PUT: fetch existing and calculate diff
        if method == "PUT" and wrapper:
            url, _ = self.build_url(ctx)
            logger.info(f"Fetching existing resource to calculate diff: {url}")
            fetch_resp = session.get(url, headers=ctx.headers, timeout=30)
            if fetch_resp.ok:
                existing_data = fetch_resp.json().get(wrapper, {})
                changes = self._compare_and_extract_changes(existing_data, ctx.record)
                if not changes:
                    logger.info(f"Skipping update: no changes detected.")
                    ctx.metadata["skip_request"] = True
                    return None

                logger.info(f"Calculated diff: {list(changes.keys())}")
                if "id" in ctx.record:
                    changes["id"] = ctx.record["id"]
                elif "id" in existing_data:
                    changes["id"] = existing_data["id"]

                return {wrapper: changes}

        return {wrapper: ctx.record}

    # ──────────────────────────────────────────────────
    # Hook: after_success — ID mapping + variant storage
    # ──────────────────────────────────────────────────

    async def after_success(
        self,
        ctx: WriterContext,
        response_json: Dict[str, Any],
        status_code: int,
    ) -> None:
        """Shopify-specific post-success: variant-for-item mappings.

        NOTE: Basic ID mapping (create_id_map) is handled centrally by the
        strategy via get_response_id_map(). This hook only handles
        Shopify-specific variant storage.
        """
        entity = ctx.entity
        event_type = ctx.event_type
        item_id = ctx.item_id

        # Store first variant's Shopify ID for inventory sync (Shopify-specific)
        if event_type != "update" and status_code in [200, 201]:
            if entity == "products" and item_id:
                created_variants = response_json.get("product", {}).get("variants", [])
                if created_variants:
                    shopify_variant_id = created_variants[0].get("id")
                    inv_item_id = created_variants[0].get("inventory_item_id")
                    if shopify_variant_id:
                        MongoRepository().store_shopify_variant_for_item(
                            db_name=ctx.db_name,
                            item_id=item_id,
                            shopify_variant_id=shopify_variant_id,
                            connector_name=ctx.connector_name,
                        )
                        logger.info(
                            f"Stored variant mapping (non-category): item_id={item_id} "
                            f"→ shopify_variant_id={shopify_variant_id}"
                        )
                    if inv_item_id:
                        MongoRepository().create_id_map(
                            db_name=ctx.db_name,
                            entity_name=entity,
                            source_entity_id=item_id,
                            zoho_item_id=inv_item_id,
                            connector_name=ctx.connector_name,
                            id_map_key=f"{ctx.connector_name}_inventory_{item_id}",
                        )
                        logger.info(
                            f"Stored inventory mapping (non-category): item_id={item_id} "
                            f"→ inventory_item_id={inv_item_id}"
                        )

    # ──────────────────────────────────────────────────
    # Private: Inventory flow (exact port)
    # ──────────────────────────────────────────────────

    async def _handle_inventory(self, ctx: WriterContext) -> Dict[str, Any]:
        """Complete Shopify inventory flow. Exact port of ShopifyWriterPlugin._handle_inventory."""
        record = ctx.record
        session = ctx.session or _build_retry_session()
        entity_cfg = ctx.entity_cfg or {}

        # Step 0: Only push confirmed adjustments
        CONFIRMED_STATUSES = {"adjusted", "confirmed"}
        status = record.pop("status", None)
        if status not in CONFIRMED_STATUSES:
            logger.info(
                f"inventory: skipping — status '{status}' is not confirmed. "
                f"Only {CONFIRMED_STATUSES} adjustments are pushed."
            )
            return {
                "status": "skipped",
                "entity_id": ctx.item_id,
                "reason": f"adjustment status '{status}' not pushed to Shopify",
            }

        # Step 1: Extract source_variant_id
        source_variant_id = record.pop("source_variant_id", None)
        if not source_variant_id:
            return self._error(400, "inventory: source_variant_id is missing")

        # Step 2: Look up Shopify variant_id from MongoDB
        shopify_variant_id = MongoRepository().get_shopify_variant_for_item(
            db_name=ctx.db_name,
            item_id=str(source_variant_id),
            connector_name=ctx.connector_name,
        )
        if not shopify_variant_id:
            return self._error(
                404,
                f"inventory: no Shopify variant mapping for source_variant_id={source_variant_id}",
            )

        # Step 3: Fetch inventory_item_id from Shopify variant
        variant_resp = session.get(
            f"{ctx.base_url}/variants/{shopify_variant_id}.json",
            headers=ctx.headers, timeout=30,
        )
        if not variant_resp.ok:
            return self._error(
                variant_resp.status_code,
                f"inventory: failed to fetch variant {shopify_variant_id}",
                variant_resp.text,
            )
        shopify_inventory_item_id = variant_resp.json().get("variant", {}).get("inventory_item_id")
        if not shopify_inventory_item_id:
            return self._error(
                500, f"inventory: inventory_item_id not found in variant {shopify_variant_id}"
            )
        logger.info(
            f"Resolved inventory_item_id={shopify_inventory_item_id} "
            f"from variant {shopify_variant_id}"
        )

        # Step 4: Resolve location_id
        location_id = record.get("location_id") or None
        if not location_id:
            loc_resp = session.get(
                f"{ctx.base_url}/locations.json", headers=ctx.headers, timeout=30
            )
            if loc_resp.ok:
                locations = loc_resp.json().get("locations", [])
                active = [loc for loc in locations if loc.get("active", True)]
                location_id = (
                    active[0]["id"] if active
                    else (locations[0]["id"] if locations else None)
                )
            if not location_id:
                return self._error(400, "inventory: could not resolve Shopify location_id")
            logger.info(f"Using default Shopify location_id={location_id}")

        # Step 5: Build payload and choose endpoint
        operations = entity_cfg.get("operations", {})
        use_adjust = "available_adjustment" in record
        if use_adjust:
            endpoint = (
                operations.get("adjust", {}).get("endpoint")
                or entity_cfg.get("adjust_endpoint", "/inventory_levels/adjust.json")
            )
            payload = {
                "location_id": int(location_id),
                "inventory_item_id": int(shopify_inventory_item_id),
                "available_adjustment": record["available_adjustment"],
            }
        else:
            endpoint = (
                operations.get("set", {}).get("endpoint")
                or entity_cfg.get("endpoint", "/inventory_levels/set.json")
            )
            payload = {
                "location_id": int(location_id),
                "inventory_item_id": int(shopify_inventory_item_id),
                "available": record.get("available", 0),
            }

        url = f"{ctx.base_url}/{endpoint.lstrip('/')}"
        logger.info(f"INVENTORY PAYLOAD | URL: {url} | DATA: {payload}")

        if use_adjust:
            response = session.post(url, json=payload, headers=ctx.headers, timeout=30)
        else:
            response = _post_with_retry(session, url, json=payload, headers=ctx.headers, timeout=30)

        try:
            response_json = response.json()
        except Exception:
            response_json = {"raw": response.text}

        if response.status_code >= 400:
            error_msg = response_json.get("errors") or response.text
            logger.error(f"Shopify inventory error [{response.status_code}]: {error_msg}")
            return self._error(response.status_code, "Error updating Shopify inventory", str(error_msg))

        return self._success(ctx.item_id, response.status_code, response_json)

    # ──────────────────────────────────────────────────
    # Private: Category-based product flow (exact port)
    # ──────────────────────────────────────────────────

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
        """Category-based product flow: group/category IS the Shopify product,
        the item IS a variant within it.
        Exact port of ShopifyWriterPlugin._handle_category_based_product.
        """
        product_title = group_name or (categories[0].get("name", "") if categories else "")
        if not product_title:
            return self._error(400, "Cannot determine product title: no group_name or category name")

        item_title = record.get("title") or item_id or "Default"
        record["title"] = product_title
        entity_id = product_title

        # 1. Search Shopify for existing product
        resp = session.get(
            f"{base_url}/products.json",
            params={"title": product_title},
            headers=headers, timeout=30,
        )
        existing_products = resp.json().get("products", []) if resp.ok else []
        existing_product = next(
            (p for p in existing_products
             if p.get("title", "").lower() == product_title.lower()),
            None,
        )

        # Check MongoDB for existing variant mapping
        mapped_variant_id = None
        if item_id:
            mapped_variant_id = MongoRepository().get_shopify_variant_for_item(
                db_name=db_name, item_id=item_id, connector_name=connector_name,
            )

        if mapped_variant_id:
            return self._update_existing_variant(
                record, item_title, mapped_variant_id, base_url, headers,
                item_id, db_name, connector_name, run_id, entity_id,
                inventory_quantity, session,
            )

        if existing_product:
            return self._add_or_update_variant_on_existing_product(
                record, item_title, existing_product, base_url, headers,
                item_id, db_name, connector_name, run_id, entity_id, entity,
                entity_cfg, inventory_quantity, session,
            )

        return self._create_new_category_product(
            record, item_title, product_title, base_url, entity_cfg, entity,
            headers, item_id, db_name, connector_name, run_id, entity_id,
            inventory_quantity, session,
        )

    def _update_existing_variant(
        self, record, item_title, mapped_variant_id, base_url, headers,
        item_id, db_name, connector_name, run_id, entity_id,
        inventory_quantity, session,
    ):
        """Fast update path: we know the exact Shopify variant ID."""
        logger.info(
            f"Found variant mapping item_id={item_id} → shopify_variant_id={mapped_variant_id}. "
            f"Updating directly."
        )
        variants = record.get("variants", [])
        variant_data = (variants[0].copy() if variants else {
            "sku": record.get("sku"),
            "price": str(record.get("price", "0")),
        })
        variant_data["option1"] = item_title

        # Diff check
        fetch_url = f"{base_url}/variants/{mapped_variant_id}.json"
        fetch_resp = session.get(fetch_url, headers=headers, timeout=30)
        if fetch_resp.ok:
            existing_variant = fetch_resp.json().get("variant", {})
            changes = self._compare_and_extract_changes(existing_variant, variant_data)
            if not changes:
                logger.info(f"Skipping: no changes for variant {mapped_variant_id}")
                return self._success(entity_id, 200, {"message": "No changes detected"})
            variant_data = changes

        variant_data["id"] = mapped_variant_id

        variant_resp = session.put(
            f"{base_url}/variants/{mapped_variant_id}.json",
            json={"variant": variant_data}, headers=headers, timeout=30,
        )

        try:
            variant_resp_json = variant_resp.json()
        except Exception:
            variant_resp_json = {"raw": variant_resp.text}

        if variant_resp.status_code >= 400:
            error_msg = variant_resp_json.get("errors") or variant_resp.text
            return self._error(variant_resp.status_code, f"Error updating variant for {entity_id}", str(error_msg))

        if inventory_quantity is not None:
            updated_variant_id = variant_resp_json.get("variant", {}).get("id") or mapped_variant_id
            self._set_variant_inventory(updated_variant_id, inventory_quantity, base_url, headers, session)

        return self._success(entity_id, variant_resp.status_code, variant_resp_json)

    def _add_or_update_variant_on_existing_product(
        self, record, item_title, existing_product, base_url, headers,
        item_id, db_name, connector_name, run_id, entity_id, entity,
        entity_cfg, inventory_quantity, session,
    ):
        """Product exists: add or update item as a variant."""
        shopify_product_id = existing_product["id"]
        logger.info(f"Found existing product {shopify_product_id} for '{entity_id}'. Adding variant.")

        variants = record.get("variants", [])
        variant_data = (variants[0].copy() if variants else {
            "sku": record.get("sku"), "price": str(record.get("price", "0")),
        })
        variant_data["option1"] = item_title

        incoming_sku = variant_data.get("sku") or ""
        existing_variants = existing_product.get("variants", [])

        # Match by SKU or option1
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
            existing_variant_id = matched_variant["id"]
            changes = self._compare_and_extract_changes(matched_variant, variant_data)
            if not changes:
                logger.info(f"Skipping: no changes for variant {existing_variant_id}")
                return self._success(entity_id, 200, {"message": "No changes detected"})
            changes["id"] = existing_variant_id
            variant_resp = session.put(
                f"{base_url}/variants/{existing_variant_id}.json",
                json={"variant": changes}, headers=headers, timeout=30,
            )
        else:
            def _check_variant_exists():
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
                json={"variant": variant_data}, headers=headers, timeout=30,
                check_fn=_check_variant_exists,
            )

        try:
            variant_resp_json = variant_resp.json()
        except Exception:
            variant_resp_json = {"raw": variant_resp.text}

        if variant_resp.status_code >= 400:
            error_msg = variant_resp_json.get("errors") or variant_resp.text
            return self._error(variant_resp.status_code, f"Error adding variant for {entity_id}", str(error_msg))

        shopify_variant_id = variant_resp_json.get("variant", {}).get("id")
        inv_item_id = variant_resp_json.get("variant", {}).get("inventory_item_id")
        if shopify_variant_id and item_id:
            MongoRepository().store_shopify_variant_for_item(
                db_name=db_name, item_id=item_id,
                shopify_variant_id=shopify_variant_id, connector_name=connector_name,
            )
        if inv_item_id and item_id:
            MongoRepository().create_id_map(
                db_name=db_name,
                entity_name=entity,
                source_entity_id=item_id,
                zoho_item_id=inv_item_id,
                connector_name=connector_name,
                id_map_key=f"{connector_name}_inventory_{item_id}",
            )

        if item_id:
            MongoRepository().create_id_map(
                db_name=db_name, entity_name=entity,
                source_entity_id=item_id, zoho_item_id=shopify_product_id,
                connector_name=connector_name,
            )

        if inventory_quantity is not None and shopify_variant_id:
            self._set_variant_inventory(shopify_variant_id, inventory_quantity, base_url, headers, session)

        return self._success(entity_id, variant_resp.status_code, variant_resp_json)

    def _create_new_category_product(
        self, record, item_title, product_title, base_url, entity_cfg, entity,
        headers, item_id, db_name, connector_name, run_id, entity_id,
        inventory_quantity, session,
    ):
        """Product doesn't exist: create new product with variant inline."""
        logger.info(f"No existing product for '{product_title}'. Creating new product.")

        if record.get("variants"):
            record["variants"][0]["option1"] = item_title
        else:
            record.setdefault("variants", [{"option1": item_title, "price": str(record.get("price", "0"))}])
        record["options"] = [{"name": "Title", "values": [item_title]}]

        operations = entity_cfg.get("operations", {})
        op_cfg = operations.get("create", {})
        endpoint = op_cfg.get("endpoint") or entity_cfg.get("endpoint", "/products.json")
        payload_wrapper = op_cfg.get("payload_wrapper") or entity_cfg.get("payload_wrapper", "product")

        url = f"{base_url}/{endpoint.lstrip('/')}"
        payload = {payload_wrapper: record}
        logger.info(f"Creating Shopify product | URL: {url}")

        def _check_product_exists():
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
            return self._error(response.status_code, f"Error creating product {entity_id}", str(error_msg))

        shopify_product_id = response_json.get("product", {}).get("id")
        if shopify_product_id and item_id:
            MongoRepository().create_id_map(
                db_name=db_name, entity_name=entity,
                source_entity_id=item_id, zoho_item_id=shopify_product_id,
                connector_name=connector_name,
            )

        created_variants = response_json.get("product", {}).get("variants", [])
        shopify_variant_id = None
        if created_variants and item_id:
            shopify_variant_id = created_variants[0].get("id")
            inv_item_id = created_variants[0].get("inventory_item_id")
            if shopify_variant_id:
                MongoRepository().store_shopify_variant_for_item(
                    db_name=db_name, item_id=item_id,
                    shopify_variant_id=shopify_variant_id, connector_name=connector_name,
                )
            if inv_item_id:
                MongoRepository().create_id_map(
                    db_name=db_name,
                    entity_name=entity,
                    source_entity_id=item_id,
                    zoho_item_id=inv_item_id,
                    connector_name=connector_name,
                    id_map_key=f"{connector_name}_inventory_{item_id}",
                )

        if inventory_quantity is not None and shopify_variant_id:
            self._set_variant_inventory(shopify_variant_id, inventory_quantity, base_url, headers, session)

        return self._success(entity_id, response.status_code, response_json)

    # ──────────────────────────────────────────────────
    # Private: Helpers
    # ──────────────────────────────────────────────────

    def _delete_variant(
        self, shopify_variant_id, base_url, headers, item_id, db_name, run_id, session,
    ):
        """Delete a Shopify variant (category-flow items)."""
        url = f"{base_url}/variants/{shopify_variant_id}.json"
        logger.info(f"Deleting Shopify variant {shopify_variant_id} for item_id={item_id}")
        response = session.delete(url, headers=headers, timeout=30)

        try:
            response_json = response.json()
        except Exception:
            response_json = {"raw": response.text}

        if response.status_code >= 400:
            error_msg = response_json.get("errors") or response.text
            return self._error(response.status_code, f"Error deleting variant {shopify_variant_id}", str(error_msg))

        return self._success(item_id, response.status_code, response_json)

    def _set_variant_inventory(
        self, shopify_variant_id, quantity, base_url, headers, session,
    ):
        """Best-effort inventory setter. Exact port of ShopifyWriterPlugin._set_variant_inventory."""
        try:
            variant_resp = session.get(
                f"{base_url}/variants/{shopify_variant_id}.json",
                headers=headers, timeout=30,
            )
            if not variant_resp.ok:
                logger.warning(f"_set_variant_inventory: failed to fetch variant {shopify_variant_id}")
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
                session, f"{base_url}/inventory_levels/set.json",
                json=payload, headers=headers, timeout=30,
            )
            if inv_resp.ok:
                logger.info(f"_set_variant_inventory: set inventory={quantity} for variant {shopify_variant_id}")
                return inv_resp.json()
            else:
                logger.warning(f"_set_variant_inventory: failed [{inv_resp.status_code}]: {inv_resp.text}")
                return None

        except Exception as e:
            logger.warning(f"_set_variant_inventory: exception: {e}")
            return None
