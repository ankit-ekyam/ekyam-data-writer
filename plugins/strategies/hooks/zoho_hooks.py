"""
Zoho-specific connector hooks.

Covers ALL Zoho business logic from ZohoWriterPlugin._push_single:
  - ID mapping with retry (inventory race condition)
  - Auto-switch create↔update (with inventory exception)
  - Cross-entity reference ID resolution (orders → contacts, line_items → products)
  - Inventory delta calculation (target − current Zoho stock)
  - Variant metadata extraction and injection
  - Item group merging (error 2225 prevention)
  - Order delete → cascading inventory adjustment delete
  - Product delete → mark item group inactive (soft-delete)
  - Query param injection (organization_id)
  - Response ID extraction with entity-specific mapping
  - Variant ID map storage (create + update)
  - Inventory ID map storage
  - 401 retry logging
"""

import json
import asyncio
import logging
from typing import Any, Dict, List, Optional, Tuple

import requests

from models.mongo_repository import MongoRepository
from plugins.strategies.context import HookResult, WriterContext
from plugins.strategies.hooks.base import IConnectorHooks

logger = logging.getLogger(__name__)


class ZohoHooks(IConnectorHooks):
    """All Zoho Inventory-specific business logic."""

    # Mapping of entity names to their primary ID fields for URL interpolation
    ZOHO_ID_FIELDS = {
        "products": ["group_id", "item_id", "product_id"],
        "customers": ["customer_id", "contact_id"],
        "orders": ["salesorder_id"],
        "sales_orders": ["salesorder_id"],
        "purchase_orders": ["purchaseorder_id"],
        "invoices": ["invoice_id"],
        "contacts": ["contact_id"],
        "items": ["item_id"],
        "variants": ["variant_id"],
        "inventory": ["inventory_adjustment_id"],
    }

    # Maps entity → (response_key, id_field) to extract Zoho ID from API response
    ZOHO_RESPONSE_ID_MAP = {
        "products": ("item_group", "group_id"),
        "customers": ("contact", "contact_id"),
        "orders": ("salesorder", "salesorder_id"),
        "sales_orders": ("salesorder", "salesorder_id"),
        "purchase_orders": ("purchaseorder", "purchaseorder_id"),
        "invoices": ("invoice", "invoice_id"),
        "contacts": ("contact", "contact_id"),
        "items": ("item", "item_id"),
        "variants": ("variant", "variant_id"),
        "inventory": ("inventory_adjustment", "inventory_adjustment_id"),
    }

    # Maps entity → list of (field_in_data, lookup_entity) for cross-entity reference resolution
    REFERENCE_ID_FIELDS = {
        "orders": [
            ("customer_id", "customers"),
            ("line_items.item_id", "products"),
            ("line_items.product_id", "products"),
        ],
        "inventory": [
            ("line_items.item_id", "inventory"),
        ],
    }

    def _get_id_fields(self, entity: str) -> List[str]:
        return self.ZOHO_ID_FIELDS.get(entity, ["id"])

    def get_response_id_map(self) -> Dict[str, tuple]:
        """Zoho entity → (response_key, id_field) mapping for centralized ID extraction."""
        return self.ZOHO_RESPONSE_ID_MAP

    # ──────────────────────────────────────────────────
    # Hook: resolve_destination_id (with inventory retry)
    # ──────────────────────────────────────────────────

    async def resolve_destination_id(self, ctx: WriterContext) -> Optional[str]:
        """Resolve ID mapping with retry for inventory race conditions."""
        if not ctx.item_id:
            return None

        entity = ctx.entity_cfg.get("entity_name") or ctx.entity if ctx.entity_cfg else ctx.entity
        max_retries = 5 if entity == "inventory" else 1
        retry_delay = 5

        resolved_id = None
        for attempt in range(max_retries):
            resolved_id = MongoRepository().get_id_map(
                db_name=ctx.db_name,
                entity_name=ctx.entity,
                item_id=ctx.item_id,
                connector_name=ctx.connector_name,
                event_type=ctx.event_type,
            )
            if resolved_id or attempt == max_retries - 1:
                break

            logger.info(
                f"ID mapping not found for {ctx.entity} item_id={ctx.item_id}. "
                f"Attempt {attempt + 1}/{max_retries}. Waiting {retry_delay}s..."
            )
            await asyncio.sleep(retry_delay)

        return resolved_id

    # ──────────────────────────────────────────────────
    # Hook: adjust_operation (inventory exception)
    # ──────────────────────────────────────────────────

    async def adjust_operation(self, ctx: WriterContext) -> str:
        """Auto-switch create↔update, except inventory always creates."""
        resolved_id = ctx.resolved_destination_id
        operation = ctx.operation

        entity = ctx.entity_cfg.get("entity_name") or ctx.entity if ctx.entity_cfg else ctx.entity

        # Inventory adjustments are point-in-time — always CREATE
        if resolved_id and operation == "create" and entity != "inventory":
            logger.info(
                f"ID mapping exists for {ctx.entity} item_id={ctx.item_id} → {resolved_id}. "
                f"Switching create → update."
            )
            ctx.operation = "update"
            ctx.event_type = "update"
            return "update"

        if not resolved_id and operation == "update" and entity != "inventory":
            logger.info(
                f"No Zoho ID for {ctx.entity} item_id={ctx.item_id}. "
                f"Switching update → create."
            )
            ctx.operation = "create"
            ctx.event_type = "create"
            return "create"

        return operation

    # ──────────────────────────────────────────────────
    # Hook: before_request — Zoho-specific pre-processing
    # ──────────────────────────────────────────────────

    async def before_request(self, ctx: WriterContext) -> HookResult:
        """All Zoho pre-request logic."""
        resolved_id = ctx.resolved_destination_id
        entity = ctx.entity_cfg.get("entity_name") or ctx.entity if ctx.entity_cfg else ctx.entity
        event_type = ctx.event_type
        auth = ctx.auth_context or {}
        domain_config = ctx.metadata.get("domain_config", {})

        # --- Order delete: cascade delete inventory adjustment first ---
        if event_type == "delete" and entity == "orders" and resolved_id:
            result = await self._handle_order_delete_cascade(ctx, resolved_id)
            if result:
                return result  # Already a HookResult

        # --- Product delete: mark item group inactive (soft-delete) ---
        if event_type == "delete" and entity == "products" and resolved_id:
            return await self._handle_product_delete(ctx, resolved_id)

        # --- Resolve cross-entity reference IDs ---
        ctx.record = await self._resolve_reference_ids(
            data=ctx.record,
            entity=entity,
            db_name=ctx.db_name,
            connector_name=ctx.connector_name,
        )

        # --- Inventory delta calculation ---
        if entity == "inventory" and ctx.record and "line_items" in ctx.record:
            delta_result = await self._calculate_inventory_delta(ctx)
            if delta_result is not None:
                return delta_result

        # --- Extract variant metadata (before sending to Zoho) ---
        if entity in ("products", "items") and isinstance(ctx.record.get("items"), list):
            variant_meta = []
            for item in ctx.record["items"]:
                variant_meta.append({
                    "variant_id": item.pop("_variant_id", None),
                    "inventory_item_id": item.pop("_inventory_item_id", None),
                    "name": item.get("name", "").strip(),
                })
            ctx.metadata["variant_meta"] = variant_meta

        # --- For item group updates: inject Zoho item_ids + merge existing items ---
        if (
            ctx.operation == "update"
            and entity in ("products", "items")
            and isinstance(ctx.record.get("items"), list)
            and ctx.metadata.get("variant_meta")
            and ctx.item_id
        ):
            await self._inject_variant_ids_and_merge(ctx, resolved_id)

        return HookResult.cont()

    # ──────────────────────────────────────────────────
    # Hook: build_url — with query param injection
    # ──────────────────────────────────────────────────

    def build_url(self, ctx: WriterContext) -> Tuple[str, str]:
        """Build URL with Zoho-specific query param injection (organization_id)."""
        entity = ctx.entity_cfg.get("entity_name") or ctx.entity if ctx.entity_cfg else ctx.entity

        # Inventory adjustments are always new POSTs — resolved_destination_id is the
        # Zoho item_id (for line_items), never an inventory_adjustment_id for the URL.
        if entity == "inventory":
            auth = ctx.auth_context or {}
            domain_config = ctx.metadata.get("domain_config", {})
            org_id = auth.get("zoho_organization_id", "")
            url = f"https://{domain_config['api']}/inventory/v1/inventoryadjustments?organization_id={org_id}"
            return url, "POST"

        entity_cfg = ctx.entity_cfg
        if not entity_cfg:
            raise ValueError(f"No entity config found for entity: {ctx.entity}")

        operation = ctx.operation
        operations = entity_cfg.get("operations", {})
        op_cfg = operations.get(operation, {})
        endpoint = op_cfg.get("endpoint") or entity_cfg.get("endpoint", "/items")
        method = (op_cfg.get("method") or entity_cfg.get("method", "POST")).upper()

        if "{" in endpoint:
            endpoint = self._interpolate_endpoint(endpoint, ctx)

        # Build URL from template or domain config
        url = f"{ctx.base_url}{endpoint}"

        # Add query parameters (e.g., organization_id)
        query_params = entity_cfg.get("query_params", {})
        if query_params:
            auth = ctx.auth_context or {}
            params = []
            for key, value in query_params.items():
                if value.startswith("{") and value.endswith("}"):
                    param_key = value[1:-1]
                    param_value = auth.get(param_key, "")
                else:
                    param_value = value
                if param_value:
                    params.append(f"{key}={param_value}")
            if params:
                url = f"{url}?{'&'.join(params)}"

        return url, method

    # ──────────────────────────────────────────────────
    # Hook: after_success — ID mapping + variant maps
    # ──────────────────────────────────────────────────

    async def after_success(
        self,
        ctx: WriterContext,
        response_json: Dict[str, Any],
        status_code: int,
    ) -> None:
        """Zoho-specific post-success: variant maps and inventory maps.

        NOTE: Basic ID mapping (create_id_map) is handled centrally by the
        strategy via get_response_id_map(). This hook only handles
        Zoho-specific extras.
        """
        entity = ctx.entity_cfg.get("entity_name") or ctx.entity if ctx.entity_cfg else ctx.entity
        event_type = ctx.event_type
        item_id = ctx.item_id
        variant_meta = ctx.metadata.get("variant_meta", [])

        # --- Create: store variant-level mappings for products ---
        if event_type != "update" and status_code in [200, 201]:
            response_key, _ = self.ZOHO_RESPONSE_ID_MAP.get(
                entity, ("item", "item_id")
            )
            if entity in ("products", "items") and variant_meta:
                self._store_variant_maps_on_create(
                    ctx, response_json, response_key, variant_meta
                )

        # --- Update: refresh variant_id_map for newly added variants ---
        if (
            event_type == "update"
            and entity in ("products", "items")
            and variant_meta
            and item_id
            and status_code in [200, 201]
        ):
            self._refresh_variant_maps_on_update(ctx, response_json, variant_meta)

        # --- Orders: replace Shopify product_id/variant_id with Zoho IDs in stored doc ---
        if entity == "orders" and status_code in [200, 201]:
            await self._update_order_item_zoho_ids(ctx)

    # ──────────────────────────────────────────────────
    # Private: Order item ID update (Shopify → Zoho)
    # ──────────────────────────────────────────────────

    async def _update_order_item_zoho_ids(self, ctx: WriterContext) -> None:
        """
        After writing an order to Zoho, replace the Shopify product_id/variant_id
        in the stored order document's ekyam_standard.order_items with Zoho IDs.

        Looks up each item's Shopify variant_id via custom.id_map.shopify_variant
        in the products collection to get the corresponding Zoho product_id and variant_id.
        """
        repo = MongoRepository()
        db = repo.mongo_connect(db_name=ctx.db_name)
        orders_col = db.get_collection("orders")
        products_col = db.get_collection("products")

        possible_order_ids = [ctx.item_id]
        if isinstance(ctx.item_id, str) and ctx.item_id.isdigit():
            possible_order_ids.append(int(ctx.item_id))
        elif isinstance(ctx.item_id, (int, float)):
            possible_order_ids.append(str(int(ctx.item_id)))

        order_doc = orders_col.find_one(
            {"ekyam_standard.order_id": {"$in": possible_order_ids}},
            {"ekyam_standard.order_items": 1},
        )
        if not order_doc:
            logger.warning(
                f"[_update_order_item_zoho_ids] No order doc for order_id={ctx.item_id}"
            )
            return

        order_items = order_doc.get("ekyam_standard", {}).get("order_items", [])
        if not order_items:
            return

        for i, item in enumerate(order_items):
            shopify_variant_id = item.get("variant_id")
            shopify_product_id = item.get("product_id")
            logger.info(
                f"[_update_order_item_zoho_ids] order_item[{i}]: "
                f"shopify_variant_id={shopify_variant_id}, shopify_product_id={shopify_product_id}"
            )
            if not shopify_variant_id and not shopify_product_id:
                continue

            possible_product_ids = [shopify_product_id]
            if isinstance(shopify_product_id, str) and shopify_product_id.isdigit():
                possible_product_ids.append(int(shopify_product_id))
            elif isinstance(shopify_product_id, (int, float)):
                possible_product_ids.append(str(int(shopify_product_id)))

            logger.info(
                f"[_update_order_item_zoho_ids] order_item[{i}]: "
                f"looking up shopify_product_id={shopify_product_id}, shopify_variant_id={shopify_variant_id} in products"
            )
            product_doc = products_col.find_one(
                {"custom.id_map.shopify": {"$in": possible_product_ids}},
                {"custom.id_map": 1, "ekyam_standard.product_id": 1},
            )
            logger.info(f"[_update_order_item_zoho_ids] order_item[{i}]: product_doc found={product_doc is not None}")
            if not product_doc:
                logger.warning(
                    f"[_update_order_item_zoho_ids] No product for shopify_product_id={shopify_product_id}"
                )
                continue

            id_map = product_doc.get("custom", {}).get("id_map", {})
            zoho_product_id = product_doc.get("ekyam_standard", {}).get("product_id")

            str_shopify_variant_id = str(shopify_variant_id) if shopify_variant_id is not None else None
            zoho_variant_id = None
            if str_shopify_variant_id:
                for key, val in id_map.items():
                    if key.startswith("shopify_variant_") and str(val) == str_shopify_variant_id:
                        zoho_variant_id = key[len("shopify_variant_"):]
                        break

            logger.info(
                f"[_update_order_item_zoho_ids] order_item[{i}]: "
                f"resolved zoho_product_id={zoho_product_id}, zoho_variant_id={zoho_variant_id}"
            )

            update_fields = {}
            if zoho_product_id:
                update_fields[f"ekyam_standard.order_items.{i}.product_id"] = zoho_product_id
            if zoho_variant_id:
                update_fields[f"ekyam_standard.order_items.{i}.variant_id"] = zoho_variant_id

            if update_fields:
                orders_col.update_one(
                    {"ekyam_standard.order_id": {"$in": possible_order_ids}},
                    {"$set": update_fields},
                )
                logger.info(
                    f"[_update_order_item_zoho_ids] order_item[{i}]: UPDATED "
                    f"product_id -> {zoho_product_id}, variant_id -> {zoho_variant_id}"
                )
            else:
                logger.warning(
                    f"[_update_order_item_zoho_ids] order_item[{i}]: "
                    f"no Zoho IDs resolved, skipping update"
                )

    # ──────────────────────────────────────────────────
    # Private: Reference ID resolution
    # ──────────────────────────────────────────────────

    async def _resolve_reference_ids(
        self,
        data: Dict[str, Any],
        entity: str,
        db_name: str,
        connector_name: str,
    ) -> Dict[str, Any]:
        """Resolve cross-entity reference IDs. Exact port of ZohoWriterPlugin._resolve_reference_ids."""
        ref_fields = self.REFERENCE_ID_FIELDS.get(entity, [])
        if not ref_fields:
            return data

        for field_name, lookup_entity in ref_fields:
            if "." in field_name:
                await self._resolve_nested_reference(
                    data, field_name, lookup_entity, db_name, connector_name
                )
            else:
                await self._resolve_flat_reference(
                    data, field_name, lookup_entity, db_name, connector_name
                )

        return data

    async def _resolve_nested_reference(
        self, data, field_name, lookup_entity, db_name, connector_name
    ):
        """Resolve dot-notation references (e.g., line_items.item_id)."""
        parts = field_name.split(".", 1)
        parent_key, child_key = parts[0], parts[1]
        parent = data.get(parent_key)

        if not parent:
            logger.warning(
                f"No {parent_key} found in data, skipping {field_name} resolution"
            )
            return

        items = parent if isinstance(parent, list) else [parent]
        for item in items:
            source_id = item.get(child_key)
            if not source_id:
                continue

            zoho_id = None
            max_retries = 12 if lookup_entity == "products" else 5 if lookup_entity == "inventory" else 1
            retry_delay = 5

            # Variant-level resolution via variant map
            product_id_for_variant = item.get("_product_id")
            if lookup_entity == "products" and product_id_for_variant:
                for attempt in range(max_retries):
                    try:
                        variant_map = MongoRepository().get_variant_id_map(
                            db_name=db_name,
                            source_entity_id=product_id_for_variant,
                            connector_name=connector_name,
                        )
                        if variant_map:
                            zoho_id = variant_map.get(str(source_id))
                        if zoho_id or attempt == max_retries - 1:
                            break
                        logger.info(
                            f"Variant Zoho ID not found for {field_name}={source_id}. "
                            f"Attempt {attempt + 1}/{max_retries}. Waiting {retry_delay}s..."
                        )
                        await asyncio.sleep(retry_delay)
                    except Exception as e:
                        logger.error(f"Error checking variant {field_name}: {e}")
                        break
                item.pop("_product_id", None)
            elif lookup_entity == "inventory":
                # source_id is the Shopify inventory_item_id; resolve to Zoho item_id
                # via get_id_map("inventory") → get_zoho_item_id_from_inventory_item_id
                for attempt in range(max_retries):
                    try:
                        zoho_id = MongoRepository().get_id_map(
                            db_name=db_name,
                            entity_name="inventory",
                            item_id=source_id,
                            connector_name=connector_name,
                            event_type="create",
                        )
                        if zoho_id or attempt == max_retries - 1:
                            break
                        logger.info(
                            f"Zoho item_id not found for inventory_item_id={source_id}. "
                            f"Attempt {attempt + 1}/{max_retries}. Waiting {retry_delay}s..."
                        )
                        await asyncio.sleep(retry_delay)
                    except Exception as e:
                        logger.error(f"Error checking inventory {field_name}: {e}")
                        break
            elif lookup_entity == "products" and not product_id_for_variant:
                # Fallback: no product_id context, try dynamic variant lookup
                for attempt in range(max_retries):
                    try:
                        zoho_id = MongoRepository().get_zoho_item_id_from_variant(
                            db_name=db_name,
                            variant_id=source_id,
                            connector_name=connector_name,
                        )
                        if zoho_id or attempt == max_retries - 1:
                            break
                        logger.info(
                            f"Dynamic Zoho Item ID not found for variant={source_id}. "
                            f"Attempt {attempt + 1}/{max_retries}. Waiting {retry_delay}s..."
                        )
                        await asyncio.sleep(retry_delay)
                    except Exception as e:
                        logger.error(f"Error checking dynamic variant {field_name}: {e}")
                        break
            else:
                for attempt in range(max_retries):
                    try:
                        zoho_id = MongoRepository().get_id_map(
                            connector_name=connector_name,
                            item_id=source_id,
                            db_name=db_name,
                            entity_name=lookup_entity,
                            event_type="create",
                        )
                        if zoho_id or attempt == max_retries - 1:
                            break
                        logger.info(
                            f"Cross-reference Zoho ID not found for {field_name}={source_id}. "
                            f"Attempt {attempt + 1}/{max_retries}. Waiting {retry_delay}s..."
                        )
                        await asyncio.sleep(retry_delay)
                    except Exception as e:
                        logger.error(f"Error checking {field_name}: {e}")
                        break

            if zoho_id:
                logger.info(f"Resolved Zoho {child_key}: {zoho_id} for source ID: {source_id}")
                item[child_key] = zoho_id
            else:
                logger.warning(
                    f"No Zoho ID for {field_name}={source_id} in {lookup_entity}. "
                    f"Removing unresolved ID — Zoho will create ad-hoc line item."
                )
                if child_key in item:
                    del item[child_key]

    async def _resolve_flat_reference(
        self, data, field_name, lookup_entity, db_name, connector_name
    ):
        """Resolve top-level reference (e.g., customer_id)."""
        source_id = data.get(field_name)
        if not source_id:
            return

        zoho_id = None
        max_retries = 12 if lookup_entity == "products" else 1
        retry_delay = 5

        for attempt in range(max_retries):
            try:
                zoho_id = MongoRepository().get_id_map(
                    connector_name=connector_name,
                    item_id=source_id,
                    db_name=db_name,
                    entity_name=lookup_entity,
                    event_type="create",
                )
                if zoho_id or attempt == max_retries - 1:
                    break
                logger.info(
                    f"Cross-reference Zoho ID not found for {field_name}={source_id}. "
                    f"Attempt {attempt + 1}/{max_retries}. Waiting {retry_delay}s..."
                )
                await asyncio.sleep(retry_delay)
            except Exception as e:
                logger.error(f"Error checking {field_name}: {e}")
                break

        if zoho_id:
            logger.info(f"Resolved Zoho {field_name}: {zoho_id} for source ID: {source_id}")
            data[field_name] = zoho_id
        else:
            logger.warning(
                f"No Zoho ID for {field_name}={source_id} in {lookup_entity} after retries."
            )

    # ──────────────────────────────────────────────────
    # Private: Inventory delta calculation
    # ──────────────────────────────────────────────────

    async def _calculate_inventory_delta(self, ctx: WriterContext) -> Optional[HookResult]:
        """Calculate delta for inventory: target − current Zoho stock."""
        auth = ctx.auth_context or {}
        domain_config = ctx.metadata.get("domain_config", {})
        org_id = auth.get("zoho_organization_id", "")

        for item in ctx.record["line_items"]:
            zoho_item_id = item.get("item_id")
            target_qty = item.get("quantity_adjusted", 0)

            if zoho_item_id:
                check_url = (
                    f"https://{domain_config['api']}/inventory/v1/items/{zoho_item_id}"
                    f"?organization_id={org_id}"
                )
                headers = {"Authorization": f"Zoho-oauthtoken {ctx.access_token}"}

                try:
                    logger.info(f"[Zoho API] GET stock for item {zoho_item_id} | URL: {check_url}")
                    check_res = requests.get(check_url, headers=headers, timeout=20)
                    if check_res.ok:
                        item_data = check_res.json().get("item", {})
                        current_zoho_stock = item_data.get("stock_on_hand", 0)

                        delta = target_qty - current_zoho_stock
                        logger.info(
                            f"Inventory Delta: Target={target_qty}, "
                            f"Current(Zoho)={current_zoho_stock} → Delta={delta}"
                        )

                        if delta == 0:
                            logger.info(f"Inventory for item {zoho_item_id} already in sync. Skipping.")
                            return HookResult.skip({
                                "status": "success",
                                "message": "Already in sync",
                                "code": 200,
                            })

                        item["quantity_adjusted"] = delta
                    else:
                        logger.warning(
                            f"Failed to fetch stock for item {zoho_item_id}. "
                            f"Falling back to original quantity. Status: {check_res.status_code}"
                        )
                except Exception as e:
                    logger.error(f"Error fetching stock for delta calculation: {e}")

        return None  # Continue processing

    # ──────────────────────────────────────────────────
    # Private: Variant ID injection + item group merging
    # ──────────────────────────────────────────────────

    async def _inject_variant_ids_and_merge(
        self, ctx: WriterContext, resolved_destination_id: Optional[str]
    ) -> None:
        """Inject Zoho item_ids into variants and merge existing items (error 2225 prevention)."""
        variant_meta = ctx.metadata.get("variant_meta", [])
        data = ctx.record
        auth = ctx.auth_context or {}
        domain_config = ctx.metadata.get("domain_config", {})

        variant_id_map = MongoRepository().get_variant_id_map(
            db_name=ctx.db_name,
            source_entity_id=ctx.item_id,
            connector_name=ctx.connector_name,
        )

        matched_count = 0
        if variant_id_map:
            for i, item in enumerate(data["items"]):
                if i < len(variant_meta):
                    v_id = str(variant_meta[i].get("variant_id") or "")
                    zoho_item_id = variant_id_map.get(v_id)
                    if zoho_item_id:
                        item["item_id"] = zoho_item_id
                        matched_count += 1
                        logger.info(f"Injected Zoho item_id={zoho_item_id} for variant {v_id}")
                    else:
                        logger.warning(f"No Zoho item_id found for variant {v_id}")

        total_items = len(data["items"])
        if matched_count < total_items and resolved_destination_id:
            logger.info(
                f"Only {matched_count}/{total_items} variants matched. "
                f"Fetching existing item group {resolved_destination_id} from Zoho."
            )
            existing_items = self._fetch_zoho_item_group(
                group_id=resolved_destination_id,
                access_token=ctx.access_token,
                domain_config=domain_config,
                auth=auth,
            )
            if existing_items:
                # Build name → existing_item lookup
                existing_by_name = {
                    item.get("name", "").strip(): item
                    for item in existing_items
                    if item.get("name")
                }

                # Inject item_id into unmatched incoming items by name
                payload_names = set()
                for item in data["items"]:
                    name = item.get("name", "").strip()
                    payload_names.add(name)
                    if not item.get("item_id") and name in existing_by_name:
                        item["item_id"] = existing_by_name[name]["item_id"]
                        logger.info(
                            f"Matched variant '{name}' to existing Zoho item "
                            f"{existing_by_name[name]['item_id']} by name"
                        )

                # Append existing items not covered by payload
                payload_item_ids = {
                    item.get("item_id") for item in data["items"] if item.get("item_id")
                }
                for existing in existing_items:
                    if (
                        existing.get("item_id")
                        and existing["item_id"] not in payload_item_ids
                        and existing.get("name", "").strip() not in payload_names
                    ):
                        data["items"].append({
                            "item_id": existing["item_id"],
                            "name": existing.get("name", ""),
                            "rate": existing.get("rate", 0),
                            "sku": existing.get("sku", ""),
                        })
                        logger.info(
                            f"Appended existing item {existing['item_id']} "
                            f"('{existing.get('name')}') to preserve in group"
                        )
        elif not variant_id_map:
            logger.warning(
                f"No variant_id_map for product {ctx.item_id}. "
                f"Zoho may reject with error 2225."
            )

    def _fetch_zoho_item_group(
        self,
        group_id: str,
        access_token: str,
        domain_config: Dict[str, str],
        auth: Dict[str, Any],
    ) -> Optional[List[Dict[str, Any]]]:
        """Fetch existing item group from Zoho. Returns items list."""
        try:
            api_base = f"https://{domain_config['api']}/inventory/v1"
            org_id = auth.get("zoho_organization_id", "")
            url = f"{api_base}/itemgroups/{group_id}?organization_id={org_id}"
            headers = {
                "Authorization": f"Zoho-oauthtoken {access_token}",
                "Content-Type": "application/json",
            }
            logger.info(f"[Zoho API] GET {url} — fetching existing item group")
            response = requests.get(url, headers=headers, timeout=30)
            if response.status_code == 200:
                items = response.json().get("item_group", {}).get("items", [])
                logger.info(f"Fetched {len(items)} existing items from group {group_id}")
                return items
            else:
                logger.warning(
                    f"Failed to fetch item group {group_id}: "
                    f"status={response.status_code}, body={response.text}"
                )
                return None
        except Exception as e:
            logger.error(f"Error fetching item group {group_id}: {e}")
            return None

    # ──────────────────────────────────────────────────
    # Private: Delete flows
    # ──────────────────────────────────────────────────

    async def _handle_order_delete_cascade(
        self, ctx: WriterContext, resolved_id: str
    ) -> Optional[HookResult]:
        """Delete inventory adjustment before deleting the order."""
        adj_id = MongoRepository().get_inventory_adjustment_id(
            db_name=ctx.db_name,
            entity_name=ctx.entity,
            source_entity_id=ctx.item_id,
            connector_name=ctx.connector_name,
        )
        if adj_id:
            logger.info(
                f"Deleting inventory adjustment {adj_id} before deleting order {resolved_id}"
            )
            # The actual DELETE of the adjustment is done via the main pipeline
            # (the order itself). We just log the cascading intent here.
            # The actual inventory adjustment deletion would need its own API call:
            domain_config = ctx.metadata.get("domain_config", {})
            auth = ctx.auth_context or {}
            api_base = f"https://{domain_config['api']}/inventory/v1"
            org_id = auth.get("zoho_organization_id", "")
            url = f"{api_base}/inventoryadjustments/{adj_id}?organization_id={org_id}"
            headers = {"Authorization": f"Zoho-oauthtoken {ctx.access_token}"}
            try:
                response = requests.delete(url, headers=headers, timeout=30)
                logger.info(
                    f"[Zoho API] DELETE inventory adjustment {adj_id} — "
                    f"Status: {response.status_code}"
                )
            except Exception as e:
                logger.error(f"Error deleting inventory adjustment {adj_id}: {e}")
        else:
            logger.info(f"No inventory adjustment for order {ctx.item_id}, proceeding with delete")

        return None  # Continue with order delete

    async def _handle_product_delete(
        self, ctx: WriterContext, resolved_id: str
    ) -> HookResult:
        """Mark item group inactive (soft-delete). Short-circuits the pipeline.

        NOTE: Workflow status update is handled centrally by the strategy
        via _update_workflow_from_result() — no need to call it here.
        """
        domain_config = ctx.metadata.get("domain_config", {})
        auth = ctx.auth_context or {}

        success = await self._mark_item_group_inactive(
            group_id=resolved_id,
            access_token=ctx.access_token,
            domain_config=domain_config,
            auth=auth,
        )

        if not success:
            error_msg = f"Failed to mark item group {resolved_id} inactive."
            logger.error(error_msg)
            return HookResult.skip(self._error(400, error_msg))

        return HookResult.skip({
            "status": "success",
            "entity_id": ctx.item_id,
            "code": 200,
            "data": {"message": f"Item group {resolved_id} marked inactive"},
        })

    async def _mark_item_group_inactive(
        self,
        group_id: str,
        access_token: str,
        domain_config: Dict[str, str],
        auth: Dict[str, Any],
    ) -> bool:
        """Mark a Zoho item group inactive. Returns True on success."""
        api_base = f"https://{domain_config['api']}/inventory/v1"
        org_id = auth.get("zoho_organization_id", "")
        url = f"{api_base}/itemgroups/{group_id}/inactive?organization_id={org_id}"
        headers = {
            "Authorization": f"Zoho-oauthtoken {access_token}",
            "Content-Type": "application/json",
        }

        try:
            logger.info(f"[Zoho API] POST mark item group {group_id} inactive — URL: {url}")
            response = requests.post(url, headers=headers, timeout=30)
            logger.info(
                f"[Zoho API] Mark inactive — Status: {response.status_code}"
            )

            if response.status_code >= 400:
                logger.error(f"Failed to mark item group {group_id} inactive")
                return False
            return True
        except Exception as e:
            logger.exception(f"Exception marking item group {group_id} inactive: {e}")
            return False

    # ──────────────────────────────────────────────────
    # Private: Variant map storage helpers
    # ──────────────────────────────────────────────────

    def _store_variant_maps_on_create(
        self,
        ctx: WriterContext,
        response_json: Dict[str, Any],
        response_key: str,
        variant_meta: List[Dict],
    ) -> None:
        """Store variant-level ID maps after product creation."""
        try:
            zoho_items = response_json.get(response_key, {}).get("items", [])
            variant_id_map = {}

            # Match by name (not position) — Zoho may reorder items
            meta_by_name = {
                m.get("name", "").strip(): m
                for m in variant_meta
                if m.get("name")
            }

            for zoho_item in zoho_items:
                zoho_variant_item_id = zoho_item.get("item_id")
                zoho_name = zoho_item.get("name", "").strip()

                meta = meta_by_name.get(zoho_name)
                if not meta:
                    logger.warning(f"No variant_meta match for Zoho item '{zoho_name}'")
                    continue

                inv_item_id = meta.get("inventory_item_id")
                v_id = meta.get("variant_id")
                source_id = inv_item_id or v_id

                if source_id and zoho_variant_item_id:
                    logger.info(
                        f"Storing inventory ID mapping: {source_id} → Zoho item "
                        f"'{zoho_name}' {zoho_variant_item_id}"
                    )
                    MongoRepository().create_inventory_id_map(
                        db_name=ctx.db_name,
                        inventory_item_id=source_id,
                        zoho_item_id=zoho_variant_item_id,
                        connector_name=ctx.connector_name,
                    )

                if v_id and zoho_variant_item_id:
                    variant_id_map[str(v_id)] = str(zoho_variant_item_id)

            if variant_id_map:
                MongoRepository().store_variant_id_map(
                    db_name=ctx.db_name,
                    source_entity_id=ctx.item_id,
                    variant_id_map=variant_id_map,
                    connector_name=ctx.connector_name,
                )
        except Exception as e:
            logger.error(f"Failed to map variant IDs during product creation: {e}")

    def _refresh_variant_maps_on_update(
        self,
        ctx: WriterContext,
        response_json: Dict[str, Any],
        variant_meta: List[Dict],
    ) -> None:
        """Refresh variant_id_map after a product update."""
        try:
            response_key = self.ZOHO_RESPONSE_ID_MAP.get(
                ctx.entity, ("item_group", "group_id")
            )[0]
            zoho_items = response_json.get(response_key, {}).get("items", [])
            updated_variant_map = {}

            meta_by_name = {
                m.get("name", "").strip(): m
                for m in variant_meta
                if m.get("name")
            }

            for zoho_item in zoho_items:
                zoho_variant_item_id = zoho_item.get("item_id")
                zoho_name = zoho_item.get("name", "").strip()

                meta = meta_by_name.get(zoho_name)
                if not meta:
                    continue

                v_id = meta.get("variant_id")
                inv_item_id = meta.get("inventory_item_id")

                if v_id and zoho_variant_item_id:
                    updated_variant_map[str(v_id)] = str(zoho_variant_item_id)

                source_id = inv_item_id or v_id
                if source_id and zoho_variant_item_id:
                    MongoRepository().create_inventory_id_map(
                        db_name=ctx.db_name,
                        inventory_item_id=source_id,
                        zoho_item_id=zoho_variant_item_id,
                        connector_name=ctx.connector_name,
                    )

            if updated_variant_map:
                MongoRepository().store_variant_id_map(
                    db_name=ctx.db_name,
                    source_entity_id=ctx.item_id,
                    variant_id_map=updated_variant_map,
                    connector_name=ctx.connector_name,
                )
                logger.info(f"Updated variant_id_map after product update: {updated_variant_map}")
        except Exception as e:
            logger.error(f"Failed to update variant_id_map after product update: {e}")