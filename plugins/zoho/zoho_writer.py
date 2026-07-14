import time
import json
import asyncio
from datetime import datetime
import logging
import requests
from typing import Any, Dict, List, Optional, Union
from ..registry import register_writer
from ..writer_strategy import IWriterPlugin
from models.mongo_repository import MongoRepository
from throttling import check_rate_limit
from workflow_tracking import update_entity_and_notify

logger = logging.getLogger(__name__)

# Token cache expiry buffer (refresh 10 minutes before actual expiry)
_TOKEN_EXPIRY_BUFFER_SECS = 600
# Zoho access tokens last 3600 seconds (1 hour)
_ZOHO_TOKEN_LIFETIME_SECS = 3600

# Module-level token cache: persists across all ZohoWriterPlugin instances
# Keyed by refresh_token to support multiple orgs/connectors
_token_cache: Dict[str, Dict[str, Any]] = {}


@register_writer("zoho")
class ZohoWriterPlugin(IWriterPlugin):
    """
    Writer plugin for pushing data to Zoho Writer via REST API.
    Uses OAuth2 with refresh_token for authentication.
    Caches access tokens and only refreshes when expired or on 401.
    """

    # Zoho domain mappings for different regions
    ZOHO_DOMAINS = {
        "com": {"accounts": "accounts.zoho.com", "api": "www.zohoapis.com"},
        "eu": {"accounts": "accounts.zoho.eu", "api": "www.zohoapis.eu"},
        "in": {"accounts": "accounts.zoho.in", "api": "www.zohoapis.in"},
        "com.au": {"accounts": "accounts.zoho.com.au", "api": "www.zohoapis.com.au"},
        "jp": {"accounts": "accounts.zoho.jp", "api": "www.zohoapis.jp"},
    }

    # Mapping of entity names to their primary ID fields in Zoho for URL interpolation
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

    # Maps entity → (response_key, id_field) to extract the Zoho ID from API response after creation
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

    # Maps entity → list of (field_in_data, lookup_entity, lookup_connector_field)
    # Used to resolve cross-entity references before pushing (e.g., customer_id in orders)
    REFERENCE_ID_FIELDS = {
        "orders": [
            # (field in transformed data, entity collection to look up, connector name for id_map)
            ("customer_id", "customers"),
            ("line_items.item_id", "products"),
        ],
        "inventory": [
            # line_items.item_id is the Shopify inventory_item_id; resolve via get_id_map("inventory")
            # which looks up custom.id_map in the products collection to return the Zoho item_id.
            ("line_items.item_id", "inventory"),
        ],
    }

    def get_destination_name(self) -> str:
        return "zoho"

    def _get_cached_token(self, refresh_token: str) -> Optional[str]:
        """Return cached access token if still valid, else None."""
        entry = _token_cache.get(refresh_token)
        if not entry:
            return None
        if time.time() >= entry["expires_at"]:
            # Token expired — remove from cache
            del _token_cache[refresh_token]
            return None
        return entry["access_token"]

    def _cache_token(self, refresh_token: str, access_token: str):
        """Store access token in cache with computed expiry."""
        _token_cache[refresh_token] = {
            "access_token": access_token,
            "expires_at": time.time()
            + _ZOHO_TOKEN_LIFETIME_SECS
            - _TOKEN_EXPIRY_BUFFER_SECS,
        }

    def _invalidate_token(self, refresh_token: str):
        """Remove a token from cache (e.g. after a 401)."""
        _token_cache.pop(refresh_token, None)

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
        """
        Push data to Zoho Inventory.

        Args:
            data: Transformed data to push (single or batch)
            template: Configuration template with endpoints and field mappings
            entity: Entity type (e.g., 'products')
            auth_context: Authentication context with:
                - refresh_token: OAuth2 refresh token (required)
                - client_id: OAuth2 client ID (required)
                - client_secret: OAuth2 client secret (required)
                - zoho_organization_id: Numeric Zoho organization ID (required)
            run_id: Workflow run ID for status updates

        Returns:
            Dict containing response details with status, count, and results
        """
        try:
            records = [data] if isinstance(data, dict) else data
            results = []

            for record in records:
                # Throttle gate before the outbound call(s). 429 here is transient → task retries, not FAILED.
                allowed, retry_after = check_rate_limit(auth_context)
                if not allowed:
                    results.append({"status": "error", "code": 429, "message": "rate_limited", "retry_after": retry_after})
                    continue
                res = await self._push_single(
                    record,
                    template,
                    entity,
                    auth_context,
                    run_id,
                    operation,
                    item_id,
                    connector_name,
                    webhook_source,
                    event_type,
                )
                results.append(res)

            return {"status": "completed", "count": len(results), "results": results}

        except Exception as e:
            logger.exception("ZohoWriterPlugin.push failed")
            return self._error(500, "Internal error in writer plugin", str(e))

    async def _resolve_access_token(
        self, auth: Dict[str, Any], domain_config: Dict[str, str]
    ) -> Optional[str]:
        """
        Resolve an access token using this priority:
        1. Cached token (from a previous refresh)
        2. Stored accessToken from auth_context (from DB)
        3. Fresh token via refresh_token grant
        """
        refresh_token = auth.get("refresh_token")
        client_id = auth.get("client_id") or auth.get("config", {}).get("clientId")
        client_secret = auth.get("client_secret") or auth.get("config", {}).get(
            "clientSecret"
        )

        logger.info(
            f"[_resolve_access_token] Credentials check — "
            f"refresh_token={'present' if refresh_token else 'MISSING'}, "
            f"client_id={'present' if client_id else 'MISSING'}, "
            f"client_secret={'present' if client_secret else 'MISSING'}, "
            f"stored_accessToken={'present' if auth.get('accessToken') else 'MISSING'}"
        )

        # 1. Try cached token
        if refresh_token:
            cached = self._get_cached_token(refresh_token)
            if cached:
                logger.info("[_resolve_access_token] Using cached token")
                return cached

        # 2. Try stored accessToken from DB
        stored_token = auth.get("accessToken")
        if stored_token:
            logger.info("[_resolve_access_token] Using stored accessToken from DB")
            return stored_token

        # 3. Refresh to get a new token
        if refresh_token and client_id and client_secret:
            logger.info("[_resolve_access_token] Requesting fresh token via refresh_token grant")
            new_token = await self._get_access_token(
                domain_config["accounts"], refresh_token, client_id, client_secret
            )
            if new_token:
                self._cache_token(refresh_token, new_token)
                logger.info("[_resolve_access_token] Fresh token obtained and cached")
                return new_token
            else:
                logger.warning("[_resolve_access_token] Token refresh failed — refresh_token may be expired or revoked")
        else:
            logger.warning(
                "[_resolve_access_token] Cannot refresh token — missing credentials. "
                "Ensure refresh_token, client_id, and client_secret are set in auth_context."
            )

        return None

    async def _force_refresh_token(
        self, auth: Dict[str, Any], domain_config: Dict[str, str]
    ) -> Optional[str]:
        """Force a token refresh (used after 401 unauthorized)."""
        logger.debug("_force_refresh_token called")
        refresh_token = auth.get("refresh_token")
        client_id = auth.get("client_id") or auth.get("config", {}).get("clientId")
        client_secret = auth.get("client_secret") or auth.get("config", {}).get(
            "clientSecret"
        )

        logger.debug(
            f"Token refresh credentials — refresh_token={'Present' if refresh_token else 'Missing'}, "
            f"client_id={'Present' if client_id else 'Missing'}, "
            f"client_secret={'Present' if client_secret else 'Missing'}"
        )

        if not (refresh_token and client_id and client_secret):
            logger.warning("Missing credentials for token refresh, returning None")
            return None

        self._invalidate_token(refresh_token)
        logger.debug(f"Refreshing token via domain={domain_config['accounts']}")
        new_token = await self._get_access_token(
            domain_config["accounts"], refresh_token, client_id, client_secret
        )
        logger.debug(
            f"Token refresh result: {'token received' if new_token else 'None'}"
        )
        if new_token:
            self._cache_token(refresh_token, new_token)
            # Persist refreshed token to DB so it survives restarts
            db_name = auth.get("db_name")
            org_id = auth.get("org_id")
            connector_name = auth.get("connector_name", "zoho")
            if db_name and org_id:
                try:
                    await MongoRepository().update_access_token(
                        db_name=db_name,
                        org_id=org_id,
                        connector_name=connector_name,
                        new_access_token=new_token,
                    )
                except Exception as e:
                    logger.warning(f"Failed to persist refreshed token to DB: {e}")
        return new_token

    async def _push_single(
        self,
        data: Dict[str, Any],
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
        """Push a single record to Zoho Inventory."""
        try:
            entity_id = (
                data.get("name") or data.get("sku") or data.get("item_id") or "unknown"
            )
            auth = auth_context or {}

            # Get domain configuration
            domain = auth.get("domain", "com")
            domain_config = self.ZOHO_DOMAINS.get(domain, self.ZOHO_DOMAINS["com"])

            # Resolve access token (cached → stored → refresh)
            access_token = await self._resolve_access_token(auth, domain_config)

            if not access_token:
                return self._error(
                    401,
                    "No valid access token available. Provide refresh_token with client credentials or a valid accessToken.",
                )

            # --- Upsert logic: always check for existing destination ID ---
            resolved_destination_id = None
            if item_id:
                # Retry loop for race conditions (e.g. inventory webhook arriving before product is created)
                max_retries = 5 if entity == "inventory" else 1
                retry_delay = 5  # seconds
                
                for attempt in range(max_retries):
                    resolved_destination_id = MongoRepository().get_id_map(
                        db_name=auth.get("db_name"),
                        entity_name=entity,
                        item_id=item_id,
                        connector_name=connector_name,
                        event_type=event_type,
                    )
                    if resolved_destination_id or attempt == max_retries - 1:
                        break
                    
                    logger.info(
                        f"ID mapping not found for {entity} item_id={item_id}. "
                        f"Attempt {attempt + 1}/{max_retries}. Waiting {retry_delay}s..."
                    )
                    await asyncio.sleep(retry_delay)

            # Auto-switch from "create" to "update" if ID mapping already exists
            # EXCEPTION: "inventory" (adjustments) represents a point-in-time stock ledger,
            # so we always want to CREATE a new adjustment, never PUT/Update an old one.
            if resolved_destination_id and operation == "create" and entity != "inventory":
                logger.info(
                    f"ID mapping already exists for {entity} item_id={item_id} -> {resolved_destination_id}. "
                    f"Switching operation from 'create' to 'update' to prevent duplicates."
                )
                operation = "update"
                event_type = "update"

            # Auto-switch from "update" to "create" if no destination ID exists yet
            # (e.g., Shopify webhook sends event_type="update" for a newly created order)
            if not resolved_destination_id and operation == "update" and entity != "inventory":
                logger.info(
                    f"No existing Zoho ID for {entity} item_id={item_id}. "
                    f"Switching operation from 'update' to 'create'."
                )
                operation = "create"
                event_type = "create"

            if resolved_destination_id:
                logger.info(
                    f"Resolved Zoho destination ID: {resolved_destination_id} for source ID: {item_id}"
                )
            elif event_type in ["update", "delete"]:
                logger.warning(
                    f"No Zoho destination ID found for {entity} item_id={item_id}, connector={connector_name}"
                )

            # For order deletes: delete the inventory adjustment first
            if (
                event_type == "delete"
                and entity == "orders"
                and resolved_destination_id
            ):
                adj_id = MongoRepository().get_inventory_adjustment_id(
                    db_name=auth.get("db_name"),
                    entity_name=entity,
                    source_entity_id=item_id,
                    connector_name=connector_name,
                )
                if adj_id:
                    logger.info(
                        f"Deleting inventory adjustment {adj_id} before deleting {entity} {resolved_destination_id}"
                    )
                    self._delete_inventory_adjustment(
                        access_token=access_token,
                        domain_config=domain_config,
                        auth=auth,
                        adjustment_id=adj_id,
                    )
                else:
                    logger.info(
                        f"No inventory adjustment found for {entity} {item_id}, proceeding with delete"
                    )

            # For product deletes: mark item group inactive (soft-delete)
            # Zoho won't delete item groups with opening stock (error 2064),
            # so we mark the group inactive as the best available workaround.
            if (
                event_type == "delete"
                and entity == "products"
                and resolved_destination_id
            ):
                inactive_ok = await self._mark_item_group_inactive(
                    group_id=resolved_destination_id,
                    access_token=access_token,
                    domain_config=domain_config,
                    auth=auth,
                )
                if not inactive_ok:
                    error_msg = (
                        f"Failed to mark item group {resolved_destination_id} inactive."
                    )
                    logger.error(error_msg)
                    if run_id:
                        update_entity_and_notify(
                            run_id=run_id,
                            entity_id=item_id,
                            status="FAILED",
                            current_step="writer",
                            error=error_msg,
                            db_name=auth.get("db_name"),
                        )
                    return self._error(400, error_msg)

                # Mark inactive succeeded — treat as successful delete.
                # Skip the actual DELETE call since Zoho won't allow deleting
                # item groups with opening stock (error 2064).
                if run_id:
                    update_entity_and_notify(
                        run_id=run_id,
                        entity_id=item_id,
                        status="COMPLETED",
                        current_step="writer",
                        error=None,
                        db_name=auth.get("db_name"),
                    )
                return {
                    "status": "success",
                    "entity_id": entity_id,
                    "code": 200,
                    "data": {"message": f"Item group {resolved_destination_id} marked inactive"},
                }

            # Resolve cross-entity reference IDs (e.g., customer_id in orders → Zoho contact_id)
            data = await self._resolve_reference_ids(
                data=data,
                entity=entity,
                db_name=auth.get("db_name"),
                connector_name=connector_name,
            )

            # Calculate delta for inventory sync to ensure absolute synchronization.
            # Must run AFTER _resolve_reference_ids so we have Zoho item_ids for the lookup.
            if entity == "inventory" and data and "line_items" in data:
                org_id = auth.get("zoho_organization_id", "")
                
                for item in data["line_items"]:
                    zoho_item_id = item.get("item_id")
                    target_qty = item.get("quantity_adjusted", 0)
                    
                    if zoho_item_id:
                        # Fetch current stock from Zoho
                        check_url = f"https://{domain_config['api']}/inventory/v1/items/{zoho_item_id}?organization_id={org_id}"
                        headers = {"Authorization": f"Zoho-oauthtoken {access_token}"}
                        
                        try:
                            logger.info(f"[Zoho API] GET stock for item {zoho_item_id} | URL: {check_url}")
                            check_res = requests.get(check_url, headers=headers, timeout=20)
                            if check_res.ok:
                                item_data = check_res.json().get("item", {})
                                current_zoho_stock = item_data.get("stock_on_hand", 0)
                                
                                # Delta calculation: target (Shopify) - current (Zoho)
                                delta = target_qty - current_zoho_stock
                                logger.info(
                                    f"Inventory Delta Calc: Target(Shopify)={target_qty}, "
                                    f"Current(Zoho)={current_zoho_stock} -> Delta={delta}"
                                )
                                
                                if delta == 0:
                                    logger.info(f"Inventory for item {zoho_item_id} is already in sync (Delta=0). Skipping push.")
                                    return {"status": "success", "message": "Already in sync", "code": 200}
                                
                                # Update payload with relative delta
                                item["quantity_adjusted"] = delta
                            else:
                                logger.warning(
                                    f"Failed to fetch current stock for Zoho item {zoho_item_id}. "
                                    f"Falling back to original quantity. Status: {check_res.status_code}"
                                )
                        except Exception as e:
                            logger.error(f"Error fetching stock for delta calculation: {e}")

            # Extract variant metadata (injected by transformer) before sending to Zoho
            # These are used after creation to map each variant to its Zoho item_id
            variant_meta = []
            if entity in ("products", "items") and isinstance(data.get("items"), list):
                for item in data["items"]:
                    variant_meta.append({
                        "variant_id": item.pop("_variant_id", None),
                        "inventory_item_id": item.pop("_inventory_item_id", None),
                        "name": item.get("name", "").strip(),
                    })

            # For item group updates: inject each variant's Zoho item_id so Zoho
            # recognises them as existing items (prevents error 2225)
            if (
                operation == "update"
                and entity in ("products", "items")
                and isinstance(data.get("items"), list)
                and variant_meta
                and item_id
            ):
                variant_id_map = MongoRepository().get_variant_id_map(
                    db_name=auth.get("db_name"),
                    source_entity_id=item_id,
                    connector_name=connector_name,
                )

                # Count how many incoming variants matched an existing Zoho item_id
                matched_count = 0
                if variant_id_map:
                    for i, item in enumerate(data["items"]):
                        if i < len(variant_meta):
                            v_id = str(variant_meta[i].get("variant_id") or "")
                            zoho_item_id = variant_id_map.get(v_id)
                            if zoho_item_id:
                                item["item_id"] = zoho_item_id
                                matched_count += 1
                                logger.info(
                                    f"Injected Zoho item_id={zoho_item_id} for variant {v_id}"
                                )
                            else:
                                logger.warning(
                                    f"No Zoho item_id found for variant {v_id} in variant_id_map"
                                )

                # If some/all variants are new (unmatched) and we have the Zoho group ID,
                # fetch the existing item group from Zoho and append old items so Zoho
                # doesn't reject with error 2225 ("cannot remove all items and add new ones").
                total_items = len(data["items"])
                if matched_count < total_items and resolved_destination_id:
                    logger.info(
                        f"Only {matched_count}/{total_items} variants matched. "
                        f"Fetching existing item group {resolved_destination_id} from Zoho."
                    )
                    existing_items = self._fetch_zoho_item_group(
                        group_id=resolved_destination_id,
                        access_token=access_token,
                        domain_config=domain_config,
                        auth=auth,
                    )
                    if existing_items:
                        # Build name → existing_item lookup for name-based matching
                        existing_by_name = {
                            item.get("name", "").strip(): item
                            for item in existing_items
                            if item.get("name")
                        }

                        # First pass: inject item_id into unmatched incoming items by name
                        payload_names = set()
                        for item in data["items"]:
                            name = item.get("name", "").strip()
                            payload_names.add(name)
                            if not item.get("item_id") and name in existing_by_name:
                                item["item_id"] = existing_by_name[name]["item_id"]
                                logger.info(
                                    f"Matched incoming variant '{name}' to existing Zoho item "
                                    f"{existing_by_name[name]['item_id']} by name"
                                )

                        # Second pass: append existing items not covered by payload (by item_id or name)
                        payload_item_ids = {
                            item.get("item_id")
                            for item in data["items"]
                            if item.get("item_id")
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
                                    f"Appended existing Zoho item {existing['item_id']} "
                                    f"('{existing.get('name')}') to preserve it in the group"
                                )
                elif not variant_id_map:
                    logger.warning(
                        f"No variant_id_map found for product {item_id}. "
                        f"Zoho may reject this update with error 2225."
                    )

            # Build request URL and config
            # Inventory adjustments are always new POSTs — the resolved_destination_id is
            # the Zoho item_id (used in line_items), never an inventory_adjustment_id for the URL.
            if entity == "inventory":
                org_id = auth.get("zoho_organization_id", "")
                url = f"https://{domain_config['api']}/inventory/v1/inventoryadjustments?organization_id={org_id}"
                method = "POST"
            else:
                url, method = self._build_request(
                    template,
                    entity,
                    auth,
                    domain,
                    domain_config,
                    operation,
                    data,
                    item_id,
                    connector_name,
                    resolved_destination_id,
                    event_type,
                )
            if url is None:
                return self._error(400, f"No configuration found for entity: {entity}")

            # Log curl equivalent for Postman/debugging
            curl_data = json.dumps(data, indent=2)
            logger.info(
                f"\n{'='*80}\n"
                f"CURL for {entity} ({item_id}):\n"
                f"curl -X {method} '{url}' \\\n"
                f"  -H 'Authorization: Zoho-oauthtoken {access_token}' \\\n"
                f"  -H 'Content-Type: application/json' \\\n"
                f"  -d '{curl_data}'\n"
                f"{'='*80}"
            )

            # First attempt
            response, response_json = self._do_request(
                method, url, data, access_token, entity_id
            )

            # Retry once with a fresh token on 401
            if response.status_code == 401:
                zoho_error_code = response_json.get("code") if response_json else None
                logger.warning(
                    f"[401 Unauthorized] entity={entity}, entity_id={entity_id}, "
                    f"zoho_error_code={zoho_error_code}, "
                    f"message={response_json.get('message') if response_json else response.text}. "
                    f"This may indicate: (a) expired/revoked access token, "
                    f"(b) missing OAuth scope (e.g. ZohoInventory.inventoryadjustments.CREATE), "
                    f"or (c) organization_id mismatch. Attempting token refresh..."
                )
                new_token = await self._force_refresh_token(auth, domain_config)
                if new_token:
                    access_token = new_token
                    logger.info(f"[401 Retry] Token refreshed, retrying request for {entity_id}...")
                    response, response_json = self._do_request(
                        method, url, data, access_token, entity_id
                    )
                    if response.status_code == 401:
                        logger.error(
                            f"[401 Retry Failed] Still getting 401 after token refresh for {entity_id}. "
                            f"This likely means the OAuth scope is insufficient — ensure the Zoho app has "
                            f"the required scope for '{entity}' operations (e.g. ZohoInventory.{entity}.CREATE/UPDATE). "
                            f"Or the organization_id={auth.get('zoho_organization_id')} does not match the token's org."
                        )
                else:
                    logger.error(
                        f"[401 No Retry] Token refresh failed for {entity_id}. "
                        f"Cannot retry — check that refresh_token, client_id, and client_secret are valid."
                    )

            # Handle errors
            if response.status_code >= 400:
                error_message = response_json.get("message") or response.text

                if run_id:
                    update_entity_and_notify(
                        run_id=run_id,
                        entity_id=item_id,
                        status="FAILED",
                        current_step="writer",
                        error=error_message,
                        db_name=auth.get("db_name"),
                    )

                return self._error(
                    response.status_code, f"Error pushing {entity_id}", error_message
                )
            # Success — extract Zoho ID from response and store in id_map
            zoho_item_id = None
            if event_type != "update" and response.status_code in [200, 201]:
                # Use entity-aware response mapping to extract the Zoho ID
                response_key, id_field = self.ZOHO_RESPONSE_ID_MAP.get(
                    entity, ("item", "item_id")
                )
                zoho_item_id = response_json.get(response_key, {}).get(id_field)
                logger.info(
                    f"Extracted Zoho ID for {entity}: {response_key}.{id_field} = {zoho_item_id}"
                )

                if zoho_item_id:
                    MongoRepository().create_id_map(
                        db_name=auth.get("db_name"),
                        entity_name=entity,
                        source_entity_id=item_id,
                        zoho_item_id=zoho_item_id,
                        connector_name=connector_name,
                    )
                    
                    # Store mappings for ALL variants so inventory webhooks and
                    # product updates can resolve their Zoho item_ids
                    if entity in ("products", "items") and variant_meta:
                        try:
                            # Item group response contains items[] with each variant's Zoho item_id
                            zoho_items = response_json.get(response_key, {}).get("items", [])
                            variant_id_map = {}

                            # Match by name (not position) — Zoho may return items in a different order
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
                                    logger.warning(
                                        f"No variant_meta match for Zoho item '{zoho_name}'"
                                    )
                                    continue

                                inv_item_id = meta.get("inventory_item_id")
                                v_id = meta.get("variant_id")
                                source_id = inv_item_id or v_id

                                if source_id and zoho_variant_item_id:
                                    logger.info(
                                        f"Storing inventory ID mapping: Shopify {source_id} -> Zoho item '{zoho_name}' {zoho_variant_item_id}"
                                    )
                                    MongoRepository().create_inventory_id_map(
                                        db_name=auth.get("db_name"),
                                        inventory_item_id=source_id,
                                        zoho_item_id=zoho_variant_item_id,
                                        connector_name=connector_name,
                                    )

                                # Build variant map keyed by variant_id for product updates
                                if v_id and zoho_variant_item_id:
                                    variant_id_map[str(v_id)] = str(zoho_variant_item_id)

                            # Store variant Zoho IDs on the product document for updates
                            if variant_id_map:
                                MongoRepository().store_variant_id_map(
                                    db_name=auth.get("db_name"),
                                    source_entity_id=item_id,
                                    variant_id_map=variant_id_map,
                                    connector_name=connector_name,
                                )
                        except Exception as e:
                            logger.error(f"Failed to map variant IDs during product creation: {e}")

            # After a successful UPDATE of an item group, refresh the variant_id_map
            # so that newly added variants get their Zoho item_ids stored for future updates.
            if (
                event_type == "update"
                and entity in ("products", "items")
                and variant_meta
                and item_id
                and response.status_code in [200, 201]
            ):
                try:
                    response_key = self.ZOHO_RESPONSE_ID_MAP.get(entity, ("item_group", "group_id"))[0]
                    zoho_items = response_json.get(response_key, {}).get("items", [])
                    updated_variant_map = {}

                    # Match by name (not position) — Zoho may return items in a different order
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

                        # Also update inventory ID mappings for new variants
                        source_id = inv_item_id or v_id
                        if source_id and zoho_variant_item_id:
                            MongoRepository().create_inventory_id_map(
                                db_name=auth.get("db_name"),
                                inventory_item_id=source_id,
                                zoho_item_id=zoho_variant_item_id,
                                connector_name=connector_name,
                            )

                    if updated_variant_map:
                        MongoRepository().store_variant_id_map(
                            db_name=auth.get("db_name"),
                            source_entity_id=item_id,
                            variant_id_map=updated_variant_map,
                            connector_name=connector_name,
                        )
                        logger.info(
                            f"Updated variant_id_map after product update: {updated_variant_map}"
                        )
                except Exception as e:
                    logger.error(f"Failed to update variant_id_map after product update: {e}")

            # Auto-create inventory adjustment for newly created products
            # if entity in ("products", "items") and inventory_quantity:
            #     logger.info(
            #         f"Creating inventory adjustment: item_id={zoho_item_id}, qty={inventory_quantity}"
            #     )
            #     self._create_inventory_adjustment(
            #         access_token=access_token,
            #         domain_config=domain_config,
            #         auth=auth,
            #         zoho_item_id=str(zoho_item_id),
            #         quantity=inventory_quantity,
            #         source_entity_id=item_id,
            #         entity_name=entity,
            #         connector_name=connector_name,
            #     )

            # Decrease inventory for order items after successful order creation
            # if (
            #     entity == "orders"
            #     and order_items_inventory
            #     and response.status_code in [200, 201]
            # ):
            #     self._create_order_inventory_adjustment(
            #         order_items=order_items_inventory,
            #         access_token=access_token,
            #         auth=auth,
            #         domain_config=domain_config,
            #         connector_name=connector_name,
            #         source_entity_id=item_id,
            #     )

            # Replace Shopify product_id/variant_id in stored order doc with Zoho IDs
            if entity == "orders" and response.status_code in [200, 201]:
                await self._update_order_item_zoho_ids(
                    item_id=item_id,
                    db_name=auth.get("db_name"),
                )

            if run_id:
                update_entity_and_notify(
                    run_id=run_id,
                    entity_id=item_id,
                    status="COMPLETED",
                    current_step="writer",
                    error=None,
                    db_name=auth.get("db_name"),
                )

            return {
                "status": "success",
                "entity_id": entity_id,
                "code": response.status_code,
                "data": response_json,
            }

        except Exception as e:
            logger.exception(f"Zoho push failed for {entity_id}")

            if run_id:
                update_entity_and_notify(
                    run_id=run_id,
                    entity_id=item_id,
                    status="FAILED",
                    current_step="writer",
                    error=str(e),
                    db_name=(auth_context or {}).get("db_name"),
                )

            return self._error(500, f"Push failed for {entity_id}", str(e))

    def _build_request(
        self,
        template: Dict[str, Any],
        entity: str,
        auth: Dict[str, Any],
        domain: str,
        domain_config: Dict[str, str],
        operation: str = "create",
        data: Optional[Dict[str, Any]] = None,
        item_id: str = None,
        connector_name: str = None,
        resolved_destination_id: str = None,
        event_type: str = None,
    ) -> tuple:
        """Build the request URL and method from template config. Returns (url, method) or (None, None)."""
        entity_cfg = (
            template.get("writer", {}).get("rest", {}).get("entities", {}).get(entity)
        )

        if not entity_cfg:
            return None, None

        # Try operation-specific config first, fall back to legacy flat config
        operations = entity_cfg.get("operations", {})
        op_cfg = operations.get(operation, {})
        endpoint = op_cfg.get("endpoint") or entity_cfg.get("endpoint", "/items")
        method = (op_cfg.get("method") or entity_cfg.get("method", "POST")).upper()

        # Use pre-resolved destination ID (caller is responsible for resolving)
        mapped_zoho_id = resolved_destination_id
        logger.info(f"Mapped Zoho ID: {mapped_zoho_id} for Ekyam ID: {item_id}")

        # Interpolate any {placeholder} in endpoint from data or mapped_item_id
        if "{" in endpoint:
            import re

            for match in re.finditer(r"\{(\w+)\}", endpoint):
                key = match.group(1)

                # Check if this key corresponds to the ID field for the current entity
                id_fields = self.ZOHO_ID_FIELDS.get(entity) or []

                value = None
                # Priority 1: Mapped ID from get_id_map
                if key in id_fields and mapped_zoho_id:
                    value = mapped_zoho_id

                # Priority 2: Field in data dict (with entity-specific aliases)
                if value is None and data:
                    value = data.get(key)
                    if value is None:
                        # Try other potential ID field aliases for this entity
                        for alias in id_fields:
                            if alias != key:
                                value = data.get(alias)
                                if value is not None:
                                    break

                if value is not None and value != "":
                    endpoint = endpoint.replace(f"{{{key}}}", str(value))
            logger.debug(f"Endpoint after interpolation: {endpoint}")

        # Build API URL from template's base_url or fallback
        api_base_template = template.get("api", {}).get("base_url", "")

        if api_base_template:
            api_base = api_base_template.replace("{domain}", domain)
        else:
            api_base = f"https://{domain_config['api']}/inventory/v1"

        url = f"{api_base}{endpoint}"

        # Add query parameters if specified (e.g., organization_id)
        query_params = entity_cfg.get("query_params", {})
        if query_params:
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

    async def _resolve_reference_ids(
        self,
        data: Dict[str, Any],
        entity: str,
        db_name: str,
        connector_name: str,
    ) -> Dict[str, Any]:
        """
        Resolve cross-entity reference IDs in the data before pushing.

        For example, when creating an order, the customer_id field contains
        the Shopify customer ID. This method looks up the corresponding Zoho
        contact_id from the customers collection's id_map and replaces it.

        Args:
            data: Transformed data to push
            entity: Entity type (e.g., 'orders')
            db_name: Database name for lookups
            connector_name: Connector name for id_map (e.g., 'zoho')

        Returns:
            Data with resolved reference IDs
        """
        ref_fields = self.REFERENCE_ID_FIELDS.get(entity, [])
        if not ref_fields:
            return data

        for field_name, lookup_entity in ref_fields:
            # Handle dot-notation for nested fields (e.g., "line_items.item_id")
            if "." in field_name:
                parts = field_name.split(".", 1)
                parent_key, child_key = parts[0], parts[1]
                parent = data.get(parent_key)

                if not parent:
                    logger.warning(
                        f"No {parent_key} found in {entity} data, skipping {field_name} resolution"
                    )
                    continue

                # Handle list of items (e.g., line_items is an array)
                items = parent if isinstance(parent, list) else [parent]
                for item in items:
                    source_id = item.get(child_key)
                    if not source_id:
                        logger.warning(
                            f"No {child_key} found in {parent_key} item, skipping resolution"
                        )
                        continue

                    zoho_id = None
                    max_retries = 12 if lookup_entity == "products" else 1
                    retry_delay = 5

                    # Variant-level resolution: if line item has _product_id,
                    # use variant map to resolve the Shopify variant_id to Zoho item_id
                    product_id_for_variant = item.get("_product_id")
                    if lookup_entity == "products" and product_id_for_variant:
                        for attempt in range(max_retries):
                            try:
                                variant_map = MongoRepository().get_variant_id_map(
                                    db_name=db_name,
                                    source_entity_id=product_id_for_variant,
                                    connector_name=connector_name,
                                )
                                zoho_id = variant_map.get(str(source_id))

                                if zoho_id or attempt == max_retries - 1:
                                    break

                                logger.info(
                                    f"Variant Zoho ID not found for {field_name}={source_id} "
                                    f"(product={product_id_for_variant}). "
                                    f"Attempt {attempt + 1}/{max_retries}. Waiting {retry_delay}s..."
                                )
                                await asyncio.sleep(retry_delay)
                            except Exception as e:
                                logger.error(f"Error checking variant {field_name} for {entity}: {e}")
                                break
                        # Clean up helper field
                        item.pop("_product_id", None)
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
                                    f"Cross-reference Zoho ID not found for {field_name}={source_id} "
                                    f"in {lookup_entity} collection. Attempt {attempt + 1}/{max_retries}. "
                                    f"Waiting {retry_delay}s..."
                                )
                                await asyncio.sleep(retry_delay)
                            except Exception as e:
                                logger.error(f"Error checking {field_name} for {entity}: {e}")
                                break

                    if zoho_id:
                        logger.info(
                            f"Resolved Zoho {field_name}: {zoho_id} for source ID: {source_id} (from {lookup_entity})"
                        )
                        item[child_key] = zoho_id
                    else:
                        logger.warning(
                            f"No Zoho ID found for {field_name}={source_id} in {lookup_entity} collection "
                            f"after retries. Ensure {lookup_entity} are synced to Zoho before {entity}."
                        )
                        # Remove unresolved source ID so Zoho creates an ad-hoc line item
                        # instead of rejecting an invalid ID
                        if child_key in item:
                            del item[child_key]
                            logger.info(
                                f"Removed unresolved {child_key} from {parent_key} item, "
                                f"Zoho will create an ad-hoc line item instead."
                            )
            else:
                source_id = data.get(field_name)
                if not source_id:
                    logger.warning(
                        f"No {field_name} found in {entity} data, skipping resolution"
                    )
                    continue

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
                            f"Cross-reference Zoho ID not found for {field_name}={source_id} "
                            f"in {lookup_entity} collection. Attempt {attempt + 1}/{max_retries}. "
                            f"Waiting {retry_delay}s..."
                        )
                        await asyncio.sleep(retry_delay)
                    except Exception as e:
                        logger.error(f"Error checking {field_name} for {entity}: {e}")
                        break

                if zoho_id:
                    logger.info(
                        f"Resolved Zoho {field_name}: {zoho_id} for source ID: {source_id} (from {lookup_entity})"
                    )
                    data[field_name] = zoho_id
                else:
                    logger.warning(
                        f"No Zoho ID found for {field_name}={source_id} in {lookup_entity} collection "
                        f"after retries. Ensure {lookup_entity} are synced to Zoho before {entity}."
                    )

        return data

    # def _create_inventory_adjustment(
    #     self,
    #     access_token: str,
    #     domain_config: Dict[str, str],
    #     auth: Dict[str, Any],
    #     zoho_item_id: str,
    #     quantity: int,
    #     source_entity_id: str = None,
    #     entity_name: str = None,
    #     connector_name: str = None,
    # ):
    #     """
    #     Create an inventory adjustment in Zoho after item creation.

    #     This sets the initial stock for a newly created item by calling
    #     POST /inventoryadjustments with a quantity adjustment.

    #     Args:
    #         access_token: Valid Zoho OAuth access token
    #         domain_config: Zoho domain config (api, accounts)
    #         auth: Auth context with zoho_organization_id
    #         zoho_item_id: The Zoho item_id returned from item creation
    #         quantity: Initial stock quantity to set
    #         source_entity_id: Source entity ID (for storing adjustment_id in id_map)
    #         entity_name: Entity name (for storing adjustment_id in id_map)
    #         connector_name: Connector name (for storing adjustment_id in id_map)
    #     """
    #     try:
    #         api_base = f"https://{domain_config['api']}/inventory/v1"
    #         org_id = auth.get("zoho_organization_id", "")
    #         url = f"{api_base}/inventoryadjustments?organization_id={org_id}"

    #         payload = {
    #             "date": datetime.now().strftime("%Y-%m-%d"),
    #             "reason": "Initial stock from Ekyam sync",
    #             "adjustment_type": "quantity",
    #             "line_items": [
    #                 {
    #                     "item_id": zoho_item_id,
    #                     "quantity_adjusted": quantity,
    #                 }
    #             ],
    #         }

    #         headers = {
    #             "Authorization": f"Zoho-oauthtoken {access_token}",
    #             "Content-Type": "application/json",
    #         }

    #         logger.info(
    #             f"[Zoho API] POST inventory adjustment — URL: {url} | "
    #             f"Payload: {json.dumps(payload)}"
    #         )
    #         response = requests.post(url, json=payload, headers=headers, timeout=30)

    #         try:
    #             response_json = response.json()
    #         except Exception:
    #             response_json = {"raw": response.text}

    #         logger.info(
    #             f"[Zoho API] POST inventory adjustment — "
    #             f"Status: {response.status_code} | Response: {json.dumps(response_json)}"
    #         )

    #         if response.status_code in [200, 201]:
    #             # Store the inventory_adjustment_id for future deletion
    #             adj_id = response_json.get("inventory_adjustment", {}).get(
    #                 "inventory_adjustment_id"
    #             )
    #             if adj_id and source_entity_id:
    #                 MongoRepository().store_inventory_adjustment_id(
    #                     db_name=auth.get("db_name"),
    #                     entity_name=entity_name,
    #                     source_entity_id=source_entity_id,
    #                     adjustment_id=str(adj_id),
    #                     connector_name=connector_name,
    #                 )
    #         else:
    #             logger.error(
    #                 f"Failed to create inventory adjustment for item {zoho_item_id}: "
    #                 f"[{response.status_code}] {response_json}"
    #             )

    #         return response_json

    #     except Exception as e:
    #         logger.exception(
    #             f"Exception creating inventory adjustment for item {zoho_item_id}: {e}"
    #         )
    #         return None

    def _create_order_inventory_adjustment(
        self,
        order_items: List[Dict[str, Any]],
        access_token: str,
        auth: Dict[str, Any],
        domain_config: Dict[str, str],
        connector_name: str,
        source_entity_id: str = None,
    ):
        """
        Decrease inventory in Zoho when an order is created.

        Looks up the Zoho item_id for each product in the order,
        then creates a single inventory adjustment with negative quantities.
        """
        from datetime import datetime

        db_name = auth.get("db_name")
        line_items = []

        for item in order_items:
            product_id = item.get("product_id")
            quantity = item.get("quantity", 0)
            if not product_id or not quantity:
                continue

            # Look up the Zoho item_id from the products id_map
            try:
                zoho_item_id = MongoRepository().get_id_map(
                    connector_name=connector_name,
                    item_id=product_id,
                    db_name=db_name,
                    entity_name="products",
                    event_type="create",
                )
                if zoho_item_id:
                    line_items.append(
                        {
                            "item_id": str(zoho_item_id),
                            "quantity_adjusted": -abs(quantity),
                        }
                    )
                    logger.info(
                        f"Order inventory: product {product_id} -> Zoho item {zoho_item_id}, qty=-{quantity}"
                    )
                else:
                    logger.warning(
                        f"Cannot decrease inventory for product_id={product_id}: "
                        f"no Zoho item_id found in products id_map"
                    )
            except Exception as e:
                logger.error(
                    f"Error looking up Zoho item_id for product {product_id}: {e}"
                )

        if not line_items:
            logger.warning(
                "No valid line items for order inventory adjustment, skipping"
            )
            return

        api_base = f"https://{domain_config['api']}/inventory/v1"
        org_id = auth.get("zoho_organization_id", "")
        url = f"{api_base}/inventoryadjustments?organization_id={org_id}"

        adjustment_data = {
            "date": datetime.utcnow().strftime("%Y-%m-%d"),
            "reason": "Order fulfillment - stock decrease",
            "description": "Inventory decreased due to order creation via Ekyam",
            "adjustment_type": "quantity",
            "line_items": line_items,
        }

        headers = {
            "Authorization": f"Zoho-oauthtoken {access_token}",
            "Content-Type": "application/json",
        }

        try:
            logger.info(
                f"[Zoho API] POST order inventory adjustment — URL: {url} | "
                f"Payload: {json.dumps(adjustment_data)}"
            )
            response = requests.post(
                url, json=adjustment_data, headers=headers, timeout=30
            )
            try:
                response_json = response.json()
            except Exception:
                response_json = {"raw": response.text}

            logger.info(
                f"[Zoho API] POST order inventory adjustment — "
                f"Status: {response.status_code} | Response: {json.dumps(response_json)}"
            )

            if response.status_code in [200, 201]:
                # Store the inventory_adjustment_id for future deletion
                adj_id = response_json.get("inventory_adjustment", {}).get(
                    "inventory_adjustment_id"
                )
                if adj_id and source_entity_id:
                    MongoRepository().store_inventory_adjustment_id(
                        db_name=db_name,
                        entity_name="orders",
                        source_entity_id=source_entity_id,
                        adjustment_id=str(adj_id),
                        connector_name=connector_name,
                    )
            else:
                logger.error(
                    f"Failed to create order inventory adjustment: "
                    f"[{response.status_code}] {response_json}"
                )
        except Exception as e:
            logger.exception(f"Exception creating order inventory adjustment: {e}")

    # def _delete_inventory_adjustment(
    #     self,
    #     access_token: str,
    #     domain_config: Dict[str, str],
    #     auth: Dict[str, Any],
    #     adjustment_id: str,
    # ) -> Optional[Dict[str, Any]]:
    #     """
    #     Delete an inventory adjustment from Zoho Inventory.
    #     Uses DELETE /inventoryadjustments/{adjustment_id}
    #     """
    #     try:
    #         api_base = f"https://{domain_config['api']}/inventory/v1"
    #         org_id = auth.get("zoho_organization_id", "")
    #         url = f"{api_base}/inventoryadjustments/{adjustment_id}?organization_id={org_id}"

    #         headers = {
    #             "Authorization": f"Zoho-oauthtoken {access_token}",
    #         }

    #         logger.info(
    #             f"[Zoho API] DELETE inventory adjustment — URL: {url} | "
    #             f"adjustment_id: {adjustment_id}"
    #         )
    #         response = requests.delete(url, headers=headers, timeout=30)

    #         try:
    #             response_json = response.json()
    #         except Exception:
    #             response_json = {
    #                 "raw": response.text,
    #                 "status_code": response.status_code,
    #             }

    #         logger.info(
    #             f"[Zoho API] DELETE inventory adjustment — "
    #             f"Status: {response.status_code} | Response: {json.dumps(response_json)}"
    #         )
    #         return response_json

    #     except Exception as e:
    #         logger.exception(
    #             f"Exception deleting inventory adjustment {adjustment_id}: {e}"
    #         )
    #         return None

    async def _mark_item_group_inactive(
        self,
        group_id: str,
        access_token: str,
        domain_config: Dict[str, str],
        auth: Dict[str, Any],
    ) -> bool:
        """
        Mark a Zoho item group (and all its items) as inactive.
        Used as a soft-delete when items have opening stock and cannot be
        hard-deleted (Zoho error 2064). Returns True on success, False on failure.
        """
        api_base = f"https://{domain_config['api']}/inventory/v1"
        org_id = auth.get("zoho_organization_id", "")
        url = f"{api_base}/itemgroups/{group_id}/inactive?organization_id={org_id}"
        headers = {
            "Authorization": f"Zoho-oauthtoken {access_token}",
            "Content-Type": "application/json",
        }

        try:
            logger.info(f"[Zoho API] POST mark item group inactive — URL: {url}")
            response = requests.post(url, headers=headers, timeout=30)

            try:
                response_json = response.json()
            except Exception:
                response_json = {"raw": response.text, "status_code": response.status_code}

            logger.info(
                f"[Zoho API] Mark item group {group_id} inactive — "
                f"Status: {response.status_code} | Response: {json.dumps(response_json)}"
            )

            # Retry once with a fresh token on 401
            if response.status_code == 401:
                logger.warning(
                    f"[401] Mark inactive failed for item group {group_id}. "
                    f"Attempting token refresh..."
                )
                new_token = await self._force_refresh_token(auth, domain_config)
                if new_token:
                    headers["Authorization"] = f"Zoho-oauthtoken {new_token}"
                    logger.info(f"[401 Retry] Token refreshed, retrying mark inactive for {group_id}")
                    response = requests.post(url, headers=headers, timeout=30)
                    try:
                        response_json = response.json()
                    except Exception:
                        response_json = {"raw": response.text, "status_code": response.status_code}
                    logger.info(
                        f"[Zoho API] Mark item group {group_id} inactive (retry) — "
                        f"Status: {response.status_code} | Response: {json.dumps(response_json)}"
                    )

            if response.status_code >= 400:
                logger.error(f"Failed to mark item group {group_id} inactive")
                return False
            return True
        except Exception as e:
            logger.exception(f"Exception marking item group {group_id} inactive: {e}")
            return False

    def _fetch_zoho_item_group(
        self,
        group_id: str,
        access_token: str,
        domain_config: Dict[str, str],
        auth: Dict[str, Any],
    ) -> Optional[List[Dict[str, Any]]]:
        """Fetch existing item group from Zoho and return its items list.

        Used during product updates when variant structure has changed —
        we need to keep existing items in the PUT payload so Zoho doesn't
        reject with error 2225.
        """
        try:
            domain = auth.get("domain", "com")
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
                resp_json = response.json()
                items = resp_json.get("item_group", {}).get("items", [])
                logger.info(
                    f"Fetched {len(items)} existing items from Zoho item group {group_id}"
                )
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

    def _do_request(
        self, method: str, url: str, data: Dict, access_token: str, entity_id: str
    ) -> tuple:
        """Execute the HTTP request and return (response, response_json)."""
        headers = {
            "Authorization": f"Zoho-oauthtoken {access_token}",
            "Content-Type": "application/json",
        }

        logger.info(
            f"[Zoho API] {method} {url} | entity_id: {entity_id} | "
            f"Payload: {json.dumps(data) if data else 'None'}"
        )

        if method == "POST":
            response = requests.post(url, json=data, headers=headers, timeout=30)
        elif method == "PUT":
            response = requests.put(url, json=data, headers=headers, timeout=30)
        elif method == "DELETE":
            response = requests.delete(url, headers=headers, timeout=30)
        else:
            raise ValueError(f"Unsupported HTTP method: {method}")

        try:
            response_json = response.json()
        except Exception:
            response_json = {"raw": response.text}

        logger.info(
            f"[Zoho API] {method} {url} — Response: status={response.status_code} | "
            f"body={json.dumps(response_json)}"
        )

        return response, response_json

    async def _get_access_token(
        self,
        accounts_domain: str,
        refresh_token: str,
        client_id: str,
        client_secret: str,
    ) -> Optional[str]:
        """
        Get access token using refresh token grant.

        Args:
            accounts_domain: Zoho accounts domain (e.g., accounts.zoho.com)
            refresh_token: Long-lived refresh token
            client_id: OAuth client ID
            client_secret: OAuth client secret

        Returns:
            Access token string or None if failed
        """
        token_url = f"https://{accounts_domain}/oauth/v2/token"

        payload = {
            "grant_type": "refresh_token",
            "refresh_token": refresh_token,
            "client_id": client_id,
            "client_secret": client_secret,
        }

        try:
            logger.info(f"[Zoho OAuth] POST {token_url} — requesting access token")
            response = requests.post(
                token_url,
                data=payload,
                headers={"Content-Type": "application/x-www-form-urlencoded"},
                timeout=20,
            )
            logger.info(f"[Zoho OAuth] Response status: {response.status_code}")

            if response.ok:
                token = response.json().get("access_token")
                logger.debug(
                    f"[Zoho OAuth] access_token: {'Present' if token else 'Missing'}"
                )
                return token

            logger.error(
                f"[Zoho OAuth] Token refresh FAILED — "
                f"Status: {response.status_code} | Response: {response.text}"
            )
            return None

        except Exception as e:
            logger.exception(f"[Zoho OAuth] Exception during token refresh: {e}")
            return None


    async def _update_order_item_zoho_ids(
        self,
        item_id: str,
        db_name: str,
    ) -> None:
        """After writing an order to Zoho, replace Shopify product_id/variant_id in the
        stored order document's ekyam_standard.order_items with Zoho IDs.

        Looks up each item's Shopify variant_id via custom.id_map.shopify_variant
        in the products collection to get the Zoho product_id and variant_id.
        """
        logger.info(f"[_update_order_item_zoho_ids] START — order_id={item_id}, db={db_name}")
        repo = MongoRepository()
        db = repo.mongo_connect(db_name=db_name)
        orders_col = db.get_collection("orders")
        products_col = db.get_collection("products")

        possible_order_ids = [item_id]
        if isinstance(item_id, str) and item_id.isdigit():
            possible_order_ids.append(int(item_id))
        elif isinstance(item_id, (int, float)):
            possible_order_ids.append(str(int(item_id)))

        order_doc = orders_col.find_one(
            {"ekyam_standard.order_id": {"$in": possible_order_ids}},
            {"ekyam_standard.order_items": 1},
        )
        if not order_doc:
            logger.warning(
                f"[_update_order_item_zoho_ids] No order doc found for order_id={item_id}"
            )
            return

        order_items = order_doc.get("ekyam_standard", {}).get("order_items", [])
        logger.info(f"[_update_order_item_zoho_ids] Found {len(order_items)} order_items for order_id={item_id}")
        if not order_items:
            return

        for i, item in enumerate(order_items):
            shopify_variant_id = item.get("variant_id")
            shopify_product_id = item.get("product_id")
            if not shopify_variant_id and not shopify_product_id:
                logger.info(f"[_update_order_item_zoho_ids] order_item[{i}]: no variant_id or product_id, skipping")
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
            if not product_doc:
                logger.warning(
                    f"[_update_order_item_zoho_ids] order_item[{i}]: "
                    f"no product found for shopify_product_id={shopify_product_id}"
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

        logger.info(f"[_update_order_item_zoho_ids] DONE — order_id={item_id}")

        
    def _error(self, code: int, message: str, details: Any = None) -> Dict[str, Any]:
        """Standardized error response."""
        return {"status": "error", "code": code, "message": message, "details": details}
