"""
ShopifyGraphql connector hooks.

Strategy-pattern hooks invoked by GraphQLWriterStrategy. All endpoints, ID fields,
and payload shapes are driven by the WriterConfig template in MongoDB so new
entities can be added by seeding templates alone.

TODO (developer): Override hooks as needed for connector-specific logic
(reference resolution, payload wrapping, response ID extraction, etc.).
GraphQL-specific TODOs:
  - Define mutation strings and variables in the WriterConfig (no separate
    create/update endpoints — single POST URL with mutation name + variables).
  - Response IDs typically live under `data.<mutationName>.<entity>.id` —
    fill `get_response_id_map()` once the destination mutation names are known.
"""

import json
import logging
import uuid
from typing import Any, Dict, List, Optional, Tuple

import requests

from models.mongo_repository import MongoRepository
from plugins.strategies.context import HookResult, WriterContext
from plugins.strategies.hooks.base import IConnectorHooks

logger = logging.getLogger(__name__)


# TODO: Refine per-entity ID field names. These are used for URL/variable
# placeholder interpolation and id_map lookups.
_DEFAULT_ID_FIELDS: Dict[str, List[str]] = {
    "products": ["product_id", "id"],
    "variants": ["variant_id", "id"],
    "customers": ["customer_id", "id"],
    "orders": ["order_id", "id"],
    "inventory": ["inventory_id", "id"],
}


class ShopifyGraphqlHooks(IConnectorHooks):
    """Hooks for the shopify_graphql connector."""

    def _get_id_fields(self, entity: str) -> List[str]:
        return _DEFAULT_ID_FIELDS.get(entity, ["id"])

    def get_response_id_map(self) -> Dict[str, tuple]:
        """Entity → (response_key, id_field) for centralized ID extraction.

        Returning {} on purpose: GraphQLWriterStrategy._store_id_mapping_on_create
        does a single-level lookup (data.<response_key>.<id_field>), but Shopify
        responses are double-nested:
          data.productCreate.product.id   # from https://shopify.dev/docs/api/admin-graphql/latest/mutations/productCreate
          data.customerCreate.customer.id # from https://shopify.dev/docs/api/admin-graphql/latest/mutations/customerCreate
          data.orderCreate.order.id       # from https://shopify.dev/docs/api/admin-graphql/latest/mutations/orderCreate
        TODO: Override after_success() to walk the documented paths and call
        MongoRepository.create_id_map(). Also inspect userErrors there — Shopify
        returns HTTP 200 even when the mutation fails.
        """
        return {}

    # Ekyam Standard status → Shopify ProductStatus (per ProductCreateInput docs).
    # ConvertToDestinationStandard's normalize_status only validates+defaults; it
    # does not translate. Translation lives here.
    _PRODUCT_STATUS_MAP: Dict[str, str] = {
        "active": "ACTIVE",
        "inactive": "ARCHIVED",
        "pending": "DRAFT",
        "draft": "DRAFT",
        "archived": "ARCHIVED",
    }

    async def pre_process(self, ctx: WriterContext) -> HookResult:
        """Translate per-entity enums to Shopify's expected values before
        ConvertToDestinationStandard's normalize_status validation runs.

        Note: productOptions derivation lives in before_request, not here —
        pre_process runs BEFORE adjust_operation, so ctx.operation is still
        the raw event_type at this point. Injecting productOptions here would
        survive a create→update flip and ProductUpdateInput would reject it.
        """
        if ctx.entity == "products" and isinstance(ctx.record, dict):
            raw_status = ctx.record.get("status")
            if isinstance(raw_status, str):
                translated = self._PRODUCT_STATUS_MAP.get(raw_status.strip().lower())
                if translated:
                    ctx.record["status"] = translated
        return HookResult.cont()

    async def before_request(self, ctx: WriterContext) -> HookResult:
        """Per-operation routing: overlay the right mutation/input_type onto
        ctx.entity_cfg, and shape ctx.record for update/delete.

        WriterConfig contract (writer.graphql.mutations.<entity>.operations):
            create: full payload, no id required
            update: mapped payload + injected id (ProductUpdateInput requires id)
            delete: replaces record entirely with {id} (ProductDeleteInput is just {id})

        Products are pushed bare (no productOptions). Option dimensions are
        added lazily by the variants hook (_ensure_product_options) on the
        first variant that needs them — keeps entities owning their concerns.

        Variants are special: bulk mutations take TWO top-level variables
        (productId + variants/variantsIds) and require the parent product's
        Shopify GID resolved from id_map.shopify_graphql.
        """
        if not isinstance(ctx.entity_cfg, dict):
            return HookResult.cont()

        op_overrides = (ctx.entity_cfg.get("operations") or {}).get(ctx.operation)
        if op_overrides:
            ctx.entity_cfg = {**ctx.entity_cfg, **op_overrides}

        if ctx.entity == "variants":
            return await self._shape_variant_request(ctx)

        if ctx.entity == "inventory":
            return await self._shape_inventory_request(ctx)

        if ctx.entity == "orders":
            return await self._shape_order_request(ctx)

        if ctx.operation == "update":
            if not ctx.resolved_destination_id:
                return HookResult.skip(self._error(
                    404,
                    f"Cannot update {ctx.entity} item_id={ctx.item_id}: "
                    f"no Shopify ID in id_map. Push a create first.",
                ))
            if isinstance(ctx.record, dict):
                ctx.record["id"] = ctx.resolved_destination_id

        elif ctx.operation == "delete":
            if not ctx.resolved_destination_id:
                return HookResult.skip(self._error(
                    404,
                    f"Cannot delete {ctx.entity} item_id={ctx.item_id}: "
                    f"no Shopify ID in id_map.",
                ))
            ctx.record = {"id": ctx.resolved_destination_id}

        return HookResult.cont()

    async def _shape_order_request(self, ctx: WriterContext) -> HookResult:
        """Shape the orderCreate/orderUpdate/orderDelete payload.

        Two destination quirks drive this hook (both from
        https://shopify.dev/docs/api/admin-graphql/2026-01/mutations/orderCreate
        and .../mutations/orderDelete):

        1) lineItems reference a destination ProductVariant GID, not the Ekyam
           source variant_id. We resolve each `order_items[].variant_id` against
           the variants id_map (same child→parent pattern as inventory). If any
           line item's variant hasn't been pushed yet, we skip the whole order
           loudly rather than create a partial / custom-line-item order.
        2) orderDelete takes a top-level `orderId: ID!` argument — NOT an
           `input` wrapper like create/update. So for delete we set
           graphql_variables verbatim instead of letting the strategy wrap
           ctx.record under input_key.

        Source `_order_items` is a field_mappings.root passthrough of the raw
        ekyam_standard `order_items` array.
        """
        if not isinstance(ctx.record, dict):
            return HookResult.skip(self._error(400, "order record must be a dict"))

        # orderDelete(orderId: ID!) — top-level scalar arg, no input wrapper.
        if ctx.operation == "delete":
            if not ctx.resolved_destination_id:
                return HookResult.skip(self._error(
                    404,
                    f"Cannot delete order item_id={ctx.item_id}: no Shopify ID in id_map.",
                ))
            ctx.metadata["graphql_variables"] = {"orderId": ctx.resolved_destination_id}
            ctx.record = {}
            return HookResult.cont()

        # Resolve lineItems variant GIDs from the variants id_map.
        raw_line_items = ctx.record.pop("_order_items", None)
        if isinstance(raw_line_items, list) and raw_line_items:
            line_items: List[Dict[str, Any]] = []
            for li in raw_line_items:
                if not isinstance(li, dict):
                    continue
                source_variant_id = li.get("variant_id")
                if not source_variant_id:
                    return HookResult.skip(self._error(
                        400,
                        f"order item_id={ctx.item_id}: a line item is missing variant_id; "
                        f"cannot resolve a Shopify ProductVariant GID for it.",
                    ))
                variant_gid = MongoRepository().get_id_map(
                    db_name=ctx.db_name,
                    entity_name="variants",
                    item_id=source_variant_id,
                    connector_name=ctx.connector_name,
                    event_type=ctx.event_type,
                )
                if not variant_gid:
                    return HookResult.skip(self._error(
                        404,
                        f"order item_id={ctx.item_id}: line item variant "
                        f"(source variant_id={source_variant_id}) has no shopify_graphql "
                        f"id_map. Push the parent variant first.",
                    ))
                try:
                    quantity = int(li.get("quantity") or 1)
                except (TypeError, ValueError):
                    quantity = 1
                line_items.append({"variantId": variant_gid, "quantity": quantity})
            if line_items:
                ctx.record["lineItems"] = line_items

        if ctx.operation == "update":
            if not ctx.resolved_destination_id:
                return HookResult.skip(self._error(
                    404,
                    f"Cannot update order item_id={ctx.item_id}: "
                    f"no Shopify ID in id_map. Push a create first.",
                ))
            ctx.record["id"] = ctx.resolved_destination_id

        return HookResult.cont()

    async def _shape_variant_request(self, ctx: WriterContext) -> HookResult:
        """Build the bulk-variant variables block: {productId, variants|variantsIds}.

        Source `_product_id` (passthrough from field_mappings) is the Ekyam
        source product_id; we resolve it to the destination Shopify product GID
        via the products collection id_map.shopify_graphql, then store the
        whole variables block on ctx.metadata["graphql_variables"] so
        GraphQLWriterStrategy uses it verbatim (multi-variable mutations).

        optionValues are built from `variations` (ekyam_standard) with a
        `_variant_attributes` (custom.variant_attributes passthrough) fallback,
        because the Scayle reader currently leaves variations as empty strings.
        Without optionValues, Shopify rejects the create as a duplicate of the
        product's auto-generated 'Default Title' variant.
        """
        if not isinstance(ctx.record, dict):
            return HookResult.skip(self._error(400, "variants record must be a dict"))

        source_product_id = ctx.record.pop("_product_id", None)
        if not source_product_id:
            return HookResult.skip(self._error(
                400,
                f"variant item_id={ctx.item_id}: missing _product_id in record; "
                f"add `\"_product_id\": \"product_id\"` to WriterConfig.field_mappings.root",
            ))

        parent_gid = MongoRepository().get_id_map(
            db_name=ctx.db_name,
            entity_name="products",
            item_id=source_product_id,
            connector_name=ctx.connector_name,
            event_type=ctx.event_type,
        )
        if not parent_gid:
            return HookResult.skip(self._error(
                404,
                f"variant item_id={ctx.item_id}: parent product "
                f"(source product_id={source_product_id}) has no shopify_graphql id_map. "
                f"Push the parent product first.",
            ))

        if ctx.operation == "delete":
            if not ctx.resolved_destination_id:
                return HookResult.skip(self._error(
                    404,
                    f"Cannot delete variant item_id={ctx.item_id}: no Shopify ID in id_map.",
                ))
            ctx.metadata["graphql_variables"] = {
                "productId": parent_gid,
                "variantsIds": [ctx.resolved_destination_id],
            }
            ctx.record = {}
            return HookResult.cont()

        variations = ctx.record.pop("_variations", None)
        variant_attrs = ctx.record.pop("_variant_attributes", None)
        # Optional priority list (max 3) selecting which option dimensions to keep;
        # Shopify caps products at 3 options. e.g. ["Color", "Size", "Pattern"].
        allowed_dimensions = (
            ctx.template.get("writer", {})
            .get("graphql", {})
            .get("option_dimensions")
        )
        option_values = self._build_option_values(
            variations, variant_attrs, fallback_id=ctx.item_id,
            allowed_dimensions=allowed_dimensions,
        )

        # Lazy option creation: before the bulk variant mutation runs, ensure the
        # parent product actually has the option dimensions our optionValues
        # reference, adding any missing ones via productOptionsCreate. This must
        # run for BOTH create and update: an update whose product lacks the
        # "Color"/"Size" options (product pushed before options existed, or option
        # drift) otherwise fails with productVariantsBulkUpdate userError
        # "Option does not exist". _ensure_product_options is idempotent — it
        # queries existing options and only creates the missing ones.
        if option_values and ctx.operation in ("create", "update"):
            ensure_err = self._ensure_product_options(ctx, parent_gid, option_values)
            if ensure_err is not None:
                return HookResult.skip(ensure_err)

        if option_values:
            ctx.record["optionValues"] = option_values

        # If _ensure_product_options stashed a default-variant id, Shopify has
        # already (via LEAVE_AS_IS) reassigned that variant to our optionValues.
        # Creating a new variant with the same optionValues would collide, so
        # switch to bulkUpdate against the existing variant id instead.
        default_variant_id = ctx.metadata.pop("shopify_default_variant_id", None)
        if default_variant_id and ctx.operation == "create":
            update_overrides = (ctx.entity_cfg.get("operations") or {}).get("update") or {}
            if update_overrides:
                ctx.entity_cfg = {**ctx.entity_cfg, **update_overrides}
            ctx.record["id"] = default_variant_id
            ctx.metadata["graphql_variables"] = {
                "productId": parent_gid,
                "variants": [ctx.record],
            }
            return HookResult.cont()

        if ctx.operation == "update":
            if not ctx.resolved_destination_id:
                return HookResult.skip(self._error(
                    404,
                    f"Cannot update variant item_id={ctx.item_id}: "
                    f"no Shopify ID in id_map. Push a create first.",
                ))
            ctx.record["id"] = ctx.resolved_destination_id

        ctx.metadata["graphql_variables"] = {
            "productId": parent_gid,
            "variants": [ctx.record],
        }
        return HookResult.cont()

    # Process-wide cache for the resolved default Shopify Location GID, keyed
    # by GraphQL endpoint URL. Locations don't churn — one Shopify-side query
    # per process is plenty. If you later want per-org pinning, add a
    # `default_location_id` to WriterConfig.writer.graphql and prefer that.
    _DEFAULT_LOCATION_GID_CACHE: Dict[str, str] = {}

    async def _shape_inventory_request(self, ctx: WriterContext) -> HookResult:
        """Build the InventorySetQuantitiesInput variables block.

        Shopify GraphQL has no inventoryCreate/Update/Delete — every write is
        an idempotent `inventorySetQuantities` call that sets absolute stock
        for an (inventoryItemId, locationId) pair. Source operations
        (create/update) are collapsed onto the same mutation.
        # from https://shopify.dev/docs/api/admin-graphql/latest/mutations/inventorySetQuantities

        Source-side passthroughs (from field_mappings.root, underscore-prefixed):
          _variant_id     → ekyam variant_id, resolved via variants id_map
                            to a ProductVariant GID
          _quantity_total → ekyam quantity.total, absolute count to set

        Location resolution (current behavior — pin to default):
          We do NOT consult an Ekyam `location_id` or a locations id_map.
          Every inventory level lands at a single default Shopify location,
          resolved in this priority order:
            1. WriterConfig.writer.graphql.default_location_id (explicit pin)
            2. First active Shopify location (queried once, cached per
               GraphQL endpoint for the process lifetime)
          TODO: once the Scayle reader emits a usable `location_id` and a
          locations writer populates `locations.custom.id_map.shopify_graphql`,
          add a third branch that prefers the per-record location.

        InventoryItem GID is fetched lazily per-push via a side-band query
        against `productVariant(id) { inventoryItem { id } }` — Shopify
        creates one InventoryItem per ProductVariant but doesn't expose its
        GID in the productVariantsBulkCreate response we currently request.

        idempotencyKey is mandatory on this mutation since API 2026-04 — we
        generate a per-request UUID. The mutation `query` in WriterConfig
        must declare both `$input` and `$idempotencyKey`.
        """
        if not isinstance(ctx.record, dict):
            return HookResult.skip(self._error(400, "inventory record must be a dict"))

        source_variant_id = ctx.record.pop("_variant_id", None)
        # _location_id is still popped (if present) so it doesn't leak into the
        # outgoing payload — the value is ignored while we're pinning to default.
        ctx.record.pop("_location_id", None)
        quantity = ctx.record.pop("_quantity_total", None)

        if not source_variant_id:
            return HookResult.skip(self._error(
                400,
                f"inventory item_id={ctx.item_id}: missing _variant_id in record; "
                f"add `\"_variant_id\": \"variant_id\"` to WriterConfig.field_mappings.root",
            ))
        if quantity is None:
            return HookResult.skip(self._error(
                400,
                f"inventory item_id={ctx.item_id}: missing _quantity_total in record; "
                f"add `\"_quantity_total\": \"quantity.total\"` to WriterConfig.field_mappings.root",
            ))

        variant_gid = MongoRepository().get_id_map(
            db_name=ctx.db_name,
            entity_name="variants",
            item_id=source_variant_id,
            connector_name=ctx.connector_name,
            event_type=ctx.event_type,
        )
        if not variant_gid:
            return HookResult.skip(self._error(
                404,
                f"inventory item_id={ctx.item_id}: parent variant "
                f"(source variant_id={source_variant_id}) has no shopify_graphql id_map. "
                f"Push the parent variant first.",
            ))

        location_gid = self._resolve_default_location_gid(ctx)
        if not location_gid:
            return HookResult.skip(self._error(
                500,
                f"inventory item_id={ctx.item_id}: could not resolve default Shopify "
                f"location. Set writer.graphql.default_location_id in WriterConfig or "
                f"ensure the shop has at least one active location.",
            ))

        try:
            qty_int = int(quantity)
        except (TypeError, ValueError):
            return HookResult.skip(self._error(
                400,
                f"inventory item_id={ctx.item_id}: _quantity_total must be int-coercible, got {quantity!r}",
            ))

        inventory_item_gid, current_available, tracked = self._resolve_inventory_item_and_level(
            ctx, variant_gid, location_gid
        )
        if not inventory_item_gid:
            return HookResult.skip(self._error(
                500,
                f"inventory item_id={ctx.item_id}: could not resolve InventoryItem GID "
                f"from ProductVariant {variant_gid}. See _resolve_inventory_item_and_level.",
            ))

        # productVariantsBulkCreate doesn't accept `tracked` in its input and
        # the Shopify-side default is inconsistent — some variants land with
        # tracked=false. An untracked InventoryItem holds the quantity correctly
        # but the Admin UI refuses to display it. Flip tracked=true on demand
        # before the set so the value becomes visible.
        # from https://shopify.dev/docs/api/admin-graphql/latest/mutations/inventoryItemUpdate
        if not tracked:
            track_err = self._ensure_inventory_tracked(ctx, inventory_item_gid)
            if track_err is not None:
                return HookResult.skip(track_err)

        # If the variant has never been activated at this location, the
        # InventoryLevel is null. `inventoryActivate` enables tracking at the
        # location but in 2026-04 it does NOT reliably persist the `available`
        # argument as the actual quantity — empirically the level lands at 0
        # regardless of what we pass. So we run activate as a side-band setup
        # call (no quantity), then fall through to `inventorySetQuantities`
        # with `changeFromQuantity=0` to set the real value. One Kafka message,
        # two Shopify calls — same pattern as variants' _ensure_product_options.
        # from https://shopify.dev/docs/api/admin-graphql/latest/mutations/inventoryActivate
        if current_available is None:
            activate_err = self._ensure_inventory_activated(
                ctx, inventory_item_gid, location_gid
            )
            if activate_err is not None:
                return HookResult.skip(activate_err)
            current_available = 0

        # Normal path: level exists (or was just activated above) — do a
        # compare-and-swap set with the current quantity as `changeFromQuantity`
        # (the field name the live 2026-04 schema requires — `compareQuantity`
        # and `ignoreCompareQuantity` are both rejected).
        ctx.metadata["graphql_variables"] = {
            "input": {
                "name": "available",
                "reason": "correction",
                "quantities": [
                    {
                        "inventoryItemId": inventory_item_gid,
                        "locationId": location_gid,
                        "quantity": qty_int,
                        "changeFromQuantity": current_available,
                    }
                ],
            },
            "idempotencyKey": str(uuid.uuid4()),
        }
        ctx.record = {}
        return HookResult.cont()

    def _resolve_default_location_gid(self, ctx: WriterContext) -> Optional[str]:
        """Return a single Shopify Location GID for all inventory writes.

        Priority:
          1. writer.graphql.default_location_id from WriterConfig — explicit pin.
          2. First active Shopify location via `locations(first: 1, query: \"status:active\")`
             — queried once per GraphQL endpoint, cached on the class for the
             process lifetime.
        # from https://shopify.dev/docs/api/admin-graphql/latest/queries/locations
        """
        template = ctx.template or {}
        explicit = (
            (template.get("writer") or {})
            .get("graphql", {})
            .get("default_location_id")
        )
        if explicit:
            return explicit

        url = self._resolve_graphql_url(ctx)
        if not url:
            logger.error("[ShopifyGraphqlHooks] Cannot resolve GraphQL URL for default-location lookup")
            return None

        cached = self._DEFAULT_LOCATION_GID_CACHE.get(url)
        if cached:
            return cached

        session = ctx.session or requests
        headers = ctx.headers or {}

        query = (
            "query firstActiveLocation { "
            "  locations(first: 1, query: \"status:active\") { "
            "    edges { node { id name } } "
            "  } "
            "}"
        )
        try:
            resp = session.post(
                url,
                json={"query": query},
                headers=headers,
                timeout=30,
            )
            body = resp.json() if resp.content else {}
        except Exception as e:
            logger.error(f"[ShopifyGraphqlHooks] default-location lookup failed: {e}")
            return None

        if not resp.ok or body.get("errors"):
            logger.error(
                f"[ShopifyGraphqlHooks] default-location lookup HTTP {resp.status_code} "
                f"body={body}"
            )
            return None

        edges = ((body.get("data") or {}).get("locations") or {}).get("edges") or []
        if not edges:
            logger.error("[ShopifyGraphqlHooks] shop has no active locations")
            return None

        node = edges[0].get("node") or {}
        gid = node.get("id")
        if not gid:
            return None

        self._DEFAULT_LOCATION_GID_CACHE[url] = gid
        logger.info(
            f"[ShopifyGraphqlHooks] cached default Shopify location for {url}: "
            f"{node.get('name')!r} → {gid}"
        )
        return gid

    def _ensure_inventory_activated(
        self,
        ctx: WriterContext,
        inventory_item_gid: str,
        location_gid: str,
    ) -> Optional[Dict[str, Any]]:
        """Side-band `inventoryActivate` to enable tracking at the location.

        Pure setup call: no `available` argument (Shopify 2026-04 doesn't
        reliably persist it — the level lands at 0 regardless). The caller
        follows up with `inventorySetQuantities` to set the real quantity.

        Returns None on success, or an error dict (suitable for HookResult.skip)
        on failure.
        # from https://shopify.dev/docs/api/admin-graphql/latest/mutations/inventoryActivate
        """
        url = self._resolve_graphql_url(ctx)
        if not url:
            return self._error(500, "Cannot resolve GraphQL URL for inventoryActivate")

        session = ctx.session or requests
        headers = ctx.headers or {}

        mutation = (
            "mutation inventoryActivate("
            "$inventoryItemId: ID!, $locationId: ID!, $idempotencyKey: String!"
            ") { "
            "  inventoryActivate("
            "    inventoryItemId: $inventoryItemId, "
            "    locationId: $locationId"
            "  ) @idempotent(key: $idempotencyKey) { "
            "    inventoryLevel { id } "
            "    userErrors { field message } "
            "  } "
            "}"
        )
        variables = {
            "inventoryItemId": inventory_item_gid,
            "locationId": location_gid,
            "idempotencyKey": str(uuid.uuid4()),
        }
        try:
            resp = session.post(
                url,
                json={"query": mutation, "variables": variables},
                headers=headers,
                timeout=30,
            )
            body = resp.json() if resp.content else {}
        except Exception as e:
            return self._error(500, f"inventoryActivate failed: {e}")

        if not resp.ok:
            return self._error(resp.status_code, f"inventoryActivate HTTP {resp.status_code}", body)
        if body.get("errors"):
            return self._error(500, "GraphQL errors on inventoryActivate", body["errors"])

        user_errors = (
            ((body.get("data") or {}).get("inventoryActivate") or {}).get("userErrors") or []
        )
        if user_errors:
            return self._error(400, "inventoryActivate userErrors", user_errors)

        logger.info(
            f"[ShopifyGraphqlHooks] Activated InventoryItem {inventory_item_gid} "
            f"at Location {location_gid}"
        )
        return None

    def _resolve_inventory_item_and_level(
        self,
        ctx: WriterContext,
        variant_gid: str,
        location_gid: str,
    ) -> Tuple[Optional[str], Optional[int], bool]:
        """Side-band query: ProductVariant → (InventoryItem GID, current available qty, tracked).

        One round-trip resolves three facts we need before writing inventory:

        1. The InventoryItem GID — Shopify creates one per ProductVariant
           automatically, but does not include it in the productVariantsBulkCreate
           response we currently request.
        2. The current `available` quantity at the target location — required as
           `changeFromQuantity` on InventorySetQuantitiesInput. When the
           InventoryLevel for this (item, location) pair does not yet exist,
           the second value is None and the caller should call
           inventoryActivate first.
        3. Whether the InventoryItem is tracked — Shopify's Admin UI hides
           quantities for untracked items even when a level holds them.
           `productVariantsBulkCreate` doesn't accept this flag, so we flip it
           on demand via inventoryItemUpdate.

        # from https://shopify.dev/docs/api/admin-graphql/latest/queries/productVariant
        # from https://shopify.dev/docs/api/admin-graphql/latest/objects/InventoryItem
        # from https://shopify.dev/docs/api/admin-graphql/latest/objects/InventoryLevel
        """
        url = self._resolve_graphql_url(ctx)
        if not url:
            logger.error("[ShopifyGraphqlHooks] Cannot resolve GraphQL URL for inventory item lookup")
            return None, None, True

        session = ctx.session or requests
        headers = ctx.headers or {}

        query = (
            "query getInventoryItemAndLevel($id: ID!, $locationId: ID!) { "
            "  productVariant(id: $id) { "
            "    id "
            "    inventoryItem { "
            "      id "
            "      tracked "
            "      inventoryLevel(locationId: $locationId) { "
            "        id "
            "        quantities(names: [\"available\"]) { name quantity } "
            "      } "
            "    } "
            "  } "
            "}"
        )
        try:
            resp = session.post(
                url,
                json={"query": query, "variables": {"id": variant_gid, "locationId": location_gid}},
                headers=headers,
                timeout=30,
            )
            body = resp.json() if resp.content else {}
        except Exception as e:
            logger.error(f"[ShopifyGraphqlHooks] inventory item lookup failed: {e}")
            return None, None, True

        if not resp.ok or body.get("errors"):
            logger.error(
                f"[ShopifyGraphqlHooks] inventory item lookup HTTP {resp.status_code} "
                f"body={body}"
            )
            return None, None, True

        variant_block = (body.get("data") or {}).get("productVariant") or {}
        inventory_item = variant_block.get("inventoryItem") or {}
        item_gid = inventory_item.get("id")
        if not item_gid:
            return None, None, True

        tracked = bool(inventory_item.get("tracked"))

        level = inventory_item.get("inventoryLevel")
        if not level:
            return item_gid, None, tracked

        quantities = level.get("quantities") or []
        for q in quantities:
            if q.get("name") == "available":
                qty = q.get("quantity")
                if isinstance(qty, int):
                    return item_gid, qty, tracked
        # Level exists but no `available` quantity entry — treat as 0.
        return item_gid, 0, tracked

    def _ensure_inventory_tracked(
        self,
        ctx: WriterContext,
        inventory_item_gid: str,
    ) -> Optional[Dict[str, Any]]:
        """Side-band `inventoryItemUpdate` to flip tracked=true.

        productVariantsBulkCreate doesn't accept `tracked` in its input and the
        Shopify-side default is inconsistent (sometimes false). Calling this on
        an already-tracked item is a safe no-op.

        Returns None on success, or an error dict on failure.
        # from https://shopify.dev/docs/api/admin-graphql/latest/mutations/inventoryItemUpdate
        """
        url = self._resolve_graphql_url(ctx)
        if not url:
            return self._error(500, "Cannot resolve GraphQL URL for inventoryItemUpdate")

        session = ctx.session or requests
        headers = ctx.headers or {}

        mutation = (
            "mutation inventoryItemUpdate($id: ID!, $input: InventoryItemInput!) { "
            "  inventoryItemUpdate(id: $id, input: $input) { "
            "    inventoryItem { id tracked } "
            "    userErrors { field message } "
            "  } "
            "}"
        )
        variables = {
            "id": inventory_item_gid,
            "input": {"tracked": True},
        }
        try:
            resp = session.post(
                url,
                json={"query": mutation, "variables": variables},
                headers=headers,
                timeout=30,
            )
            body = resp.json() if resp.content else {}
        except Exception as e:
            return self._error(500, f"inventoryItemUpdate failed: {e}")

        if not resp.ok:
            return self._error(resp.status_code, f"inventoryItemUpdate HTTP {resp.status_code}", body)
        if body.get("errors"):
            return self._error(500, "GraphQL errors on inventoryItemUpdate", body["errors"])

        user_errors = (
            ((body.get("data") or {}).get("inventoryItemUpdate") or {}).get("userErrors") or []
        )
        if user_errors:
            return self._error(400, "inventoryItemUpdate userErrors", user_errors)

        logger.info(
            f"[ShopifyGraphqlHooks] Set tracked=true on InventoryItem {inventory_item_gid}"
        )
        return None

    # Synthetic option appended to every variant's optionValues so that
    # otherwise-identical source variants stay unique on Shopify. Name must
    # match between optionValues (variant side) and productOptionsCreate
    # (lazy creation in _ensure_product_options) — Shopify rejects any mismatch.
    _FALLBACK_OPTION_NAME = "Variant"

    # Shopify rejects products with more than 3 options (OPTIONS_OVER_LIMIT).
    _MAX_OPTIONS = 3

    @staticmethod
    def _resolve_graphql_url(ctx: WriterContext) -> Optional[str]:
        """Mirror GraphQLWriterStrategy._resolve_graphql_url so the hook can
        make side-band calls (option queries, productOptionsCreate) without
        importing the strategy. Priority: api.graphql_url, then host + endpoint.
        """
        template = ctx.template or {}
        explicit = (template.get("api") or {}).get("graphql_url")
        if explicit:
            return explicit
        host = (ctx.auth_context or {}).get("host")
        if not host:
            return None
        endpoint = (
            (template.get("writer") or {})
            .get("graphql", {})
            .get("endpoint", "/graphql")
        )
        return f"{host}{endpoint}"

    def _ensure_product_options(
        self,
        ctx: WriterContext,
        product_gid: str,
        option_values: List[Dict[str, str]],
    ) -> Optional[Dict[str, Any]]:
        """Query the parent product's existing options; add missing dimensions
        via productOptionsCreate so the variant about to be pushed can attach
        matching optionValues.

        Returns None on success (proceed with bulk-create), or an error dict
        (suitable for HookResult.skip) when the option-creation step fails.

        Two GraphQL calls:
          1) query product(id) { options { name } } — what dimensions exist
          2) (conditional) productOptionsCreate(productId, options) — add the rest
        # from https://shopify.dev/docs/api/admin-graphql/latest/mutations/productOptionsCreate
        """
        needed = {ov["optionName"] for ov in option_values}
        if not needed:
            return None

        url = self._resolve_graphql_url(ctx)
        if not url:
            return self._error(500, "Cannot resolve GraphQL URL for option ensure step")

        session = ctx.session or requests
        headers = ctx.headers or {}

        # 1. Query existing options AND existing variants. We need the variants
        #    list because productOptionsCreate with the default variantStrategy
        #    (LEAVE_AS_IS) keeps existing variants valid by updating their
        #    selectedOptions to use the FIRST value of each newly added option.
        #    So if a product has only Shopify's auto-generated "Default Title"
        #    variant and we add a "Size" option with values [M, L], that lone
        #    variant becomes Size=M. A later productVariantsBulkCreate for
        #    Size=M then collides ("variant already exists"). We capture that
        #    default variant's id so the caller can switch to bulkUpdate for
        #    that one variant instead of bulkCreate.
        #    See: https://shopify.dev/docs/api/admin-graphql/latest/mutations/productOptionsCreate
        query = (
            "query getProductOptionsAndVariants($id: ID!) { "
            "  product(id: $id) { "
            "    id "
            "    options { id name } "
            "    variants(first: 250) { edges { node { id } } } "
            "  } "
            "}"
        )
        try:
            resp = session.post(
                url,
                json={"query": query, "variables": {"id": product_gid}},
                headers=headers,
                timeout=30,
            )
            body = resp.json() if resp.content else {}
        except Exception as e:
            return self._error(500, f"Failed to query product options: {e}")

        if not resp.ok:
            return self._error(resp.status_code, f"product options query HTTP {resp.status_code}", body)
        if body.get("errors"):
            return self._error(500, "GraphQL errors querying product options", body["errors"])

        product_block = (body.get("data") or {}).get("product") or {}
        existing_names = {o.get("name") for o in (product_block.get("options") or []) if o.get("name")}
        missing = [name for name in needed if name not in existing_names]

        # If the product currently has exactly one variant AND we're about to
        # add option dimensions, that lone variant will be reassigned by Shopify
        # to the first value of each new option (LEAVE_AS_IS behavior). Stash
        # its id so _shape_variant_request switches to bulkUpdate for it
        # instead of bulkCreate (which would collide).
        existing_variant_ids = [
            edge["node"]["id"]
            for edge in ((product_block.get("variants") or {}).get("edges") or [])
            if (edge.get("node") or {}).get("id")
        ]
        if missing and len(existing_variant_ids) == 1:
            ctx.metadata["shopify_default_variant_id"] = existing_variant_ids[0]

        if not missing:
            return None

        # 2. Create missing options. For each missing dimension, supply the
        # value the current variant will use so the option starts populated.
        options_payload = []
        for name in missing:
            values = [
                {"name": ov["name"]}
                for ov in option_values
                if ov["optionName"] == name
            ]
            options_payload.append({"name": name, "values": values})

        mutation = (
            "mutation createProductOptions($productId: ID!, $options: [OptionCreateInput!]!) { "
            "  productOptionsCreate(productId: $productId, options: $options) { "
            "    product { id options { id name } } "
            "    userErrors { field message code } "
            "  } "
            "}"
        )
        try:
            resp = session.post(
                url,
                json={"query": mutation, "variables": {"productId": product_gid, "options": options_payload}},
                headers=headers,
                timeout=30,
            )
            body = resp.json() if resp.content else {}
        except Exception as e:
            return self._error(500, f"Failed to call productOptionsCreate: {e}")

        if not resp.ok:
            return self._error(resp.status_code, f"productOptionsCreate HTTP {resp.status_code}", body)
        if body.get("errors"):
            return self._error(500, "GraphQL errors on productOptionsCreate", body["errors"])

        user_errors = (
            ((body.get("data") or {}).get("productOptionsCreate") or {}).get("userErrors") or []
        )
        if user_errors:
            return self._error(400, "productOptionsCreate userErrors", user_errors)

        logger.info(
            f"[ShopifyGraphqlHooks] Lazy productOptionsCreate on {product_gid}: "
            f"added {[o['name'] for o in options_payload]}"
        )
        return None

    @staticmethod
    def _build_option_values(
        variations: Any,
        variant_attrs: Any,
        fallback_id: Optional[str] = None,
        allowed_dimensions: Optional[List[str]] = None,
    ) -> List[Dict[str, str]]:
        """Build Shopify VariantOptionValueInput list from source options.

        Primary source: ekyam_standard.variations — `[{color: "red", material: "silk"}]`.
        Secondary source: custom.variant_attributes — `[{name: "size", value: {en_US: "M"}}]`
        (Scayle-shape; the standardization step doesn't yet flatten these into variations).
        Tiebreaker: `fallback_id` is appended as `{optionName: "Variant",
        name: <variant_id>}`. variant_attrs alone often collides across variants
        (e.g. multiple SKUs sharing size="M" while color lives only in the SKU);
        appending variant_id guarantees Shopify never rejects a create as a
        duplicate. The parent product MUST declare a matching `Variant` option
        (see _derive_product_options) or Shopify rejects with "Option doesn't exist".
        Empty values are filtered out — Shopify rejects empty optionValue names.

        `allowed_dimensions` (WriterConfig writer.graphql.option_dimensions) is an
        optional priority list — e.g. ["Color", "Size", "Pattern"] — selecting which
        option dimensions to keep and in what order. Shopify caps products at
        `_MAX_OPTIONS` (3); without this list a source with more dimensions would be
        rejected with OPTIONS_OVER_LIMIT. The synthetic "Variant" fallback is only
        appended when no list is set (legacy) or when "Variant" appears in the list.
        The result is always truncated to `_MAX_OPTIONS`.
        """
        out: List[Dict[str, str]] = []
        seen = set()

        # Case-insensitive lookup for the configured dimension priority list.
        allowed_lower = (
            {d.lower(): i for i, d in enumerate(allowed_dimensions)}
            if allowed_dimensions
            else None
        )

        def _add(name: str, value: Any) -> None:
            if not name or not value or not isinstance(value, str):
                return
            key = (name.lower(), value.lower())
            if key in seen:
                return
            seen.add(key)
            out.append({"optionName": name.capitalize(), "name": value})

        if isinstance(variations, dict):
            variations = [variations]
        if isinstance(variations, list):
            for v in variations:
                if isinstance(v, dict):
                    for opt_name, opt_value in v.items():
                        _add(opt_name, opt_value)

        if not out and isinstance(variant_attrs, list):
            for attr in variant_attrs:
                if not isinstance(attr, dict):
                    continue
                name = attr.get("name")
                value = attr.get("value")
                if isinstance(value, dict):
                    # localizedString: pick en_US if present, else first value
                    value = value.get("en_US") or next(iter(value.values()), None)
                _add(name, value)

        # Append the variant_id uniqueness tag only when it's wanted: no config
        # list (legacy behavior) or it's explicitly listed.
        fallback_name = ShopifyGraphqlHooks._FALLBACK_OPTION_NAME
        if fallback_id and (
            allowed_lower is None or fallback_name.lower() in allowed_lower
        ):
            _add(fallback_name, str(fallback_id))

        # Filter to the configured dimensions and order by their priority.
        if allowed_lower is not None:
            out = [ov for ov in out if ov["optionName"].lower() in allowed_lower]
            out.sort(key=lambda ov: allowed_lower[ov["optionName"].lower()])

        # Hard cap — Shopify rejects products with more than _MAX_OPTIONS options.
        if len(out) > ShopifyGraphqlHooks._MAX_OPTIONS:
            dropped = [ov["optionName"] for ov in out[ShopifyGraphqlHooks._MAX_OPTIONS:]]
            logger.warning(
                "[ShopifyGraphqlHooks] %d option dimensions exceed Shopify's limit of %d; "
                "keeping %s, dropping %s. Set writer.graphql.option_dimensions in WriterConfig "
                "to control which are kept.",
                len(out),
                ShopifyGraphqlHooks._MAX_OPTIONS,
                [ov["optionName"] for ov in out[: ShopifyGraphqlHooks._MAX_OPTIONS]],
                dropped,
            )
            out = out[: ShopifyGraphqlHooks._MAX_OPTIONS]
        return out

    async def after_success(
        self,
        ctx: WriterContext,
        response_json: Dict[str, Any],
        status_code: int,
    ) -> None:
        """Walk Shopify's nested response (data.<mutation>.<path>) for the
        destination ID, log userErrors, and persist source→dest id_map on create.
        """
        if status_code not in (200, 201):
            return
        if not isinstance(response_json, dict):
            return

        mutation_name = (ctx.entity_cfg or {}).get("mutation")
        if not mutation_name:
            return

        op_payload = (response_json.get("data") or {}).get(mutation_name) or {}

        # Shopify returns HTTP 200 even on mutation failure — surface userErrors.
        user_errors = op_payload.get("userErrors") or []
        if user_errors:
            logger.error(
                f"[ShopifyGraphqlHooks] {ctx.entity} {ctx.operation} userErrors "
                f"| item_id={ctx.item_id} | errors={user_errors}"
            )
            return

        # Inventory is an idempotent set-quantity call; there is no destination
        # ID to persist (inventoryAdjustmentGroup has no useful id). userErrors
        # check above is the only meaningful post-success step.
        if ctx.entity == "inventory":
            return

        if ctx.operation != "create" or not ctx.item_id:
            return

        response_id_path = (ctx.entity_cfg or {}).get("response_id_path", "product.id")
        # Bulk variant create returns productVariants: [ProductVariant!] —
        # the response_id_path uses [0] to address the first (and only)
        # element we pushed in this request.
        dest_id = self._dig_list_path(op_payload, response_id_path)
        if not dest_id:
            logger.warning(
                f"[ShopifyGraphqlHooks] No destination ID at "
                f"data.{mutation_name}.{response_id_path} for {ctx.entity} "
                f"item_id={ctx.item_id}. Response keys: {list(op_payload.keys())}"
            )
            return

        try:
            MongoRepository().create_id_map(
                db_name=ctx.db_name,
                entity_name=ctx.entity,
                source_entity_id=ctx.item_id,
                zoho_item_id=dest_id,  # field name is historical, used for all connectors
                connector_name=ctx.connector_name,
            )
            logger.info(
                f"[ShopifyGraphqlHooks] id_map saved: {ctx.entity} "
                f"item_id={ctx.item_id} → {dest_id}"
            )
        except Exception as e:
            logger.error(
                f"[ShopifyGraphqlHooks] failed to persist id_map for "
                f"{ctx.entity} item_id={ctx.item_id}: {e}"
            )

    @staticmethod
    def _dig(data: Any, dot_path: str) -> Any:
        """Walk a dot-separated path on a nested dict. Returns None if missing."""
        if not dot_path or data is None:
            return None
        current = data
        for key in dot_path.split("."):
            if not isinstance(current, dict):
                return None
            current = current.get(key)
            if current is None:
                return None
        return current

    @staticmethod
    def _dig_list_path(data: Any, dot_path: str) -> Any:
        """Like _dig but also handles `[N]` segments (e.g. `productVariants[0].id`)."""
        if not dot_path or data is None:
            return None
        import re
        current = data
        for raw in dot_path.split("."):
            m = re.match(r"^([^\[]+)(\[(\d+)\])?$", raw)
            if not m:
                return None
            key, _, idx = m.groups()
            if not isinstance(current, dict):
                return None
            current = current.get(key)
            if current is None:
                return None
            if idx is not None:
                if not isinstance(current, list) or int(idx) >= len(current):
                    return None
                current = current[int(idx)]
        return current

    async def on_error(
        self,
        ctx: WriterContext,
        status_code: int,
        response_json: Dict[str, Any],
    ) -> None:
        logger.error(
            f"[ShopifyGraphqlHooks] {ctx.entity} push failed "
            f"| status={status_code} | item_id={ctx.item_id} | response={response_json}"
        )
