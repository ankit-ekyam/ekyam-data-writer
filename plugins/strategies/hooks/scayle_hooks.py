"""
SCAYLE Admin API connector hooks.

Generic, template-driven implementation — no entity-specific hardcoding in code.
All endpoints, ID fields, response wrappers, and payload shapes are read from
the WriterConfig template so new entities (variants, stock, customers, warehouses)
can be added by seeding templates alone.

Template contract (per-entity under `writer.rest.entities.<entity>`):
  - `external_id_field`: which field name holds the source ID (default: "id")
  - `id_fields`: list of ID field names for URL placeholder interpolation
  - `operations.<op>.endpoint` + `operations.<op>.method`: per-operation routing
  - `response_id_path`: dot-path inside API response where the created ID lives
      (e.g. "id" for flat responses, "entity.id" if wrapped)
  - `response_id_candidates`: fallback list of wrapper keys to probe for id
      (e.g. ["id", "entity.id", "data.id"])
  - `parent_lookups`: list of parent-entity references to resolve from id_map
      and inject into the record before URL/payload build.
      Each entry: { parent_entity, source_id_field, inject_as,
                    required (default true),
                    retries (default 0), retry_delay_secs (default 5) }
"""

import asyncio
import logging
from typing import Any, Dict, List, Optional, Tuple

from models.mongo_repository import MongoRepository
from plugins.strategies.context import HookResult, WriterContext
from plugins.strategies.hooks.base import IConnectorHooks

logger = logging.getLogger(__name__)


# Sensible defaults — overridable per-entity via template.writer.rest.entities.<entity>.id_fields
_DEFAULT_ID_FIELDS = {
    "products": ["product_id", "id"],
    "variants": ["variant_id", "product_id", "id"],
    "inventory": ["stock_id", "variant_id", "id"],
    "customers": ["customer_id", "id"],
    "locations": ["warehouse_id", "id"],
    "orders": ["order_id", "id"],
}

# Default candidate paths for extracting the created entity's ID from a SCAYLE response.
# SCAYLE typically returns the resource flat (e.g. {"id": 123, ...}) but we probe several
# common shapes to stay resilient across endpoint variations.
_DEFAULT_RESPONSE_ID_CANDIDATES = ["id", "entity.id", "data.id"]


class ScayleHooks(IConnectorHooks):
    """Template-driven SCAYLE connector hooks."""

    # ──────────────────────────────────────────────────
    # ID field resolution (for URL placeholder interpolation)
    # ──────────────────────────────────────────────────

    def _get_id_fields(self, entity: str) -> List[str]:
        return _DEFAULT_ID_FIELDS.get(entity, ["id"])

    def _resolve_entity_cfg(self, ctx: WriterContext) -> Dict[str, Any]:
        """Resolve per-entity config from ctx.entity_cfg.

        The incoming rest_strategy sets ctx.entity_cfg to the FULL template
        (not the per-entity sub-dict). This helper navigates to the correct
        level: writer.rest.entities.<entity>.
        """
        raw = ctx.entity_cfg or {}
        return (
            raw.get("writer", {}).get("rest", {}).get("entities", {}).get(ctx.entity)
            or raw.get("rest", {}).get("entities", {}).get(ctx.entity)
            or raw
        )

    # ──────────────────────────────────────────────────
    # Centralized ID extraction: opt-out so after_success can handle
    # SCAYLE's flat-or-wrapped response shapes flexibly.
    # ──────────────────────────────────────────────────

    def get_response_id_map(self) -> Dict[str, tuple]:
        """Return empty dict so the strategy skips centralized extraction.

        SCAYLE returns resources in varied shapes (flat `{"id": ...}` on some
        endpoints, wrapped `{"entity": {"id": ...}}` on others). We handle
        extraction ourselves in `after_success()` using template-configured
        candidate paths.
        """
        return {}

    # ──────────────────────────────────────────────────
    # Hook: build_url — resolve per-entity operations
    # ──────────────────────────────────────────────────

    def build_url(self, ctx: WriterContext) -> Tuple[str, str]:
        """Build request URL using per-entity operations from template.

        The incoming rest_strategy sets ctx.entity_cfg to the FULL template.
        This override uses _resolve_entity_cfg() to navigate to the correct
        writer.rest.entities.<entity> level before looking up operations.

        Placeholder resolution order for {key} in endpoint:
            1. ctx.record[key]              — from transformed data
            2. ctx.metadata[key]            — from underscore-stripped fields
            3. ctx.resolved_destination_id  — for ID fields (update/delete)
            4. entity_cfg.url_defaults[key] — static fallback from template

        This lets URLs use dynamic values from source data (e.g. countryCode
        from customer's preferences) with fallback to template defaults,
        WITHOUT leaking URL-only fields into the API payload.
        """
        entity_cfg = self._resolve_entity_cfg(ctx)
        operation = ctx.operation

        operations = entity_cfg.get("operations", {})
        op_cfg = operations.get(operation, {})
        endpoint = op_cfg.get("endpoint") or entity_cfg.get("endpoint", "")
        method = (op_cfg.get("method") or entity_cfg.get("method", "POST")).upper()

        try:
            if "{" in endpoint:
                import re
                id_fields = self._get_id_fields(ctx.entity)
                url_defaults = entity_cfg.get("url_defaults", {})

                for match in re.finditer(r"\{(\w+)\}", endpoint):
                    key = match.group(1)
                    value = None

                    # 1. From record (transformed data)
                    if ctx.record:
                        value = ctx.record.get(key)

                    # 2. From metadata (underscore-stripped fields — NOT in payload)
                    if value is None and ctx.metadata:
                        value = ctx.metadata.get(key)

                    # 3. From resolved destination ID (for update/delete)
                    if value is None and key in id_fields and ctx.resolved_destination_id:
                        value = ctx.resolved_destination_id

                    # 4. From template url_defaults (static fallback)
                    if value is None:
                        value = url_defaults.get(key)

                    if value is not None and value != "":
                        endpoint = endpoint.replace(f"{{{key}}}", str(value))
        except Exception as e:
            logger.error(
                f"[ScayleHooks] build_url interpolation failed for "
                f"{ctx.entity}/{operation}: {e}"
            )

        url = f"{ctx.base_url}/{endpoint.lstrip('/')}"
        return url, method

    # ──────────────────────────────────────────────────
    # Hook: pre_process — strip writer-only metadata fields
    # ──────────────────────────────────────────────────

    async def pre_process(self, ctx: WriterContext) -> HookResult:
        """Three-phase pre-processing:

        1. Move underscore-prefixed fields from record → metadata
           (e.g. _product_id → metadata["product_id"] for parent_lookups)

        2. Apply template-driven default_values for fields missing from source.
           This lets the Writer inject destination-specific defaults (like
           merchantReferenceKeys: ["default"]) WITHOUT requiring the Reader
           to add destination-specific enrichment fields.

        3. Auto-build SCAYLE localizedString attributes from preserved
           Ekyam Standard fields (e.g. _brand_name → attributes[{brand}]).
           This converts canonical Ekyam fields into SCAYLE's attribute
           format so the Reader stays source-only, destination-agnostic.

        Template contract:
            writer.rest.entities.<entity>.default_values: {
                "field.path": <any_value>       # injected if missing
            }
            writer.rest.entities.<entity>.auto_attributes: [
                { "name": "brand", "type": "localizedString",
                  "source_meta_key": "brand_name" },
                { "name": "countryPermission", "type": "localizedStringList",
                  "default_value": [{"en_US": "DE"}] }
            ]
        """
        if not isinstance(ctx.record, dict):
            return HookResult.cont()

        entity_cfg = self._resolve_entity_cfg(ctx)

        # ── Phase 0: SCAYLE type safety ──
        # SCAYLE requires referenceKey as string. Source data (Shopify) may
        # send product_id as integer. Cast here so we don't modify the shared
        # ConvertToDestinationStandard transformer.
        if "referenceKey" in ctx.record and not isinstance(ctx.record["referenceKey"], str):
            ctx.record["referenceKey"] = str(ctx.record["referenceKey"])
        master = ctx.record.get("master")
        if isinstance(master, dict) and "referenceKey" in master:
            if not isinstance(master["referenceKey"], str):
                master["referenceKey"] = str(master["referenceKey"])

        # ── Phase 1: underscore fields → metadata ──
        meta_keys = [k for k in list(ctx.record.keys()) if k.startswith("_")]
        for k in meta_keys:
            ctx.metadata[k.lstrip("_")] = ctx.record.pop(k)

        # ── Phase 2: template-driven default_values ──
        # Inject defaults for fields the canonical Ekyam Standard doesn't
        # carry but the destination requires (e.g. merchantReferenceKeys).
        default_values = entity_cfg.get("default_values")
        if isinstance(default_values, dict):
            for dot_path, default_val in default_values.items():
                if self._dig(ctx.record, dot_path) is None:
                    self._set_nested(ctx.record, dot_path, default_val)
                    logger.debug(
                        f"[ScayleHooks] Injected default: {dot_path} = {default_val}"
                    )

        # ── Phase 3: auto-build SCAYLE attributes from Ekyam fields ──
        # Converts canonical fields (brand.name, etc.) preserved via
        # underscore-prefix template mappings into SCAYLE's localizedString
        # attribute array — no Reader-side enrichment needed.
        existing = ctx.record.get("attributes", [])
        try:
            auto_attrs = entity_cfg.get("auto_attributes")
            if isinstance(auto_attrs, list) and auto_attrs:
                existing = existing if isinstance(existing, list) else []
                existing_names = {a.get("name") for a in existing if isinstance(a, dict)}

                for attr_cfg in auto_attrs:
                    if not isinstance(attr_cfg, dict):
                        continue
                    attr_name = attr_cfg.get("name")
                    if not attr_name or attr_name in existing_names:
                        continue

                    attr_type = attr_cfg.get("type", "localizedString")
                    locale = attr_cfg.get("locale", "en_US")

                    # Value source priority:
                    # 1a. From metadata — try multiple keys for cross-connector
                    #     compatibility (Shopify uses option1, Zoho uses color, etc.)
                    value = None
                    source_keys = attr_cfg.get("source_meta_keys")
                    if isinstance(source_keys, list):
                        for sk in source_keys:
                            v = ctx.metadata.get(sk)
                            if v is not None and v != "":
                                value = v
                                break

                    # 1b. Single key (backwards compat)
                    if value is None:
                        source_key = attr_cfg.get("source_meta_key")
                        value = ctx.metadata.get(source_key) if source_key else None

                    # 2. From record directly
                    if value is None:
                        source_field = attr_cfg.get("source_field")
                        value = self._dig(ctx.record, source_field) if source_field else None

                    # 3. Static default
                    if value is None:
                        value = attr_cfg.get("default_value")

                    if value is None:
                        continue

                    # Build the SCAYLE attribute entry
                    if attr_type == "localizedString":
                        if isinstance(value, str):
                            attr_value = {locale: value}
                        elif isinstance(value, dict):
                            attr_value = value
                        else:
                            continue
                    elif attr_type == "localizedStringList":
                        if isinstance(value, list):
                            attr_value = value if all(isinstance(v, dict) for v in value) else [{locale: str(v)} for v in value]
                        else:
                            continue
                    else:
                        continue

                    existing.append({
                        "name": attr_name,
                        "type": attr_type,
                        "value": attr_value,
                    })
                    logger.debug(f"[ScayleHooks] Auto-attribute: {attr_name} = {attr_value}")
        except Exception as e:
            logger.error(f"[ScayleHooks] Phase 3 auto_attributes failed: {e}")

        if existing:
            ctx.record["attributes"] = existing

        return HookResult.cont()

    @staticmethod
    def _set_nested(data: dict, dot_path: str, value) -> None:
        """Set a value at a dot-separated path, creating intermediate dicts."""
        if not dot_path or not isinstance(data, dict):
            return
        keys = dot_path.split(".")
        curr = data
        for key in keys[:-1]:
            if key not in curr or not isinstance(curr[key], dict):
                curr[key] = {}
            curr = curr[key]
        curr[keys[-1]] = value

    async def before_request(self, ctx: WriterContext) -> HookResult:
        """Template-driven preparation:
        1. Stash per-entity id_fields override (used by URL interpolation).
        2. Resolve parent-entity references via Mongo id_map and inject into
           the record so URL placeholders + payload fields can use them.

        Template contract for parent lookups:
            "parent_lookups": [
                {
                    "parent_entity": "products",
                    "source_id_field": "product_id",
                    "inject_as": "productId"
                }
            ]

        For each entry, the hook reads source_id_field from `ctx.record` first,
        then `ctx.metadata` (where pre_process stashes underscore-prefixed
        transformer outputs). It then resolves the parent's destination ID via
        MongoRepository.get_id_map and writes it to `ctx.record[inject_as]`.
        URL placeholders like `/products/{productId}/variants` then interpolate
        automatically.

        If a parent lookup fails (parent not yet synced or source_id missing),
        the hook short-circuits with an error result so the writer doesn't push
        an orphan. The reason is logged so failures are visible.
        """
        entity_cfg = self._resolve_entity_cfg(ctx)

        # 1. id_fields override
        template_id_fields = entity_cfg.get("id_fields")
        if template_id_fields and isinstance(template_id_fields, list):
            ctx.metadata["id_fields_override"] = template_id_fields

        # 2. Generic parent-entity reference resolution
        parent_lookups = entity_cfg.get("parent_lookups") or []
        if not isinstance(parent_lookups, list):
            return HookResult.cont()

        for lookup in parent_lookups:
            parent_entity = lookup.get("parent_entity")
            source_field = lookup.get("source_id_field")
            inject_as = lookup.get("inject_as")
            required = lookup.get("required", True)

            if not (parent_entity and source_field and inject_as):
                logger.warning(
                    f"[ScayleHooks] Skipping malformed parent_lookup: {lookup}"
                )
                continue

            source_id = ctx.record.get(source_field)
            if source_id is None:
                source_id = ctx.metadata.get(source_field)

            if not source_id:
                msg = (
                    f"Parent lookup failed for {ctx.entity}: source field "
                    f"'{source_field}' missing from record AND metadata. "
                    f"Producer must emit '_{source_field}' in transformer output, "
                    f"OR template must map it via field_mappings.<entity>.root."
                )
                if required:
                    logger.warning(f"[ScayleHooks] {msg}")
                    return HookResult.skip(self._error(400, msg))
                logger.info(f"[ScayleHooks] (optional) {msg}")
                continue

            # Retry-with-backoff for race conditions: parent's Kafka message may
            # still be processing when the child arrives. Production-tuned default
            # is 0 retries (immediate fail) but variants/inventory templates can
            # opt into 5-attempt backoff to absorb typical message-ordering jitter.
            retries = max(0, int(lookup.get("retries", 0)))
            retry_delay = max(0.5, float(lookup.get("retry_delay_secs", 5)))
            parent_dest_id = None
            for attempt in range(retries + 1):
                try:
                    parent_dest_id = MongoRepository().get_id_map(
                        db_name=ctx.db_name,
                        entity_name=parent_entity,
                        item_id=str(source_id),
                        connector_name=ctx.connector_name,
                        event_type=ctx.event_type,
                    )
                except Exception as e:
                    logger.error(
                        f"[ScayleHooks] id_map lookup failed for "
                        f"{parent_entity}/{source_id}: {e}"
                    )
                    parent_dest_id = None
                if parent_dest_id:
                    break
                if attempt < retries:
                    logger.info(
                        f"[ScayleHooks] Parent {parent_entity} not yet synced for "
                        f"{source_field}={source_id} — attempt {attempt + 1}/{retries + 1}, "
                        f"retrying in {retry_delay}s..."
                    )
                    await asyncio.sleep(retry_delay)

            if not parent_dest_id:
                msg = (
                    f"Parent {parent_entity} not synced to SCAYLE yet "
                    f"(source {source_field}={source_id}). Push the parent first, "
                    f"or ensure id_map persistence succeeded for the parent."
                )
                if required:
                    logger.warning(f"[ScayleHooks] {msg}")
                    return HookResult.skip(self._error(404, msg))
                logger.info(f"[ScayleHooks] (optional) {msg}")
                continue

            ctx.record[inject_as] = parent_dest_id
            logger.info(
                f"[ScayleHooks] Parent lookup: {parent_entity} "
                f"source={source_id} → scayle={parent_dest_id}, "
                f"injected into record as '{inject_as}'"
            )

        # Per-item parent lookups: resolve parent IDs for each item in a list.
        # Template contract:
        #   "item_parent_lookups": [
        #     { "items_key": "items", "parent_entity": "products",
        #       "source_id_field": "product.referenceKey", "inject_as": "product.id" }
        #   ]
        item_lookups = entity_cfg.get("item_parent_lookups") or []
        for lookup in item_lookups:
            items_key = lookup.get("items_key", "items")
            parent_entity = lookup.get("parent_entity")
            source_field = lookup.get("source_id_field")
            inject_as = lookup.get("inject_as")
            required = lookup.get("required", False)

            if not (parent_entity and source_field and inject_as):
                continue

            items = ctx.record.get(items_key) or []
            for item in items:
                if not isinstance(item, dict):
                    continue
                source_id = self._dig(item, source_field)
                if not source_id:
                    continue
                try:
                    dest_id = MongoRepository().get_id_map(
                        db_name=ctx.db_name,
                        entity_name=parent_entity,
                        item_id=str(source_id),
                        connector_name=ctx.connector_name,
                        event_type=ctx.event_type,
                    )
                except Exception as e:
                    logger.error(f"[ScayleHooks] item_parent_lookup failed for {parent_entity}/{source_id}: {e}")
                    dest_id = None

                if dest_id:
                    self._set_nested(item, inject_as, dest_id)
                    logger.info(f"[ScayleHooks] Item parent lookup: {parent_entity} source={source_id} → scayle={dest_id}, injected as '{inject_as}'")
                elif required:
                    msg = f"Item parent {parent_entity} not synced for source {source_field}={source_id}"
                    logger.warning(f"[ScayleHooks] {msg}")
                    return HookResult.skip(self._error(404, msg))

        return HookResult.cont()

    # ──────────────────────────────────────────────────
    # Hook: after_success — flexible ID extraction + id_map persistence
    # ──────────────────────────────────────────────────

    async def after_success(
        self,
        ctx: WriterContext,
        response_json: Dict[str, Any],
        status_code: int,
    ) -> None:
        """Extract destination ID from response and persist source→dest mapping.

        Extraction strategy (in priority order):
        1. `entity_cfg.response_id_path` — explicit dot-path from template
        2. `entity_cfg.response_id_candidates` — list of dot-paths to try
        3. Sensible defaults (`id`, `entity.id`, `data.id`)

        Skips on update operations and non-2xx — matches existing strategy semantics.
        """
        if ctx.event_type == "update":
            return
        if status_code not in (200, 201):
            return
        if not ctx.item_id:
            return

        entity_cfg = self._resolve_entity_cfg(ctx)

        candidates: List[str] = []
        explicit_path = entity_cfg.get("response_id_path")
        if explicit_path:
            candidates.append(explicit_path)
        template_candidates = entity_cfg.get("response_id_candidates")
        if isinstance(template_candidates, list):
            candidates.extend(template_candidates)
        # Always append defaults at the end as a safety net
        for c in _DEFAULT_RESPONSE_ID_CANDIDATES:
            if c not in candidates:
                candidates.append(c)

        dest_id = None
        matched_path = None
        for path in candidates:
            dest_id = self._dig(response_json, path)
            if dest_id is not None and dest_id != "":
                matched_path = path
                break

        if dest_id is None:
            logger.warning(
                f"[ScayleHooks] No destination ID found in response for "
                f"{ctx.entity} item_id={ctx.item_id}. Tried paths: {candidates}. "
                f"Response keys: {list(response_json.keys()) if isinstance(response_json, dict) else 'non-dict'}"
            )
            return

        logger.info(
            f"[ScayleHooks] Extracted destination ID via path='{matched_path}': "
            f"{ctx.entity} source_id={ctx.item_id} → scayle_id={dest_id}"
        )

        try:
            MongoRepository().create_id_map(
                db_name=ctx.db_name,
                entity_name=ctx.entity,
                source_entity_id=ctx.item_id,
                zoho_item_id=dest_id,  # field name is historical — used for all connectors
                connector_name=ctx.connector_name,
            )
        except Exception as e:
            logger.error(
                f"[ScayleHooks] Failed to persist id_map for {ctx.entity} "
                f"item_id={ctx.item_id}: {e}"
            )

        # Generic post-create sub-resource pushes (template-driven).
        # Wrapped so a sub-resource failure doesn't lose the ID persistence above.
        try:
            await self._push_sub_resources(ctx, dest_id)
        except Exception as e:
            logger.error(
                f"[ScayleHooks] post_create_subresources failed for "
                f"{ctx.entity} scayle_id={dest_id}: {e}"
            )

    # ──────────────────────────────────────────────────
    # Generic post-create sub-resource push (template-driven)
    # ──────────────────────────────────────────────────

    async def _push_sub_resources(self, ctx: WriterContext, dest_id: Any) -> None:
        """Push template-declared sub-resources after the main entity is created.

        Template contract (under `writer.rest.entities.<entity>.post_create_subresources`):
            [
              {
                "endpoint": "/products/{id}/images",
                "method": "POST",
                "source_field": "media_urls",
                "extract_field": "url",
                "wrap_as": "source.url",
                "skip_empty_extract": true
              },
              {
                "endpoint": "/products/{id}/variants",
                "method": "POST",
                "source_field": "variants_data",
                "field_map": {
                    "referenceKey": "variant_id",
                    "ean": "barcode"
                },
                "auto_attributes_from": {
                    "size": "variations.option2"
                },
                "skip_empty_extract": false
              }
            ]

        Payload building modes:
          1. extract_field + wrap_as: extract one field, wrap at dot-path
          2. field_map: build payload by renaming/extracting multiple fields
          3. wrap: simple wrapper key
          4. default: item as-is
        """
        entity_cfg = self._resolve_entity_cfg(ctx)
        sub_resources = entity_cfg.get("post_create_subresources") or []
        if not isinstance(sub_resources, list) or not sub_resources:
            return

        import requests as req_lib
        session = ctx.session or req_lib.Session()

        for sub in sub_resources:
            endpoint = sub.get("endpoint")
            method = (sub.get("method") or "POST").upper()
            source_field = sub.get("source_field")
            wrap = sub.get("wrap")
            extract_field = sub.get("extract_field")
            wrap_as = sub.get("wrap_as")
            field_map = sub.get("field_map")
            auto_attrs_from = sub.get("auto_attributes_from")
            locale = sub.get("locale", "en_US")

            if not (endpoint and source_field):
                logger.warning(f"[ScayleHooks] Skipping malformed post_create subresource: {sub}")
                continue

            items = ctx.metadata.get(source_field) or ctx.record.get(source_field) or []
            if not isinstance(items, list) or not items:
                logger.info(
                    f"[ScayleHooks] post_create '{endpoint}': no items in '{source_field}'"
                )
                continue

            url = f"{ctx.base_url}/{endpoint.lstrip('/').replace('{id}', str(dest_id))}"
            success_count = 0

            for item in items:
                if not isinstance(item, dict):
                    continue

                # ── Mode 1: extract_field + wrap_as (images) ──
                if extract_field and wrap_as:
                    value = item.get(extract_field)
                    if not value:
                        continue
                    payload = {}
                    self._set_nested(payload, wrap_as, value)

                # ── Mode 2: field_map (variants, complex sub-entities) ──
                elif field_map and isinstance(field_map, dict):
                    payload = {}
                    for target_key, source_path in field_map.items():
                        val = self._dig(item, source_path)
                        if val is not None and val != "":
                            payload[target_key] = str(val) if target_key == "referenceKey" else val

                    # Auto-build localized attributes from item fields.
                    # Supports list fallback for cross-connector compatibility:
                    #   "size": ["variations.option2", "variations.size"]
                    if auto_attrs_from and isinstance(auto_attrs_from, dict):
                        attrs = []
                        for attr_name, attr_source in auto_attrs_from.items():
                            attr_val = None
                            if isinstance(attr_source, list):
                                for src in attr_source:
                                    attr_val = self._dig(item, src)
                                    if attr_val and str(attr_val).strip():
                                        break
                            else:
                                attr_val = self._dig(item, attr_source)
                            if attr_val and str(attr_val).strip():
                                attrs.append({
                                    "name": attr_name,
                                    "type": "localizedString",
                                    "value": {locale: str(attr_val)},
                                })
                        if attrs:
                            payload["attributes"] = attrs

                    if not payload:
                        continue

                # ── Mode 3: simple wrap ──
                elif wrap:
                    payload = {wrap: item}

                # ── Mode 4: pass-through ──
                else:
                    payload = item

                try:
                    resp = session.request(method, url, json=payload, headers=ctx.headers, timeout=30)
                    if resp.ok:
                        success_count += 1
                        logger.info(
                            f"[ScayleHooks] post_create {method} {url} → {resp.status_code} ✓"
                        )
                        # ── Chained sub-resource calls (e.g. variant → price) ──
                        post_chains = sub.get("post_sub_resources")
                        if isinstance(post_chains, list) and post_chains:
                            try:
                                resp_data = resp.json()
                            except Exception:
                                resp_data = {}
                            sub_dest_id = self._dig(resp_data, sub.get("response_id_path", "id"))
                            if sub_dest_id:
                                self._execute_chains(
                                    ctx, session, dest_id, sub_dest_id, item, post_chains
                                )
                    else:
                        logger.warning(
                            f"[ScayleHooks] post_create {method} {url} → {resp.status_code} "
                            f"| response: {resp.text[:300]}"
                        )
                except Exception as e:
                    logger.error(f"[ScayleHooks] post_create exception on {url}: {e}")

    # ──────────────────────────────────────────────────
    # Chained sub-resource execution (e.g. variant → price)
    # ──────────────────────────────────────────────────

    def _execute_chains(
        self,
        ctx: WriterContext,
        session,
        parent_id: Any,
        sub_id: Any,
        source_item: Dict[str, Any],
        chains: List[Dict[str, Any]],
    ) -> None:
        """Execute chained API calls after a sub-resource is created.

        Used for flows like: create variant → push price for that variant.
        URL placeholders: {id} = parent entity ID, {sub_id} = created sub-resource ID.

        Template contract (inside a post_create_subresources entry):
            "post_sub_resources": [
                {
                    "endpoint": "/products/{id}/variants/{sub_id}/prices",
                    "method": "POST",
                    "field_map": {
                        "price": "price",
                        "oldPrice": "compare_at_price"
                    },
                    "transforms": {
                        "price": "to_cents",
                        "oldPrice": "to_cents"
                    },
                    "constants": {
                        "countryCode": "DE",
                        "currency": "EUR",
                        "groupKey": "default"
                    }
                }
            ]
        """
        for chain in chains:
            endpoint = chain.get("endpoint")
            if not endpoint:
                continue

            chain_method = (chain.get("method") or "POST").upper()
            chain_url = (
                f"{ctx.base_url}/{endpoint.lstrip('/')}"
                .replace("{id}", str(parent_id))
                .replace("{sub_id}", str(sub_id))
            )

            # Build payload from field_map (source item fields)
            field_map = chain.get("field_map", {})
            transforms = chain.get("transforms", {})
            payload: Dict[str, Any] = {}
            field_map_resolved = 0

            for target_key, source_path in field_map.items():
                # Handle constants in field_map: "'value'"
                if isinstance(source_path, str) and source_path.startswith("'") and source_path.endswith("'"):
                    val = source_path.strip("'")
                else:
                    val = self._dig(source_item, source_path)

                if val is None:
                    continue

                transform = transforms.get(target_key)
                if transform:
                    val = self._apply_transform(val, transform)
                    if val is None:
                        continue

                payload[target_key] = val
                field_map_resolved += 1

            # Skip chain if source data had no matching fields.
            # Constants alone (tax, currency) can't form a valid request.
            # Gracefully skips for connectors without price data (Zoho, D365).
            if field_map and field_map_resolved == 0:
                logger.info(
                    f"[ScayleHooks] chain skipped — no source data for "
                    f"{list(field_map.keys())} at {endpoint}"
                )
                continue

            # Merge static constants (e.g. currency, countryCode)
            constants = chain.get("constants", {})
            if isinstance(constants, dict):
                for k, v in constants.items():
                    if k not in payload:
                        payload[k] = v

            if not payload:
                continue

            try:
                r = session.request(
                    chain_method, chain_url, json=payload,
                    headers=ctx.headers, timeout=30,
                )
                if r.ok:
                    logger.info(
                        f"[ScayleHooks] chain {chain_method} {chain_url} → {r.status_code} ✓"
                        f" | payload: {payload} | response: {r.text[:500]}"
                    )
                else:
                    logger.warning(
                        f"[ScayleHooks] chain {chain_method} {chain_url} → {r.status_code} "
                        f"| {r.text[:300]}"
                    )
            except Exception as e:
                logger.error(f"[ScayleHooks] chain exception on {chain_url}: {e}")

    @staticmethod
    def _apply_transform(val: Any, transform: str) -> Any:
        """Apply a named transform to a value.

        Supported transforms:
            to_cents  — "19.00" → 1900  (dollars/euros to cents)
            to_float  — "19.00" → 19.0
            to_int    — "42"    → 42
            to_str    — 12345   → "12345"
        """
        try:
            if transform == "to_cents":
                return int(round(float(val) * 100))
            elif transform == "to_float":
                return float(val)
            elif transform == "to_int":
                return int(val)
            elif transform == "to_str":
                return str(val)
        except (ValueError, TypeError):
            logger.warning(f"[ScayleHooks] Transform '{transform}' failed for value: {val}")
            return None
        return val

    # ──────────────────────────────────────────────────
    # Hook: on_error — log SCAYLE error shape for debugging
    # ──────────────────────────────────────────────────

    async def on_error(
        self,
        ctx: WriterContext,
        status_code: int,
        response_json: Dict[str, Any],
    ) -> None:
        logger.error(
            f"[ScayleHooks] {ctx.entity} push failed "
            f"| status={status_code} | item_id={ctx.item_id} | response={response_json}"
        )

    # ──────────────────────────────────────────────────
    # Helpers
    # ──────────────────────────────────────────────────

    @staticmethod
    def _dig(data: Any, dot_path: str) -> Any:
        """Read a dot-separated path from a nested dict. Returns None if missing."""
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
