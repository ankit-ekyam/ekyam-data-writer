"""
Unified transformer: ConvertToDestinationStandard.

Replaces per-connector transformer subclasses (ZohoTransformerPlugin,
ShopifyTransformerPlugin, NetsuiteTransformerPlugin) with a single,
connector-agnostic class.

ALL connector-specific behavior is driven by entity_mappings config
(stored in MongoDB per connector + entity), NOT by Python inheritance.

Pipeline position:
    Kafka Message → process_event → ConvertToDestinationStandard
        → FieldValidator → RestWriterStrategy

Usage:
    converter = ConvertToDestinationStandard(
        connector_name="zoho",
        entity_name="products",
        entity_mappings=template["writer"]["field_mappings"]["products"],
        ekyam_standard_data=ekyam_data,
    )
    destination_data = converter.convert()
"""

import re
import unicodedata
import logging
from datetime import datetime
from html import unescape
from typing import Any, Dict, List, Optional, Union

from plugins.utility import unwrap_ekyam_item, unwrap_to_list

logger = logging.getLogger(__name__)


class ConvertToDestinationStandard:
    """Unified transformer: Ekyam Standard → destination format.

    This is a single, connector-agnostic class. Connector-specific behavior
    (HTML stripping, date formatting, name construction, variant metadata,
    SKU generation, ID sanitization, default accounts) is driven entirely
    by the `post_processing` rules in `entity_mappings`, not by subclasses.

    The entity_mappings dict is stored in MongoDB per connector + entity,
    making transformation rules configurable without code changes.

    The class is stateless — instantiated per transformation call with all
    required inputs. No shared state between calls.
    """

    def __init__(
        self,
        connector_name: str,
        entity_name: str,
        entity_mappings: Dict[str, Any],
        ekyam_standard_data: Union[Dict, List[Dict]],
    ):
        """
        Args:
            connector_name: Destination connector (e.g., "zoho", "shopify").
            entity_name: Entity being transformed (e.g., "products", "orders").
            entity_mappings: Field mapping config from template.writer.field_mappings[entity].
                Expected shape:
                {
                    "root": {"target_field": "source.path", ...},
                    "items": {"_source": "variants", "name": "name", ...},
                    "line_items": {"item_id": "product_id", ...},
                    "contact_persons": {"email": "email", ...},
                    "custom_fields": {"netsuite_field": "source.path", ...},
                    "post_processing": {
                        "strip_html": ["description"],
                        "format_date": ["date"],
                        "construct_name": {"target": "contact_name", "parts": ["first_name", "last_name"]},
                        "variant_metadata_fields": ["variant_id", "inventory_item_id"],
                        "name_prefix_field": "name",
                        "sku_auto_generate": true,
                        "sanitize_ids": true,
                        "normalize_status": {"field": "status", "valid": ["active", "draft"], "default": "draft"},
                        "attach_metadata": {"categories": "categories", "group_name": "custom.group_name", ...},
                        "inject_defaults": {"assetAccount": {"id": "128"}, ...},
                        "custom_fields_wrapper": "customFieldList",
                        "clean_empty_attributes": ["attribute_name", "attribute_option_name"]
                    }
                }
            ekyam_standard_data: Raw Kafka data (pre-unwrap) or already-unwrapped dict/list.
        """
        self.connector_name = connector_name
        self.entity_name = entity_name
        self.entity_mappings = entity_mappings
        self.ekyam_standard_data = ekyam_standard_data

    # ──────────────────────────────────────────────────
    # Public API
    # ──────────────────────────────────────────────────

    def convert(self) -> Union[Dict[str, Any], List[Dict[str, Any]]]:
        """Convert Ekyam Standard data to destination standard.

        Returns a single dict or list of dicts depending on input.
        """
        if isinstance(self.ekyam_standard_data, list):
            return [self._convert_single(item) for item in self.ekyam_standard_data]
        return self._convert_single(self.ekyam_standard_data)

    async def convert_batch(
        self,
        raw_kafka_data: Any,
    ) -> List[Dict[str, Any]]:
        """Convert a batch of records from raw Kafka payload.

        Extracts `ekyam_standard` data and merges sibling `custom` objects
        into the root to ensure mappings like `custom.options[0].name` resolve successfully.

        Args:
            raw_kafka_data: Raw data from Kafka (wrapping payload.data...).

        Returns:
            List of transformed records ready for the writer strategy.
        """
        # Step 1: Delve into payload.data hierarchy
        if isinstance(raw_kafka_data, dict):
            if "payload" in raw_kafka_data and isinstance(raw_kafka_data["payload"], dict):
                data = raw_kafka_data["payload"].get("data", raw_kafka_data["payload"])
            elif "data" in raw_kafka_data and isinstance(raw_kafka_data["data"], dict):
                data = raw_kafka_data["data"]
            else:
                data = raw_kafka_data
        else:
            data = raw_kafka_data

        items = data if isinstance(data, list) else [data]

        processed_items = []
        for item in items:
            if isinstance(item, dict) and "ekyam_standard" in item:
                # Merge 'custom' back into the unwrapped standard so custom mappings resolve
                unwrapped = dict(item["ekyam_standard"]) if isinstance(item["ekyam_standard"], dict) else {}
                if "custom" in item:
                    unwrapped["custom"] = item["custom"]
                processed_items.append(unwrapped)
            else:
                processed_items.append(item)

        return [self._convert_single(item) for item in processed_items]

    # ──────────────────────────────────────────────────
    # Core transform pipeline
    # ──────────────────────────────────────────────────

    def _convert_single(self, source_data: Dict[str, Any]) -> Dict[str, Any]:
        """Convert a single Ekyam Standard record to destination format.

        Pipeline:
            1. Root field mapping
            2. Collection mappings (items, line_items, contact_persons, variants, images)
            3. Custom fields mapping (NetSuite customFieldList)
            4. Post-processing rules (connector-specific, config-driven)
        """
        output: Dict[str, Any] = {}

        # Step 1: Root field mapping
        root_mappings = self.entity_mappings.get("root", {})
        for target_field, source_path in root_mappings.items():
            val = self._resolve_field(source_data, source_path, source_data)
            if val is not None and val != "":
                self._set_nested_value(output, target_field, val)

        # Step 2: Collection mappings (all list-type sub-entities)
        self._map_collections(output, source_data)

        # Step 3: Custom fields mapping (NetSuite-style customFieldList)
        self._map_custom_fields(output, source_data)

        # Step 4: Post-processing rules (config-driven, no inheritance)
        output = self._apply_post_processing(output, source_data)

        return output

    # ──────────────────────────────────────────────────
    # Step 2: Collection mapping
    # ──────────────────────────────────────────────────

    def _map_collections(self, output: Dict, source_data: Dict) -> None:
        """Map ALL list/collection fields using entity_mappings config.

        Handles:
        - items (Zoho variants → item group items)
        - line_items (orders, inventory adjustments)
        - contact_persons (Zoho customers)
        - variants (Shopify product variants)
        - images (Shopify product images from media)
        - Nested object mappings (e.g., Fluent's marketing.seo, marketing.socialMedia)

        Each collection config can have:
        - "_source" or "_source_key": override the source list key
        - All other keys are target→source field mappings
        """
        # Known collection keys + any additional keys in the mapping
        # that aren't "root", "custom_fields", or "post_processing"
        reserved_keys = {"root", "custom_fields", "post_processing"}

        for collection_key, mapping_config in self.entity_mappings.items():
            if collection_key in reserved_keys:
                continue
            if not isinstance(mapping_config, dict):
                continue

            # Determine source list path
            source_path = (
                mapping_config.get("_source")
                or mapping_config.get("_source_key")
                or collection_key
            )

            # Legacy fallback: images → media (Shopify pattern)
            if collection_key == "images" and source_path == "images":
                source_path = "media"

            if source_path == "root":
                source_items = [source_data]
            else:
                source_items = self._get_nested_value(source_data, source_path)
                if source_items is None:
                    source_items = source_data.get(source_path, [])

            # Special case: contact_persons is built from root source_data
            # (not from a sub-list), producing a single-item list
            if collection_key == "contact_persons" and not isinstance(source_items, list):
                contact = self._map_single_item(mapping_config, source_data)
                if contact:
                    output["contact_persons"] = [contact]
                continue

            if isinstance(source_items, list):
                # List collection: iterate and map each item
                mapped_items = []
                for item in source_items:
                    mapped = self._map_single_item(mapping_config, item, source_data)
                    if mapped:
                        mapped_items.append(mapped)
                if mapped_items:
                    output[collection_key] = mapped_items

            elif isinstance(source_items, dict):
                # Single dict source. By default maps as a plain object (e.g., marketing).
                # If _as_list is set, wraps in a list (e.g., prices → [PriceInput]).
                mapped = self._map_single_item(mapping_config, source_items, source_data)
                if mapped:
                    if mapping_config.get("_as_list"):
                        output[collection_key] = [mapped]
                    else:
                        output[collection_key] = mapped

            else:
                # No matching source list/dict — attempt mapping from root source_data.
                # Handles nested object mappings whose sub-keys reference absolute paths
                # (e.g., Fluent's "marketing.seo.meta_title" from root).
                mapped = self._map_single_item(mapping_config, source_data)
                if mapped:
                    output[collection_key] = mapped

    def _map_single_item(
        self,
        mapping_config: Dict[str, Any],
        item: Dict[str, Any],
        root_data: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Map a single item within a collection using its field mappings.

        Handles three source formats:
          - string path: "variant_id" → look up in item, fall back to root
          - nested dict: {"color": "variations.color"} → recurse, build nested dict
          - list: rare, passed through as-is

        Args:
            mapping_config: target→source mapping dict (with _source/_source_key stripped).
            item: The item to map.
            root_data: Optional root source data for fallback lookups.
        """
        # Only skip the converter's own meta keys; let other underscore-prefixed
        # keys (e.g. `_product_id`, `_variant_id` on order lines) flow through
        # so connector hooks can read them as passthrough metadata.
        _COLLECTION_META_KEYS = {"_source", "_source_key", "_as_list"}

        mapped: Dict[str, Any] = {}
        for target, src in mapping_config.items():
            if target in _COLLECTION_META_KEYS:
                continue

            if isinstance(src, dict):
                # Template spec → resolve to a single computed string value
                if "$template" in src:
                    val = self._resolve_field(item, src, root_data or item)
                    if val is not None and val != "":
                        self._set_nested_value(mapped, target, val)
                    continue
                # Nested dict mapping — recurse with same item (and root fallback)
                nested = self._map_single_item(src, item, root_data)
                if nested:
                    mapped[target] = nested
                continue

            if not isinstance(src, str):
                # Pass-through for non-string, non-dict values (literals, etc.)
                # Use _set_nested_value so dot-path targets expand correctly.
                if src is not None and src != "":
                    self._set_nested_value(mapped, target, src)
                continue

            val = self._get_nested_value(item, src)

            # Fallback: if not found in item, try root source_data
            # (Shopify pattern: some fields come from root, not the list item)
            if val is None and root_data is not None and root_data is not item:
                val = self._get_nested_value(root_data, src)

            if val is not None and val != "":
                self._set_nested_value(mapped, target, val)

        return mapped

    # ──────────────────────────────────────────────────
    # Step 3: Custom fields (NetSuite pattern)
    # ──────────────────────────────────────────────────

    def _map_custom_fields(self, output: Dict, source_data: Dict) -> None:
        """Map custom fields into a wrapper dict (e.g., NetSuite customFieldList).

        Configuration in entity_mappings:
            "custom_fields": {"netsuite_field_1": "source.path.1", ...}
            "post_processing": {"custom_fields_wrapper": "customFieldList"}
        """
        custom_fields = self.entity_mappings.get("custom_fields", {})
        if not custom_fields:
            return

        rules = self.entity_mappings.get("post_processing", {})
        wrapper_key = rules.get("custom_fields_wrapper", "custom_fields")

        custom_output: Dict[str, Any] = {}
        for target, src in custom_fields.items():
            val = self._get_nested_value(source_data, src)
            if val is not None and val != "":
                custom_output[target] = val

        if custom_output:
            if not wrapper_key:
                # Merge directly into root if wrapper_key is an empty string or null
                output.update(custom_output)
            else:
                output[wrapper_key] = custom_output

    # ──────────────────────────────────────────────────
    # Step 4: Post-processing (config-driven)
    # ──────────────────────────────────────────────────

    def _apply_post_processing(
        self, output: Dict, source_data: Dict
    ) -> Dict[str, Any]:
        """Apply ALL post-processing rules defined in entity_mappings.

        Each rule is a key in entity_mappings["post_processing"]. All rules
        are optional — only rules present in the config are applied.

        Supported rules (covering all 3 connectors):
            strip_html:              [field1, field2, ...]
            format_date:             [field1, field2, ...]
            construct_name:          {target, parts, fallback_parts}
            variant_metadata_fields: [field1, field2, ...]
            name_prefix_field:       "field_name"
            sku_auto_generate:       true
            sanitize_ids:            true
            normalize_status:        {field, valid, default, exclude_entities}
            attach_metadata:         {meta_key: source_path, ...}
            inject_defaults:         {field: value, ...}
            cast_float:              [field1, field2, ...]
            clean_empty_attributes:  [prefix1, prefix2, ...]
            to_cents:                ["cost.withTax", "items[].price.withTax", ...]
            country_alpha2_to_alpha3: ["address.billing.countryCode", "address.shipping.countryCode"]
            cast_to_string:          ["customer.referenceKey", ...]
        """
        rules = self.entity_mappings.get("post_processing", {})
        if not rules:
            return output

        # 1. Strip HTML from specified fields (Zoho: description)
        for field in rules.get("strip_html", []):
            if field in output and isinstance(output[field], str):
                output[field] = self._strip_html(output[field])

        # 2. Format dates (Zoho: yyyy-MM-dd)
        date_cfg = rules.get("format_date", [])
        if isinstance(date_cfg, list):
            for field in date_cfg:
                if field in output:
                    output[field] = self._format_date(output[field])
        elif isinstance(date_cfg, dict):
            # Extended: {"fields": [...], "format": "%Y-%m-%d"}
            for field in date_cfg.get("fields", []):
                if field in output:
                    output[field] = self._format_date(
                        output[field], date_cfg.get("format", "%Y-%m-%d")
                    )

        # 3. Construct composite name fields (Zoho: contact_name)
        name_rule = rules.get("construct_name")
        if name_rule:
            target = name_rule["target"]
            if not output.get(target):
                parts = [source_data.get(p, "") or "" for p in name_rule["parts"]]
                constructed = " ".join(p for p in parts if p).strip()
                if constructed:
                    output[target] = constructed
                    # Cascade to fallback fields (e.g., company_name)
                    for fallback in name_rule.get("also_set", []):
                        if not output.get(fallback):
                            output[fallback] = constructed

        # 4. Variant metadata attachment (Zoho: _variant_id, _inventory_item_id)
        meta_fields = rules.get("variant_metadata_fields", [])
        if meta_fields:
            self._attach_variant_metadata(output, source_data, meta_fields)

        # 5. Name prefixing (Zoho: items.name = "ProductName - VariantName")
        name_prefix_field = rules.get("name_prefix_field")
        if name_prefix_field:
            self._apply_name_prefixing(output, source_data, name_prefix_field)

        # 6. SKU auto-generation (Zoho: generate from product_name + variant_name)
        if rules.get("sku_auto_generate"):
            self._auto_generate_skus(output, source_data)

        # 7. ID sanitization (Shopify: non-numeric IDs → skip/cast)
        if rules.get("sanitize_ids"):
            output = self._sanitize_ids(output)

        # 8. Status normalization (Shopify: ensure valid status values)
        status_rule = rules.get("normalize_status")
        if status_rule:
            self._normalize_status(output, status_rule)

        # 9. Attach metadata from source (Shopify: _categories, _group_name, etc.)
        metadata_rules = rules.get("attach_metadata", {})
        if metadata_rules:
            self._attach_source_metadata(output, source_data, metadata_rules)

        # 10. Inject default values when the mapped value is missing/None.
        # {field_path: default_value} — supports dotted paths (billing_address.city).
        # Applied only when the ekyam_standard value didn't resolve (not found / None),
        # so a present value is never overwritten.
        defaults = rules.get("inject_defaults", {})
        if defaults:
            for field, value in defaults.items():
                if self._get_nested_value(output, field) is None:
                    self._set_nested_value(output, field, value)

        # 11. Cast numeric strings to float
        # Empty/None/un-coercible values drop the field entirely so the destination
        # never sees a malformed value and inject_defaults remains the only path
        # that backfills missing numerics.
        for field in rules.get("cast_float", []):
            if field not in output:
                continue
            val = output[field]
            if val is None or val == "":
                output.pop(field, None)
                continue
            try:
                output[field] = float(val)
            except (TypeError, ValueError):
                logger.warning(
                    f"[cast_float] could not coerce {field}={val!r}; dropping"
                )
                output.pop(field, None)

        # 12. Clean empty attribute fields (Zoho: attribute_name*, attribute_option_name*)
        clean_prefixes = rules.get("clean_empty_attributes", [])
        if clean_prefixes:
            self._clean_empty_attributes(output, clean_prefixes)

        # 12. Convert decimal price fields to integer cents (SCAYLE requirement).
        # Paths ending in [] iterate the collection; others are resolved directly.
        # Example: "cost.withTax" → 120.0 → 12000 | "items[].price.withTax" → per-item
        to_cents_fields = rules.get("to_cents", [])
        if to_cents_fields:
            self._apply_to_cents(output, to_cents_fields)

        # 13. Convert ISO alpha-2 country codes to alpha-3 (e.g. SCAYLE requires 3-char).
        alpha3_fields = rules.get("country_alpha2_to_alpha3", [])
        if alpha3_fields:
            self._apply_country_alpha2_to_alpha3(output, alpha3_fields)

        # 14. Cast specified fields to string (e.g. SCAYLE referenceKey must be str).
        # Supports "items[].product.referenceKey" to iterate collections.
        # Accepts both "cast_to_string" and "to_string" as the rule key.
        for path in rules.get("cast_to_string", []) + rules.get("to_string", []):
            if "[]" in path:
                collection_key, _, sub_path = path.partition("[].")
                for item in output.get(collection_key, []):
                    if not isinstance(item, dict):
                        continue
                    val = self._get_nested_value(item, sub_path)
                    if val is not None and not isinstance(val, str):
                        self._set_nested_value(item, sub_path, str(val))
            else:
                val = self._get_nested_value(output, path)
                if val is not None and not isinstance(val, str):
                    self._set_nested_value(output, path, str(val))

        # 15. Cast specified fields to float (e.g. price/weight must be numeric).
        # Supports "items[].price" to iterate collections. Non-numeric values are
        # left untouched. Accepts both "cast_float" and "to_float" as the rule key.
        for path in rules.get("cast_float", []) + rules.get("to_float", []):
            if "[]" in path:
                collection_key, _, sub_path = path.partition("[].")
                for item in output.get(collection_key, []):
                    if not isinstance(item, dict):
                        continue
                    self._set_nested_value(
                        item, sub_path, self._to_float(self._get_nested_value(item, sub_path))
                    )
            else:
                self._set_nested_value(
                    output, path, self._to_float(self._get_nested_value(output, path))
                )

        return output

    @staticmethod
    def _to_float(value):
        """Coerce a value to float; return the original value if it can't be cast."""
        if value is None or isinstance(value, bool):
            return value
        try:
            return float(value)
        except (TypeError, ValueError):
            return value

    # ──────────────────────────────────────────────────
    # Post-processing rule implementations
    # ──────────────────────────────────────────────────

    def _attach_variant_metadata(
        self, output: Dict, source_data: Dict, meta_fields: List[str]
    ) -> None:
        """Attach variant metadata fields for downstream ID mapping.

        Zoho needs _variant_id and _inventory_item_id in each item for
        post-creation ID map storage. These are underscore-prefixed internal
        fields stripped by the writer before sending to the API.
        """
        items_key = "items" if "items" in output else "variants" if "variants" in output else None
        if not items_key:
            return

        # Source variants: try "variants" in source_data (Ekyam Standard)
        items_source = self.entity_mappings.get(items_key, {})
        source_path = items_source.get("_source", "variants")
        source_items = self._get_nested_value(source_data, source_path) or []

        for i, item in enumerate(output.get(items_key, [])):
            if i < len(source_items):
                for mf in meta_fields:
                    item[f"_{mf}"] = source_items[i].get(mf)

    def _apply_name_prefixing(
        self, output: Dict, source_data: Dict, name_field: str
    ) -> None:
        """Prefix item names with product name for uniqueness.

        Zoho requires item names to be globally unique across all item groups.
        Pattern: "ProductName - VariantName"

        Also handles "Default Title" replacement (single-variant products).
        """
        product_name = source_data.get(name_field, "")
        if not product_name:
            return

        items_key = "items" if "items" in output else None
        if not items_key:
            return

        for item in output.get(items_key, []):
            # Find the name key (could be "name" or "item_name")
            item_name_key = (
                "name" if "name" in item
                else "item_name" if "item_name" in item
                else None
            )

            if not item_name_key or not item.get(item_name_key):
                continue

            raw_name = item[item_name_key]

            # Replace "Default Title" with product name
            if raw_name == "Default Title":
                item[item_name_key] = product_name
            elif raw_name != product_name:
                item[item_name_key] = f"{product_name} - {raw_name}"

    def _auto_generate_skus(self, output: Dict, source_data: Dict) -> None:
        """Auto-generate SKU for items missing one.

        Pattern: "PRODUCT-NAME-VARIANT-NAME" (uppercase, sanitized).
        """
        product_name = source_data.get("name", "")
        items_key = "items" if "items" in output else None
        if not items_key:
            return

        # Get variant source for name lookup
        items_source = self.entity_mappings.get(items_key, {})
        source_path = items_source.get("_source", "variants")
        source_items = self._get_nested_value(source_data, source_path) or []

        for i, item in enumerate(output.get(items_key, [])):
            if not item.get("sku"):
                variant_name = ""
                if i < len(source_items):
                    variant_name = source_items[i].get("name", "")
                item["sku"] = self._generate_sku(product_name, variant_name)

    def _normalize_status(self, output: Dict, rule: Dict) -> None:
        """Normalize status field to valid destination values.

        Shopify: only "active", "draft", "archived" are valid for products.
        """
        field = rule.get("field", "status")
        valid_values = rule.get("valid", [])
        default = rule.get("default", "draft")
        exclude_entities = rule.get("exclude_entities", [])

        if self.entity_name in exclude_entities:
            return

        if field in output and output[field] not in valid_values:
            output[field] = default

    def _attach_source_metadata(
        self, output: Dict, source_data: Dict, rules: Dict[str, str]
    ) -> None:
        """Attach metadata from source data as underscore-prefixed fields.

        Shopify uses this for: _categories, _group_name, _group_id, _inventory_quantity.
        These are consumed by ShopifyHooks in the writer pipeline and never
        sent to the Shopify API.

        Config format:
            "attach_metadata": {
                "_categories": {"source": "categories", "type": "list_filter", "filter_key": "name"},
                "_group_name": {"source": "custom.group_name"},
                "_group_id": {"source": "custom.group_id"},
                "_inventory_quantity": {"source": "aggregate_stock.sellable", "fallback": "aggregate_stock.total", "type": "int"}
            }
        """
        for meta_key, cfg in rules.items():
            if isinstance(cfg, str):
                # Simple: just a source path
                val = self._get_nested_value(source_data, cfg)
                if val is not None and val != "" and val != []:
                    output[meta_key] = val
                continue

            if not isinstance(cfg, dict):
                continue

            source_path = cfg.get("source", "")
            val = self._get_nested_value(source_data, source_path)

            # Fallback source
            if val is None and "fallback" in cfg:
                val = self._get_nested_value(source_data, cfg["fallback"])

            if val is None:
                continue

            val_type = cfg.get("type", "")

            # Type: list_filter — filter list items by presence of a key
            if val_type == "list_filter" and isinstance(val, list):
                filter_key = cfg.get("filter_key", "")
                filtered = [
                    item for item in val
                    if isinstance(item, dict)
                    and item.get(filter_key)
                    and item.get(filter_key) != ""
                ]
                if filtered:
                    output[meta_key] = filtered
                continue

            # Type: int — cast to integer
            if val_type == "int":
                try:
                    output[meta_key] = int(float(str(val)))
                except (ValueError, TypeError):
                    pass
                continue

            # Default: pass through
            if val != "" and val != []:
                output[meta_key] = val

    def _apply_to_cents(self, output: Dict, field_paths: List[str]) -> None:
        """Convert decimal price fields to integer cents in-place.

        Supports two path forms:
          "cost.withTax"          — dot-path into the root output dict
          "items[].price.withTax" — iterate collection, convert per-item sub-path
        """
        for path in field_paths:
            if "[]" in path:
                collection_key, _, sub_path = path.partition("[].")
                for item in output.get(collection_key, []):
                    if not isinstance(item, dict):
                        continue
                    val = self._get_nested_value(item, sub_path)
                    if val is None or val == "":
                        continue
                    try:
                        self._set_nested_value(item, sub_path, int(round(float(val) * 100)))
                    except (ValueError, TypeError):
                        logger.warning(f"to_cents: could not convert '{val}' at {path}")
            else:
                val = self._get_nested_value(output, path)
                if val is None or val == "":
                    continue
                try:
                    self._set_nested_value(output, path, int(round(float(val) * 100)))
                except (ValueError, TypeError):
                    logger.warning(f"to_cents: could not convert '{val}' at {path}")

    # ISO 3166-1 alpha-2 → alpha-3 lookup (common codes; extend as needed)
    _ALPHA2_TO_ALPHA3: Dict[str, str] = {
        "AF": "AFG", "AL": "ALB", "DZ": "DZA", "AD": "AND", "AO": "AGO",
        "AR": "ARG", "AM": "ARM", "AU": "AUS", "AT": "AUT", "AZ": "AZE",
        "BS": "BHS", "BH": "BHR", "BD": "BGD", "BY": "BLR", "BE": "BEL",
        "BZ": "BLZ", "BJ": "BEN", "BT": "BTN", "BO": "BOL", "BA": "BIH",
        "BW": "BWA", "BR": "BRA", "BN": "BRN", "BG": "BGR", "BF": "BFA",
        "BI": "BDI", "CV": "CPV", "KH": "KHM", "CM": "CMR", "CA": "CAN",
        "CF": "CAF", "TD": "TCD", "CL": "CHL", "CN": "CHN", "CO": "COL",
        "KM": "COM", "CG": "COG", "CD": "COD", "CR": "CRI", "HR": "HRV",
        "CU": "CUB", "CY": "CYP", "CZ": "CZE", "DK": "DNK", "DJ": "DJI",
        "DO": "DOM", "EC": "ECU", "EG": "EGY", "SV": "SLV", "GQ": "GNQ",
        "ER": "ERI", "EE": "EST", "ET": "ETH", "FJ": "FJI", "FI": "FIN",
        "FR": "FRA", "GA": "GAB", "GM": "GMB", "GE": "GEO", "DE": "DEU",
        "GH": "GHA", "GR": "GRC", "GT": "GTM", "GN": "GIN", "GW": "GNB",
        "GY": "GUY", "HT": "HTI", "HN": "HND", "HU": "HUN", "IS": "ISL",
        "IN": "IND", "ID": "IDN", "IR": "IRN", "IQ": "IRQ", "IE": "IRL",
        "IL": "ISR", "IT": "ITA", "JM": "JAM", "JP": "JPN", "JO": "JOR",
        "KZ": "KAZ", "KE": "KEN", "KW": "KWT", "KG": "KGZ", "LA": "LAO",
        "LV": "LVA", "LB": "LBN", "LS": "LSO", "LR": "LBR", "LY": "LBY",
        "LI": "LIE", "LT": "LTU", "LU": "LUX", "MG": "MDG", "MW": "MWI",
        "MY": "MYS", "MV": "MDV", "ML": "MLI", "MT": "MLT", "MR": "MRT",
        "MU": "MUS", "MX": "MEX", "MD": "MDA", "MC": "MCO", "MN": "MNG",
        "ME": "MNE", "MA": "MAR", "MZ": "MOZ", "MM": "MMR", "NA": "NAM",
        "NP": "NPL", "NL": "NLD", "NZ": "NZL", "NI": "NIC", "NE": "NER",
        "NG": "NGA", "NO": "NOR", "OM": "OMN", "PK": "PAK", "PA": "PAN",
        "PG": "PNG", "PY": "PRY", "PE": "PER", "PH": "PHL", "PL": "POL",
        "PT": "PRT", "QA": "QAT", "RO": "ROU", "RU": "RUS", "RW": "RWA",
        "SA": "SAU", "SN": "SEN", "RS": "SRB", "SL": "SLE", "SG": "SGP",
        "SK": "SVK", "SI": "SVN", "SO": "SOM", "ZA": "ZAF", "SS": "SSD",
        "ES": "ESP", "LK": "LKA", "SD": "SDN", "SR": "SUR", "SE": "SWE",
        "CH": "CHE", "SY": "SYR", "TW": "TWN", "TJ": "TJK", "TZ": "TZA",
        "TH": "THA", "TL": "TLS", "TG": "TGO", "TT": "TTO", "TN": "TUN",
        "TR": "TUR", "TM": "TKM", "UG": "UGA", "UA": "UKR", "AE": "ARE",
        "GB": "GBR", "US": "USA", "UY": "URY", "UZ": "UZB", "VE": "VEN",
        "VN": "VNM", "YE": "YEM", "ZM": "ZMB", "ZW": "ZWE",
    }

    def _apply_country_alpha2_to_alpha3(self, output: Dict, field_paths: List[str]) -> None:
        """Convert ISO alpha-2 country codes to alpha-3 at specified dot-paths."""
        for path in field_paths:
            val = self._get_nested_value(output, path)
            if val and isinstance(val, str) and len(val) == 2:
                alpha3 = self._ALPHA2_TO_ALPHA3.get(val.upper())
                if alpha3:
                    self._set_nested_value(output, path, alpha3)
                else:
                    logger.warning(f"country_alpha2_to_alpha3: no mapping for '{val}' at {path}")

    def _clean_empty_attributes(
        self, output: Dict, prefixes: List[str]
    ) -> None:
        """Remove empty attribute fields by prefix.

        Zoho: strip attribute_name* and attribute_option_name* that resolved
        to null/empty (handles single-variant products with no real options).
        """
        # Clean root-level
        for key in list(output.keys()):
            for prefix in prefixes:
                if key.startswith(prefix) and not output[key]:
                    del output[key]

        # Clean items-level
        for item in output.get("items", []):
            for key in list(item.keys()):
                for prefix in prefixes:
                    if key.startswith(prefix) and not item[key]:
                        del item[key]

    # ──────────────────────────────────────────────────
    # Utility methods (shared across all connectors)
    # ──────────────────────────────────────────────────

    @staticmethod
    def _get_nested_value(data: Dict, path: str) -> Any:
        """Get nested value from dict using dot notation.

        Supports:
        - Simple paths: "name" → data["name"]
        - Dot notation: "custom.options.0.name" → nested lookup
        - Array indexing: "variants[0].name"
        - Constants: "'constant_value'" → returns the string literal
        """
        if not path:
            return None

        # Handle constants (e.g., "'constant_value'")
        if isinstance(path, str) and path.startswith("'") and path.endswith("'"):
            return path.strip("'")

        current = data
        # Split on dots that aren't inside brackets
        tokens = re.split(r"\.(?![^\[]*\])", path)

        for token in tokens:
            if current is None:
                return None

            # Handle array indexing: "key[0]"
            match = re.match(r"(\w+)\[(\d+)\]", token)
            if match:
                key, index = match.group(1), int(match.group(2))
                if isinstance(current, dict):
                    current = current.get(key, [])
                if not isinstance(current, list) or len(current) <= index:
                    return None
                current = current[index]
            else:
                if not isinstance(current, dict):
                    return None
                current = current.get(token)

        return current

    @staticmethod
    def _set_nested_value(data: Dict, path: str, value: Any) -> None:
        """Set a value in a nested dict using dot notation.

        Creates intermediate dicts as needed.
        Example: _set_nested_value({}, "a.b.c", 1) → {"a": {"b": {"c": 1}}}
        """
        keys = path.split(".")
        curr = data
        for key in keys[:-1]:
            if key not in curr:
                curr[key] = {}
            curr = curr[key]
        curr[keys[-1]] = value

    def _resolve_field(self, data, spec, root_data=None):
        """Resolve a mapping value (spec) to a concrete value.

        Supported forms:
          - path string:      "address.pincode"        → nested lookup (existing behaviour)
          - literal:          "'active'"               → the literal string
          - template object:  {"$template": "{name} - {address.pincode}"}

        Returns None for a plain nested-mapping dict (handled by the caller).
        """
        if isinstance(spec, dict):
            if "$template" in spec:
                return self._render_template(spec["$template"], data, root_data)
            return None
        return self._get_nested_value(data, spec)

    def _render_template(self, template, data, root_data=None):
        """Render a {field} template by substituting source field values.

        Example: "{name} - {address.pincode}" → "Shirt - 110001". Supports dotted
        paths inside braces; missing fields render as empty strings. A non-string
        template (None/number) or any render error → None (field skipped, no crash).
        """
        if not isinstance(template, str):
            return None

        def repl(m):
            path = m.group(1).strip()
            val = self._get_nested_value(data, path)
            if val is None and root_data is not None:
                val = self._get_nested_value(root_data, path)
            return "" if val is None else str(val)

        try:
            return re.sub(r"\{([^}]+)\}", repl, template).strip()
        except Exception as e:
            logger.warning(f"[template] could not render {template!r}: {e}")
            return None

    @staticmethod
    def _strip_html(text: str) -> str:
        """Strip HTML tags and decode entities to produce plain text."""
        if not text or not isinstance(text, str):
            return text
        # Remove HTML tags
        clean = re.sub(r"<[^>]+>", " ", text)
        # Decode HTML entities (&amp; → &)
        clean = unescape(clean)
        # Collapse whitespace
        clean = re.sub(r"\s+", " ", clean).strip()
        return clean

    @staticmethod
    def _format_date(date_str, fmt: str = "%Y-%m-%d") -> str:
        """Convert date to destination-expected format.

        Accepts datetime/date objects directly; tries ISO format first,
        then common formats for strings. Also unwraps Mongo extended JSON
        date wrappers (`{"$date": "..."}`) which arrive when an upstream
        publisher dumps a Mongo Date with bson.json_util.
        """
        if not date_str:
            return date_str
        # Mongo extended JSON: {"$date": "2026-01-24T00:00:00.000Z"} or {"$date": <epoch_ms>}
        if isinstance(date_str, dict) and "$date" in date_str:
            date_str = date_str["$date"]
        if isinstance(date_str, datetime):
            return date_str.strftime(fmt)
        if not isinstance(date_str, str):
            return date_str

        # Try ISO 8601 first
        for parse_fmt in [
            "%Y-%m-%dT%H:%M:%S.%fZ",
            "%Y-%m-%dT%H:%M:%SZ",
            "%Y-%m-%dT%H:%M:%S%z",
            "%Y-%m-%dT%H:%M:%S",
            "%Y-%m-%d %H:%M:%S",
            "%Y-%m-%d",
            "%d/%m/%Y",
            "%m/%d/%Y",
        ]:
            try:
                return datetime.strptime(date_str, parse_fmt).strftime(fmt)
            except ValueError:
                continue

        # Fallback: fromisoformat (handles timezone offsets)
        try:
            return datetime.fromisoformat(date_str).strftime(fmt)
        except (ValueError, TypeError):
            pass

        logger.warning(f"Could not parse date '{date_str}', returning as-is")
        return date_str

    @staticmethod
    def _generate_sku(product_name: str, variant_name: str) -> str:
        """Generate a SKU from product name and variant name.

        Example: "March 7 prod 05" + "M" → "MARCH-7-PROD-05-M"
        """
        raw = f"{product_name}-{variant_name}" if variant_name else product_name
        # Normalize unicode, strip non-alphanumeric (keep hyphens/spaces), uppercase
        raw = unicodedata.normalize("NFKD", raw)
        raw = re.sub(r"[^\w\s-]", "", raw)
        raw = re.sub(r"[\s_]+", "-", raw).strip("-")
        return raw.upper()

    @staticmethod
    def _sanitize_ids(data: Any) -> Any:
        """Recursively remove or cast 'id' fields that aren't valid integers.

        Shopify requires all ID fields to be integers. Non-numeric IDs
        (UUIDs, composite strings) are stripped entirely.
        """
        ID_FIELDS = {"id", "product_id", "variant_id", "inventory_item_id"}

        if isinstance(data, dict):
            sanitized = {}
            for key, val in data.items():
                if key in ID_FIELDS:
                    if isinstance(val, int):
                        sanitized[key] = val
                    elif isinstance(val, str) and val.isdigit():
                        sanitized[key] = int(val)
                    # else: skip non-numeric id entirely
                else:
                    sanitized[key] = ConvertToDestinationStandard._sanitize_ids(val)
            return sanitized
        elif isinstance(data, list):
            return [ConvertToDestinationStandard._sanitize_ids(item) for item in data]
        return data
