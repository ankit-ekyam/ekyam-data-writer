import re
import asyncio
import unicodedata
from datetime import datetime
from html import unescape
from ..base import ITransformerPlugin
from ..registry import register_transformer
from typing import Any, Dict, List, Optional
from ..utility import unwrap_ekyam_item, unwrap_to_list


def _generate_sku(product_name: str, variant_name: str) -> str:
    """Generate a SKU from product name and variant name. e.g. 'March 7 prod 05' + 'M' -> 'MARCH-7-PROD-05-M'."""
    raw = f"{product_name}-{variant_name}" if variant_name else product_name
    # Normalize unicode, strip non-alphanumeric (keep hyphens/spaces), uppercase
    raw = unicodedata.normalize("NFKD", raw)
    raw = re.sub(r"[^\w\s-]", "", raw)
    raw = re.sub(r"[\s_]+", "-", raw).strip("-")
    return raw.upper()


def _strip_html(text: str) -> str:
    """Strip HTML tags and decode entities to produce plain text."""
    if not text or not isinstance(text, str):
        return text
    # Remove HTML tags
    clean = re.sub(r"<[^>]+>", " ", text)
    # Decode HTML entities like &amp; -> &
    clean = unescape(clean)
    # Collapse whitespace
    clean = re.sub(r"\s+", " ", clean).strip()
    return clean


@register_transformer("zoho")
class ZohoTransformerPlugin(ITransformerPlugin):
    """
    Transformer plugin for converting Ekyam Standard format to Zoho Writer format.

    Destination name and supported entities are read dynamically from the template.
    """

    def __init__(self, template_path: Optional[str] = None):
        """
        Initialize the Zoho transformer.

        Args:
            template_path: Path to zoho_template.json. If None, uses default location.
        """
        self._template: Optional[Dict] = None
        self._template_path = template_path
        self._destination_name: Optional[str] = None
        self._supported_entities: Optional[List[str]] = None

    def get_destination_name(self) -> str:
        """Get destination name."""
        return "zoho"

    def get_supported_entities(self, template) -> List[str]:
        """Get supported entities from template field mappings."""
        return list(template.get("writer", {}).get("field_mappings", {}).keys())

    def _get_nested_value(self, data: Dict, path: str) -> Any:
        """Get nested value from dict using dot notation."""
        if not path:
            return None

        # Handle constants (e.g., "'constant_value'")
        if isinstance(path, str) and path.startswith("'") and path.endswith("'"):
            return path.strip("'")

        current = data
        tokens = re.split(r"\.(?![^\[]*\])", path)

        for token in tokens:
            match = re.match(r"(\w+)\[(\d+)\]", token)
            if match:
                key, index = match.group(1), int(match.group(2))
                current = current.get(key, [])
                if not isinstance(current, list) or len(current) <= index:
                    return None
                current = current[index]
            else:
                if not isinstance(current, dict):
                    return None
                current = current.get(token)

            if current is None:
                return None

        return current

    def _set_nested_value(self, data: Dict, path: str, value: Any):
        """Set nested value in dict using dot notation."""
        keys = path.split(".")
        curr = data
        for i, key in enumerate(keys[:-1]):
            if key not in curr:
                curr[key] = {}
            curr = curr[key]
        curr[keys[-1]] = value

    async def transform(
        self, source_data: Dict[str, Any], template: Dict[str, Any], entity: str
    ) -> Dict[str, Any]:
        """
        Transform a single Ekyam Standard record into Zoho Writer format.

        Args:
            source_data: Source data in Ekyam Standard format
            template: Field mapping template
            entity: Entity type (e.g., 'documents')

        Returns:
            Transformed data in Zoho Writer format
        """
        # Capture inventory data from custom.variants BEFORE unwrapping strips it
        # inventory_data = None
        # if entity in ("products", "items"):
        #     inventory_data = self._extract_inventory_data(source_data)

        # Unwrap ekyam_standard payload
        source_data = unwrap_ekyam_item(source_data)

        writer = template.get("writer", {})
        mappings = writer.get("field_mappings", {}).get(entity)

        if not mappings:
            raise ValueError(f"No field mappings found for entity '{entity}'")

        output: Dict[str, Any] = {}

        # Apply root field mappings
        for target, src in mappings.get("root", {}).items():
            val = self._get_nested_value(source_data, src)
            if val is not None and val != "":
                self._set_nested_value(output, target, val)

        # For customers: ensure contact_name is set (Zoho requires it)
        # If full_name was empty, construct from first_name + last_name
        if entity == "customers" and not output.get("contact_name"):
            first = source_data.get("first_name", "") or ""
            last = source_data.get("last_name", "") or ""
            constructed_name = f"{first} {last}".strip()
            if constructed_name:
                output["contact_name"] = constructed_name
                # Also set company_name if it was mapped to full_name and is missing
                if not output.get("company_name"):
                    output["company_name"] = constructed_name

        # Zoho expects dates in yyyy-MM-dd format
        if "date" in output and isinstance(output["date"], str):
            try:
                output["date"] = datetime.fromisoformat(output["date"]).strftime(
                    "%Y-%m-%d"
                )
            except (ValueError, TypeError):
                pass

        # Zoho rejects HTML in the description field — strip to plain text
        if "description" in output:
            output["description"] = _strip_html(output["description"])

        # Apply custom fields if present
        custom_fields = mappings.get("custom_fields", {})
        if custom_fields:
            for target, src in custom_fields.items():
                val = self._get_nested_value(source_data, src)
                if val is not None and val != "":
                    self._set_nested_value(output, target, val)

        # Apply line_items mapping if present (for orders, inventory adjustments, etc.)
        line_items_mapping = mappings.get("line_items", {})
        if line_items_mapping:
            # Try order_items array first, fall back to treating source as single item
            source_items = source_data.get("order_items", [])
            if not source_items:
                # For entities like inventory where the record itself is the line item
                source_items = [source_data]
            output["line_items"] = []
            for item in source_items:
                line_item = {}
                for target, src in line_items_mapping.items():
                    val = self._get_nested_value(item, src)
                    if val is not None and val != "":
                        self._set_nested_value(line_item, target, val)
                if line_item:
                    output["line_items"].append(line_item)

        # Apply contact_persons mapping if present (for customers)
        contact_persons_mapping = mappings.get("contact_persons", {})
        if contact_persons_mapping:
            contact_person = {}
            for target, src in contact_persons_mapping.items():
                val = self._get_nested_value(source_data, src)
                if val is not None and val != "":
                    self._set_nested_value(contact_person, target, val)
            if contact_person:
                output["contact_persons"] = [contact_person]

        # Apply items mapping if present (for item groups — products with variants)
        items_mapping = mappings.get("items", {})
        if items_mapping:
            source_path = items_mapping.get("_source", "variants")
            source_items = self._get_nested_value(source_data, source_path) or []

            product_name = source_data.get("name", "")
            output["items"] = []
            for variant in source_items:
                # Replace Shopify's auto-generated "Default Title" with the
                # product name so item names stay unique in Zoho.
                if variant.get("name") == "Default Title" and product_name:
                    variant = {**variant, "name": product_name}

                item: Dict[str, Any] = {}
                for target, src in items_mapping.items():
                    if target == "_source":
                        continue
                    val = self._get_nested_value(variant, src)
                    if val is not None and val != "":
                        self._set_nested_value(item, target, val)

                # Zoho requires item names to be globally unique across all
                # item groups.  Prefix with product name to avoid collisions.
                name_key = "name" if "name" in item else "item_name" if "item_name" in item else None
                if name_key and item.get(name_key) and product_name:
                    raw_name = item[name_key]
                    if raw_name != product_name:
                        item[name_key] = f"{product_name} - {raw_name}"

                # Auto-generate SKU if missing
                if not item.get("sku"):
                    variant_name = variant.get("name", "")
                    item["sku"] = _generate_sku(product_name, variant_name)

                # Attach variant metadata for ID mapping after Zoho creation
                # (underscore-prefixed = internal, stripped by writer before sending)
                item["_variant_id"] = variant.get("variant_id")
                item["_inventory_item_id"] = variant.get("inventory_item_id")

                if item:
                    output["items"].append(item)

            # Strip attribute_name/option fields that resolved to null/empty
            # (handles single-variant products with no real options like "Default Title")
            for key in list(output.keys()):
                if key.startswith("attribute_name") and not output[key]:
                    del output[key]
            for item in output.get("items", []):
                for key in list(item.keys()):
                    if key.startswith("attribute_option_name") and not item[key]:
                        del item[key]

        return output

    # def _extract_inventory_data(
    #     self, source_data: Dict[str, Any]
    # ) -> Optional[Dict[str, Any]]:
    #     """
    #     Extract inventory quantity from source data before unwrapping.

    #     Looks for inventory_quantity in custom.variants[] (Shopify format)
    #     and aggregate_stock in ekyam_standard.

    #     Returns:
    #         Dict with initial_stock or None if no inventory data found.
    #     """
    #     total_qty = 0

    #     # Navigate through possible nesting: payload.data.custom or custom directly
    #     current = source_data
    #     if "payload" in current and isinstance(current["payload"], dict):
    #         current = current["payload"]
    #     if "data" in current and isinstance(current["data"], dict):
    #         current = current["data"]

    #     # Try custom.variants[].inventory_quantity (Shopify format)
    #     # Also extract inventory_item_ids for cross-entity id_map linking
    #     inventory_item_ids = []
    #     custom = current.get("custom", {})
    #     if custom:
    #         variants = custom.get("variants", [])
    #         for variant in variants:
    #             qty = variant.get("inventory_quantity", 0)
    #             if isinstance(qty, (int, float)):
    #                 total_qty += qty
    #             # Capture inventory_item_id for later id_map storage
    #             inv_item_id = variant.get("inventory_item_id")
    #             if inv_item_id:
    #                 inventory_item_ids.append(inv_item_id)

    #     # Fallback: ekyam_standard.aggregate_stock.total
    #     if total_qty == 0:
    #         ekyam = current.get("ekyam_standard", {})
    #         agg_stock = ekyam.get("aggregate_stock", {})
    #         total_str = agg_stock.get("total", "")
    #         if total_str and str(total_str).strip():
    #             try:
    #                 total_qty = int(float(total_str))
    #             except (ValueError, TypeError):
    #                 pass

    #     if total_qty > 0:
    #         result = {"initial_stock": total_qty}
    #         if inventory_item_ids:
    #             result["inventory_item_ids"] = inventory_item_ids
    #         return result

    #     return None

    async def transform_batch(
        self, source_data: Any, template: Dict[str, Any], entity: str
    ) -> List[Dict[str, Any]]:
        """
        Smart batch transformation.
        Handles both single items and batch payloads.
        """
        # 1. For products, extract custom data (e.g. options) BEFORE unwrapping
        # because unwrap_ekyam_item drills into ekyam_standard and loses the sibling custom field.
        custom_data = None
        if entity in ("products", "items") and isinstance(source_data, dict):
            custom_data = (
                source_data.get("payload", {})
                .get("data", {})
                .get("custom", {})
            )

        # 2. Extract order_items for inventory decrease after order creation
        if entity == "orders":
            try:
                ekyam = (
                    source_data.get("payload", {})
                    .get("data", {})
                    .get("ekyam_standard", {})
                )
            except Exception:
                pass

        # 3. Create the unwrapped ekyam_standard results
        items = unwrap_to_list(source_data)

        # 4. Re-attach custom data to each unwrapped item so mappings like
        # "custom.options[0].name" resolve correctly in _get_nested_value
        if custom_data:
            for item in items:
                item["custom"] = custom_data

        results = await asyncio.gather(
            *[self.transform(item, template, entity) for item in items]
        )

        return results

    async def validate_template(self, template: Dict[str, Any], entity: str) -> bool:
        """
        Validate the template structure.

        Args:
            template: Template to validate
            entity: Entity type

        Returns:
            True if valid, raises exception if invalid
        """
        if "writer" not in template:
            raise ValueError("Template missing 'writer' section")

        writer = template["writer"]
        if "field_mappings" not in writer:
            raise ValueError("Template missing 'writer.field_mappings' section")

        if entity not in writer["field_mappings"]:
            raise ValueError(f"Template missing field mappings for entity '{entity}'")

        return True
