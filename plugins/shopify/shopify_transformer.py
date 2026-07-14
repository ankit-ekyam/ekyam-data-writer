import re
import json
import asyncio
import uuid
import datetime
from pathlib import Path
from ..base import ITransformerPlugin
from ..registry import register_transformer
from typing import Any, Dict, List, Optional
from ..utility import unwrap_ekyam_item, unwrap_to_list

@register_transformer("shopify")
class ShopifyTransformerPlugin(ITransformerPlugin):
    """
    Transformer plugin for converting Ekyam Standard format to Shopify format.
    
    Destination name and supported entities are read dynamically from the template.
    """
    
    def __init__(self, template_path: Optional[str] = None):
        """
        Initialize the Shopify transformer.
        
        Args:
            template_path: Path to shopify_template.json. If None, uses default location.
        """
        self._template: Optional[Dict] = None
        self._template_path = template_path
        self._destination_name: Optional[str] = None
        self._supported_entities: Optional[List[str]] = None
        
    def get_destination_name(self) -> str:
        """Get destination name from template connector.name or connector.machine_name."""
        if self._destination_name:
            return self._destination_name
        
        template = self._load_template()    
        connector = template.get("connector", {})
        self._destination_name = connector.get("name") or connector.get("machine_name") or "unknown"
        return self._destination_name


    def get_supported_entities(self, template):
        return list(template["writer"]["field_mappings"].keys())


    def _get_nested_value(self, data: Dict, path: str) -> Any:
        if not path:
            return None

        # Handle constants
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
        keys = path.split('.')
        curr = data
        for i, key in enumerate(keys[:-1]):
            if key not in curr:
                curr[key] = {}
            curr = curr[key]
        curr[keys[-1]] = value


    def _sanitize_ids(self, data: Any) -> Any:
        """Recursively remove or cast 'id' fields that aren't valid Shopify integers."""
        if isinstance(data, dict):
            sanitized = {}
            for key, val in data.items():
                if key == "id":
                    if isinstance(val, int):
                        sanitized[key] = val
                    elif isinstance(val, str) and val.isdigit():
                        sanitized[key] = int(val)
                    # else: skip non-numeric id entirely
                else:
                    sanitized[key] = self._sanitize_ids(val)
            return sanitized
        elif isinstance(data, list):
            return [self._sanitize_ids(item) for item in data]
        return data


    async def transform(
        self,
        source_data: Dict[str, Any],
        template: Dict[str, Any],
        entity: str
    ) -> Dict[str, Any]:
        """
        Transform a single Ekyam Standard record
        into destination (Shopify) format.
        """

        # Unwrap ekyam_standard payload
        source_data = unwrap_ekyam_item(source_data)

        writer = template.get("writer", {})
        mappings = writer.get("field_mappings", {}).get(entity)

        if not mappings:
            raise ValueError(f"No field mappings found for entity '{entity}'")

        output: Dict[str, Any] = {}
        
        # 1. Process Root (Simple Fields)
        root_mappings = mappings.get("root", {})
        for target, src in root_mappings.items():
            val = self._get_nested_value(source_data, src)
            if val is not None and val != "":
                # --- Shopify field fixes ---

                # 1. ID fields: cast numeric strings to int, skip non-numeric (e.g. UUIDs)
                if target in ("id", "product_id", "variant_id", "inventory_item_id"):
                    if isinstance(val, str):
                        if val.isdigit():
                            val = int(val)
                        else:
                            # Non-numeric ID (UUID etc.) — Shopify expects integer, skip it
                            continue
                    elif not isinstance(val, int):
                        continue

                # 2. Title: ensure not empty
                if target == "title" and not val:
                    val = "Untitled Product"

                # 3. Status: ensure valid Shopify product status.
                # Only applies to product-like entities — inventory uses status as an
                # internal gate field (Zoho adjustment state) and passes it through as-is.
                if target == "status" and entity != "inventory" and val not in ("active", "draft", "archived"):
                    val = "draft"

                self._set_nested_value(output, target, val)

        # 2. Process Lists (Siblings of root, e.g., variants, images)
        for target_key, mapping_config in mappings.items():
            if target_key == "root":
                continue
            
            # Determine source list path from config or fall back to target key
            # Template can specify "_source_key" to map e.g. line_items -> order_items
            if isinstance(mapping_config, dict) and "_source_key" in mapping_config:
                source_list_key = mapping_config["_source_key"]
                # Remove _source_key from field mappings so it's not treated as a field
                mapping_config = {k: v for k, v in mapping_config.items() if k != "_source_key"}
            else:
                source_list_key = target_key
                # Keep legacy fallback for images -> media
                if target_key == "images":
                    source_list_key = "media"
            
            source_list = source_data.get(source_list_key, [])
            
            if isinstance(source_list, list):
                transformed_list = []
                for item in source_list:
                    transformed_item = {}
                    for sub_target, sub_src in mapping_config.items():
                        # Handle static values
                        if isinstance(sub_src, str) and sub_src.startswith("'") and sub_src.endswith("'"):
                            val = sub_src.strip("'")
                        else:
                            val = self._get_nested_value(item, sub_src)
                            
                            # Fallback: If value not found in list item, try root source_data
                            if val is None:
                                val = self._get_nested_value(source_data, sub_src)
                        
                        if val is not None:
                            # --- Shopify field fixes (list items) ---
                            if sub_target in ("id", "product_id", "variant_id", "inventory_item_id"):
                                if isinstance(val, str):
                                    if val.isdigit():
                                        val = int(val)
                                    else:
                                        continue
                                elif not isinstance(val, int):
                                    continue

                            if sub_target == "title" and not val:
                                val = "Untitled Product"

                            if sub_target == "status" and val not in ("active", "draft", "archived"):
                                val = "draft"

                            self._set_nested_value(transformed_item, sub_target, val)
                    
                    if transformed_item:
                        transformed_list.append(transformed_item)
                
                if transformed_list:
                    output[target_key] = transformed_list

        output = self._sanitize_ids(output)

        # Attach valid categories as writer metadata for collection linking
        raw_categories = source_data.get("categories", [])
        valid_categories = [
            c for c in raw_categories
            if isinstance(c, dict) and c.get("name") and c.get("name") != ""
        ]
        if valid_categories:
            output["_categories"] = valid_categories

        # Attach group_name for product grouping (Zoho item group = Shopify product)
        group_name = source_data.get("custom", {}).get("group_name")
        if group_name:
            output["_group_name"] = group_name

        group_id = source_data.get("custom", {}).get("group_id")
        if group_id:
            output["_group_id"] = group_id

        # Attach inventory quantity for inline setting after variant creation
        aggregate_stock = source_data.get("aggregate_stock", {})
        sellable_qty = aggregate_stock.get("sellable") or aggregate_stock.get("total")
        if sellable_qty is not None:
            try:
                output["_inventory_quantity"] = int(float(str(sellable_qty)))
            except (ValueError, TypeError):
                pass

        return output


    async def transform_batch(
        self,
        source_data: Any,
        template: Dict[str, Any],
        entity: str
    ) -> List[Dict[str, Any]]:
        """
        Smart batch transformation.
        Handles both single items and batch payloads (payload -> data -> [items]).
        """
        # For inventory adjustments with line_items in custom (e.g. Zoho webhook),
        # expand each line_item into a separate inventory record.
        # If no custom line_items exist, fall through to the normal template-based transform.
        if entity == "inventory" and isinstance(source_data, dict):
            custom_data = (
                source_data.get("payload", {})
                .get("data", {})
                .get("custom", {})
            )
            if custom_data and custom_data.get("line_items"):
                adjustment_status = custom_data.get("status", "")
                records = []
                for li in custom_data["line_items"]:
                    item_id = li.get("item_id", "")
                    qty = li.get("quantity_adjusted", 0)
                    if not item_id:
                        continue
                    records.append({
                        "status": adjustment_status,
                        "source_variant_id": str(item_id),
                        "available_adjustment": int(qty),
                    })
                if records:
                    return records

        # Extract custom data BEFORE unwrapping (same pattern as zoho_transformer)
        # because unwrap_ekyam_item drills into ekyam_standard and loses the sibling custom field.
        custom_data = None
        if entity == "products" and isinstance(source_data, dict):
            custom_data = (
                source_data.get("payload", {})
                .get("data", {})
                .get("custom", {})
            )

        items = unwrap_to_list(source_data)

        if custom_data:
            for item in items:
                item["custom"] = custom_data

        return await asyncio.gather(
            *[self.transform(item, template, entity) for item in items]
        )


    async def validate_template(self, template: Dict[str, Any], entity: str) -> bool:
        """Validate the template structure."""
        if "writer" not in template:
            raise ValueError("Template missing 'writer' section")
        
        writer = template["writer"]
        if "field_mappings" not in writer:
            raise ValueError("Template missing 'writer.field_mappings' section")
        
        return True
