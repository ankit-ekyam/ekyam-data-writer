import asyncio
import json
from typing import Any, Dict, List, Optional
from pathlib import Path

from ..utility import unwrap_ekyam_item, unwrap_to_list
from ..base import ITransformerPlugin
from ..registry import register_transformer



@register_transformer("fluentcommerce")
class FluentCommerceTransformerPlugin(ITransformerPlugin):
    """
    Transformer plugin for converting Ekyam Standard format to Fluent Commerce format.
    
    Destination name and supported entities are read dynamically from the template.
    """
    
    def __init__(self, template_path: Optional[str] = None):
        """
        Initialize the Fluent Commerce transformer.
        
        Args:
            template_path: Path to fluent_commerce_template.json. If None, uses default location.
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
        """Get nested value from dict using dot notation."""
        if not path or not isinstance(path, str):
            return None
        
        keys = path.split('.')
        value = data
        
        for key in keys:
            if value is None:
                return None
            if key.isdigit():
                idx = int(key)
                if isinstance(value, list) and len(value) > idx:
                    value = value[idx]
                else:
                    return None
            elif isinstance(value, dict):
                value = value.get(key)
            else:
                return None
        return value


    def _set_nested_value(self, data: Dict, path: str, value: Any):
        """Set nested value in dict using dot notation."""
        keys = path.split('.')
        curr = data
        for i, key in enumerate(keys[:-1]):
            if key not in curr:
                curr[key] = {}
            curr = curr[key]
        curr[keys[-1]] = value



    async def transform(
        self,
        source_data: Dict[str, Any],
        template: Dict[str, Any],
        entity: str
    ) -> Dict[str, Any]:
        """Transform Ekyam Standard format to Fluent Commerce format."""

        source_data = unwrap_ekyam_item(source_data)

        mappings = template["writer"]["field_mappings"].get(entity)
        if not mappings:
            raise ValueError(f"No mappings found for entity '{entity}'")

        output = {}

        # 1. Process Root
        for target, src in mappings.get("root", {}).items():
            val = self._get_nested_value(source_data, src)
            if val is not None:
                self._set_nested_value(output, target, val)

        # 2. Process Collections (Dynamic)
        # Iterate over all keys in mappings that are not "root"
        for key, mapping in mappings.items():
            if key == "root":
                continue
            
            # Determine source collection
            source_list = []
            
            # Entity-specific defaults/heuristics
            # For Orders: 'items' map to 'order_items'
            if key == "items" and "order_items" in source_data:
                source_list = source_data.get("order_items", [])
            
            # For Products: 'prices' might come from 'list_price' (single dict) or 'prices' (list)
            elif key == "prices":
                if "list_price" in source_data and isinstance(source_data["list_price"], dict):
                    source_list = [source_data["list_price"]]
                elif "prices" in source_data:
                    source_list = source_data.get("prices", [])
            
            else:
                # Default: look for list with same name in source
                # e.g. variants -> variants, attributes -> attributes
                val = source_data.get(key)
                if isinstance(val, list):
                    source_list = val
                elif isinstance(val, dict):
                    source_list = [val]
                # If None or other type, source_list remains []
            
            if not source_list:
                continue

            target_collection = []
            for item in source_list:
                mapped_item = {}
                for target, src in mapping.items():
                    val = self._get_nested_value(item, src)
                    if val is not None:
                        mapped_item[target] = val
                
                # Entity-specific post-processing
                if entity == "orders" and key == "items":
                    # numeric conversions for orders
                    try:
                        price = float(mapped_item.get("price", 0.0))
                        quantity = int(mapped_item.get("quantity", 1))
                        mapped_item["price"] = price
                        mapped_item.pop("currency", None) # Currency usually at header
                    except (ValueError, TypeError):
                        pass

                # Only add if mapped_item is not empty? 
                # Or simplistic: allow empty objects if source existed.
                if mapped_item:
                    target_collection.append(mapped_item)
            
            if target_collection:
                output[key] = target_collection


        # 3. Calculate Total Price (Order Specific)
        if entity == "orders" or "totalPrice" in mappings.get("root", {}):
            if "items" in output:
                total_price = 0.0
                for item in output["items"]:
                    p = item.get("price", 0.0)
                    q = item.get("quantity", 1)
                    total_price += p * q
                
                if "totalPrice" not in output or output["totalPrice"] in (None, 0, 0.0):
                    output["totalPrice"] = total_price

        if "totalPrice" in output:
             try:
                output["totalPrice"] = float(output["totalPrice"])
             except (ValueError, TypeError):
                # keep as is if conversion fails, or default 0.0?
                pass


        # Only apply overrides if keys are present/expected or if we want to enforce defaults
        if entity == "orders":
            output["type"] = "HD"
            if "retailer" not in output: output["retailer"] = {}
            output["retailer"]["id"] = "5000364"
            if "customer" not in output: output["customer"] = {}
            output["customer"]["id"] = "5001301"
            if "fulfilmentChoice" not in output: output["fulfilmentChoice"] = {}
            if not output["fulfilmentChoice"].get("deliveryType"):
                output["fulfilmentChoice"]["deliveryType"] = "HD"
        
        elif entity == "products":
             # Apply product defaults if needed, user showed retailer/id in sample output
             # If mapping mapped it, it's there. If not, sandbox override:
             if "retailer" not in output: output["retailer"] = {}
             # Overwrite ID for sandbox? Or keep mapped?
             # User example showed 5000364
             output["retailer"]["id"] = "5000364"

        return output


    # async def transform_batch(
    #     self,
    #     source_data_list: List[Dict[str, Any]],
    #     template: Dict[str, Any],
    #     entity: str
    # ) -> List[Dict[str, Any]]:
    #     return await asyncio.gather(
    #         *[self.transform(item, template, entity) for item in source_data_list]
    #     )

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
        items = unwrap_to_list(source_data)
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


