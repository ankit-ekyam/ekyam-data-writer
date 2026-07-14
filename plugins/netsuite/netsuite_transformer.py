from h11 import PRODUCT_ID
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

@register_transformer("netsuite")
class NetsuiteTransformerPlugin(ITransformerPlugin):
    """
    Transformer plugin for converting Ekyam Standard format to Netsuite format.
    
    Destination name and supported entities are read dynamically from the template.
    """
    
    def __init__(self, template_path: Optional[str] = None):
        """
        Initialize the Netsuite transformer.
        
        Args:
            template_path: Path to netsuite_template.json. If None, uses default location.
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



    async def transform(
        self,
        source_data: Dict[str, Any],
        template: Dict[str, Any],
        entity: str
    ) -> Dict[str, Any]:
        """
        Transform a single Ekyam Standard record
        into destination (NetSuite) format.
        """

        # Unwrap ekyam_standard payload
        source_data = unwrap_ekyam_item(source_data)

        writer = template.get("writer", {})
        mappings = writer.get("field_mappings", {}).get(entity)

        if not mappings:
            raise ValueError(f"No field mappings found for entity '{entity}'")

        output: Dict[str, Any] = {}

    
        for target, src in mappings.get("root", {}).items():
            val = self._get_nested_value(source_data, src)
            if val is not None and val != "":
                self._set_nested_value(output, target, val)

        custom_fields = mappings.get("custom_fields", {})
        if custom_fields:
            output["customFieldList"] = {}
            for target, src in custom_fields.items():
                val = self._get_nested_value(source_data, src)
                if val is not None and val != "":
                    output["customFieldList"][target] = val
        if entity in ["products", "inventory"]:
            if "itemId" not in output:
                unique_id = str(uuid.uuid4())
                timestamp = datetime.datetime.now().strftime('%Y%m%d-%H%M%S')
                output['itemId'] = output['custitem_external_product_id']

            if "assetAccount" not in output:
                output["assetAccount"] = {"id": "128"}
            if "cogsAccount" not in output:
                output["cogsAccount"] = {"id": "52"}
            if "incomeAccount" not in output:
                output["incomeAccount"] = {"id": "54"}
            if "taxSchedule" not in output:
                output["taxSchedule"] = {"id": "1"}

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
