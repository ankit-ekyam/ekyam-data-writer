import logging
from typing import Any, Dict, List, Optional

from ..base import ITransformerPlugin
from ..registry import register_transformer
from ..utility import unwrap_ekyam_item, unwrap_to_list

logger = logging.getLogger(__name__)

@register_transformer("woocommerce")
class WooCommerceTransformerPlugin(ITransformerPlugin):
    """
    Transformer plugin for converting Ekyam Standard format to WooCommerce format.
    """
    
    def __init__(self, template_path: Optional[str] = None):
        self._template_path = template_path

    def get_destination_name(self) -> str:
        return "woocommerce"

    async def validate_template(self, template: Dict, entity: str = "") -> bool:
        """Validate that the given template has the necessary fields."""
        if not template:
            raise ValueError("Template cannot be empty")
        return True

    async def transform_batch(self, source_data: Dict, template: Dict, entity: str = "") -> List[Dict]:
        """
        Transform a batch of Ekyam standard records into WooCommerce format.
        """
        successes = []
        
        try:
            # source_data["payload"]["data"] is usually a list of records or a single record
            data = source_data.get("payload", {}).get("data", [])
            records = data if isinstance(data, list) else [data]
            
            for record in records:
                custom = record.get("custom", {})
                wc_line_items = []
                for li in custom.get("line_items", []):
                    wc_line_items.append({
                        "name": li.get("title") or li.get("name") or "Unknown Item",
                        "quantity": li.get("quantity", 1),
                        "total": str(li.get("price", "0.00"))
                    })
                
                wc_order = {
                    "status": "processing",
                    "currency": custom.get("currency", "USD"),
                    "line_items": wc_line_items
                }
                successes.append(wc_order)
                
        except Exception as e:
            logger.error(f"Error transforming WooCommerce batch: {e}", exc_info=True)
            
        return successes

    async def transform(self, source_data: Dict, template: Dict, entity: str = "") -> Dict:
        """Transform a single record."""
        return source_data
        
    def get_supported_entities(self, template: Dict) -> List[str]:
        # Return common entities or read from template
        return ["orders", "products", "customers"]
    
    def transform(self, entity_type: str, data: Dict[str, Any], template: Dict[str, Any]) -> Dict[str, Any]:
        """
        Transform standard Ekyam data to WooCommerce format.
        For now, this performs a basic passthrough. 
        Detailed field mappings can be added here or rely on the global transformer.
        """
        # Unwrap standard Ekyam nesting if present
        unwrapped_data = unwrap_ekyam_item(data, entity_type)
        
        # WooCommerce specific mapping logic would go here.
        # E.g. if entity_type == "orders": map 'total_price' to 'total', etc.
        
        return unwrapped_data
