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
                        "total": str(li.get("price", "0.00")),
                        "sku": li.get("sku") or "custom-item",
                    })
                
                def map_address(src):
                    if not src:
                        return {}
                    
                    first_name = src.get("first_name") or ""
                    last_name = src.get("last_name") or ""
                    if not first_name and not last_name:
                        name = src.get("receiver_name") or src.get("name") or ""
                        if name:
                            parts = name.split(" ", 1)
                            first_name = parts[0]
                            last_name = parts[1] if len(parts) > 1 else ""

                    return {
                        "first_name": first_name or "",
                        "last_name": last_name or "",
                        "company": src.get("company") or "",
                        "address_1": src.get("address1") or src.get("street") or "",
                        "address_2": src.get("address2") or "",
                        "city": src.get("city") or "",
                        "state": src.get("province") or src.get("state") or "",
                        "postcode": src.get("zip") or src.get("postcode") or "",
                        "country": src.get("country_code") or src.get("country") or "",
                        "phone": src.get("phone") or ""
                    }
                    
                ekyam_std = record.get("ekyam_standard") or record
                ekyam_billing = ekyam_std.get("billing_address") or {}
                ekyam_shipping = ekyam_std.get("shipping_address") or {}
                customer = custom.get("customer") or {}
                custom_billing = custom.get("billing_address") or customer.get("default_address") or {}
                custom_shipping = custom.get("shipping_address") or {}
                
                billing_src = ekyam_billing if ekyam_billing.get("city") else custom_billing
                shipping_src = ekyam_shipping if ekyam_shipping.get("city") else custom_shipping
                
                billing_info = map_address(billing_src)
                shipping_info = map_address(shipping_src)
                
                email = ekyam_std.get("customer", {}).get("email") or custom.get("email") or ""
                if email:
                    billing_info["email"] = email

                wc_order = {
                    "status": "processing",
                    "currency": custom.get("currency", "USD"),
                    "line_items": wc_line_items,
                    "created_via": "Shopify"
                }
                
                if billing_info and any(billing_info.values()):
                    wc_order["billing"] = billing_info
                if shipping_info and any(shipping_info.values()):
                    wc_order["shipping"] = shipping_info
                    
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
