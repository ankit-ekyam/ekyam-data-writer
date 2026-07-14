import logging
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from typing import Any, Dict, List, Optional, Union

from ..registry import register_writer
from ..writer_strategy import IWriterPlugin

logger = logging.getLogger(__name__)

def _build_retry_session(
    retries: int = 3,
    backoff_factor: float = 0.3,
    status_forcelist: tuple = (429, 500, 502, 503, 504),
) -> requests.Session:
    """Build a requests.Session with automatic retry + exponential backoff."""
    session = requests.Session()
    retry = Retry(
        total=retries,
        backoff_factor=backoff_factor,
        status_forcelist=status_forcelist,
        allowed_methods=["GET", "PUT", "DELETE"],
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session

@register_writer("woocommerce")
class WooCommerceWriterPlugin(IWriterPlugin):
    """
    Writer plugin for pushing data to WooCommerce via REST API.
    """

    def get_destination_name(self) -> str:
        return "woocommerce"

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
        """Push data to WooCommerce."""
        if not auth_context:
            return {"status": "failed", "error": "auth_context is missing"}

        # Extract credentials
        consumer_key = auth_context.get("consumer_key")
        consumer_secret = auth_context.get("consumer_secret")
        
        if not consumer_key or not consumer_secret:
            return {"status": "failed", "error": "WooCommerce consumer_key or consumer_secret is missing"}

        # Extract base URL
        try:
            base_url = template["api"]["base_url"].rstrip('/')
        except KeyError:
            return {"status": "failed", "error": "Template is missing api.base_url"}

        # Define endpoint mappings
        endpoints = {
            "orders": "orders",
            "products": "products",
            "customers": "customers",
            "inventory": "products"  # inventory maps to products typically
        }
        
        endpoint = endpoints.get(entity, entity)
        
        if operation in ("update", "delete") and item_id:
            endpoint = f"{endpoint}/{item_id}"

        # Initialize session
        from woocommerce import API
        wcapi = API(
            url=base_url,
            consumer_key=consumer_key,
            consumer_secret=consumer_secret,
            version="wc/v3",
            timeout=30
        )
        
        try:
            payload = data[0] if isinstance(data, list) and len(data) > 0 else data
            
            import logging
            logging.warning(f"[WooCommerce Writer] Payload type: {type(payload)}, webhook_source: {webhook_source}")

            # WooCommerce requires product_id or sku for each line item.
            # If a line item is a "custom" item from Shopify without a mapped product, we provide a fallback.
            if isinstance(payload, dict) and "line_items" in payload:
                for item in payload["line_items"]:
                    if not item.get("product_id") and not item.get("sku"):
                        item["sku"] = "custom-item"

            # Set 'created_via' so that WooCommerce displays the correct Origin in the Orders list
            if isinstance(payload, dict):
                # Always force Shopify as origin for WooCommerce orders if not explicitly set
                payload["created_via"] = "Shopify"
                logging.warning(f"[WooCommerce Writer] Forced created_via: {payload['created_via']}")

            if operation == "create":
                response = wcapi.post(endpoint, payload)
            elif operation == "update":
                response = wcapi.put(endpoint, payload)
            elif operation == "delete":
                response = wcapi.delete(endpoint, params={"force": True})
            else:
                return {"status": "failed", "error": f"Unsupported operation: {operation}"}
                
            response.raise_for_status()
            response_body = response.json()
            
            # Extract WooCommerce ID
            destination_id = str(response_body.get("id")) if isinstance(response_body, dict) else None
            
            return {
                "status": "success",
                "destination_id": destination_id,
                "response_body": response_body
            }
            
        except requests.exceptions.RequestException as e:
            error_msg = str(e)
            resp_body = None
            if e.response is not None:
                error_msg = f"{e.response.status_code}: {e.response.text}"
                try:
                    resp_body = e.response.json()
                except Exception:
                    pass
            logger.error(f"WooCommerce API error: {error_msg}")
            return {
                "status": "failed",
                "error": error_msg,
                "response_body": resp_body
            }
