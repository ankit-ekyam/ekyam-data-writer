"""
Fluent Commerce GraphQL hooks.

Fluent Commerce has minimal unique logic beyond what the GraphQLWriterStrategy
handles. The main connector-specific concerns are:
  - Extracting the correct entity ID from records (ref, order_id)
  - Response ID mapping for downstream id_map storage
"""

from typing import Any, Dict, List, Tuple

from plugins.strategies.hooks.base import IConnectorHooks


class FluentHooks(IConnectorHooks):
    """Hooks for Fluent Commerce GraphQL writer."""

    def _get_id_fields(self, entity: str) -> List[str]:
        """Return the list of source ID fields for Fluent Commerce entities."""
        # 'ref' is Fluent's primary identifier; order_id/product_id come from Ekyam Standard.
        return ["ref", "order_id", "product_id"]

    def get_response_id_map(self) -> Dict[str, tuple]:
        """Map entity → (response_key, id_field) for Fluent Commerce GraphQL responses.

        A successful createProduct mutation returns:
            {"data": {"createProduct": {"id": "...", "ref": "...", "status": "..."}}}

        The GraphQL strategy extracts from response_json["data"][mutation_name].
        """
        return {
            "products": ("createProduct", "id"),
            "orders": ("createOrder", "id"),
        }
