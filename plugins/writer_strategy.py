from abc import ABC, abstractmethod
from typing import Any, Dict, List, Optional, Union


class IWriterPlugin(ABC):
    """
    Abstract base class for writer plugins.

    Each writer plugin is responsible for pushing transformed data
    to the destination system API.
    """

    @abstractmethod
    def get_destination_name(self) -> str:
        """
        Return the destination name this plugin handles.

        Returns:
            str: Destination identifier (e.g., 'shopify', 'sap')
        """
        pass

    @abstractmethod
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
        """
        Push data to the destination.

        Args:
            data: Transformed data to push
            template: Configuration template (contains endpoints, etc.)
            entity: Entity type (e.g., 'products')
            auth_context: Authentication headers/context
            run_id: Workflow run ID for status updates
            operation: Operation type ('create', 'update', 'delete')
            item_id: Source entity ID for update/delete lookups
            connector_name: Name of the connector (e.g., 'zoho', 'shopify')
            webhook_source: Source of webhook event
            event_type: Event type ('create', 'update', 'delete')

        Returns:
            Dict containing response details (status, response_body, etc.)
        """
        pass
