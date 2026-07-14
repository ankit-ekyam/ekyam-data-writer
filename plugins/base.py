from abc import ABC, abstractmethod
from typing import Any, Dict, List, Optional


class ITransformerPlugin(ABC):
    """
    Abstract base class for transformer plugins.
    
    Each transformer plugin is responsible for converting source data
    (e.g., Ekyam Standard format) into a destination-specific format.
    """

    @abstractmethod
    def get_destination_name(self) -> str:
        """
        Return the destination name this strategy handles.
        
        Returns:
            str: Destination identifier (e.g., 'shopify', 'sap', 'rabbit_mq')
        """
        pass

    @abstractmethod
    def get_supported_entities(self) -> List[str]:
        """
        Return list of entities this plugin can transform.
        
        Returns:
            List[str]: Entity names (e.g., ['products', 'orders', 'customers'])
        """
        pass

    @abstractmethod
    async def transform(
        self, 
        source_data: Dict[str, Any], 
        template: Dict[str, Any],
        entity: str
    ) -> Dict[str, Any]:
        """
        Transform source data to destination format using the provided template.
        
        Args:
            source_data: The source data to transform (e.g., Ekyam Standard format)
            template: Field mapping template for transformation
            entity: Entity type being transformed (e.g., 'products')
            
        Returns:
            Dict[str, Any]: Transformed data in destination format
        """
        pass

    @abstractmethod
    async def transform_batch(
        self, 
        source_data_list: List[Dict[str, Any]], 
        template: Dict[str, Any],
        entity: str
    ) -> List[Dict[str, Any]]:
        """
        Transform a batch of source data records.
        
        Args:
            source_data_list: List of source data records
            template: Field mapping template for transformation
            entity: Entity type being transformed
            
        Returns:
            List[Dict[str, Any]]: List of transformed records
        """
        pass

    @abstractmethod
    async def validate_template(self, template: Dict[str, Any], entity: str) -> bool:
        """
        Validate that the template is correctly structured for this plugin.
        
        Args:
            template: The template to validate
            entity: Entity type the template is for
            
        Returns:
            bool: True if valid, raises exception if invalid
        """
        pass
