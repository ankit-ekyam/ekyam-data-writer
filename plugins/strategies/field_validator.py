"""
Mandatory Field Validator for destination records.

Validates that data coming from the OUT Kafka topic contains all
mandatory/required fields for a given destination + entity combination.

If mandatory fields are missing, raises MissingMandatoryFieldError
with a clear message about which fields are missing. These fields
will be enriched later from data-reader-service or data-transformation-service.

The mandatory field definitions are stored in the MongoDB WriterConfig
document under writer.rest.entities.<entity>.mandatory_fields.

Usage:
    validator = FieldValidator()
    validator.validate(record, entity_cfg, entity_name, connector_name)
"""

import logging
from typing import Any, Dict, List, Optional

logger = logging.getLogger(__name__)


class MissingMandatoryFieldError(Exception):
    """Raised when a record is missing mandatory fields for a destination.

    Attributes:
        missing_fields: List of field names that are missing.
        entity: Entity name.
        connector: Connector name.
        message: Human-readable error message.
    """

    def __init__(
        self,
        missing_fields: List[str],
        entity: str,
        connector: str,
    ):
        self.missing_fields = missing_fields
        self.entity = entity
        self.connector = connector
        self.message = (
            f"Missing mandatory fields for {connector}/{entity}: "
            f"{', '.join(missing_fields)}. "
            f"These fields must be enriched from data-reader-service "
            f"or data-transformation-service before writing."
        )
        super().__init__(self.message)


class FieldValidator:
    """Validates records against mandatory field definitions from WriterConfig.

    Mandatory fields are defined per entity in the WriterConfig document:
    ```json
    {
        "writer": {
            "rest": {
                "entities": {
                    "products": {
                        "mandatory_fields": ["name", "rate", "unit"],
                        ...
                    }
                }
            }
        }
    }
    ```
    """

    def validate(
        self,
        record: Dict[str, Any],
        entity_cfg: Dict[str, Any],
        entity_name: str,
        connector_name: str,
    ) -> None:
        """Validate a single record against mandatory field definitions.

        Args:
            record: The data record to validate.
            entity_cfg: Entity configuration from WriterConfig.
            entity_name: Entity name (e.g., "products").
            connector_name: Connector name (e.g., "zoho").

        Raises:
            MissingMandatoryFieldError: If any mandatory fields are missing or empty.
        """
        mandatory_fields = entity_cfg.get("mandatory_fields", [])
        if not mandatory_fields:
            return

        missing = []
        for field in mandatory_fields:
            value = self._get_nested_value(record, field)
            if value is None or value == "" or value == []:
                missing.append(field)

        if missing:
            logger.warning(
                f"[FieldValidator] {connector_name}/{entity_name}: "
                f"Missing mandatory fields: {missing}"
            )
            raise MissingMandatoryFieldError(
                missing_fields=missing,
                entity=entity_name,
                connector=connector_name,
            )

        logger.debug(
            f"[FieldValidator] {connector_name}/{entity_name}: "
            f"All {len(mandatory_fields)} mandatory fields present."
        )

    def validate_batch(
        self,
        records: List[Dict[str, Any]],
        entity_cfg: Dict[str, Any],
        entity_name: str,
        connector_name: str,
    ) -> Dict[str, Any]:
        """Validate a batch of records. Returns summary of valid/invalid records.

        Does NOT raise — instead returns a report dict so the caller
        can decide whether to proceed with partial data or abort.

        Returns:
            {
                "valid_records": [...],
                "invalid_records": [
                    {"record": {...}, "missing_fields": [...], "error": "..."},
                    ...
                ]
            }
        """
        mandatory_fields = entity_cfg.get("mandatory_fields", [])
        if not mandatory_fields:
            return {"valid_records": records, "invalid_records": []}

        valid = []
        invalid = []

        for record in records:
            missing = []
            for field in mandatory_fields:
                value = self._get_nested_value(record, field)
                if value is None or value == "" or value == []:
                    missing.append(field)

            if missing:
                invalid.append({
                    "record": record,
                    "missing_fields": missing,
                    "error": (
                        f"Missing: {', '.join(missing)}. "
                        f"Enrichment needed from data-reader-service or "
                        f"data-transformation-service."
                    ),
                })
            else:
                valid.append(record)

        if invalid:
            logger.warning(
                f"[FieldValidator] {connector_name}/{entity_name}: "
                f"{len(invalid)}/{len(records)} records failed validation."
            )

        return {"valid_records": valid, "invalid_records": invalid}

    @staticmethod
    def _get_nested_value(data: Dict[str, Any], field_path: str) -> Any:
        """Get a value from a dict using dot-notation path.

        Supports:
          - "name" → data["name"]
          - "line_items.item_id" → checks if any item in line_items has item_id
        """
        parts = field_path.split(".")
        current = data

        for i, part in enumerate(parts):
            if current is None:
                return None

            if isinstance(current, dict):
                current = current.get(part)
            elif isinstance(current, list):
                # For lists, check if ANY item has the remaining path
                remaining = ".".join(parts[i:])
                for item in current:
                    if isinstance(item, dict):
                        val = FieldValidator._get_nested_value(item, remaining)
                        if val is not None and val != "" and val != []:
                            return val
                return None
            else:
                return None

        return current
