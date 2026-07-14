from enum import Enum
from fastapi import Query
from datetime import datetime
from typing import List, Dict, Any, Optional, Literal
from pydantic import BaseModel, Field, model_validator, AliasChoices

def validate_connector_name(org_db, connector_name: str):
    valid = org_db["WriterConfig"].distinct("connector_name")
    if connector_name not in valid:
        raise ValueError(f"Incorrect connector name received: '{connector_name}'. Valid connector names for this org are: {valid}")

def validate_entity_name(org_db, connector_name: str, entity_name: str):
    valid = org_db["WriterConfig"].distinct("entity_name", {"connector_name": connector_name})
    if entity_name not in valid:
        raise ValueError(f"Incorrect entity name received: '{entity_name}' for connector '{connector_name}'. Valid entity names are: {valid}")


class BaseStrictModel(BaseModel):
    @model_validator(mode="after")
    def check_blank_fields(self):
        for field_name, value in self.__dict__.items():
            if field_name == 'custom':
                continue
            if value in ("", None, {}):
                raise ValueError(f"Blank field found: {field_name}")
        return self


# Update Entity Mappings

class UpdateEntityMappingsPayload(BaseModel):
    org_id: str = Field(..., description="Unique Identifier for the organization", example="6613fdfc9371e340ccd7140e")
    connector_name: str = Field(..., description="Name of the connector", example="shopify")
    entity_name: str = Field(..., description="Name of the entity", example="orders")
    mappings: Dict[str, Any] = Field(..., description="Mappings object to update")

class RetryMechanismPayload(BaseModel):
    org_id: str = Field(..., description="Unique Identifier for the organization", example="6613fdfc9371e340ccd7140e")
    run_id: str = Field(..., description="Unique Identifier for the workflow run", example="6c52bd18-1e66-49d1-a759-25162be8fe96")
    entity_id: str = Field(..., description="Identifier of the specific entity within the run to retry", example="PROD_00027")
    operation: Literal["create", "update", "delete"] = Field(
        "create",
        description="Event type to replay on retry. create↔update may still be auto-reconciled by the writer based on existing ID mappings; delete is honored as-is.",
        example="create",
    )


class BulkRetryPayload(BaseModel):
    """Replay every FAILED writer entity of a workflow run in one call.

    The frontend sends only ``org_id`` + ``run_id``. A Celery task
    (``tasks.bulk_retry_task``) looks up all FAILED writer entities for that run
    in ``workflow_run_entities`` and replays each through the same logic as
    ``/writer-retry`` — in the background, so the API returns immediately instead
    of pushing each record synchronously. Records that fail again simply stay
    FAILED, so re-submitting the same run picks up only the leftovers.
    """
    org_id: str = Field(..., description="Unique Identifier for the organization", example="6613fdfc9371e340ccd7140e")
    run_id: str = Field(..., description="Workflow run whose FAILED writer entities should be retried", example="6c52bd18-1e66-49d1-a759-25162be8fe96")
    operation: Literal["create", "update", "delete"] = Field(
        "create",
        description="Event type to replay on retry for every record in the run.",
        example="create",
    )