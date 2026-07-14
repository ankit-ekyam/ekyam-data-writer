"""
Shared test fixtures for data_writer_service queue tracking tests.
"""

import pytest
from unittest.mock import MagicMock, AsyncMock


@pytest.fixture
def mock_mongo_repo():
    """Mocked MongoRepository with update_workflow_entity_run tracked."""
    repo = MagicMock()
    repo.update_workflow_entity_run = MagicMock(return_value=True)
    repo.get_template = MagicMock(return_value=None)
    repo.get_client_db_name = MagicMock(return_value={"client_db_name": "test_db"})
    repo.get_auth_credentials = AsyncMock(return_value=None)
    return repo


def make_kafka_message(
    run_id="run-001",
    entity_id="ENT-001",
    org_id="org-001",
    org_name="test_org",
    connector_name="shopify",
    entity_name="orders",
    event_type="create",
    include_metadata=True,
):
    """Build a minimal Kafka message payload."""
    if not include_metadata:
        return {"payload": {"ekyam_standard": {"order_id": entity_id}}}

    return {
        "metadata": {
            "workflow_run_id": run_id,
            "workflow_id": {"workflow_id": "wf-001"},
            "connector_name": connector_name,
            "entity_name": entity_name,
            "org_name": org_name,
            "org_id": org_id,
            "entity_id": entity_id,
            "event_type": event_type,
            "webhook_source": "",
        },
        "ekyam_standard": {"order_id": entity_id, "status": "PLACED"},
    }
