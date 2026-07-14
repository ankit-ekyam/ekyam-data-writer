"""
Tests for queue tracking in data_writer_service.

Verifies that update_workflow_entity_run() is called with the correct status
on every code path in handle_kafka_message, process_event, writer plugins,
and the tasks module.

Uses unittest.mock — no real MongoDB, Kafka, or external API connections.

Tests marked @pytest.mark.xfail document CURRENT GAPS (expected to fail until
the fixes are applied). Tests without xfail verify existing working behavior.
"""

import asyncio
import pytest
from unittest.mock import MagicMock, AsyncMock, patch, call

from conftest import make_kafka_message


# ---------------------------------------------------------------------------
# handle_kafka_message — validation exit paths
# ---------------------------------------------------------------------------

class TestHandleKafkaMessageValidation:

    @pytest.mark.asyncio
    @pytest.mark.xfail(reason="Gap: empty message returns without marking entity FAILED")
    async def test_empty_message_marks_failed(self):
        """Empty ekyam_data should result in a FAILED entity status update."""
        from main import handle_kafka_message

        with patch("main.MongoRepository") as MockRepo:
            mock_repo = MockRepo.return_value
            mock_repo.update_workflow_entity_run = MagicMock(return_value=True)

            await handle_kafka_message("out", "shopify", "orders", {})

            mock_repo.update_workflow_entity_run.assert_called_once()
            call_kwargs = mock_repo.update_workflow_entity_run.call_args[1]
            assert call_kwargs["status"] == "FAILED"

    @pytest.mark.asyncio
    @pytest.mark.xfail(reason="Gap: missing metadata returns without marking entity FAILED")
    async def test_missing_metadata_marks_failed(self):
        """Message with no metadata key should result in FAILED entity status."""
        from main import handle_kafka_message

        msg = {"payload": {"some_data": "value"}}  # no 'metadata' key

        with patch("main.MongoRepository") as MockRepo:
            mock_repo = MockRepo.return_value
            mock_repo.update_workflow_entity_run = MagicMock(return_value=True)

            await handle_kafka_message("out", "shopify", "orders", msg)

            mock_repo.update_workflow_entity_run.assert_called_once()
            call_kwargs = mock_repo.update_workflow_entity_run.call_args[1]
            assert call_kwargs["status"] == "FAILED"

    @pytest.mark.asyncio
    @pytest.mark.xfail(reason="Gap: missing required fields returns without marking entity FAILED")
    async def test_missing_required_fields_marks_failed(self):
        """Metadata missing required fields (org_id, entity_name) must mark entity FAILED."""
        from main import handle_kafka_message

        msg = {
            "metadata": {
                "workflow_run_id": "run-001",
                "entity_id": "ENT-001",
                # missing: org_id, entity_name, org_name, connector_name
            }
        }

        with patch("main.MongoRepository") as MockRepo:
            mock_repo = MockRepo.return_value
            mock_repo.update_workflow_entity_run = MagicMock(return_value=True)

            await handle_kafka_message("out", "shopify", "orders", msg)

            mock_repo.update_workflow_entity_run.assert_called_once()
            call_kwargs = mock_repo.update_workflow_entity_run.call_args[1]
            assert call_kwargs["status"] == "FAILED"
            assert "run-001" == call_kwargs["run_id"]

    @pytest.mark.asyncio
    async def test_no_template_marks_failed(self):
        """When template lookup returns None, entity must be marked FAILED."""
        from main import handle_kafka_message

        msg = make_kafka_message()

        with patch("main.MongoRepository") as MockRepo:
            mock_repo = MockRepo.return_value
            mock_repo.get_template = MagicMock(return_value=None)  # no template
            mock_repo.update_workflow_entity_run = MagicMock(return_value=True)

            await handle_kafka_message("out", "shopify", "orders", msg)

            mock_repo.update_workflow_entity_run.assert_called_once()
            call_kwargs = mock_repo.update_workflow_entity_run.call_args[1]
            assert call_kwargs["status"] == "FAILED"
            assert "template" in call_kwargs.get("error", "").lower() or \
                   "template" in str(mock_repo.update_workflow_entity_run.call_args).lower()

    @pytest.mark.asyncio
    async def test_no_auth_credentials_marks_failed(self):
        """When auth lookup returns None, entity must be marked FAILED."""
        from main import handle_kafka_message

        msg = make_kafka_message()

        with patch("main.MongoRepository") as MockRepo:
            mock_repo = MockRepo.return_value
            mock_repo.get_template = MagicMock(return_value={"some": "template"})
            mock_repo.get_client_db_name = MagicMock(return_value={"client_db_name": "test_db"})
            mock_repo.get_auth_credentials = AsyncMock(return_value=None)  # no auth
            mock_repo.update_workflow_entity_run = MagicMock(return_value=True)

            await handle_kafka_message("out", "shopify", "orders", msg)

            mock_repo.update_workflow_entity_run.assert_called_once()
            call_kwargs = mock_repo.update_workflow_entity_run.call_args[1]
            assert call_kwargs["status"] == "FAILED"

    @pytest.mark.asyncio
    @pytest.mark.xfail(reason="Gap: client db resolution failure returns without marking entity FAILED")
    async def test_client_db_resolution_failure_marks_failed(self):
        """When get_client_db_name raises, entity must be marked FAILED."""
        from main import handle_kafka_message

        msg = make_kafka_message()

        with patch("main.MongoRepository") as MockRepo:
            mock_repo = MockRepo.return_value
            mock_repo.get_template = MagicMock(return_value={"some": "template"})
            mock_repo.get_client_db_name = MagicMock(side_effect=Exception("Cannot decrypt org_id"))
            mock_repo.update_workflow_entity_run = MagicMock(return_value=True)

            await handle_kafka_message("out", "shopify", "orders", msg)

            mock_repo.update_workflow_entity_run.assert_called_once()
            call_kwargs = mock_repo.update_workflow_entity_run.call_args[1]
            assert call_kwargs["status"] == "FAILED"


# ---------------------------------------------------------------------------
# handle_kafka_message — process_event exception guard
# ---------------------------------------------------------------------------

class TestProcessEventExceptionGuard:

    @pytest.mark.asyncio
    async def test_process_event_exception_marks_entity_failed(self):
        """If process_event() raises, entity must be marked FAILED (not silently dropped)."""
        from main import handle_kafka_message

        msg = make_kafka_message()

        with patch("main.MongoRepository") as MockRepo, \
             patch("main.process_event", new_callable=AsyncMock) as mock_process:

            mock_repo = MockRepo.return_value
            mock_repo.get_template = MagicMock(return_value={"some": "template"})
            mock_repo.get_client_db_name = MagicMock(return_value={"client_db_name": "test_db"})
            mock_repo.get_auth_credentials = AsyncMock(return_value={
                "token": "abc", "db_name": "test_db", "org_id": "org-001"
            })
            mock_repo.update_workflow_entity_run = MagicMock(return_value=True)
            mock_process.side_effect = RuntimeError("Transformer plugin crashed")

            await handle_kafka_message("out", "shopify", "orders", msg)

            mock_repo.update_workflow_entity_run.assert_called_once()
            call_kwargs = mock_repo.update_workflow_entity_run.call_args[1]
            assert call_kwargs["status"] == "FAILED"
            assert "crashed" in call_kwargs.get("error", "").lower() or \
                   "RuntimeError" in call_kwargs.get("error", "")


# ---------------------------------------------------------------------------
# handle_kafka_message — edge case: no run_id before it's extracted
# ---------------------------------------------------------------------------

class TestRunIdUnavailable:

    @pytest.mark.asyncio
    async def test_no_tracking_when_run_id_unavailable(self):
        """When run_id can't be extracted, update_workflow_entity_run must NOT be called."""
        from main import handle_kafka_message

        # Message completely empty — run_id is None
        with patch("main.MongoRepository") as MockRepo:
            mock_repo = MockRepo.return_value
            mock_repo.update_workflow_entity_run = MagicMock()

            await handle_kafka_message("out", "shopify", "orders", {})

            # Without a run_id we can't track — should NOT call update
            # (calling it with run_id=None would be worse than not calling)
            for c in mock_repo.update_workflow_entity_run.call_args_list:
                assert c[1].get("run_id") is not None, \
                    "update_workflow_entity_run called with run_id=None"


# ---------------------------------------------------------------------------
# NetSuite writer — zero tracking (gap)
# ---------------------------------------------------------------------------

class TestNetsuiteWriterTracking:

    def test_netsuite_push_success_marks_completed(self):
        """NetSuite push success must update entity status to COMPLETED."""
        import requests as req_mod
        from plugins.netsuite.netsuite_writer import NetsuiteWriterPlugin
        from models.mongo_repository import MongoRepository

        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.text = '{"success": true}'

        with patch("plugins.netsuite.netsuite_writer.requests") as mock_requests, \
             patch("plugins.netsuite.netsuite_writer.MongoRepository") as MockRepo:

            mock_requests.post.return_value = mock_response
            mock_repo = MockRepo.return_value
            mock_repo.update_workflow_entity_run = MagicMock(return_value=True)

            from requests_oauthlib import OAuth1
            fake_oauth = MagicMock(spec=OAuth1)

            plugin = NetsuiteWriterPlugin()
            plugin._push_single(
                record={"externalId": "ENT-001", "name": "Test"},
                base_url="https://netsuite.example.com",
                endpoint="/services/rest/record",
                oauth_client=fake_oauth,
                run_id="run-001",
            )

            mock_repo.update_workflow_entity_run.assert_called_once()
            call_kwargs = mock_repo.update_workflow_entity_run.call_args[1]
            assert call_kwargs["status"] == "COMPLETED"

    def test_netsuite_push_http_error_marks_failed(self):
        """NetSuite HTTP error response must mark entity FAILED."""
        from plugins.netsuite.netsuite_writer import NetsuiteWriterPlugin

        mock_response = MagicMock()
        mock_response.status_code = 400
        mock_response.text = "Bad Request"

        with patch("plugins.netsuite.netsuite_writer.requests") as mock_requests, \
             patch("plugins.netsuite.netsuite_writer.MongoRepository") as MockRepo:

            mock_requests.post.return_value = mock_response
            mock_repo = MockRepo.return_value
            mock_repo.update_workflow_entity_run = MagicMock(return_value=True)

            from requests_oauthlib import OAuth1
            fake_oauth = MagicMock(spec=OAuth1)

            plugin = NetsuiteWriterPlugin()
            plugin._push_single(
                record={"externalId": "ENT-001"},
                base_url="https://netsuite.example.com",
                endpoint="/services/rest/record",
                oauth_client=fake_oauth,
                run_id="run-001",
            )

            mock_repo.update_workflow_entity_run.assert_called_once()
            call_kwargs = mock_repo.update_workflow_entity_run.call_args[1]
            assert call_kwargs["status"] == "FAILED"

    def test_netsuite_push_exception_marks_failed(self):
        """Exception in NetSuite push must mark entity FAILED."""
        from plugins.netsuite.netsuite_writer import NetsuiteWriterPlugin

        with patch("plugins.netsuite.netsuite_writer.requests") as mock_requests, \
             patch("plugins.netsuite.netsuite_writer.MongoRepository") as MockRepo:

            mock_requests.post.side_effect = ConnectionError("Network unreachable")
            mock_repo = MockRepo.return_value
            mock_repo.update_workflow_entity_run = MagicMock(return_value=True)

            from requests_oauthlib import OAuth1
            fake_oauth = MagicMock(spec=OAuth1)

            plugin = NetsuiteWriterPlugin()
            plugin._push_single(
                record={"externalId": "ENT-001"},
                base_url="https://netsuite.example.com",
                endpoint="/services/rest/record",
                oauth_client=fake_oauth,
                run_id="run-001",
            )

            mock_repo.update_workflow_entity_run.assert_called_once()
            call_kwargs = mock_repo.update_workflow_entity_run.call_args[1]
            assert call_kwargs["status"] == "FAILED"


# ---------------------------------------------------------------------------
# tasks.py — push_to_destination_task exception path
# ---------------------------------------------------------------------------

class TestTasksExceptionPath:

    @pytest.mark.asyncio
    async def test_tasks_push_exception_marks_entity_failed(self):
        """push_to_destination_task must mark entity FAILED before re-raising."""
        from tasks import push_to_destination_task
        from models.mongo_repository import MongoRepository

        with patch("tasks.WRITER_PLUGINS") as mock_plugins, \
             patch("tasks.MongoRepository") as MockRepo:

            mock_writer = AsyncMock()
            mock_writer.push = AsyncMock(side_effect=RuntimeError("API timeout"))
            mock_plugins.get.return_value = MagicMock(return_value=mock_writer)

            mock_repo = MockRepo.return_value
            mock_repo.update_workflow_entity_run = MagicMock(return_value=True)

            with pytest.raises(RuntimeError):
                await push_to_destination_task(
                    connector_name="shopify",
                    entity="orders",
                    data=[{"id": "ORD-001"}],
                    template={},
                    auth_context={"db_name": "test_db", "org_id": "org-001"},
                    run_id="run-001",
                )

            # Should have been called with FAILED before re-raising
            mock_repo.update_workflow_entity_run.assert_called_once()
            call_kwargs = mock_repo.update_workflow_entity_run.call_args[1]
            assert call_kwargs["status"] == "FAILED"


# ---------------------------------------------------------------------------
# Inventory background task failure
# ---------------------------------------------------------------------------

class TestInventoryBackgroundTask:

    @pytest.mark.asyncio
    async def test_inventory_background_task_failure_marks_failed(self):
        """When an inventory background task fails, entity must be marked FAILED."""
        from main import _background_task_done
        from models.mongo_repository import MongoRepository

        with patch("main.MongoRepository") as MockRepo:
            mock_repo = MockRepo.return_value
            mock_repo.update_workflow_entity_run = MagicMock(return_value=True)

            # Simulate a failed task
            failed_task = MagicMock()
            failed_task.cancelled.return_value = False
            failed_task.exception.return_value = RuntimeError("Inventory push failed")
            # Attach context so callback can identify the entity
            failed_task.get_name.return_value = "inventory_run-001_ENT-001"

            _background_task_done(failed_task)

            mock_repo.update_workflow_entity_run.assert_called_once()
            call_kwargs = mock_repo.update_workflow_entity_run.call_args[1]
            assert call_kwargs["status"] == "FAILED"

    @pytest.mark.asyncio
    async def test_inventory_background_task_success_not_crashed(self):
        """_background_task_done must not crash for successful tasks."""
        from main import _background_task_done

        successful_task = MagicMock()
        successful_task.cancelled.return_value = False
        successful_task.exception.return_value = None  # no exception

        # Should not raise
        _background_task_done(successful_task)

    @pytest.mark.asyncio
    async def test_concurrent_inventory_tasks_individually_tracked(self):
        """Each inventory task failure must be tracked independently."""
        from main import _background_task_done
        from models.mongo_repository import MongoRepository

        with patch("main.MongoRepository") as MockRepo:
            mock_repo = MockRepo.return_value
            mock_repo.update_workflow_entity_run = MagicMock(return_value=True)

            # 3 tasks: 2 succeed, 1 fails
            for i in range(2):
                t = MagicMock()
                t.cancelled.return_value = False
                t.exception.return_value = None
                _background_task_done(t)

            failed_task = MagicMock()
            failed_task.cancelled.return_value = False
            failed_task.exception.return_value = RuntimeError("Inventory API 500")
            _background_task_done(failed_task)

            # Only the failed task should trigger an update
            assert mock_repo.update_workflow_entity_run.call_count == 1
            call_kwargs = mock_repo.update_workflow_entity_run.call_args[1]
            assert call_kwargs["status"] == "FAILED"


# ---------------------------------------------------------------------------
# DB write failure resilience
# ---------------------------------------------------------------------------

class TestDbWriteResilience:

    @pytest.mark.asyncio
    async def test_db_write_failure_doesnt_crash_handler(self):
        """If update_workflow_entity_run raises, handle_kafka_message must not crash."""
        from main import handle_kafka_message

        msg = make_kafka_message()

        with patch("main.MongoRepository") as MockRepo:
            mock_repo = MockRepo.return_value
            mock_repo.get_template = MagicMock(return_value=None)
            mock_repo.update_workflow_entity_run = MagicMock(
                side_effect=ConnectionError("MongoDB down")
            )

            # Should not raise — tracking failures must be non-fatal
            try:
                await handle_kafka_message("out", "shopify", "orders", msg)
            except ConnectionError:
                pytest.fail("DB failure leaked out of handle_kafka_message — must be swallowed")


# ---------------------------------------------------------------------------
# MongoRepository.update_workflow_entity_run — contract tests
# ---------------------------------------------------------------------------

class TestMongoRepositoryContract:

    def test_update_workflow_entity_run_sets_status(self):
        """update_workflow_entity_run must write the given status to MongoDB."""
        from models.mongo_repository import MongoRepository

        repo = MongoRepository()
        repo.mongo_connect = MagicMock()
        mock_db = MagicMock()
        mock_collection = MagicMock()
        mock_collection.update_one = MagicMock(
            return_value=MagicMock(matched_count=1, modified_count=1)
        )
        mock_db.get_collection = MagicMock(return_value=mock_collection)
        repo.mongo_connect.return_value = mock_db

        with patch.object(repo, "mongo_connect", return_value=mock_db):
            repo.update_workflow_entity_run(
                db_name="test_db",
                run_id="run-001",
                entity_id="ENT-001",
                status="COMPLETED",
                current_step="writer",
            )

        mock_collection.update_one.assert_called_once()
        call_args = mock_collection.update_one.call_args
        update_set = call_args[0][1]["$set"]
        assert update_set["status"] == "COMPLETED"
        assert update_set["currentStep"] == "writer"

    def test_update_workflow_entity_run_stores_error(self):
        """update_workflow_entity_run must persist the error message."""
        from models.mongo_repository import MongoRepository

        repo = MongoRepository()
        mock_db = MagicMock()
        mock_collection = MagicMock()
        mock_collection.update_one = MagicMock(
            return_value=MagicMock(matched_count=1, modified_count=1)
        )
        mock_db.get_collection = MagicMock(return_value=mock_collection)

        with patch.object(repo, "mongo_connect", return_value=mock_db):
            repo.update_workflow_entity_run(
                db_name="test_db",
                run_id="run-001",
                entity_id="ENT-001",
                status="FAILED",
                current_step="writer",
                error="data_writer: API returned 500",
            )

        update_set = mock_collection.update_one.call_args[0][1]["$set"]
        assert update_set["error"] == "data_writer: API returned 500"
