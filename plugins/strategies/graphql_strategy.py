"""
Generic GraphQL Writer Strategy.

Follows the same architecture as RestWriterStrategy:
  - Registered via @accept_class("graphql") in WRITER_STRATEGIES
  - Inherits IWriterStrategy base class
  - Same constructor signature (auth_provider, hooks, max_workers, use_parallel)
  - Same execute() signature matching IWriterPlugin.push()
  - Same WriterContext, HookResult, hook pipeline

Pipeline per record:
  1. hooks.pre_process()          — Intercept (can short-circuit the flow)
  2. hooks.resolve_destination_id() — ID mapping lookup
  3. hooks.adjust_operation()     — Auto-switch create↔update
  4. hooks.before_request()       — Pre-processing on the record
  5. Build GraphQL mutation + payload from template
  6. Execute HTTP POST to GraphQL endpoint
  7. auth_provider.on_auth_failure() on 401 → retry
  8. Handle GraphQL errors (response.errors[])
  9. hooks.after_success() or hooks.on_error()
  10. Update workflow status
"""

import json
import logging
from typing import Any, Dict, List, Optional, Union

import requests

from models.mongo_repository import MongoRepository
from workflow_tracking import update_entity_and_notify
from plugins.strategies.auth.base import IAuthProvider
from plugins.strategies.context import HookResult, WriterContext
from plugins.strategies.hooks.base import IConnectorHooks
from .writer_base_template import IWriterStrategy
from .accept_writer_classes import accept_class
from throttling import check_rate_limit
from ekyam_logging import get_logger

logger = logging.getLogger(__name__)
log = get_logger(__name__)


@accept_class("graphql")
class GraphQLWriterStrategy(IWriterStrategy):
    """Generic GraphQL writer strategy that delegates connector-specific logic to hooks."""

    def __init__(
        self,
        auth_provider: IAuthProvider,
        hooks: IConnectorHooks,
        max_workers: int = 10,
        use_parallel: bool = False,
    ):
        self.auth_provider = auth_provider
        self.hooks = hooks
        self.max_workers = max_workers
        self.use_parallel = use_parallel

    async def execute(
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
        """Main entry point. Mirrors IWriterPlugin.push() signature for compatibility."""
        try:
            if not auth_context:
                return self._error(400, f"Missing auth_context for {connector_name}")

            # --- Build initial context (shared across records) ---
            ctx_template = WriterContext(
                record={},
                template=template,
                entity=entity,
                auth_context=auth_context,
                connector_name=connector_name,
                operation=operation,
                event_type=event_type,
                item_id=item_id,
                run_id=run_id,
                db_name=auth_context.get("db_name"),
                webhook_source=webhook_source,
            )

            # --- Authenticate (once for the batch) ---
            ctx_template = await self.auth_provider.authenticate(ctx_template)

            # --- Resolve entity config (mutation config from template) ---
            ctx_template.entity_cfg = self._get_entity_config(ctx_template)
            if not ctx_template.entity_cfg:
                return self._error(400, f"No configuration found for entity: {entity}")

            # --- Build session (shared across records) ---
            ctx_template.session = self._build_session()

            # --- Normalize input to list ---
            records = [data] if isinstance(data, dict) else data

            # --- Execute ---
            results = []
            for record in records:
                result = await self._process_single(ctx_template, record)
                results.append(result)

            return {
                "status": "completed",
                "count": len(results),
                "results": results,
            }

        except ValueError as e:
            logger.error(f"GraphQLWriterStrategy validation error: {e}")
            return self._error(400, str(e))
        except Exception as e:
            # Batch-level failure (auth, session, config) before per-record processing.
            log.exception(
                "GraphQL writer strategy execute failed",
                extra={
                    "connector": connector_name,
                    "entity": entity,
                    "item_id": item_id,
                    "to_dlq": "dlq.writer",
                },
            )
            return self._error(500, "Internal error in GraphQL writer strategy", str(e))

    async def _process_single(
        self, ctx_template: WriterContext, record: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Process a single record through the full pipeline."""

        # Clone context for this record
        ctx = WriterContext(
            record=record.copy(),
            template=ctx_template.template,
            entity=ctx_template.entity,
            auth_context=ctx_template.auth_context,
            connector_name=ctx_template.connector_name,
            operation=ctx_template.operation,
            event_type=ctx_template.event_type,
            item_id=ctx_template.item_id,
            run_id=ctx_template.run_id,
            db_name=ctx_template.db_name,
            webhook_source=ctx_template.webhook_source,
            resolved_destination_id=None,
            access_token=ctx_template.access_token,
            base_url=ctx_template.base_url,
            headers=ctx_template.headers.copy(),
            session=ctx_template.session,
            metadata=ctx_template.metadata.copy(),
            entity_cfg=ctx_template.entity_cfg,
        )

        entity_id = (
            record.get("ref")
            or record.get("id")
            or record.get("product_id")
            or record.get("order_id")
            or ctx.item_id
            or "unknown"
        )

        try:
            # ── Step 1: Pre-process (can intercept entire flow) ──
            hook_result = await self.hooks.pre_process(ctx)
            if not hook_result.proceed:
                self._update_workflow_from_result(ctx, hook_result.result)
                return hook_result.result

            # ── Step 2: Resolve destination ID ──
            custom_id = await self.hooks.resolve_destination_id(ctx)
            if custom_id is not None:
                ctx.resolved_destination_id = custom_id
            elif ctx.item_id:
                ctx.resolved_destination_id = MongoRepository().get_id_map(
                    db_name=ctx.db_name,
                    entity_name=ctx.entity,
                    item_id=ctx.item_id,
                    connector_name=ctx.connector_name,
                    event_type=ctx.event_type,
                )

            # ── Step 3: Adjust operation ──
            ctx.operation = await self.hooks.adjust_operation(ctx)

            # ── Step 4: Before-request hooks ──
            hook_result = await self.hooks.before_request(ctx)
            if not hook_result.proceed:
                self._update_workflow_from_result(ctx, hook_result.result)
                return hook_result.result

            # ── Step 5: Build mutation + payload ──
            mutation_cfg = ctx.entity_cfg or {}
            mutation_name = mutation_cfg.get("mutation")
            input_key = mutation_cfg.get("input_key", "input")
            input_type = mutation_cfg.get("input_type")

            if not mutation_name or not input_type:
                return self._error(
                    400,
                    f"Invalid mutation config for {ctx.entity}: "
                    f"mutation='{mutation_name}', input_type='{input_type}'",
                )

            graphql_url = self._resolve_graphql_url(ctx)
            # Template can supply a full mutation string (per-op selection sets
            # needed for APIs that wrap the result, e.g. Shopify's
            # ProductCreatePayload.product). Fall back to _build_mutation for
            # connectors whose response is flat (fluent_commerce).
            query = mutation_cfg.get("query") or self._build_mutation(mutation_name, input_key, input_type)
            # Multi-variable mutations (e.g. Shopify productVariantsBulkCreate
            # takes productId + variants) can pre-build the full variables
            # block in before_request via ctx.metadata["graphql_variables"].
            prebuilt_vars = ctx.metadata.get("graphql_variables") if ctx.metadata else None
            variables = prebuilt_vars if prebuilt_vars is not None else {input_key: ctx.record}
            payload = {"query": query, "variables": variables}

            logger.info(
                f"FINAL REQUEST | {ctx.entity} ({entity_id}) → "
                f"URL: {graphql_url} | MUTATION: {mutation_name}"
            )

            # Throttle gate before the POST. 429 here is transient → task retries, not FAILED.
            allowed, retry_after = check_rate_limit(ctx.auth_context)
            if not allowed:
                logger.info(
                    f"[throttle] rate limited {ctx.connector_name}/{ctx.entity} "
                    f"item_id={ctx.item_id}; retry in {retry_after:.1f}s"
                )
                return {
                    "status": "error",
                    "code": 429,
                    "message": "rate_limited",
                    "entity_id": entity_id,
                    "retry_after": retry_after,
                }

            # ── Step 6: Execute HTTP POST ──
            response, response_json = self._do_request(
                url=graphql_url,
                payload=payload,
                headers=ctx.headers,
                session=ctx.session,
            )

            # ── Step 7: Handle 401 → auth retry ──
            if response.status_code == 401:
                new_token = await self.auth_provider.on_auth_failure(ctx)
                if new_token:
                    ctx.headers.update(self.auth_provider.build_auth_headers(new_token))
                    logger.info(f"[401 Retry] Token refreshed, retrying {mutation_name}")
                    response, response_json = self._do_request(
                        url=graphql_url,
                        payload=payload,
                        headers=ctx.headers,
                        session=ctx.session,
                    )

            # ── Step 8: Handle HTTP-level errors ──
            if response.status_code >= 400:
                error_msg = response_json.get("errors") or response_json.get("message") or response.text
                # Destination GraphQL write failed at the HTTP layer. Terminal codes are
                # recorded FAILED below → dead-letter. Org context inherited from the task.
                log.error(
                    f"destination GraphQL write failed [{response.status_code}]",
                    extra={
                        "connector": ctx.connector_name,
                        "entity": ctx.entity,
                        "item_id": ctx.item_id,
                        "status_code": response.status_code,
                        "destination_error": str(error_msg)[:1000],
                        "url": graphql_url,
                        "to_dlq": "dlq.writer",
                    },
                )
                await self.hooks.on_error(ctx, response.status_code, response_json)

                if ctx.run_id:
                    update_entity_and_notify(
                        run_id=ctx.run_id, entity_id=ctx.item_id,
                        status="FAILED", current_step="writer",
                        error=str(error_msg), db_name=ctx.db_name,
                    )
                return self._error(response.status_code, f"Error pushing {entity_id}", str(error_msg))

            # ── Step 9: Handle GraphQL-level errors ──
            if response_json.get("errors"):
                error_message = response_json["errors"][0].get("message", "Unknown GraphQL error")
                # GraphQL-level error (HTTP 200 but errors[] present) — terminal write
                # failure, recorded FAILED below → dead-letter.
                log.error(
                    "destination GraphQL write returned errors",
                    extra={
                        "connector": ctx.connector_name,
                        "entity": ctx.entity,
                        "item_id": ctx.item_id,
                        "destination_error": str(error_message)[:1000],
                        "url": graphql_url,
                        "to_dlq": "dlq.writer",
                    },
                )
                await self.hooks.on_error(ctx, response.status_code, response_json)

                if ctx.run_id:
                    update_entity_and_notify(
                        run_id=ctx.run_id, entity_id=ctx.item_id,
                        status="FAILED", current_step="writer",
                        error=error_message, db_name=ctx.db_name,
                    )
                return self._error(500, f"Error pushing {entity_id}", error_message)

            # ── Step 10: Success ──
            # 10a: Centralized ID mapping storage
            self._store_id_mapping_on_create(ctx, response_json, response.status_code)

            # 10b: Connector-specific post-success
            await self.hooks.after_success(ctx, response_json, response.status_code)

            if ctx.run_id:
                update_entity_and_notify(
                    run_id=ctx.run_id, entity_id=ctx.item_id,
                    status="COMPLETED", current_step="writer",
                    error=None, db_name=ctx.db_name,
                )

            return {
                "status": "success",
                "entity_id": entity_id,
                "code": response.status_code,
                "data": response_json,
            }

        except Exception as e:
            # Unhandled failure during the destination write (network, Mongo/ID-mapping,
            # hook error). error_type + stack are auto-added; org context inherited.
            log.exception(
                "destination GraphQL write raised — push failed",
                extra={
                    "connector": ctx.connector_name,
                    "entity": ctx.entity,
                    "item_id": ctx.item_id,
                    "entity_id": entity_id,
                    "to_dlq": "dlq.writer",
                },
            )

            if ctx.run_id:
                update_entity_and_notify(
                    run_id=ctx.run_id, entity_id=ctx.item_id,
                    status="FAILED", current_step="writer",
                    error=str(e), db_name=ctx.db_name,
                )

            return self._error(500, f"Push failed for {entity_id}", str(e))

    # ──────────────────────────────────────────────────
    # HTTP request execution
    # ──────────────────────────────────────────────────

    def _do_request(
        self,
        url: str,
        payload: Dict[str, Any],
        headers: Dict[str, str],
        session: Optional[requests.Session] = None,
    ) -> tuple:
        """Execute GraphQL HTTP POST. Returns (response, response_json)."""
        requester = session or requests

        logger.info(
            f"[GRAPHQL API] POST {url} | "
            f"Payload: {json.dumps(payload) if payload else 'None'}"
        )

        response = requester.post(url, json=payload, headers=headers, timeout=30)

        try:
            response_json = response.json()
        except Exception:
            response_json = {"raw": response.text}

        logger.info(
            f"[GRAPHQL API] POST {url} — "
            f"Status: {response.status_code} | "
            f"Response: {json.dumps(response_json)[:500]}"
        )

        return response, response_json

    def _build_session(self) -> requests.Session:
        """Build a simple requests session."""
        return requests.Session()

    # ──────────────────────────────────────────────────
    # GraphQL-specific helpers
    # ──────────────────────────────────────────────────

    def _get_entity_config(self, ctx: WriterContext) -> Optional[Dict[str, Any]]:
        """Read entity config — mutation config from template.

        Checks both flat and nested WriterConfig formats.
        """
        # Flat: template is the entity config itself (has mutation info in writer.graphql.mutations.{entity})
        mutation_cfg = (
            ctx.template.get("writer", {})
            .get("graphql", {})
            .get("mutations", {})
            .get(ctx.entity)
        )
        return mutation_cfg

    def _resolve_graphql_url(self, ctx: WriterContext) -> str:
        """Build the GraphQL endpoint URL.

        Checks in order:
        1. template.api.graphql_url (full URL from WriterConfig)
        2. auth_context.host + /graphql (fallback)
        """
        explicit_url = ctx.template.get("api", {}).get("graphql_url")
        if explicit_url:
            return explicit_url

        host = ctx.auth_context.get("host")
        if not host:
            raise ValueError(
                "Missing GraphQL URL: no 'api.graphql_url' in template "
                "and no 'host' in auth_context"
            )

        graphql_path = (
            ctx.template.get("writer", {})
            .get("graphql", {})
            .get("endpoint", "/graphql")
        )
        return f"{host}{graphql_path}"

    def _build_mutation(self, mutation_name: str, input_key: str, input_type: str) -> str:
        """Construct the GraphQL mutation string."""
        input_type_clean = input_type.rstrip("!")
        return (
            f"mutation {mutation_name}(${input_key}: {input_type_clean}!) {{\n"
            f"    {mutation_name}({input_key}: ${input_key}) {{\n"
            f"        id\n"
            f"        ref\n"
            f"        status\n"
            f"    }}\n"
            f"}}"
        )

    # ──────────────────────────────────────────────────
    # Workflow + ID mapping (mirrors RestWriterStrategy)
    # ──────────────────────────────────────────────────

    def _update_workflow_from_result(
        self, ctx: WriterContext, result: Dict[str, Any]
    ) -> None:
        """Centralized workflow status update for hook short-circuits."""
        if not ctx.run_id or not result:
            return

        status_map = {"success": "COMPLETED", "skipped": "SKIPPED", "error": "FAILED"}
        workflow_status = status_map.get(result.get("status", ""))
        if not workflow_status:
            return

        error_msg = result.get("message") if result.get("status") == "error" else None
        try:
            update_entity_and_notify(
                run_id=ctx.run_id, entity_id=ctx.item_id,
                status=workflow_status, current_step="writer",
                error=error_msg, db_name=ctx.db_name,
            )
        except Exception as e:
            logger.warning(f"Failed to update workflow status from hook result: {e}")

    def _store_id_mapping_on_create(
        self, ctx: WriterContext, response_json: Dict[str, Any], status_code: int,
    ) -> None:
        """Centralized ID mapping storage after successful create.

        Uses hooks.get_response_id_map() — same pattern as RestWriterStrategy.
        GraphQL responses nest under 'data.{mutation_name}', so we check there first.
        """
        if ctx.event_type == "update" or status_code not in [200, 201]:
            return
        if not ctx.item_id:
            return

        id_map = self.hooks.get_response_id_map()
        if not id_map:
            return

        mapping = id_map.get(ctx.entity)
        if not mapping:
            return

        response_key, id_field = mapping

        # GraphQL responses nest under 'data'
        data_section = response_json.get("data", {}) or {}
        nested = data_section.get(response_key) or response_json.get(response_key) or {}
        dest_id = nested.get(id_field) if isinstance(nested, dict) else None

        if dest_id:
            logger.info(
                f"Extracted destination ID for {ctx.entity}: "
                f"data.{response_key}.{id_field} = {dest_id}"
            )
            MongoRepository().create_id_map(
                db_name=ctx.db_name,
                entity_name=ctx.entity,
                source_entity_id=ctx.item_id,
                zoho_item_id=dest_id,
                connector_name=ctx.connector_name,
            )

    @staticmethod
    def _error(code: int, message: str, details: Any = None) -> Dict[str, Any]:
        return {"status": "error", "code": code, "message": message, "details": details}
