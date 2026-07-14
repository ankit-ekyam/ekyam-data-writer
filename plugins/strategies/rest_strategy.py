"""
Generic REST Writer Strategy.

This is the core orchestrator that executes a standardized pipeline for pushing
data to any REST-based destination. Connector-specific logic is injected via:
  - IAuthProvider  → Authentication (OAuth2, OAuth1, API key)
  - IConnectorHooks → Business logic (reference resolution, ID mapping, etc.)

Pipeline per record:
  1. hooks.pre_process()          — Intercept (inventory, category flows)
  2. hooks.resolve_destination_id() — ID mapping lookup
  3. hooks.adjust_operation()     — Auto-switch create↔update
  4. hooks.before_request()       — Pre-processing (refs, delta, merging)
  5. hooks.build_url()            — URL + method from template
  6. hooks.build_payload()        — Payload (wrapper, diff)
  7. Execute HTTP request
  8. auth_provider.on_auth_failure() on 401 → retry
  9. hooks.after_success() or hooks.on_error()
  10. Update workflow status

Supports two execution modes (from implementation plan):
  - Batch Mode:  When destination API supports multi-record payloads
  - Parallel Mode: multiprocessing with rate-limit respect (ThreadPoolExecutor)
"""

import json
import logging
from concurrent.futures import ThreadPoolExecutor, as_completed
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
from ekyam_logging import get_logger, get_log_context, set_log_context

logger = logging.getLogger(__name__)
log = get_logger(__name__)


@accept_class("rest")
class RestWriterStrategy(IWriterStrategy):
    """Generic REST writer strategy that delegates connector-specific logic to hooks."""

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
        """Main entry point. Authenticates once, then processes all records.

        This method signature mirrors IWriterPlugin.push() for compatibility.
        """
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

            # --- Resolve entity config from template ---
            # The template itself contains the entity config natively due to flattening
            ctx_template.entity_cfg = ctx_template.template
            if not ctx_template.entity_cfg:
                return self._error(400, f"No configuration found for entity: {entity}")

            # --- Build session (shared across records) ---
            ctx_template.session = self._build_session()

            # --- Normalize input to list ---
            records = [data] if isinstance(data, dict) else data

            # --- Execute: parallel or sequential ---
            if self.use_parallel and len(records) > 1:
                results = await self._execute_parallel(ctx_template, records)
            else:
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
            logger.error(f"RestWriterStrategy validation error: {e}")
            return self._error(400, str(e))
        except Exception as e:
            # Batch-level failure (auth, session, config) before per-record processing.
            log.exception(
                "REST writer strategy execute failed",
                extra={
                    "connector": connector_name,
                    "entity": entity,
                    "item_id": item_id,
                    "to_dlq": "dlq.writer",
                },
            )
            return self._error(500, "Internal error in REST writer strategy", str(e))

    async def _execute_parallel(
        self, ctx_template: WriterContext, records: List[Dict[str, Any]]
    ) -> List[Dict[str, Any]]:
        """Execute records in parallel using ThreadPoolExecutor.

        Used when destination doesn't support batch API but we want throughput
        (e.g., NetSuite RESTlet with rate limits).
        """
        import asyncio

        results = []

        # contextvars (org_id/correlation_id/...) set on the event-loop thread do
        # NOT propagate into ThreadPoolExecutor worker threads. Capture the current
        # per-org logging context here and re-stamp it inside each worker thread so
        # logs emitted during the parallel push stay org-tagged for tracing.
        parent_ctx = get_log_context()

        def _run_record(r):
            set_log_context(**parent_ctx)
            return asyncio.run(self._process_single(ctx_template, r))

        # Use ThreadPoolExecutor for CPU-bound HTTP calls
        with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            loop = asyncio.get_event_loop()
            futures = []
            for record in records:
                future = loop.run_in_executor(executor, _run_record, record)
                futures.append(future)

            for future in asyncio.as_completed(futures):
                result = await future
                results.append(result)

        return results

    async def _process_single(
        self, ctx_template: WriterContext, record: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Process a single record through the full pipeline."""

        # Clone context for this record (each record gets its own mutable copy)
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
            record.get("id")
            or record.get("product_id")
            or record.get("name")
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
                # Default: look up via MongoRepository
                ctx.resolved_destination_id = MongoRepository().get_id_map(
                    db_name=ctx.db_name,
                    entity_name=ctx.entity,
                    item_id=ctx.item_id,
                    connector_name=ctx.connector_name,
                    event_type=ctx.event_type,
                )

            if ctx.resolved_destination_id:
                logger.info(
                    f"Resolved destination ID: {ctx.resolved_destination_id} "
                    f"for source ID: {ctx.item_id}"
                )
            elif ctx.event_type in ["update", "delete"]:
                logger.warning(
                    f"No destination ID for {ctx.entity} item_id={ctx.item_id}, "
                    f"connector={ctx.connector_name}"
                )

            # ── Step 3: Adjust operation ──
            ctx.operation = await self.hooks.adjust_operation(ctx)

            # ── Step 4: Before-request hooks ──
            hook_result = await self.hooks.before_request(ctx)
            if not hook_result.proceed:
                self._update_workflow_from_result(ctx, hook_result.result)
                return hook_result.result

            # ── Step 5: Build URL and method ──
            url, method = self.hooks.build_url(ctx)

            # ── Step 6: Build payload ──
            payload = self.hooks.build_payload(ctx, method)

            # Check if build_payload signaled skip (e.g., Shopify diff found no changes)
            if ctx.metadata.get("skip_request"):
                if ctx.run_id:
                    update_entity_and_notify(
                        db_name=ctx.db_name, run_id=ctx.run_id,
                        entity_id=ctx.item_id, status="COMPLETED", step="writer",
                    )
                return {
                    "status": "success",
                    "entity_id": entity_id,
                    "code": 200,
                    "data": {"message": "Skipped: no changes detected", "target": url},
                }

            # Throttle gate before the HTTP call. 429 here is transient → task retries, not FAILED.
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

            # ── Step 7: Execute HTTP request ──
            logger.info(
                f"FINAL REQUEST | {ctx.entity} ({ctx.item_id}) → "
                f"URL: {url} | METHOD: {method} | "
                f"PAYLOAD: {json.dumps(payload) if payload else 'None'}"
            )

            # Resolve per-entity timeout. Supports both flat entity_cfg (legacy seeds)
            # and the nested writer.rest.entities.{entity} shape that the strategy
            # receives as the entire WriterConfig template.
            timeout = self._resolve_timeout(ctx)

            response, response_json = self._do_request(
                method=method,
                url=url,
                payload=payload,
                headers=ctx.headers,
                session=ctx.session,
                auth_obj=ctx.metadata.get("oauth1"),
                timeout=timeout,
            )

            ctx.metadata["response_headers"] = dict(response.headers)

            # ── Step 8: Handle 401 → auth retry ──
            if response.status_code == 401:
                new_token = await self.auth_provider.on_auth_failure(ctx)
                if new_token:
                    ctx.headers.update(
                        self.auth_provider.build_auth_headers(new_token)
                    )
                    logger.info(f"[401 Retry] Token refreshed, retrying {method} {url}")
                    response, response_json = self._do_request(
                        method=method,
                        url=url,
                        payload=payload,
                        headers=ctx.headers,
                        session=ctx.session,
                        auth_obj=ctx.metadata.get("oauth1"),
                        timeout=timeout,
                    )

            # ── Step 9: Handle errors ──
            if response.status_code >= 400:
                error_msg = response_json.get("errors") or response_json.get("message") or response.text
                # Destination API write failed. 4xx/non-transient codes are terminal
                # (recorded FAILED below) → dead-letter; transient 429/5xx are escalated
                # to a Celery retry upstream. Org context is inherited from the task.
                log.error(
                    f"destination API write failed [{response.status_code}]",
                    extra={
                        "connector": ctx.connector_name,
                        "entity": ctx.entity,
                        "item_id": ctx.item_id,
                        "status_code": response.status_code,
                        "destination_error": str(error_msg)[:1000],
                        "url": url,
                        "to_dlq": "dlq.writer",
                    },
                )

                await self.hooks.on_error(ctx, response.status_code, response_json)

                if ctx.run_id:
                    update_entity_and_notify(
                        db_name=ctx.db_name, run_id=ctx.run_id,
                        entity_id=ctx.item_id, status="FAILED", step="writer",
                        error=str(error_msg),
                    )

                return self._error(response.status_code, f"Error pushing {entity_id}", str(error_msg))

            # ── Step 10: Success ──
            # 10a: Centralized ID mapping storage (common across all connectors)
            self._store_id_mapping_on_create(ctx, response_json, response.status_code)

            # 10b: Connector-specific post-success (variant maps, inventory maps, etc.)
            await self.hooks.after_success(ctx, response_json, response.status_code)

            if ctx.run_id:
                update_entity_and_notify(
                    db_name=ctx.db_name, run_id=ctx.run_id,
                    entity_id=ctx.item_id, status="COMPLETED", step="writer",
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
                "destination write raised — push failed",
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
                    db_name=ctx.db_name, run_id=ctx.run_id,
                    entity_id=ctx.item_id, status="FAILED", step="writer",
                    error=str(e),
                )

            return self._error(500, f"Push failed for {entity_id}", str(e))

    # ──────────────────────────────────────────────────
    # HTTP request execution
    # ──────────────────────────────────────────────────

    def _do_request(
        self,
        method: str,
        url: str,
        payload: Optional[Dict],
        headers: Dict[str, str],
        session: Optional[requests.Session] = None,
        auth_obj=None,
        timeout: int = 30,
    ) -> tuple:
        """Execute HTTP request. Returns (response, response_json).

        Supports both session-based (Shopify) and auth-object-based (NetSuite OAuth1).
        """
        requester = session or requests

        kwargs = {
            "headers": headers,
            "timeout": timeout,
        }
        if payload is not None:
            kwargs["json"] = payload
        if auth_obj is not None:
            kwargs["auth"] = auth_obj

        logger.info(
            f"[REST API] {method} {url} | "
            f"Payload: {json.dumps(payload) if payload else 'None'}"
        )

        if method == "POST":
            response = requester.post(url, **kwargs)
        elif method == "PUT":
            response = requester.put(url, **kwargs)
        elif method == "DELETE":
            kwargs.pop("json", None)
            response = requester.delete(url, **kwargs)
        elif method == "GET":
            kwargs.pop("json", None)
            response = requester.get(url, **kwargs)
        elif method == "PATCH":
            response = requester.patch(url, **kwargs)
        else:
            raise ValueError(f"Unsupported HTTP method: {method}")

        try:
            response_json = response.json()
        except Exception:
            response_json = {"raw": response.text}

        logger.info(
            f"[REST API] {method} {url} — "
            f"Status: {response.status_code} | "
            f"Response: {json.dumps(response_json)}"
        )

        return response, response_json

    def _build_session(self) -> requests.Session:
        """Build a simple requests session. Hooks can replace with custom sessions."""
        return requests.Session()

    @staticmethod
    def _resolve_timeout(ctx: WriterContext) -> int:
        """Read the HTTP timeout from the entity config.

        Accepts both the flat shape (some legacy seeds put `timeout` at the root
        of the entity config) and the nested writer.rest.entities.{entity} shape
        that current seeds use. Defaults to 30s when unspecified.
        """
        cfg = ctx.entity_cfg or {}
        if "timeout" in cfg:
            return int(cfg["timeout"])
        nested = (
            cfg.get("writer", {})
            .get("rest", {})
            .get("entities", {})
            .get(ctx.entity, {})
        )
        return int(nested.get("timeout", 30))

    def _update_workflow_from_result(
        self, ctx: WriterContext, result: Dict[str, Any]
    ) -> None:
        """Centralized workflow status update for hook short-circuits.

        When hooks return HookResult.skip(result), this method reads the result
        status and updates the workflow entity run accordingly. This removes
        the need for every hook to call update_workflow_entity_run() itself.
        """
        if not ctx.run_id or not result:
            return

        status = result.get("status", "")
        status_map = {
            "success": "COMPLETED",
            "skipped": "SKIPPED",
            "error": "FAILED",
        }
        workflow_status = status_map.get(status)
        if not workflow_status:
            return

        error_msg = result.get("message") if status == "error" else None

        try:
            update_entity_and_notify(
                run_id=ctx.run_id,
                entity_id=ctx.item_id,
                status=workflow_status,
                current_step="writer",
                error=error_msg,
                db_name=ctx.db_name,
            )
        except Exception as e:
            logger.warning(f"Failed to update workflow status from hook result: {e}")

    def _store_id_mapping_on_create(
        self,
        ctx: WriterContext,
        response_json: Dict[str, Any],
        status_code: int,
    ) -> None:
        """Centralized ID mapping storage after successful create.

        Uses hooks.get_response_id_map() to extract the destination ID from
        the response, then stores it via MongoRepository().create_id_map().
        This is the COMMON pattern shared by Zoho and Shopify — eliminates
        duplication from individual hooks' after_success().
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
        # Empty response_key means the id lives at the response root (e.g. D365).
        container = response_json if not response_key else response_json.get(response_key, {})
        dest_id = container.get(id_field) if isinstance(container, dict) else None

        if dest_id:
            logger.info(
                f"Extracted destination ID for {ctx.entity}: "
                f"{response_key}.{id_field} = {dest_id}"
            )
            MongoRepository().create_id_map(
                db_name=ctx.db_name,
                entity_name=ctx.entity,
                source_entity_id=ctx.item_id,
                zoho_item_id=dest_id,
                connector_name=ctx.connector_name,
            )
        else:
            logger.warning(
                f"No destination ID found in response for {ctx.entity}: "
                f"{response_key}.{id_field} was None"
            )

    @staticmethod
    def _error(code: int, message: str, details: Any = None) -> Dict[str, Any]:
        return {"status": "error", "code": code, "message": message, "details": details}
