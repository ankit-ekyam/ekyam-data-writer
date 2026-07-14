"""
Abstract base class for connector-specific hooks.

Hooks are called at defined points in the RestWriterStrategy pipeline.
Each connector implements its own hooks to handle connector-specific logic
(e.g., reference resolution, delta calculation, variant mapping, category flows).

All methods have default no-op implementations so connectors only need to
override the hooks they actually use.
"""

import re
import logging
from abc import ABC
from typing import Any, Dict, List, Optional, Tuple

from plugins.strategies.context import HookResult, WriterContext

logger = logging.getLogger(__name__)


class IConnectorHooks(ABC):
    """Connector-specific business logic hooks.

    Pipeline order:
    1. pre_process()        — Before any processing. Can intercept entire flow.
    2. resolve_destination_id() — Override default ID resolution if needed.
    3. adjust_operation()   — Auto-switch create↔update logic.
    4. before_request()     — After operation is finalized. Modify record, handle deletes.
    5. build_url()          — Build request URL and method from template.
    6. build_payload()      — Build request payload (wrapper pattern, etc.).
    7. on_auth_failure()    — Called on 401 (delegated from auth provider).
    8. after_success()      — After successful API response. ID mapping, variant maps.
    9. on_error()           — After error API response.
    """

    async def pre_process(self, ctx: WriterContext) -> HookResult:
        """Called before any processing. Can short-circuit the entire pipeline.

        Use cases:
        - Shopify: Intercept inventory entity → handle_inventory flow
        - Shopify: Intercept category-based products → handle_category flow
        - General: Strip metadata fields from record
        """
        return HookResult.cont()

    async def resolve_destination_id(self, ctx: WriterContext) -> Optional[str]:
        """Override to customize destination ID resolution.

        Default behavior (in strategy): MongoRepository().get_id_map(...)
        Return None to use the default, or return a string to override.
        """
        return None

    async def adjust_operation(self, ctx: WriterContext) -> str:
        """Adjust the operation based on resolved_destination_id.

        Default: auto-switch create↔update.
        Override for entity-specific exceptions (e.g., inventory always creates).

        Returns the final operation string.
        """
        resolved_id = ctx.resolved_destination_id
        operation = ctx.operation

        # Auto-switch create → update if ID mapping exists
        if resolved_id and operation == "create":
            logger.info(
                f"ID mapping exists for {ctx.entity} item_id={ctx.item_id} → {resolved_id}. "
                f"Switching create → update."
            )
            ctx.operation = "update"
            ctx.event_type = "update"
            return "update"

        # Auto-switch update → create if no destination ID
        if not resolved_id and operation == "update":
            logger.info(
                f"No destination ID for {ctx.entity} item_id={ctx.item_id}. "
                f"Switching update → create."
            )
            ctx.operation = "create"
            ctx.event_type = "create"
            return "create"

        return operation

    async def before_request(self, ctx: WriterContext) -> HookResult:
        """Called after operation is finalized, before URL building.

        Use cases:
        - Zoho: Reference ID resolution, inventory delta, variant metadata,
                item group merging, delete flows (cascading inv adj, mark inactive)
        - Shopify: Diff-based updates, title-based existence check, delete variant flow
        - NetSuite: RESTlet URL fixup

        Can modify ctx.record, ctx.metadata, or short-circuit with HookResult.skip().
        """
        return HookResult.cont()

    def build_url(self, ctx: WriterContext) -> Tuple[str, str]:
        """Build the request URL and HTTP method from the template config.

        This is a generic implementation that works for most connectors.
        Override only if you need connector-specific URL construction.

        Returns (url, method).
        """
        entity_cfg = ctx.entity_cfg
        if not entity_cfg:
            raise ValueError(f"No entity config found for entity: {ctx.entity}")

        operation = ctx.operation

        # Try operation-specific config, fall back to flat config
        operations = entity_cfg.get("operations", {})
        op_cfg = operations.get(operation, {})
        endpoint = op_cfg.get("endpoint") or entity_cfg.get("endpoint", "")
        method = (op_cfg.get("method") or entity_cfg.get("method", "POST")).upper()

        # Interpolate {placeholder} in endpoint
        if "{" in endpoint:
            endpoint = self._interpolate_endpoint(endpoint, ctx)

        url = f"{ctx.base_url}/{endpoint.lstrip('/')}"
        return url, method

    def _interpolate_endpoint(self, endpoint: str, ctx: WriterContext) -> str:
        """Replace {placeholder} tokens in the endpoint with actual values."""
        id_fields = self._get_id_fields(ctx.entity)
        if ctx.entity_cfg and ctx.entity_cfg.get("external_id_field"):
            id_fields.append(ctx.entity_cfg.get("external_id_field"))
            
        mapped_id = ctx.resolved_destination_id

        for match in re.finditer(r"\{(\w+)\}", endpoint):
            key = match.group(1)
            value = None

            # Priority 1: Mapped destination ID (matches standard "id" or custom external_id_field)
            if key in id_fields and mapped_id:
                value = mapped_id

            # Priority 2: Field in data
            if value is None and ctx.record:
                value = ctx.record.get(key)
                if value is None:
                    for alias in id_fields:
                        if alias != key:
                            value = ctx.record.get(alias)
                            if value is not None:
                                break

            if value is not None and value != "":
                endpoint = endpoint.replace(f"{{{key}}}", str(value))

        return endpoint

    def _get_id_fields(self, entity: str) -> List[str]:
        """Return list of ID field names for URL interpolation. Override per connector."""
        return ["id"]

    def build_payload(
        self, ctx: WriterContext, method: str
    ) -> Optional[Dict[str, Any]]:
        """Build the HTTP request payload.

        Override to add payload wrapping, diffing, etc.
        Default: returns the record directly (no wrapper).
        """
        if method == "DELETE":
            return None
        return ctx.record

    def get_response_id_map(self) -> Dict[str, tuple]:
        """Return entity → (response_key, id_field) mapping for ID extraction.

        The strategy uses this to centrally extract the destination ID from
        the API response and call create_id_map(). Override in each connector
        hook to define the mapping.

        Returns:
            Dict mapping entity names to (response_key, id_field) tuples.
            Example: {"products": ("product", "id")}
        """
        return {}

    async def after_success(
        self,
        ctx: WriterContext,
        response_json: Dict[str, Any],
        status_code: int,
    ) -> None:
        """Called after a successful API response (2xx).

        NOTE: Basic ID mapping (create_id_map) is handled centrally by the
        strategy using get_response_id_map(). Only override this for
        connector-specific post-success logic like:
        - Variant ID maps (Zoho)
        - Inventory ID maps (Zoho)
        - Shopify variant-for-item mappings
        """
        pass

    async def on_error(
        self,
        ctx: WriterContext,
        status_code: int,
        response_json: Dict[str, Any],
    ) -> None:
        """Called after an error API response (4xx/5xx)."""
        pass

    # --- Utility for subclasses ---

    @staticmethod
    def _error(code: int, message: str, details: Any = None) -> Dict[str, Any]:
        return {"status": "error", "code": code, "message": message, "details": details}

    @staticmethod
    def _success(entity_id: Any, code: int, data: Any) -> Dict[str, Any]:
        return {"status": "success", "entity_id": entity_id, "code": code, "data": data}
