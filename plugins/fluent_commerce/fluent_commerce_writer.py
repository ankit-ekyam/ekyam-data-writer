import logging
import requests
from typing import Any, Dict, List, Optional, Union
from ..registry import register_writer
from ..writer_strategy import IWriterPlugin
from models.mongo_repository import MongoRepository
from throttling import check_rate_limit
from workflow_tracking import update_entity_and_notify
from ekyam_logging import get_logger

logger = logging.getLogger(__name__)
log = get_logger(__name__)


@register_writer("fluentcommerce")
class FluentCommerceWriterPlugin(IWriterPlugin):
    """
    Writer plugin for pushing data to Fluent Commerce via GraphQL API.
    Uses tenant-specific Fluent Commerce host.
    """

    def get_destination_name(self) -> str:
        return "fluentcommerce"

    async def push(
        self,
        data: Union[Dict[str, Any], List[Dict[str, Any]]],
        template: Dict[str, Any],
        entity: str,
        auth_context: Optional[Dict[str, Any]] = None,
        run_id: Optional[str] = None
    ) -> Dict[str, Any]:

        try:
            records = [data] if isinstance(data, dict) else data
            results = []

            for record in records:
                # Throttle gate before the outbound call(s). 429 here is transient → task retries, not FAILED.
                allowed, retry_after = check_rate_limit(auth_context)
                if not allowed:
                    results.append({"status": "error", "code": 429, "message": "rate_limited", "retry_after": retry_after})
                    continue
                # We can optimize token retrieval by doing it once if needed,
                # but following the pattern for each record for now or pass as arg.
                res = await self._push_single(
                    record,
                    template,
                    entity,
                    auth_context,
                    run_id
                )
                results.append(res)

            return {
                "status": "completed",
                "count": len(results),
                "results": results
            }

        except Exception as e:
            logger.exception("FluentCommerceWriterPlugin.push failed")
            if run_id and auth_context:
                try:
                    records = [data] if isinstance(data, dict) else (data or [])
                    entity_id = (records[0].get("ref") or records[0].get("order_id") or "unknown") if records else "unknown"
                    update_entity_and_notify(
                        db_name=auth_context.get("db_name"), run_id=run_id,
                        entity_id=entity_id, status="FAILED", current_step="writer",
                        error=f"data_writer: FluentCommerce push failed: {str(e)}"
                    )
                except Exception:
                    pass
            return self._error(500, "Internal error in writer plugin", str(e))

    async def _push_single(
        self,
        data: Dict[str, Any],
        template: Dict[str, Any],
        entity: str,
        auth_context: Optional[Dict[str, Any]] = None,
        run_id: Optional[str] = None
    ) -> Dict[str, Any]:
        """Push a single record to Fluent Commerce."""
        try:
            entity_id = data.get("ref") or data.get("order_id") or "unknown"
            auth = auth_context or {}

            log.info("Resolved Fluent auth context", extra={"entity_id": entity_id, "has_auth": bool(auth_context)})

            base_host = auth.get("host")
            client_id = auth.get("client_id")
            client_secret = auth.get("client_secret")
            username = auth.get("username")
            password = auth.get("password")


            if not base_host:
                return self._error(400, "Missing Fluent Commerce host in auth_context")

            oauth_url = f"{base_host}/oauth/token"
            graphql_url = f"{base_host}/graphql"

            token = await self._get_token(
                oauth_url,
                client_id,
                client_secret,
                username,
                password
            )

            if not token:
                return self._error(401, "Failed to obtain OAuth token from Fluent Commerce")

            mutation_cfg = (
                template.get("writer", {})
                .get("graphql", {})
                .get("mutations", {})
                .get(entity)
            )

            if not mutation_cfg:
                return self._error(400, f"No mutation config found for entity: {entity}")

            mutation_name = mutation_cfg.get("mutation")
            input_key = mutation_cfg.get("input_key", "input")
            input_type = mutation_cfg.get("input_type") 

            mutation_input = data

            query = f"""
            mutation {mutation_name}(${input_key}: {input_type}!) {{
                {mutation_name}({input_key}: ${input_key}) {{
                    id
                    ref
                    status
                }}
            }}
            """

            payload = {
                "query": query,
                "variables": {
                    input_key: mutation_input
                }
            }

            headers = {
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/json"
            }
            
            logger.info(f"Pushing {entity_id} to Fluent Commerce: {graphql_url}")

            response = requests.post(
                graphql_url,
                json=payload,
                headers=headers,
                timeout=30
            )
            response_json = response.json()

            if response_json.get("errors"):
                error_message = response_json["errors"][0].get(
                    "message", "Unknown Fluent Commerce error"
                )

                if run_id:
                    update_entity_and_notify(
                        run_id=run_id,
                        entity_id=entity_id,
                        status="FAILED",
                        current_step="writer",
                        error=error_message,
                        db_name=auth.get("db_name")
                    )

                return self._error(500, f"Error pushing {entity_id}", error_message)
            
            if run_id:
                update_entity_and_notify(
                    run_id=run_id,
                    entity_id=entity_id,
                    status="COMPLETED",
                    current_step="writer",
                    error=None,
                    db_name=auth.get("db_name")
                )

            return {
                "status": "success",
                "entity_id": entity_id,
                "code": response.status_code,
                "data": response_json
            }
        except Exception as e:
            return self._error(500, f"Push failed for {entity_id}", str(e))



    async def _get_token(
        self,
        oauth_url: str,
        client_id: str,
        client_secret: str,
        username: str,
        password: str
    ) -> Optional[str]:

        payload = {
            "grant_type": "password",
            "username": username,
            "password": password,
            "scope": "api",
            "client_id": client_id,
            "client_secret": client_secret
        }

        headers = {
            "Content-Type": "application/x-www-form-urlencoded"
        }

        response = requests.post(
            oauth_url,
            data=payload,
            headers=headers,
            timeout=20
        )

        if response.ok:
            return response.json().get("access_token")

        logger.error(
            f"OAuth FAILED [{response.status_code}] → {response.text}"
        )
        return None



    # def _build_graphql_input(
    #     self,
    #     data: Dict[str, Any],
    #     field_map: Dict[str, Any]
    # ) -> Dict[str, Any]:
    #     """Build GraphQL input payload from transformed data."""

    #     result = {}

    #     for target_key, source_key in field_map.items():
    #         if isinstance(source_key, dict):
    #             result[target_key] = self._build_graphql_input(data, source_key)

    #         elif isinstance(source_key, str):
    #             value = data.get(source_key)
    #             if value is not None:
    #                 result[target_key] = value
    #     return result


    def _error(self, code: int, message: str, details: Any = None) -> Dict[str, Any]:
        return {
            "status": "error",
            "code": code,
            "message": message,
            "details": details
        }