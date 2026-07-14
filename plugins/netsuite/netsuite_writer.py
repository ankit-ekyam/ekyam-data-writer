import logging
import httpx
import asyncio
import requests
import json
from typing import Any, Dict, List, Optional, Union
from requests_oauthlib import OAuth1
from ..registry import register_writer
from ..writer_strategy import IWriterPlugin
from models.mongo_repository import MongoRepository
from throttling import check_rate_limit
from workflow_tracking import update_entity_and_notify
from concurrent.futures import ThreadPoolExecutor, as_completed
from ekyam_logging import get_logger, get_log_context, set_log_context

BATCH_SIZE = 100
MAX_WORKERS = 10

logger = logging.getLogger(__name__)
log = get_logger(__name__)


@register_writer("netsuite")
class NetsuiteWriterPlugin(IWriterPlugin):
    """
    Writer plugin for pushing data to NetSuite via REST API.
    Supports single and batch pushes with OAuth1 authentication.
    """

    def get_destination_name(self) -> str:
        return "netsuite"


    async def push(
            self,
            data: Union[Dict[str, Any], List[Dict[str, Any]]],
            template: Dict[str, Any],
            entity: str,
            auth_context: Optional[Dict[str, Any]] = None,
            run_id: Optional[str] = None
        ) -> Dict[str, Any]:

        try:
            if not auth_context:
                return self._error(400, "Missing Netsuite auth_context")

            auth = self._build_oauth(auth_context)
            if not auth:
                return self._error(400, "Invalid NetSuite OAuth credentials")

            base_url = template.get("api", {}).get("base_url")
            if not base_url:
                return self._error(400, "Missing NetSuite base_url in template")

            ns_account_for_url = auth_context.get("accountId", "").replace("_", "-").lower()
            base_url = base_url.replace("{accountId}", ns_account_for_url).rstrip("/")

            entity_cfg = template.get("writer", {}).get("rest", {}).get("entities", {}).get(entity)
            if not entity_cfg:
                return self._error(400, f"No configuration found for entity: {entity}")

            endpoint = entity_cfg.get("endpoint")
            if not endpoint:
                return self._error(400, f"No endpoint found for entity: {entity}")

            records = [data] if isinstance(data, dict) else data

            results = []

            # Throttle gate per record before the parallel push. Denied records get a 429
            # (transient → task retries, not FAILED); only allowed ones go to the pool.
            to_push = []
            for record in records:
                allowed, retry_after = check_rate_limit(auth_context)
                if not allowed:
                    results.append({"status": "error", "code": 429, "message": "rate_limited", "retry_after": retry_after})
                else:
                    to_push.append(record)

            db_name = auth_context.get("db_name")

            # contextvars don't propagate into ThreadPoolExecutor worker threads;
            # capture the per-org logging context and re-stamp it in each thread so
            # logs from the parallel push stay org-tagged.
            parent_ctx = get_log_context()

            def _push_with_ctx(*args):
                set_log_context(**parent_ctx)
                return self._push_single(*args)

            with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
                futures = [
                    executor.submit(
                        _push_with_ctx,
                        record,
                        base_url,
                        endpoint,
                        auth,
                        run_id,
                        db_name,
                    )
                    for record in to_push
                ]

                for future in as_completed(futures):
                    results.extend(future.result())

            return {
                "status": "completed",
                "count": len(results),
                "results": results
            }
            
        except Exception as e:
            logger.exception("NetsuiteWriterPlugin.push failed")
            return self._error(500, "Internal error in writer plugin", str(e))


    
    def _error(self, code: int, message: str, details: Any = None) -> Dict[str, Any]:
        return {
            "status": "error",
            "code": code,
            "message": message,
            "details": details
        }


    def _build_oauth(self, auth_context: Dict[str, Any]) -> Optional[OAuth1]:
        try:
            return OAuth1(
                client_key=auth_context["consumerKey"],
                client_secret=auth_context["consumerSecret"],
                resource_owner_key=auth_context["tokenId"],
                resource_owner_secret=auth_context["tokenSecret"],
                realm=auth_context["realm"],
                signature_method="HMAC-SHA256")
        except KeyError:
            logger.error("Incomplete NetSuite OAuth credentials")
            return None

    def _push_single(self, record: Dict[str, Any], base_url: str,
                            endpoint: str, oauth_client: OAuth1, run_id: Optional[str],
                            db_name: Optional[str] = None) -> Dict[str, Any]:

        if "?" in endpoint or "script=" in endpoint:
            # Handle RESTlet style URLs
            url = f"{base_url}?{endpoint.lstrip('?')}"
        else:
            url = f"{base_url}/{endpoint.lstrip('/')}"
        entity_id = record.get("externalId") or record.get("itemId") or "unknown"

        headers = {
            "Accept": "application/json",
            "Content-Type": "application/json"
        }

        try:
            log.info("Pushing record to NetSuite", extra={"entity_id": entity_id, "url": url})

            response = requests.post(
                url,
                json=record,
                headers=headers,
                auth=oauth_client,
            )


            if response.status_code in (200, 201, 204):
                logger.info(f"NetSuite success [{response.status_code}] for {entity_id}")
                if run_id and entity_id != "unknown":
                    try:
                        update_entity_and_notify(
                            db_name=db_name, run_id=run_id, entity_id=entity_id,
                            status="COMPLETED", current_step="writer"
                        )
                    except Exception:
                        pass
                return {
                    "status": "success",
                    "entity_id": entity_id,
                    "code": response.status_code
                }

            logger.error(f"NetSuite error [{response.status_code}]: {response.text}")
            if run_id and entity_id != "unknown":
                try:
                    update_entity_and_notify(
                        db_name=db_name, run_id=run_id, entity_id=entity_id,
                        status="FAILED", current_step="writer",
                        error=f"data_writer: NetSuite error [{response.status_code}]: {response.text}"
                    )
                except Exception:
                    pass
            return {
                "status": "error",
                "entity_id": entity_id,
                "code": response.status_code,
                "message": response.text
            }

        except Exception as e:
            logger.exception(f"NetSuite push failed for {entity_id}")
            if run_id and entity_id != "unknown":
                try:
                    update_entity_and_notify(
                        db_name=db_name, run_id=run_id, entity_id=entity_id,
                        status="FAILED", current_step="writer",
                        error=f"data_writer: {str(e)}"
                    )
                except Exception:
                    pass
            return {
                "status": "error",
                "entity_id": entity_id,
                "message": str(e)
            }
