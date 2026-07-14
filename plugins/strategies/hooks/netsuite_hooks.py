"""
NetSuite-specific connector hooks.

Covers NetSuite business logic from NetsuiteWriterPlugin:
  - RESTlet URL handling (query string style endpoints)
  - Direct POST (no wrapper pattern)
  - OAuth1 auth object passed via request kwargs
  - ThreadPoolExecutor parallel push is handled at strategy level (not in hooks)
  - Orders: per-line discount allocation + chained Sales Order → Cash Sale POST
    (mirrors the legacy rowan-orders OrderProcessor flow; both transactions in
    one writer pass, with the CS RESTlet's record.transform() preventing double
    inventory decrement)
"""

import logging
from typing import Any, Dict, List, Optional, Tuple

import requests

from plugins.strategies.context import HookResult, WriterContext
from plugins.strategies.hooks.base import IConnectorHooks

logger = logging.getLogger(__name__)


class NetsuiteHooks(IConnectorHooks):
    """All NetSuite-specific business logic."""

    def _get_id_fields(self, entity: str) -> List[str]:
        return ["externalId", "itemId", "id"]

    def get_response_id_map(self) -> Dict[str, tuple]:
        """Map entity → (response_key, id_field) for post-create ID storage.

        NetSuite RESTlets return a flat response; the customer internal ID
        lives at the root under "customerId".
        """
        return {
            "customers": ("", "customerId"),
        }

    # ──────────────────────────────────────────────────
    # Hook: pre_process — entity dispatch
    # ──────────────────────────────────────────────────

    async def pre_process(self, ctx: WriterContext) -> HookResult:
        """Entity-dispatch.

        - customers: validate externalId (email) is present; skip if not.
        - returns: run the full multi-step return orchestration (RMA → IR → CM → CR)
          and short-circuit the rest of the pipeline; NetSuite has no single-call
          return endpoint, so this can't be expressed by the generic strategy.
        - orders: always create both a Sales Order and a chained Cash Sale.
        """
        if ctx.entity == "customers":
            external_id = (ctx.record or {}).get("externalId")
            if not external_id:
                logger.warning(
                    "[NetsuiteHooks] customers: skipping record item_id=%s — "
                    "no externalId (customer_id/email) in transformed record",
                    ctx.item_id,
                )
                return HookResult.skip({
                    "status": "skipped",
                    "code": 200,
                    "data": {"message": "Skipped — no customer_id (email) on record"},
                })
            return HookResult.cont()

        if ctx.entity == "returns":
            from plugins.strategies.hooks.netsuite_returns import orchestrate_return
            return await orchestrate_return(ctx)

        if ctx.entity != "orders":
            return HookResult.cont()

        ctx.metadata["_route"] = "both"
        return HookResult.cont()

    # ──────────────────────────────────────────────────
    # Hook: resolve_destination_id — skip MongoDB lookup for customers
    # ──────────────────────────────────────────────────

    async def resolve_destination_id(self, ctx: WriterContext) -> Optional[str]:
        """Customers and orders use RESTlet/eid: upsert routing — no internal NetSuite ID needed.

        Returning "" (non-None, falsy) tells the strategy to skip its default
        MongoRepository.get_id_map() lookup, so ctx.resolved_destination_id stays
        empty and build_url always routes via PUT /eid:{externalId} (SuiteTalk) or
        the RESTlet handles upsert by orderNumber directly.
        """
        if ctx.entity in ("customers", "orders"):
            return ""
        return None

    # ──────────────────────────────────────────────────
    # Hook: build_url — RESTlet URL handling
    # ──────────────────────────────────────────────────

    def build_url(self, ctx: WriterContext) -> Tuple[str, str]:
        """Build URL with support for RESTlet-style query params.

        For the SuiteTalk REST Records API on update:
          - Has internal ID mapping → PATCH /customer/{internalId}
          - No mapping → PATCH /customer/eid:{externalId}  (NetSuite external ID routing)
        For orders on SuiteTalk REST: always PUT /salesOrder/eid:{externalId} (Shopify order_id).
        """
        entity_cfg = ctx.entity_cfg or {}
        if not entity_cfg:
            raise ValueError(f"No entity config for entity: {ctx.entity}")

        flat = (
            entity_cfg
            if entity_cfg.get("endpoint")
            else (
                entity_cfg.get("writer", {})
                .get("rest", {})
                .get("entities", {})
                .get(ctx.entity, {})
            )
        )
        endpoint = flat.get("endpoint", "")
        method = flat.get("method", "POST").upper()

        # RESTlet style: endpoint contains query params (e.g., "script=123&deploy=1")
        if "?" in endpoint or "script=" in endpoint:
            url = f"{ctx.base_url}?{endpoint.lstrip('?')}"
        else:
            if "{" in endpoint:
                endpoint = self._interpolate_endpoint(endpoint, ctx)
            url = f"{ctx.base_url}/{endpoint.lstrip('/')}"

        # SuiteTalk REST path: upsert via externalId routing
        if "suitetalk" in (ctx.base_url or ""):
            if ctx.entity == "customers":
                # Always PUT /eid:{externalId} — handles both create and update
                # in a single idempotent call; no internal ID or PATCH needed.
                external_id = (ctx.record or {}).get("externalId") or ctx.item_id
                url = f"{url}/eid:{external_id}"
                method = "PUT"
                logger.info(
                    "[NetsuiteHooks] customers upsert: PUT via externalId=%s",
                    external_id,
                )
            elif ctx.entity == "orders":
                # CREATE → PUT /eid:{order_number}  (upsert — safe if record doesn't exist)
                # UPDATE → PATCH /eid:{order_number} (partial update — avoids appending
                #   duplicate line items that PUT causes on existing records)
                external_id = (ctx.record or {}).get("externalId") or ctx.item_id
                url = f"{url}/eid:{external_id}"
                if ctx.event_type == "update":
                    method = "PATCH"
                    logger.info(
                        "[NetsuiteHooks] orders update: PATCH via externalId=%s",
                        external_id,
                    )
                else:
                    method = "PUT"
                    logger.info(
                        "[NetsuiteHooks] orders create: PUT via externalId=%s",
                        external_id,
                    )
            elif ctx.operation == "update":
                if ctx.resolved_destination_id:
                    url = f"{url}/{ctx.resolved_destination_id}"
                else:
                    external_id = (ctx.record or {}).get("externalId") or ctx.item_id
                    url = f"{url}/eid:{external_id}"
                    logger.info(
                        "[NetsuiteHooks] No internal ID mapping for %s — using externalId routing: %s",
                        ctx.item_id, url,
                    )
                method = "PATCH"
            elif ctx.operation == "create":
                external_id = (ctx.record or {}).get("externalId") or ctx.item_id
                if external_id:
                    url = f"{url}/eid:{external_id}"
                    method = "PUT"
                    logger.info(
                        "[NetsuiteHooks] create: using PUT upsert via externalId=%s",
                        external_id,
                    )

        return url, method

    # ──────────────────────────────────────────────────
    # Hook: build_payload — direct data, no wrapper
    # ──────────────────────────────────────────────────

    def build_payload(
        self, ctx: WriterContext, method: str
    ) -> Optional[Dict[str, Any]]:
        """NetSuite: send record directly, no wrapper."""
        if method == "DELETE":
            return None
        if ctx.entity == "purchase_order_receipts":
            rec = ctx.record or {}
            payload: Dict[str, Any] = {}
            if "memo" in rec:
                payload["memo"] = rec["memo"]
            payload["item"] = {"items": rec.get("items") or []}
            return payload
        if ctx.entity == "customers":
            rec = ctx.record or {}
            address_items = rec.get("addressBookItems") or rec.get("addressbook") or []
            payload = {k: v for k, v in rec.items() if k not in ("addressBookItems", "addressbook")}
            # Belt-and-suspenders: WriterConfig maps customer_id → externalId, but
            # ensure it's present so the eid: URL and the record stay in sync.
            external_id = rec.get("externalId") or ctx.item_id
            if external_id:
                payload["externalId"] = external_id
            if address_items:
                payload["addressBook"] = {
                    "replaceAll": True,
                    "items": [_reshape_address(a) for a in address_items if a],
                }
            return payload
        if ctx.entity == "orders":
            rec = dict(ctx.record or {})
            # Transformer maps order_items → line_items so _allocate_order_discounts
            # can read price/quantity per line. Restructure to SuiteTalk item sublist
            # format before sending, and drop the hook-only fields.
            items = rec.pop("line_items", [])
            for li in items:
                li.pop("price", None)          # hook alias for rate; not a NS field
                li.pop("total_discount", None) # set by hook; NS uses discountAmount
                for float_field in ("rate", "amount", "quantity"):
                    if float_field in li:
                        li[float_field] = _to_float(li[float_field])
            if items:
                # replaceAll=true on PATCH replaces the entire line-item sublist
                # rather than appending to it, preventing duplicate lines on update.
                rec["item"] = {
                    "replaceAll": ctx.event_type == "update",
                    "items": items,
                }
            rec.pop("total_discounts", None)   # hook field; not a NS SalesOrder field
            # NS tranDate must be a plain date string (YYYY-MM-DD), not a datetime.
            if "tranDate" in rec and rec["tranDate"]:
                rec["tranDate"] = str(rec["tranDate"])[:10]
            payload = rec
        else:
            payload = ctx.record

        # NS REST accepts eid: only in URL paths, not in body references.
        # normalize_eid_refs converts {externalId: X} → {id: "eid:X"} first,
        # then resolve_eid_to_internal_ids swaps them for numeric NS IDs via SuiteQL.
        if payload and "suitetalk" in (ctx.base_url or ""):
            normalize_eid_refs(payload)
            if ctx.entity == "orders":
                resolve_eid_to_internal_ids(payload, ctx)
        return payload

    # ──────────────────────────────────────────────────
    # Hook: adjust_operation — no auto-switching for NetSuite
    # ──────────────────────────────────────────────────

    async def adjust_operation(self, ctx: WriterContext) -> str:
        """NetSuite uses direct POST for all operations. No auto-switch."""
        return ctx.operation

    # ──────────────────────────────────────────────────
    # Hook: before_request — entity dispatch + orders prep
    # ──────────────────────────────────────────────────

    async def before_request(self, ctx: WriterContext) -> HookResult:
        """Dispatch per-entity. For orders, mark primary call (SO vs CS) and
        run per-line discount allocation that the converter can't express."""
        if ctx.entity == "purchase_order_receipts":
            return self._before_request_purchase_order_receipts(ctx)

        if ctx.entity != "orders":
            return HookResult.cont()

        primary = (
            "cash_sale"
            if ctx.metadata.get("_route") == "cash_sale_only"
            else "sales_order"
        )
        ctx.metadata["_primary"] = primary
        if primary == "cash_sale":
            self._swap_to_cash_sale_endpoint(ctx)

        return self._allocate_order_discounts(ctx)

    def _allocate_order_discounts(self, ctx: WriterContext) -> HookResult:
        """Distribute order-level discount across line items proportionally.

        Ekyam-standard carries `totals.discounts` at order level only, but the
        Rowan Shopify→NetSuite RESTlets read `line_items[i].total_discount`
        per line (falling back from the more complex `discount_allocations[]`).
        Allocation matches Shopify's own `discount_allocations[i].amount` on a
        manual percentage discount.
        """
        rec = ctx.record or {}
        lines = rec.get("line_items") or []
        if not lines:
            return HookResult.cont()

        order_discount = _to_float(rec.get("total_discounts"))
        if order_discount <= 0:
            return HookResult.cont()

        line_subtotals = [
            _to_float(li.get("price")) * _to_float(li.get("quantity"))
            for li in lines
        ]
        order_subtotal = sum(line_subtotals)
        if order_subtotal <= 0:
            return HookResult.cont()

        for li, sub in zip(lines, line_subtotals):
            li["total_discount"] = round(
                (sub / order_subtotal) * order_discount, 2
            )

        return HookResult.cont()

    def _before_request_purchase_order_receipts(
        self, ctx: WriterContext
    ) -> HookResult:
        """Drop receipt items missing orderLine; skip the call if none remain.
        """
        rec = ctx.record or {}
        items = rec.get("items") or []
        valid: List[Dict[str, Any]] = []
        for i in items:
            raw_line = i.get("orderLine")
            if raw_line in (None, ""):
                continue
            try:
                i["orderLine"] = int(raw_line)
            except (TypeError, ValueError):
                continue
            valid.append(i)
        if not valid:
            return HookResult.skip({
                "status": "skipped",
                "code": 200,
                "data": {"message": "No valid items for receipt (missing orderLine)"},
            })
        rec["items"] = valid
        return HookResult.cont()

    # ──────────────────────────────────────────────────
    # Hook: after_success — chain Cash Sale POST after Sales Order
    # ──────────────────────────────────────────────────

    async def after_success(
        self,
        ctx: WriterContext,
        response_json: Dict[str, Any],
        status_code: int,
    ) -> None:
        """When primary was Sales Order, POST the Cash Sale with salesOrderId.
        For customers on the SuiteTalk REST path, extract the internal ID from
        the Location header (204 response has no body) and store the ID mapping.
        """
        if ctx.entity == "customers" and "suitetalk" in (ctx.base_url or ""):
            # PUT /eid:{email} returns 204 No Content with a Location header for both
            # upsert outcomes (new record created or existing record updated).
            # Always store the mapping so subsequent writes can resolve the internal ID.
            location = ctx.metadata.get("response_headers", {}).get("Location", "")
            if location:
                netsuite_id = location.rstrip("/").split("/")[-1]
                if netsuite_id:
                    from models.mongo_repository import MongoRepository
                    stored = MongoRepository().create_id_map(
                        db_name=ctx.db_name,
                        entity_name=ctx.entity,
                        source_entity_id=ctx.item_id,
                        zoho_item_id=netsuite_id,
                        connector_name=ctx.connector_name,
                    )
                    logger.info(
                        "[NetsuiteHooks] customers upsert (%s): Location=%s → netsuite_id=%s, stored=%s",
                        ctx.event_type, location, netsuite_id, stored,
                    )
                else:
                    logger.warning(
                        "[NetsuiteHooks] customers upsert: could not parse ID from Location: %s", location,
                    )
            else:
                logger.warning(
                    "[NetsuiteHooks] customers upsert: no Location header in response (item_id=%s)",
                    ctx.item_id,
                )
            return

        if ctx.entity != "orders":
            return
        if ctx.metadata.get("_primary") != "sales_order":
            return
        if not (response_json and response_json.get("success") is True):
            logger.info(
                "[NetsuiteHooks] SO push did not succeed (success=%s); "
                "skipping chained Cash Sale POST.",
                response_json.get("success") if response_json else None,
            )
            return

        sales_order_id = response_json.get("salesOrderId")
        if not sales_order_id:
            logger.warning(
                "[NetsuiteHooks] SO response missing salesOrderId; "
                "cannot chain Cash Sale."
            )
            return

        cs_url = self._cash_sale_url(ctx)
        if not cs_url:
            logger.warning(
                "[NetsuiteHooks] No cash_sale_endpoint configured for orders "
                "entity — skipping chained Cash Sale POST."
            )
            return

        # ctx.record was already POSTed as the SO body; reuse it (the CS
        # RESTlet expects the same Shopify-shaped body) and append the link.
        cs_body = {**(ctx.record or {}), "salesOrderId": sales_order_id}

        session = ctx.session or requests
        timeout = self._entity_timeout(ctx) or 60
        try:
            resp = session.post(
                cs_url,
                json=cs_body,
                headers=ctx.headers,
                auth=ctx.metadata.get("oauth1"),
                timeout=timeout,
            )
        except Exception as e:
            logger.exception(
                "[NetsuiteHooks] Cash Sale POST raised; SO %s remains in NetSuite",
                sales_order_id,
            )
            ctx.metadata["_chained_results"] = {
                "sales_order": {"id": sales_order_id, "status": status_code},
                "cash_sale": {"status": "error", "error": str(e)},
            }
            return

        try:
            cs_response_json = resp.json()
        except ValueError:
            cs_response_json = {"raw": resp.text}

        ctx.metadata["_chained_results"] = {
            "sales_order": {"id": sales_order_id, "status": status_code},
            "cash_sale": {
                "status": resp.status_code,
                "body": cs_response_json,
            },
        }

        cs_id = (
            cs_response_json.get("cashSaleId")
            if isinstance(cs_response_json, dict) else None
        )
        cs_success = (
            cs_response_json.get("success")
            if isinstance(cs_response_json, dict) else None
        )
        logger.info(
            "[NetsuiteHooks] Chained Cash Sale POST done: SO=%s, "
            "CS HTTP=%s, CS success=%s, CS id=%s",
            sales_order_id, resp.status_code, cs_success, cs_id,
        )

    # ──────────────────────────────────────────────────
    # Helpers — orders entity config + endpoint resolution
    # ──────────────────────────────────────────────────

    def _orders_entity_cfg(self, ctx: WriterContext) -> Dict[str, Any]:
        """Return the orders sub-config from the template.

        `ctx.entity_cfg` is set by the strategy to the whole template doc
        (rest_strategy.py:100). The orders-specific config lives under
        writer.rest.entities.orders. Flat-style seeds (with cfg fields at the
        top) are handled too.
        """
        ec = ctx.entity_cfg or {}
        if ec.get("cash_sale_endpoint") or (
            ec.get("endpoint") and "writer" not in ec
        ):
            return ec
        return (
            ec.get("writer", {})
              .get("rest", {})
              .get("entities", {})
              .get("orders", {})
        )

    def _entity_timeout(self, ctx: WriterContext) -> Optional[int]:
        return self._orders_entity_cfg(ctx).get("timeout")

    def _cash_sale_endpoint(self, ctx: WriterContext) -> Optional[str]:
        return self._orders_entity_cfg(ctx).get("cash_sale_endpoint")

    def _swap_to_cash_sale_endpoint(self, ctx: WriterContext) -> None:
        """Re-point primary POST to the Cash Sale RESTlet for CS-only orders.

        build_url reads `entity_cfg.endpoint` first (the flat-shape branch),
        so setting it at the top of a cloned entity_cfg routes the rest of
        the pipeline to the CS endpoint without further changes.
        """
        cs_endpoint = self._cash_sale_endpoint(ctx)
        if not cs_endpoint:
            logger.warning(
                "[NetsuiteHooks] cash_sale_only route but no "
                "cash_sale_endpoint configured — primary POST will hit "
                "SO endpoint and likely create an unwanted Sales Order."
            )
            return
        ctx.entity_cfg = {**(ctx.entity_cfg or {}), "endpoint": cs_endpoint}

    def _cash_sale_url(self, ctx: WriterContext) -> Optional[str]:
        cs_endpoint = self._cash_sale_endpoint(ctx)
        if not cs_endpoint:
            return None
        return f"{ctx.base_url}?{cs_endpoint.lstrip('?')}"


# ── General utilities ─────────────────────────────────────────────────────────

_ADDRESS_SUBRECORD_FIELDS = {"addr1", "addr2", "city", "state", "zip", "addressee", "addrPhone"}


def _reshape_address(addr: Dict[str, Any]) -> Dict[str, Any]:
    """Convert flat WriterConfig address dict → SuiteTalk addressBook item format.

    Input (from transformer):
        {"label": "Home", "defaultShipping": true, "addr1": "123 Main", "city": "NYC",
         "state": "NY", "zip": "10001", "country": "US"}

    Output (NetSuite SuiteTalk REST):
        {"label": "Home", "defaultShipping": true,
         "addressbookaddress": {"addr1": "123 Main", "city": "NYC",
                                 "state": "NY", "zip": "10001", "country": {"id": "US"}}}
    """
    ns_item: Dict[str, Any] = {}
    ns_addr: Dict[str, Any] = {}
    for k, v in addr.items():
        if v in (None, ""):
            continue
        if k in _ADDRESS_SUBRECORD_FIELDS:
            ns_addr[k] = v
        elif k == "country":
            ns_addr["country"] = {"id": v}
        else:
            ns_item[k] = v
    if ns_addr:
        ns_item["addressbookaddress"] = ns_addr
    return ns_item


def _to_float(v: Any) -> float:
    try:
        return float(v) if v not in (None, "") else 0.0
    except (TypeError, ValueError):
        return 0.0


# ── SuiteQL / eid: utilities ──────────────────────────────────────────────────
# Used internally to resolve eid: references in salesOrder body fields.
# Not part of the pipeline flow — called only from build_payload via
# normalize_eid_refs + resolve_eid_to_internal_ids.

# Module-level caches — per-process, per-worker.
_customer_id_cache: Dict[str, Optional[str]] = {}
_item_id_cache: Dict[str, Optional[str]] = {}


def _suiteql_query_url(base_url: str) -> str:
    return base_url.replace(
        "/services/rest/record/v1",
        "/services/rest/query/v1/suiteql",
    )


def _suiteql_fetch_one(query_url: str, oauth: Any, q: str) -> Optional[str]:
    try:
        resp = requests.post(
            query_url,
            auth=oauth,
            params={"limit": 1, "offset": 0},
            headers={"Content-Type": "application/json", "Prefer": "transient"},
            json={"q": q},
            timeout=15,
        )
        resp.raise_for_status()
        rows = resp.json().get("items", [])
        return str(rows[0]["id"]) if rows else None
    except Exception as exc:
        logger.warning("[NetsuiteHooks] SuiteQL lookup failed — query=%r err=%s", q, exc)
        return None


def normalize_eid_refs(obj: Any) -> None:
    """Recursively convert {externalId: X} → {id: "eid:X"} in-place."""
    if isinstance(obj, dict):
        if "externalId" in obj and len(obj) == 1:
            ext_id = obj.pop("externalId")
            obj["id"] = f"eid:{ext_id}"
        else:
            for v in obj.values():
                normalize_eid_refs(v)
    elif isinstance(obj, list):
        for item in obj:
            normalize_eid_refs(item)


def resolve_eid_to_internal_ids(payload: Dict[str, Any], ctx: WriterContext) -> None:
    """Replace eid: references in a salesOrder body with NS internal IDs via SuiteQL."""
    oauth = ctx.metadata.get("oauth1")
    if not oauth:
        logger.warning("[NetsuiteHooks] No oauth1 in ctx.metadata — skipping eid: resolution")
        return

    qurl = _suiteql_query_url(ctx.base_url or "")

    entity = payload.get("entity")
    if isinstance(entity, dict):
        eid_val = entity.get("id", "")
        if eid_val.startswith("eid:"):
            email = eid_val[4:]
            if email not in _customer_id_cache:
                _customer_id_cache[email] = _suiteql_fetch_one(
                    qurl, oauth,
                    f"SELECT id FROM customer WHERE email = '{email}'",
                )
            ns_id = _customer_id_cache[email]
            if ns_id:
                payload["entity"] = {"id": ns_id}
                logger.info("[NetsuiteHooks] Resolved entity eid:%s → id=%s", email, ns_id)
            else:
                logger.warning("[NetsuiteHooks] Could not resolve customer by email=%s", email)

    item_sub = payload.get("item")
    if isinstance(item_sub, dict):
        for li in item_sub.get("items", []):
            item_ref = li.get("item")
            if isinstance(item_ref, dict):
                eid_val = item_ref.get("id", "")
                if eid_val.startswith("eid:"):
                    ext_id = eid_val[4:]
                    if ext_id not in _item_id_cache:
                        _item_id_cache[ext_id] = _suiteql_fetch_one(
                            qurl, oauth,
                            f"SELECT id FROM item WHERE externalId = '{ext_id}'",
                        )
                    ns_id = _item_id_cache[ext_id]
                    if ns_id:
                        li["item"] = {"id": ns_id}
                        logger.info(
                            "[NetsuiteHooks] Resolved item eid:%s → id=%s", ext_id, ns_id
                        )
                    else:
                        logger.warning(
                            "[NetsuiteHooks] Could not resolve item by externalId=%s", ext_id
                        )
