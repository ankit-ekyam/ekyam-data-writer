"""
Dynamics 365 Business Central connector hooks.

D365 has a clean REST API with minimal connector-specific logic for most
entities. Orders are an exception: BC doesn't accept inline `salesOrderLines`
on `POST /salesOrders` — lines must be posted separately to
`/salesOrders({orderId})/salesOrderLines`. Customers on orders must also be
linked by `customerId` (a GUID), not by free-text name.

Orders pipeline:
  before_request → resolve source customer_id to D365 customer GUID via id_map,
                   stash salesOrderLines from the transformed record
  strategy POSTs /salesOrders header
  after_success → iterate stashed lines, POST each to
                  /salesOrders({id})/salesOrderLines using `itemId` (the BC
                  Item.id GUID). For flows where the source-of-truth for
                  products is D365 itself (e.g. Scayle → D365 orders, with
                  products having flowed D365 → Scayle), the line's
                  product_id is the source order system's id — we reverse-
                  lookup the ekyam product doc via custom.id_map.<source>
                  and read ekyam_standard.product_id back (which the BC
                  reader stores as the Item.id GUID).

Inventory pipeline (ODataV4, separate transport from /api/v2.0):
  WriterConfig.api.base_url is /ODataV4/Company('...') instead of the v2.0 URL
  (each WriterConfig is its own document, so the auth provider picks up the
  override automatically). BC v2.0 has no inventory-write API; we stage an
  Item Journal line on a published Item Journal page, then fire a custom
  unbound codeunit action (Item Jnl.-Post Batch wrapper) to commit the batch.

  Tenant prerequisite: the BC admin must install the Ekyam AL extension that
  exposes a [ServiceEnabled] codeunit, publish it as a Web Service, and
  publish the Item Journal page as a Web Service. The post_action block in
  WriterConfig names the service+procedure to invoke.

  before_request → idempotency check on Document_No, resolve source
                   location_id → BC Location_Code via id_map (falling back to
                   entity_cfg.default_location_code), resolve variant_id →
                   Variant_Code if mapped, GET current BC qty, compute delta,
                   set Entry_Type/Quantity/Posting_Date
  strategy POSTs /ItemJournal (stages the line)
  after_success → POST {ODataV4 root}/{Service}_{Procedure}?company=<company>
                  with body {journalTemplateName, journalBatchName} to post
                  the batch to the ledger
"""

import logging
import re
from datetime import date
from typing import Any, Dict, List, Optional
from urllib.parse import quote

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from models.mongo_repository import MongoRepository
from plugins.strategies.context import HookResult, WriterContext
from plugins.strategies.hooks.base import IConnectorHooks
from ekyam_logging import get_logger

logger = logging.getLogger(__name__)
log = get_logger(__name__)


def _ensure_retry_adapter(session: requests.Session) -> None:
    # BC's edge RSTs connections in two situations: mid-TLS-handshake (under
    # burst — never reaches BC's app layer), and mid-stream after the request
    # has been sent (server-side timeout / pool recycle). Both surface as
    # "Connection reset by peer". connect=5 / read=3 retry both.
    if getattr(session, "_d365_retry_mounted", False):
        return
    retry = Retry(
        total=5,
        connect=5,
        read=3,
        status=0,
        backoff_factor=0.5,
        respect_retry_after_header=True,
        allowed_methods=frozenset([
            "HEAD", "GET", "PUT", "DELETE", "OPTIONS", "TRACE", "POST", "PATCH",
        ]),
    )
    adapter = HTTPAdapter(max_retries=retry, pool_connections=10, pool_maxsize=10)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    session._d365_retry_mounted = True


class D365Hooks(IConnectorHooks):
    """Hooks for Dynamics 365 Business Central REST writer."""

    D365_ID_FIELDS = {
        "products": ["number", "id"],
        "customers": ["number", "id"],
        "orders": ["number", "id", "externalDocumentNumber"],
        "inventory": ["Item_No"],
        "locations": ["code"],
    }

    D365_RESPONSE_ID_MAP = {
        "products": ("", "id"),       # D365 returns id at root level, not nested
        "variants": ("", "id"),
        "customers": ("", "id"),
        "orders": ("", "id"),
        "locations": ("", "code"),
    }

    # Per-entity rules for resolving an existing BC record on 409 conflict.
    # endpoint     : BC collection (relative to base_url; {itemId} interpolated from ctx.record)
    # filter_field : OData $filter field, also the payload key we already sent
    # uppercase    : BC normalizes some natural keys to uppercase (number, code)
    _CONFLICT_LOOKUP = {
        "products":  {"endpoint": "items",                        "filter_field": "number",                 "uppercase": True},
        "customers": {"endpoint": "customers",                    "filter_field": "number",                 "uppercase": True},
        "orders":    {"endpoint": "salesOrders",                  "filter_field": "externalDocumentNumber", "uppercase": False},
        "variants":  {"endpoint": "items({itemId})/itemVariants", "filter_field": "code",                   "uppercase": True},
        "locations": {"endpoint": "locations",                    "filter_field": "code",                   "uppercase": True},
    }

    def _get_id_fields(self, entity: str) -> List[str]:
        return self.D365_ID_FIELDS.get(entity, ["id", "number"])

    def get_response_id_map(self) -> Dict[str, tuple]:
        return self.D365_RESPONSE_ID_MAP

    # ────────────────────────────────────────────────────────────
    # Orders: multi-step flow
    # ────────────────────────────────────────────────────────────

    async def pre_process(self, ctx: WriterContext) -> HookResult:
        if ctx.session is not None:
            _ensure_retry_adapter(ctx.session)

        # Move underscore-prefixed transformer outputs (e.g. "_media") from
        # ctx.record into ctx.metadata (key stripped of the underscore). These
        # are passthrough fields the WriterConfig declares so source data
        # reaches after_success without polluting the BC payload — BC would
        # 400 on unknown properties. Mirrors the convention in scayle_hooks.
        if isinstance(ctx.record, dict):
            for k in [k for k in list(ctx.record.keys()) if k.startswith("_")]:
                ctx.metadata[k.lstrip("_")] = ctx.record.pop(k)

        return HookResult.cont()

    async def before_request(self, ctx: WriterContext) -> HookResult:
        # BC v2.0 requires an If-Match header on every PATCH/DELETE for
        # ETag-based concurrency. Set it to "*" to bypass the concurrency
        # check and always succeed on the latest server state. Without this,
        # BC returns 400 BadRequest_InvalidToken: "Could not validate the
        # client concurrency token".
        if ctx.operation in ("update", "delete") and isinstance(ctx.headers, dict):
            ctx.headers["If-Match"] = "*"

        # Products PATCH: strip fields BC locks once an item has any Item
        # Ledger Entries. Sending these on PATCH (even with the same value)
        # triggers `Application_DialogException: You cannot change the <X>
        # field on Item ... because at least one Item Ledger Entry exists`.
        # `type` is the most commonly hit; add more here as they bite.
        if (
            ctx.entity == "products"
            and ctx.operation == "update"
            and isinstance(ctx.record, dict)
        ):
            for locked_field in ("type",):
                ctx.record.pop(locked_field, None)

        # Inventory: resolve source location_id → BC Location_Code via id_map,
        # resolve variant_id → Variant_Code (best-effort), set Posting_Date.
        # The WriterConfig declared `_location_id` and `_variant_id` as
        # underscore-prefixed passthroughs, so by the time we run pre_process
        # has already moved them onto ctx.metadata.
        if ctx.entity == "inventory":
            return await self._before_request_inventory(ctx)

        # Variants: resolve parent product's D365 GUID and inject as itemId so
        # (a) the URL /items({itemId})/itemVariants resolves, and
        # (b) BC validates the itemVariant against the parent item.
        if ctx.entity == "variants":
            record = ctx.record
            # Fall back to the underscore key on ctx.record in case some upstream
            # path skipped the strip phase.
            source_product_id = ctx.metadata.pop("parent_product_id", None) \
                or record.pop("_parent_product_id", None)
            if not source_product_id:
                msg = f"Variant {ctx.item_id} missing _parent_product_id."
                logger.error(msg)
                return HookResult.skip(self._error(400, msg))

            parent_item_guid = self._lookup_id_map(ctx, "products", source_product_id)
            if not parent_item_guid:
                msg = (
                    f"No D365 item GUID for parent product {source_product_id}. "
                    f"Push the product first so its id_map row exists."
                )
                logger.error(msg)
                return HookResult.skip(self._error(400, msg))

            record["itemId"] = parent_item_guid
            logger.info(
                f"[D365 variant] {ctx.item_id}: parent product {source_product_id} -> {parent_item_guid}"
            )
            return HookResult.cont()

        if ctx.entity != "orders":
            return HookResult.cont()

        record = ctx.record

        # Resolve source customer_id -> D365 customer GUID. The WriterConfig
        # maps `customer_id: customer.id`, so the transformed record carries
        # the source id; we swap it for the D365 GUID before the header POST.
        source_customer_id = record.pop("customer_id", None)
        if not source_customer_id:
            msg = f"Order {ctx.item_id} missing customer_id; cannot link to D365 customer."
            logger.error(msg)
            return HookResult.skip(self._error(400, msg))

        customer_guid = MongoRepository().get_id_map(
            db_name=ctx.db_name,
            entity_name="customers",
            item_id=source_customer_id,
            connector_name=ctx.connector_name,
            event_type=ctx.event_type,
        )
        if not customer_guid:
            msg = (
                f"No D365 customer GUID for source customer_id={source_customer_id}. "
                f"Push the customer first so its id_map row exists."
            )
            logger.error(msg)
            return HookResult.skip(self._error(400, msg))

        record["customerId"] = customer_guid

        # Stash salesOrderLines for the post-header POSTs; strip from header body.
        lines = record.pop("salesOrderLines", None) or []
        ctx.metadata["_order_lines"] = lines
        logger.info(
            f"[D365 order] {ctx.item_id}: customer {source_customer_id} -> {customer_guid}, "
            f"{len(lines)} line(s) stashed for post-header POST"
        )

        return HookResult.cont()

    async def after_success(
        self,
        ctx: WriterContext,
        response_json: Dict[str, Any],
        status_code: int,
    ) -> None:
        if status_code not in (200, 201):
            return

        # Products: upload primary image to BC's picture sub-resource.
        # WriterConfig must declare `_media` (or similar underscore-prefixed
        # passthrough) under field_mappings so the source array reaches us via
        # ctx.metadata, plus a post_create_subresources entry of type=picture.
        if ctx.entity == "products":
            dest_id = response_json.get("id")
            if dest_id:
                await self._push_picture(ctx, dest_id)
            return

        # Inventory: fire the bound post action against the just-created line
        # so the adjustment commits to the ledger immediately.
        if ctx.entity == "inventory":
            await self._post_inventory_journal_line(ctx, response_json)
            return

        if ctx.entity != "orders":
            return

        order_guid = response_json.get("id")
        lines: List[Dict[str, Any]] = ctx.metadata.get("_order_lines") or []
        if not order_guid:
            logger.warning(
                f"[D365 order lines] No order GUID in response for {ctx.item_id}; skipping line posts"
            )
            return
        if not lines:
            logger.info(f"[D365 order lines] {ctx.item_id}: no lines to post")
            return

        lines_url = f"{ctx.base_url}/salesOrders({order_guid})/salesOrderLines"
        session = ctx.session or requests

        results: List[Dict[str, Any]] = []
        # Resolved D365 ids per line index, used after the loop to rewrite
        # ekyam_standard.order_items[i].{product_id,variant_id} on the stored
        # order doc — replacing the source-system (e.g. Scayle) ids with the
        # canonical D365 ids that now identify the order's items in BC.
        resolved_by_index: Dict[int, Dict[str, Any]] = {}
        for i, line in enumerate(lines):
            source_product_id = line.get("_product_id")
            source_variant_id = line.get("_variant_id")

            if not source_product_id:
                logger.warning(
                    f"[D365 order lines] order={order_guid} line#{i} has no _product_id; skipping"
                )
                results.append({"status": "error", "line_index": i, "message": "no _product_id"})
                continue

            # The order's product/variant ids are in the source order system's
            # space (e.g. Scayle), but our products/variants flowed D365 → Scayle,
            # so the ekyam docs hold the D365 ids as ekyam_standard.{product,variant}_id
            # and the Scayle ids under custom.id_map.scayle. Reverse-lookup both
            # back to their D365 canonical ids. Note: the BC reader stores the
            # Item.id (GUID) in ekyam_standard.product_id — not the human-readable
            # Item.No. — so we send it as `itemId` on the line.
            d365_product_id = self._reverse_lookup_d365_product_id(ctx, source_product_id)
            if not d365_product_id:
                msg = (
                    f"No D365 product id for source product_id={source_product_id} "
                    f"(looked up custom.id_map.{ctx.webhook_source or '<unset>'}). "
                    f"Push the product to D365's upstream sync first."
                )
                logger.warning(f"[D365 order lines] order={order_guid} line#{i} {msg}")
                results.append({
                    "status": "error", "line_index": i,
                    "product_id": source_product_id, "message": msg,
                })
                continue

            # Variant reverse-lookup: best-effort. Even though BC v2 salesOrderLine
            # has no variant field (we can't send it to D365), we still resolve
            # the variant so we can (a) flag missing variant syncs and
            # (b) backfill the canonical D365 variant_id onto the stored order doc.
            d365_variant_id: Optional[str] = None
            if source_variant_id:
                d365_variant_id = self._reverse_lookup_variant_id(ctx, source_variant_id)
                if not d365_variant_id:
                    logger.warning(
                        f"[D365 order lines] order={order_guid} line#{i} "
                        f"variant={source_variant_id} not found in variants collection "
                        f"under custom.id_map.{ctx.webhook_source or '<unset>'}; "
                        f"push the variant first."
                    )
                logger.info(
                    f"[D365 order lines] line#{i} variant={source_variant_id} not sent — "
                    f"BC v2 salesOrderLine has no variant field."
                )

            payload: Dict[str, Any] = {
                "lineType": "Item",
                "itemId": d365_product_id,
                "quantity": line.get("quantity"),
                "unitPrice": line.get("unitPrice"),
            }

            resolved_by_index[i] = {
                "product_id": d365_product_id,
                "variant_id": d365_variant_id,
            }

            if line.get("description"):
                payload["description"] = line["description"]
            if line.get("discountAmount"):
                payload["discountAmount"] = line["discountAmount"]

            try:
                resp = session.post(lines_url, json=payload, headers=ctx.headers, timeout=30)
                try:
                    body = resp.json()
                except Exception:
                    body = {"raw": resp.text}
                if resp.status_code >= 400:
                    logger.warning(
                        f"[D365 order lines] FAILED order={order_guid} line#{i} "
                        f"product_id={source_product_id} variant_id={source_variant_id} "
                        f"status={resp.status_code} body={body}"
                    )
                    results.append({
                        "status": "error", "code": resp.status_code, "line_index": i,
                        "product_id": source_product_id, "variant_id": source_variant_id, "body": body,
                    })
                else:
                    logger.info(
                        f"[D365 order lines] OK order={order_guid} line#{i} "
                        f"product_id={source_product_id} variant_id={source_variant_id} "
                        f"status={resp.status_code}"
                    )
                    results.append({
                        "status": "success", "code": resp.status_code, "line_index": i,
                        "product_id": source_product_id, "variant_id": source_variant_id,
                        "line_id": body.get("id") if isinstance(body, dict) else None,
                    })
            except Exception as e:
                logger.exception(
                    f"[D365 order lines] order={order_guid} line#{i} "
                    f"product_id={source_product_id} variant_id={source_variant_id} exception"
                )
                results.append({
                    "status": "error", "line_index": i,
                    "product_id": source_product_id, "variant_id": source_variant_id,
                    "message": str(e),
                })

        ctx.metadata["_order_lines_results"] = results
        ok = sum(1 for r in results if r["status"] == "success")
        logger.info(f"[D365 order lines] order={order_guid} summary: {ok}/{len(results)} posted")

        # Replace the source-system (e.g. Scayle) product_id/variant_id on the
        # stored order doc with the resolved D365 ids. We rewrite on successful
        # reverse-lookup, NOT on successful line POST: the product↔D365-id
        # mapping is a property of the product itself, independent of whether
        # this specific order line landed in BC. Failing on a different cause
        # (e.g. missing Currency Factor on the header) shouldn't leave the
        # order doc holding stale source ids.
        if resolved_by_index:
            self._rewrite_order_item_ids(ctx, resolved_by_index)

    async def on_error(
        self,
        ctx: WriterContext,
        status_code: int,
        response_json: Dict[str, Any],
    ) -> None:
        """On a duplicate-key error, resolve the existing BC record and backfill id_map.

        BC signals duplicates as either a 409 or — more commonly for the v2 items
        endpoint — a 400 with error.code='Internal_EntityWithSameKeyExists'. The body
        identifies which key collided but never includes the existing record's GUID,
        so we $filter the relevant collection by the key we already sent. Writing
        the id_map row makes future runs of this entity (and dependent entities
        like variants) resolve cleanly without reissuing the failing POST.
        """
        if not self._is_conflict_error(status_code, response_json):
            return

        rule = self._CONFLICT_LOOKUP.get(ctx.entity)
        if not rule:
            return

        existing_id = self._extract_id_from_response(response_json) or \
            self._fetch_existing_id_by_filter(ctx, rule)

        if not existing_id:
            logger.warning(
                f"[D365 conflict backfill] {ctx.entity} {ctx.item_id}: "
                f"could not resolve existing record from 409 response"
            )
            return

        MongoRepository().create_id_map(
            db_name=ctx.db_name,
            entity_name=ctx.entity,
            source_entity_id=ctx.item_id,
            zoho_item_id=existing_id,
            connector_name=ctx.connector_name,
        )
        logger.info(
            f"[D365 conflict backfill] {ctx.entity} {ctx.item_id} -> {existing_id} "
            f"(id_map written; rerun to update)"
        )

    # ────────────────────────────────────────────────────────────
    # Helpers
    # ────────────────────────────────────────────────────────────

    @staticmethod
    def _is_conflict_error(status_code: int, response_json: Dict[str, Any]) -> bool:
        """True when BC's response means 'this record already exists'.

        Detected codes (substring match, case-insensitive):
            EntityWithSameKeyExists  - BC v2 items/customers/orders on duplicate primary key
            RecordAlreadyExists      - alternate phrasing seen in some BC builds
            NotUnique                - older 'BadRequest_NotUnique' variant

        Also detected: Application_DialogException with a "you cannot change <X>
        because <Y> exists" message body — BC sometimes returns this instead of
        EntityWithSameKeyExists when the duplicate has history (e.g. an Item
        with Item Ledger Entries triggers a Type-lock dialog before the
        duplicate-key check fires). Same outcome as a duplicate: we still need
        to backfill id_map.

        Plain 409 status counts too in case BC ever returns one for this class.
        """
        if status_code == 409:
            return True
        if status_code != 400:
            return False
        err = response_json.get("error") if isinstance(response_json, dict) else None
        if not isinstance(err, dict):
            return False
        code = err.get("code", "")
        if isinstance(code, str):
            code_lower = code.lower()
            if any(needle in code_lower for needle in (
                "entitywithsamekeyexists",
                "recordalreadyexists",
                "notunique",
            )):
                return True
        message = err.get("message", "")
        if isinstance(message, str):
            msg_lower = message.lower()
            # "You cannot change the X field on Item Y because at least one
            # Item Ledger Entry exists ..." — BC's tell-tale "this record
            # exists with history" signature.
            if "cannot change" in msg_lower and "exists" in msg_lower:
                return True
        return False

    @staticmethod
    def _extract_id_from_response(response_json: Dict[str, Any]) -> str | None:
        """BC usually omits the existing
        GUID, but we check first to skip the follow-up GET when present."""
        if not isinstance(response_json, dict):
            return None
        err = response_json.get("error")
        if isinstance(err, dict) and isinstance(err.get("id"), str):
            return err["id"]
        if isinstance(response_json.get("id"), str):
            return response_json["id"]
        return None

    def _fetch_existing_id_by_filter(
        self, ctx: WriterContext, rule: Dict[str, Any]
    ) -> str | None:
        """GET BC by the rule's natural key and return the first hit's id."""
        natural_key = ctx.record.get(rule["filter_field"])
        if not natural_key:
            logger.warning(
                f"[D365 conflict backfill] {ctx.entity} {ctx.item_id}: "
                f"payload missing '{rule['filter_field']}', skipping lookup"
            )
            return None
        if rule.get("uppercase") and isinstance(natural_key, str):
            natural_key = natural_key.upper()

        endpoint = rule["endpoint"]
        if "{itemId}" in endpoint:
            parent_guid = ctx.record.get("itemId")
            if not parent_guid:
                logger.warning(
                    f"[D365 conflict backfill] {ctx.entity} {ctx.item_id}: "
                    f"missing parent itemId, skipping lookup"
                )
                return None
            endpoint = endpoint.replace("{itemId}", parent_guid)

        url = f"{ctx.base_url}/{endpoint}"
        safe_value = str(natural_key).replace("'", "''")
        params = {
            "$filter": f"{rule['filter_field']} eq '{safe_value}'",
            "$select": "id",
            "$top": 1,
        }
        session = ctx.session or requests
        try:
            resp = session.get(url, headers=ctx.headers, params=params, timeout=30)
        except Exception as e:
            logger.warning(f"[D365 conflict backfill] GET {url} failed: {e}")
            return None
        if resp.status_code >= 400:
            logger.warning(
                f"[D365 conflict backfill] GET {url} -> {resp.status_code}: {resp.text[:200]}"
            )
            return None
        try:
            body = resp.json()
        except Exception:
            return None
        items = body.get("value") if isinstance(body, dict) else None
        if isinstance(items, list) and items and isinstance(items[0], dict):
            return items[0].get("id")
        return None

    async def _before_request_inventory(self, ctx: WriterContext) -> HookResult:
        """Item Journal flow: read current BC qty, compute delta, set Entry_Type+Quantity.
        """
        record = ctx.record

        # Resolve parent product via the variant chain:
        #   inventory.variant_id → variants doc.product_id → products doc.product_id
        # The variant doc is the canonical link to the parent product; the
        # inventory message itself doesn't reliably carry product_id.
        source_variant_id = ctx.metadata.pop("variant_id", None) \
            or record.pop("_variant_id", None)
        if not source_variant_id:
            msg = (
                f"Inventory {ctx.item_id} missing _variant_id; cannot resolve "
                f"parent product chain (inventory → variant → product)."
            )
            logger.error(msg)
            return HookResult.skip(self._error(400, msg))

        db = MongoRepository().mongo_connect(db_name=ctx.db_name)

        # Step 1: variant → product_id
        try:
            variant_doc = db["variants"].find_one(
                {"ekyam_standard.variant_id": source_variant_id},
                {"ekyam_standard.product_id": 1},
                collation={"locale": "en", "strength": 2},
            )
        except Exception as e:
            msg = (
                f"Inventory {ctx.item_id}: failed to query variants collection "
                f"for variant_id={source_variant_id}: {e}"
            )
            logger.error(msg)
            return HookResult.skip(self._error(500, msg))

        variant_product_id = ((variant_doc or {}).get("ekyam_standard") or {}).get("product_id")
        if not variant_product_id:
            msg = (
                f"Inventory {ctx.item_id}: no variant found for "
                f"variant_id={source_variant_id} (or variant doc missing "
                f"ekyam_standard.product_id); push the variant first."
            )
            logger.error(msg)
            return HookResult.skip(self._error(400, msg))

        # Step 2: products → canonical product_id
        try:
            product_doc = db["products"].find_one(
                {"$or": [
                    {"ekyam_standard.product_id": variant_product_id},
                    {"ekyam_standard.sku": variant_product_id},
                ]},
                {"ekyam_standard.product_id": 1},
                collation={"locale": "en", "strength": 2},
            )
        except Exception as e:
            msg = (
                f"Inventory {ctx.item_id}: failed to query products collection "
                f"for product_id={variant_product_id}: {e}"
            )
            logger.error(msg)
            return HookResult.skip(self._error(500, msg))

        parent_product_id = ((product_doc or {}).get("ekyam_standard") or {}).get("product_id")
        if not parent_product_id:
            msg = (
                f"Inventory {ctx.item_id}: no parent product found for "
                f"product_id={variant_product_id}; push the product first."
            )
            logger.error(msg)
            return HookResult.skip(self._error(400, msg))

        # BC's products writer maps `number: product_id`, and BC normalizes
        # No./Code fields to uppercase on store. The BC Item.No. for this
        # product is therefore the source product_id uppercased — match
        # exactly so the Item Journal Line's TableRelation lookup resolves.
        item_no = str(parent_product_id).upper()
        record["Item_No"] = item_no
        logger.info(
            f"[D365 inventory] {ctx.item_id}: variant {source_variant_id} -> "
            f"product {variant_product_id} -> Item_No={item_no}"
        )

        # Idempotency guard: BC has no natural-key uniqueness on Item Journal
        # Lines, so a urllib3 retry of a successful-but-RST'd POST would silently
        # create a duplicate adjustment. Before computing delta, check whether a
        # line with this Document_No already exists in the target batch — if so,
        # the previous attempt landed and we skip.
        document_no = record.get("Document_No")
        if document_no and self._inventory_line_already_exists(ctx, document_no):
            logger.info(
                f"[D365 inventory] {ctx.item_id}: journal line with "
                f"Document_No={document_no!r} already exists; firing post "
                f"action to drain the batch in case the prior post call failed."
            )
            # Fire the unbound post action so any orphaned lines (this one
            # plus anything else stuck in the batch) get committed to the
            # ledger.
            await self._post_inventory_journal_line(ctx, response_json={})
            return HookResult.skip({
                "status": "skipped", "code": 200,
                "message": (
                    f"Journal line already present (Document_No={document_no}); "
                    f"post action fired to drain batch"
                ),
            })

        # Source ids and target qty were moved into ctx.metadata by pre_process.
        # Use explicit `is None` (not `or`) — qty=0 is a legitimate value
        # (set stock to zero) and `0 or fallback` would short-circuit and
        # treat it as missing.
        target_qty_raw = ctx.metadata.pop("target_qty", None)
        if target_qty_raw is None:
            target_qty_raw = record.pop("_target_qty", None)
        if target_qty_raw is None:
            msg = f"Inventory {ctx.item_id} missing _target_qty (quantity.total)."
            logger.error(msg)
            return HookResult.skip(self._error(400, msg))
        try:
            target_qty = float(target_qty_raw)
        except (TypeError, ValueError):
            msg = f"Inventory {ctx.item_id}: _target_qty={target_qty_raw!r} is not numeric."
            logger.error(msg)
            return HookResult.skip(self._error(400, msg))

        source_location_id = ctx.metadata.pop("location_id", None) \
            or record.pop("_location_id", None)
        # source_variant_id was already popped at the top of this function
        # for the variant→product chain lookup.

        entity_cfg = ctx.entity_cfg or {}
        # Same flat→nested fallback as _post_inventory_journal_line — the seed
        # script writes default_location_code under writer.rest.entities.
        default_location_code = (
            entity_cfg.get("default_location_code")
            or entity_cfg.get("writer", {})
                .get("rest", {}).get("entities", {})
                .get(ctx.entity, {})
                .get("default_location_code")
            or "MAIN"
        )

        location_code: Optional[str] = None
        if source_location_id:
            location_code = self._lookup_id_map(ctx, "locations", source_location_id)
        if not location_code:
            logger.warning(
                f"[D365 inventory] {ctx.item_id}: no Location_Code for "
                f"location_id={source_location_id}; falling back to "
                f"default_location_code='{default_location_code}'"
            )
            location_code = default_location_code
        record["Location_Code"] = location_code

        if source_variant_id:
            record["Variant_Code"] = str(source_variant_id).upper()

        # GET BC's current total inventory for the item via the v2.0 API.
        # The standard `inventory` field is total across locations; per-location
        # precision needs a separate ledger query (deferred to a future iteration).
        current_qty = self._fetch_bc_item_inventory(ctx, item_no)
        if current_qty is None:
            msg = (
                f"Inventory {ctx.item_id}: failed to read current BC inventory "
                f"for Item_No={item_no}; aborting to avoid stomping with wrong delta."
            )
            logger.error(msg)
            return HookResult.skip(self._error(404, msg))

        delta = target_qty - current_qty
        if delta == 0:
            logger.info(
                f"[D365 inventory] {ctx.item_id}: BC qty already at target "
                f"({current_qty}); skipping post."
            )
            return HookResult.skip({
                "status": "skipped",
                "code": 200,
                "message": f"In sync (current={current_qty}, target={target_qty})",
            })

        if delta > 0:
            record["Entry_Type"] = "Positive Adjmt."
            record["Quantity"] = delta
        else:
            record["Entry_Type"] = "Negative Adjmt."
            record["Quantity"] = abs(delta)

        # BC requires a Posting_Date. Use today (system clock) so the adjustment
        # lands in the current open period regardless of source-system lag.
        record.setdefault("Posting_Date", date.today().isoformat())

        ordered_keys = (
            "Journal_Template_Name",
            "Journal_Batch_Name",
            "Posting_Date",
            "Entry_Type",
            "Document_No",
            "Item_No",
            "Variant_Code",
            "Location_Code",
            "Quantity",
        )
        ordered = {k: record[k] for k in ordered_keys if k in record}
        for k, v in record.items():
            if k not in ordered:
                ordered[k] = v
        ctx.record = ordered

        logger.info(
            f"[D365 inventory] {ctx.item_id}: Item_No={item_no} "
            f"Location_Code={location_code} Variant_Code={ordered.get('Variant_Code')} "
            f"current={current_qty} target={target_qty} delta={delta} "
            f"Entry_Type={ordered['Entry_Type']} Quantity={ordered['Quantity']}"
        )
        return HookResult.cont()

    def _fetch_bc_item_inventory(
        self, ctx: WriterContext, item_no: str,
    ) -> Optional[float]:
        """GET BC's current `inventory` (total) for an item, by Item No.
        """
        company_id = (ctx.auth_context or {}).get("companyId") \
            or (ctx.auth_context or {}).get("company_id")
        if not company_id:
            logger.warning(
                f"[D365 inventory] {ctx.item_id}: auth_context has no companyId; "
                f"cannot construct v2.0 URL to read current inventory."
            )
            return None

        v2_base = re.sub(
            r"/ODataV4/Company\('[^']*'\)",
            f"/api/v2.0/companies({company_id})",
            ctx.base_url or "",
        )
        if "/api/v2.0/" not in v2_base:
            logger.warning(
                f"[D365 inventory] {ctx.item_id}: could not derive v2.0 URL from "
                f"base_url={ctx.base_url!r}"
            )
            return None

        safe_item_no = item_no.replace("'", "''")
        url = f"{v2_base}/items"
        params = {"$filter": f"number eq '{safe_item_no}'", "$select": "id,inventory"}
        session = ctx.session or requests
        try:
            resp = session.get(url, headers=ctx.headers, params=params, timeout=30)
            log.info("D365 inventory lookup response", extra={"item_id": ctx.item_id, "status_code": resp.status_code})
        except Exception as e:
            logger.warning(f"[D365 inventory] {ctx.item_id}: GET {url} raised {e}")
            return None
        if resp.status_code >= 400:
            logger.warning(
                f"[D365 inventory] {ctx.item_id}: GET items?number={item_no} -> "
                f"{resp.status_code}: {resp.text[:300]}"
            )
            return None
        try:
            body = resp.json()
        except Exception:
            return None
        items = body.get("value") if isinstance(body, dict) else None
        if not isinstance(items, list) or not items:
            logger.info(
                f"[D365 inventory] {ctx.item_id}: no BC item with "
                f"number={item_no} yet — treating current_qty as 0"
            )
            return 0.0
        inventory = items[0].get("inventory")
        if inventory is None:
            return 0.0
        try:
            return float(inventory)
        except (TypeError, ValueError):
            return None

    def _inventory_line_already_exists(
        self, ctx: WriterContext, document_no: str,
    ) -> bool:
        """Return True if a journal line with this Document_No is already in
        the target template/batch. Used to make inventory POSTs idempotent in
        the presence of urllib3 retries.

        On any failure (network, parse, BC error) returns False — we'd rather
        risk a rare duplicate than skip a legitimate adjustment because the
        pre-check itself flaked.
        """
        endpoint = (ctx.entity_cfg or {}).get("endpoint", "").lstrip("/")
        if not endpoint:
            return False
        # Pull template/batch from inject_defaults so the filter targets the
        # exact batch we're about to write to.
        defaults = (
            (ctx.entity_cfg or {}).get("post_processing", {}).get("inject_defaults")
            or (ctx.entity_cfg or {})
                .get("writer", {}).get("field_mappings", {})
                .get(ctx.entity, {})
                .get("post_processing", {}).get("inject_defaults", {})
            or {}
        )
        template_name = defaults.get("Journal_Template_Name")
        batch_name = defaults.get("Journal_Batch_Name")
        if not (template_name and batch_name):
            return False

        safe_doc = document_no.replace("'", "''")
        safe_tpl = str(template_name).replace("'", "''")
        safe_bat = str(batch_name).replace("'", "''")
        url = f"{ctx.base_url}/{endpoint}"
        params = {
            "$filter": (
                f"Document_No eq '{safe_doc}' "
                f"and Journal_Template_Name eq '{safe_tpl}' "
                f"and Journal_Batch_Name eq '{safe_bat}'"
            ),
            "$select": "Line_No",
            "$top": 1,
        }
        session = ctx.session or requests
        try:
            resp = session.get(url, headers=ctx.headers, params=params, timeout=30)
        except Exception as e:
            logger.warning(
                f"[D365 inventory] {ctx.item_id}: pre-check GET {url} raised {e}; "
                f"proceeding without dedup"
            )
            return False
        if resp.status_code >= 400:
            logger.warning(
                f"[D365 inventory] {ctx.item_id}: pre-check GET -> "
                f"{resp.status_code}: {resp.text[:200]}; proceeding without dedup"
            )
            return False
        try:
            body = resp.json()
        except Exception:
            return False
        rows = body.get("value") if isinstance(body, dict) else None
        return isinstance(rows, list) and len(rows) > 0

    async def _post_inventory_journal_line(
        self, ctx: WriterContext, response_json: Dict[str, Any],
    ) -> None:
        """Fire the custom unbound codeunit action to post the staged batch.

        Soft-fails: a created-but-unposted line is recoverable (the line stays
        in the journal and can be posted manually in BC, or by a retry of the
        same flow once the upstream issue is fixed). Hard-failing here would
        mark the workflow entity FAILED even though staging succeeded.
        """
        entity_cfg = ctx.entity_cfg or {}
        post_action = (
            entity_cfg.get("post_action")
            or entity_cfg.get("writer", {})
                .get("rest", {}).get("entities", {})
                .get(ctx.entity, {})
                .get("post_action")
            or {}
        )
        if post_action.get("type") != "odata_unbound_action":
            # Absent / wrong-shape config means "stage only; don't post".
            # That's the safe default for tenants that haven't installed the
            # AL extension yet.
            logger.info(
                f"[D365 inventory] {ctx.item_id}: no unbound post_action "
                f"configured, line left unposted in BC"
            )
            return

        service_name = post_action.get("service_name")
        procedure_name = post_action.get("procedure_name")
        if not (service_name and procedure_name):
            logger.warning(
                f"[D365 inventory] {ctx.item_id}: post_action missing "
                f"service_name/procedure_name; line left unposted"
            )
            return

        # Build the unbound action URL by replacing the company segment of
        # base_url with the action import. base_url shape:
        #   https://.../<env>/ODataV4/Company('My Company')
        # Target shape:
        #   https://.../<env>/ODataV4/<Service>_<Procedure>?company=My%20Company
        m = re.match(r"^(?P<root>.*?/ODataV4)/Company\('(?P<company>[^']+)'\)$",
                     ctx.base_url or "")
        if not m:
            logger.warning(
                f"[D365 inventory] {ctx.item_id}: could not derive unbound "
                f"action URL from base_url={ctx.base_url!r}; line left unposted"
            )
            return
        odata_root = m.group("root")
        company = m.group("company")
        # Use quote() (not requests' params=) to force %20 for spaces; BC's
        # ODataV4 router treats `+` as a literal `+`, not as a space.
        action_url = (
            f"{odata_root}/{service_name}_{procedure_name}"
            f"?company={quote(company, safe='')}"
        )

        # Pull template/batch names from inject_defaults (same source the
        # staging POST used) and translate to the codeunit's lowerCamelCase
        # parameter names — BC always lowerCamelCases AL parameter names in
        # ODataV4 metadata; case mismatches return 404, not 400.
        defaults = (
            entity_cfg.get("post_processing", {}).get("inject_defaults")
            or entity_cfg.get("writer", {})
                .get("field_mappings", {}).get(ctx.entity, {})
                .get("post_processing", {}).get("inject_defaults")
            or {}
        )
        body = {
            "journalTemplateName": defaults.get("Journal_Template_Name"),
            "journalBatchName": defaults.get("Journal_Batch_Name"),
        }
        if not (body["journalTemplateName"] and body["journalBatchName"]):
            logger.warning(
                f"[D365 inventory] {ctx.item_id}: missing "
                f"Journal_Template_Name / Journal_Batch_Name in inject_defaults; "
                f"line left unposted"
            )
            return

        session = ctx.session or requests
        try:
            resp = session.post(
                action_url,
                headers=ctx.headers,
                json=body,
                timeout=30,
            )
            if resp.status_code >= 400:
                logger.warning(
                    f"[D365 inventory] {ctx.item_id}: post action "
                    f"{action_url} -> {resp.status_code}: {resp.text[:300]}"
                )
            else:
                # 204 here doesn't strictly prove the line was consumed (the
                # codeunit silently no-ops on an empty batch), but the staging
                # POST that immediately preceded this call put a line into
                # the batch, so 204 + idempotency guard on the next retry is
                # the round-trip success signal.
                logger.info(
                    f"[D365 inventory] {ctx.item_id}: posted batch "
                    f"{body['journalTemplateName']}/{body['journalBatchName']} "
                    f"(status {resp.status_code})"
                )
        except Exception as e:
            logger.warning(
                f"[D365 inventory] {ctx.item_id}: exception during post action — {e}"
            )

    async def _push_picture(self, ctx: WriterContext, dest_id: str) -> None:
        """Upload the product's primary image to BC's picture sub-resource.

        Reads `post_create_subresources` from the WriterConfig and looks for an
        entry of type=picture. Resolves the image URL from ctx.metadata first
        (where pre_process moved underscore-prefixed transformer outputs), then
        ctx.record as fallback. Fetches the bytes, then PATCHes them to
        /items({id})/picture/pictureContent with the Content-Type from the
        source response.

        Soft-fails on every error path so a broken picture upload never marks
        the parent product as FAILED — the product itself was already created
        successfully when this runs.
        """
        sub_resources = (
            (ctx.entity_cfg or {}).get("post_create_subresources")
            or (ctx.entity_cfg or {}).get("writer", {})
                .get("rest", {}).get("entities", {})
                .get(ctx.entity, {})
                .get("post_create_subresources", [])
        )
        if not isinstance(sub_resources, list):
            return

        pic_cfg = next(
            (s for s in sub_resources
             if isinstance(s, dict) and s.get("type") == "picture"),
            None,
        )
        if not pic_cfg:
            return

        source_path = pic_cfg.get("source_field", "media[0].url")
        image_url = self._dig(ctx.metadata, source_path) or self._dig(ctx.record, source_path)
        if not image_url:
            logger.info(
                f"[D365 picture] {ctx.item_id}: no image URL at '{source_path}', skipping"
            )
            return

        try:
            img_resp = requests.get(image_url, timeout=30)
            if img_resp.status_code != 200:
                logger.warning(
                    f"[D365 picture] {ctx.item_id}: source fetch {image_url} -> "
                    f"{img_resp.status_code}, skipping"
                )
                return
            content_type = (
                img_resp.headers.get("Content-Type", "image/png").split(";")[0].strip()
            )
            image_bytes = img_resp.content

            url = f"{ctx.base_url}/items({dest_id})/picture/pictureContent"
            headers = {**ctx.headers, "Content-Type": content_type, "If-Match": "*"}
            session = ctx.session or requests
            resp = session.patch(url, data=image_bytes, headers=headers, timeout=60)

            if resp.status_code >= 400:
                logger.warning(
                    f"[D365 picture] {ctx.item_id} -> {dest_id} PATCH failed "
                    f"{resp.status_code}: {resp.text[:300]}"
                )
            else:
                logger.info(
                    f"[D365 picture] {ctx.item_id} -> {dest_id} uploaded "
                    f"({len(image_bytes)} bytes, {content_type}, status {resp.status_code})"
                )
        except Exception as e:
            logger.warning(f"[D365 picture] {ctx.item_id}: exception during upload — {e}")

    @staticmethod
    def _dig(data: Any, dot_path: str) -> Any:
        """Dotted-path read with optional [n] indexing. Returns None on miss.

        Supports: "a.b.c", "media[0].url", "custom.images[2].src".
        """
        if not dot_path or data is None:
            return None
        current = data
        tokens = re.split(r"\.(?![^\[]*\])", dot_path)
        for token in tokens:
            if current is None:
                return None
            match = re.match(r"(\w+)\[(\d+)\]", token)
            if match:
                key, idx = match.group(1), int(match.group(2))
                if isinstance(current, dict):
                    current = current.get(key, [])
                if not isinstance(current, list) or len(current) <= idx:
                    return None
                current = current[idx]
            else:
                if not isinstance(current, dict):
                    return None
                current = current.get(token)
        return current

    def _lookup_id_map(self, ctx: WriterContext, entity: str, source_id: str) -> str | None:
        """Resolve destination GUID for a source id via id_map, with per-push caching.

        Cached on ctx.metadata so repeated lookups in one push (e.g. multiple
        order lines pointing at the same product) only hit Mongo once.
        """
        if not source_id:
            return None
        cache_all: Dict[str, Dict[str, str]] = ctx.metadata.setdefault("_id_map_cache", {})
        cache = cache_all.setdefault(entity, {})
        if source_id in cache:
            return cache[source_id]

        guid = MongoRepository().get_id_map(
            db_name=ctx.db_name,
            entity_name=entity,
            item_id=source_id,
            connector_name=ctx.connector_name,
            event_type=ctx.event_type,
        )
        cache[source_id] = guid
        return guid

    # Source order system whose ids are stored under custom.id_map.<key>.
    # TODO: hardcoded to "scayle" for now — replace with the real source
    # connector name (e.g. ctx.webhook_source) once it's reliably populated
    # on inbound orders.
    _SOURCE_CONNECTOR_KEY = "scayle"

    @staticmethod
    def _d365_id_from_external_identifiers(ekyam_standard: Dict[str, Any]) -> Optional[str]:
        """Return the D365 canonical id (GUID) from ekyam_standard.external_identifiers.

        Products/variants store the D365 Item/variant id under
        external_identifiers[].identifier where source_system ==
        "d365_business_central" — not in ekyam_standard.product_id/variant_id.
        """
        for ext in (ekyam_standard or {}).get("external_identifiers") or []:
            if isinstance(ext, dict) and ext.get("source_system") == "d365_business_central":
                ident = ext.get("identifier")
                return str(ident) if ident else None
        return None

    def _reverse_lookup_d365_product_id(
        self, ctx: WriterContext, source_product_id: Any
    ) -> str | None:
        """Reverse-lookup: source-system product id → D365 canonical product id.

        Used when an order arrives from a system (e.g. Scayle) whose products
        were *written* there by us from D365. The ekyam product doc carries
        `ekyam_standard.product_id` = D365 source id and
        `custom.id_map.<source_connector>` = the destination id stored when
        we pushed the product. We walk that backwards: look up the product
        doc by `custom.id_map.<source_connector> == source_id` and read back
        `ekyam_standard.product_id`.

        The BC reader stores the D365 `Item.id` (GUID) into
        `ekyam_standard.product_id`, so this returns the GUID — which we
        send as `itemId` on the salesOrderLine payload. The raw value is
        returned (no uppercasing — Item.No. normalization doesn't apply
        to GUIDs).

        Cached on ctx.metadata so multiple lines pointing at the same product
        only hit Mongo once.
        """
        if not source_product_id:
            return None

        source_connector = self._SOURCE_CONNECTOR_KEY

        cache: Dict[Any, Optional[str]] = ctx.metadata.setdefault(
            "_reverse_d365_product_id_cache", {}
        )
        if source_product_id in cache:
            return cache[source_product_id]

        candidates: List[Any] = [source_product_id]
        if isinstance(source_product_id, str) and source_product_id.isdigit():
            candidates.append(int(source_product_id))
        elif isinstance(source_product_id, (int, float)):
            candidates.append(str(int(source_product_id)))

        db = MongoRepository().mongo_connect(db_name=ctx.db_name)
        try:
            product_doc = db["products"].find_one(
                {f"custom.id_map.{source_connector}": {"$in": candidates}},
                {"ekyam_standard.external_identifiers": 1},
                collation={"locale": "en", "strength": 2},
            )
        except Exception as e:
            logger.error(
                f"[D365 order lines] reverse-lookup failed for "
                f"custom.id_map.{source_connector}={source_product_id}: {e}"
            )
            cache[source_product_id] = None
            return None

        # The D365 canonical id (GUID) lives in external_identifiers, not product_id.
        ekyam_standard = (product_doc or {}).get("ekyam_standard") or {}
        result = self._d365_id_from_external_identifiers(ekyam_standard)
        cache[source_product_id] = result
        if result:
            logger.info(
                f"[D365 order lines] reverse-lookup {source_connector}:{source_product_id} "
                f"-> D365 product_id={result}"
            )
        return result

    def _reverse_lookup_variant_id(
        self, ctx: WriterContext, source_variant_id: Any
    ) -> str | None:
        """Reverse-lookup: source-system variant id → D365 canonical variant id.

        Symmetric to _reverse_lookup_d365_product_id but on the variants
        collection. Returns ekyam_standard.variant_id as-is.
        Cached per push on ctx.metadata.
        """
        if not source_variant_id:
            return None

        source_connector = self._SOURCE_CONNECTOR_KEY

        cache: Dict[Any, Optional[str]] = ctx.metadata.setdefault(
            "_reverse_variant_id_cache", {}
        )
        if source_variant_id in cache:
            return cache[source_variant_id]

        candidates: List[Any] = [source_variant_id]
        if isinstance(source_variant_id, str) and source_variant_id.isdigit():
            candidates.append(int(source_variant_id))
        elif isinstance(source_variant_id, (int, float)):
            candidates.append(str(int(source_variant_id)))

        db = MongoRepository().mongo_connect(db_name=ctx.db_name)
        try:
            variant_doc = db["variants"].find_one(
                {f"custom.id_map.{source_connector}": {"$in": candidates}},
                {"ekyam_standard.external_identifiers": 1},
                collation={"locale": "en", "strength": 2},
            )
        except Exception as e:
            logger.error(
                f"[D365 order lines] variant reverse-lookup failed for "
                f"custom.id_map.{source_connector}={source_variant_id}: {e}"
            )
            cache[source_variant_id] = None
            return None

        # The D365 canonical id (GUID) lives in external_identifiers, not variant_id.
        ekyam_standard = (variant_doc or {}).get("ekyam_standard") or {}
        result = self._d365_id_from_external_identifiers(ekyam_standard)
        cache[source_variant_id] = result
        if result:
            logger.info(
                f"[D365 order lines] reverse-lookup variant {source_connector}:"
                f"{source_variant_id} -> D365 variant_id={result}"
            )
        return result

    def _rewrite_order_item_ids(
        self,
        ctx: WriterContext,
        rewrites: Dict[int, Dict[str, Any]],
    ) -> None:
        """Replace source-system product/variant ids on the stored order doc
        with the resolved D365 ids, per line index.

        Only writes fields that resolved cleanly — a missing variant won't
        wipe out the existing one. This mirrors zoho_hooks's same-name behavior
        for the Shopify → Zoho path.
        """
        if not rewrites or not ctx.item_id:
            return

        possible_order_ids: List[Any] = [ctx.item_id]
        if isinstance(ctx.item_id, str) and ctx.item_id.isdigit():
            possible_order_ids.append(int(ctx.item_id))
        elif isinstance(ctx.item_id, (int, float)):
            possible_order_ids.append(str(int(ctx.item_id)))

        update_fields: Dict[str, Any] = {}
        for i, ids in rewrites.items():
            if ids.get("product_id"):
                update_fields[f"ekyam_standard.order_items.{i}.product_id"] = ids["product_id"]
            if ids.get("variant_id"):
                update_fields[f"ekyam_standard.order_items.{i}.variant_id"] = ids["variant_id"]

        if not update_fields:
            return

        try:
            db = MongoRepository().mongo_connect(db_name=ctx.db_name)
            result = db["orders"].update_one(
                {"ekyam_standard.order_id": {"$in": possible_order_ids}},
                {"$set": update_fields},
            )
            logger.info(
                f"[D365 order lines] rewrote order_items ids on stored order "
                f"{ctx.item_id}: {len(update_fields)} field(s), "
                f"matched={result.matched_count} modified={result.modified_count}"
            )
        except Exception as e:
            logger.error(
                f"[D365 order lines] failed to rewrite order_items ids on "
                f"order {ctx.item_id}: {e}"
            )
