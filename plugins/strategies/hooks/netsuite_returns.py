"""
NetSuite returns orchestration.

    cashsale/{id}/!transform/returnauthorization
        → PATCH /returnauthorization/{id}  (close lines not being returned)
        → /returnauthorization/{id}/!transform/itemreceipt   (if any restock_type=return)
        → /returnauthorization/{id}/!transform/creditmemo
        → /customerrefund                                    (if total_refund_amount > 0)

Called from NetsuiteHooks.pre_process via entity-dispatch. Returns
HookResult.skip(...) to short-circuit the rest of the writer pipeline; the
strategy then drives the workflow status update from the result.status field.

Expected post-mapping record shape (produced by ConvertToDestinationStandard
from the WriterConfig field_mappings):

    {
      "source_transaction": {"id": "<NS cashsale internalId>"},
      "customer": {"id": "<NS entity internalId>"},
      "location": {"id": "<NS location internalId>"},
      "memo": "<optional>",
      "total_refund_amount": <float>,
      "items": [
        {"sku": "<NS itemid>", "quantity": <int>, "restock_type": "return"|"cancel"|"no_restock"},
        ...
      ]
    }
"""

from __future__ import annotations

import logging
from typing import Any, Dict, List, Optional, Tuple

from plugins.strategies.context import HookResult, WriterContext

logger = logging.getLogger(__name__)


_SOURCE_TXN_PATH = "cashsale"  # source transaction type for !transform/returnauthorization

# Physical product item types — the only line types `_adjust_rma_lines` will
# close when a Cash Sale line isn't part of the return payload.
_PHYSICAL_LINE_ITEM_TYPES: frozenset[str] = frozenset(
    {"InvtPart", "Assembly", "Kit", "NonInvtPart"}
)


async def orchestrate_return(ctx: WriterContext) -> HookResult:
    """Run the multi-step NetSuite returns flow and short-circuit the pipeline."""
    oauth = ctx.metadata.get("oauth1")
    session = ctx.session
    if oauth is None or session is None or not ctx.base_url:
        return HookResult.skip(_error("returns: missing oauth1/session/base_url on context"))

    rec = ctx.record or {}
    # source_transaction.id is the Ekyam/source order_id used as the LOOKUP KEY
    # (matches the value stored on the NS Cash Sale's custbody_celigo_etail_order_id
    # custom field) — it is NOT yet the NetSuite cashsale internalId.
    order_id_for_lookup = _path(rec, "source_transaction.id")
    items = rec.get("items") or []
    memo = rec.get("memo")
    total_refund = _to_float(rec.get("total_refund_amount"))

    if not order_id_for_lookup or not items:
        return HookResult.skip(_error(
            "returns: payload missing source_transaction.id (Ekyam order_id) or items",
            details={"order_id": order_id_for_lookup, "items_count": len(items)},
        ))

    timeout = _timeout(ctx)

    # 0. Resolve NS Cash Sale by Ekyam order_id via Celigo custom field.
    #    Replicates returns/api/netsuite/operations/createReturn.py
    #    find_cash_sale_by_shopify_order_id (lines 275-313).
    try:
        cash_sale = _find_cash_sale_by_order_id(
            session, oauth, ctx.base_url, order_id_for_lookup, ctx.headers, timeout,
        )
    except Exception as exc:
        logger.exception("[netsuite_returns] cash sale lookup failed")
        return HookResult.skip(_error(
            f"cash_sale_lookup: {exc}", step="cash_sale_lookup",
        ))
    if cash_sale is None:
        return HookResult.skip(_error(
            f"returns: no Cash Sale found for order_id={order_id_for_lookup} "
            f"(custbody_celigo_etail_order_id mismatch)",
            step="cash_sale_lookup",
        ))

    source_id = cash_sale["id"]
    # Customer + location are sourced from the matched Cash Sale (authoritative,
    # same as legacy). Payload-supplied/injected location.id only kicks in if
    # the Cash Sale has no location set.
    customer_id = cash_sale.get("entity") or _path(rec, "customer.id")
    location_id = cash_sale.get("location") or _path(rec, "location.id")
    logger.info(
        f"[netsuite_returns] resolved order_id={order_id_for_lookup} → "
        f"cashsale id={source_id} tranid={cash_sale.get('tranid')} "
        f"entity={customer_id} location={location_id}"
    )

    # 1. Resolve SKU → NetSuite item internal id (one SuiteQL per SKU).
    try:
        items_with_ids = _resolve_item_ids(session, oauth, ctx.base_url, items, timeout)
    except Exception as exc:
        logger.exception("[netsuite_returns] resolve_item_ids failed")
        return HookResult.skip(_error(f"resolve_items: {exc}", step="resolve_items"))

    # 2. Create RMA via Cash Sale !transform.
    rma_url = (
        f"{ctx.base_url}/services/rest/record/v1/{_SOURCE_TXN_PATH}/"
        f"{source_id}/!transform/returnauthorization"
    )
    rma_payload: Dict[str, Any] = {}
    if location_id:
        rma_payload["location"] = {"id": location_id}
    rma_resp = session.post(
        rma_url, json=rma_payload, headers=ctx.headers, auth=oauth, timeout=timeout
    )
    if rma_resp.status_code not in (200, 201, 204):
        return HookResult.skip(_error(
            f"rma: HTTP {rma_resp.status_code}",
            step="rma",
            details=_body(rma_resp)[:1000],
        ))
    rma_id = _id_from_location(rma_resp) or (_json(rma_resp) or {}).get("id")
    if not rma_id:
        return HookResult.skip(_error("rma: response missing id", step="rma"))
    rma_id = str(rma_id)
    logger.info(f"[netsuite_returns] RMA created id={rma_id}")

    # 3. Adjust RMA lines: close any line whose SKU isn't being returned;
    #    fix quantity for partial returns.
    try:
        _adjust_rma_lines(session, oauth, ctx.base_url, rma_id, items_with_ids, ctx.headers, timeout)
    except Exception as exc:
        logger.warning(f"[netsuite_returns] adjust_rma_lines failed (continuing): {exc}")

    # 4. ItemReceipt — only if at least one item has restock_type == "return".
    item_receipt_id: Optional[str] = None
    restock_items = [i for i in items_with_ids if i.get("restock_type") == "return"]
    if restock_items:
        try:
            item_receipt_id = _create_item_receipt(
                session, oauth, ctx.base_url, rma_id, restock_items,
                location_id, memo, ctx.headers, timeout,
            )
        except Exception as exc:
            # Non-fatal: legacy treats IR failures as warnings (CM/CR can still post).
            logger.warning(f"[netsuite_returns] item_receipt failed (continuing): {exc}")

    # 5. CreditMemo.
    cm_url = (
        f"{ctx.base_url}/services/rest/record/v1/returnauthorization/"
        f"{rma_id}/!transform/creditmemo"
    )
    cm_resp = session.post(
        cm_url, json={}, headers=ctx.headers, auth=oauth, timeout=timeout
    )
    if cm_resp.status_code not in (200, 201, 204):
        return HookResult.skip(_error(
            f"credit_memo: HTTP {cm_resp.status_code}",
            step="credit_memo",
            details=_body(cm_resp)[:1000],
            partial={"rma_id": rma_id, "item_receipt_id": item_receipt_id},
        ))
    credit_memo_id = _id_from_location(cm_resp) or (_json(cm_resp) or {}).get("id")
    credit_memo_id = str(credit_memo_id) if credit_memo_id else None
    logger.info(f"[netsuite_returns] CreditMemo created id={credit_memo_id}")

    # 6. CustomerRefund — only if money goes back AND we have a customer + CM id.
    customer_refund_id: Optional[str] = None
    if total_refund > 0 and customer_id and credit_memo_id:
        try:
            customer_refund_id = _create_customer_refund(
                session, oauth, ctx.base_url, credit_memo_id, customer_id,
                total_refund, ctx.headers, timeout,
            )
        except Exception as exc:
            # Non-fatal: CreditMemo is committed in NetSuite regardless.
            logger.warning(f"[netsuite_returns] customer_refund failed (continuing): {exc}")

    external_refs: List[Dict[str, str]] = [
        {"record_type": "returnauthorization", "id": rma_id},
    ]
    if item_receipt_id:
        external_refs.append({"record_type": "itemreceipt", "id": str(item_receipt_id)})
    if credit_memo_id:
        external_refs.append({"record_type": "creditmemo", "id": credit_memo_id})
    if customer_refund_id:
        external_refs.append({"record_type": "customerrefund", "id": customer_refund_id})

    # status: "success" → workflow_run_entities COMPLETED (per rest_strategy._update_workflow_from_result)
    return HookResult.skip({
        "status": "success",
        "code": 200,
        "entity_id": ctx.item_id,
        "data": {
            "rma_id": rma_id,
            "item_receipt_id": item_receipt_id,
            "credit_memo_id": credit_memo_id,
            "customer_refund_id": customer_refund_id,
            "external_references": external_refs,
        },
    })


# ──────────────────────────────────────────────────
# Internal helpers
# ──────────────────────────────────────────────────


def _find_cash_sale_by_order_id(
    session, oauth, base_url: str, order_id: str,
    headers: Dict[str, str], timeout: int,
) -> Optional[Dict[str, Any]]:
    """Find NetSuite Cash Sale by source order_id via Celigo custom field.

      1. SuiteQL on `transaction` filtered by recordtype='cashsale' and
         the Celigo middleware's custom field that stores the source order_id.
      2. REST fetch on /cashsale/{id}?fields=location,entity for the
         authoritative location + customer internalIds (SuiteQL's
         `transaction.location` is unreliable on this account; `entity` is
         a reserved keyword).

    Returns {"id", "tranid", "location", "entity"} or None.
    """
    suiteql_url = f"{base_url}/services/rest/query/v1/suiteql"
    sql_headers = {"Content-Type": "application/json", "Prefer": "transient"}
    sid = (order_id or "").replace("'", "''")
    query = (
        "SELECT id, tranid, BUILTIN.DF(status) AS status_text, trandate "
        "FROM transaction "
        "WHERE recordtype = 'cashsale' "
        f"AND custbody_celigo_etail_order_id = '{sid}'"
    )
    resp = session.post(
        suiteql_url, json={"q": query}, headers=sql_headers,
        auth=oauth, timeout=timeout,
    )
    if resp.status_code != 200:
        raise RuntimeError(
            f"SuiteQL cash sale lookup failed (HTTP {resp.status_code}): "
            f"{resp.text[:300]}"
        )
    rows = (_json(resp) or {}).get("items") or []
    if not rows:
        return None

    row = rows[0]
    cs_id = str(row["id"])

    # REST fetch — authoritative for location + entity.
    rest_url = (
        f"{base_url}/services/rest/record/v1/cashsale/{cs_id}"
        "?fields=location,entity"
    )
    location: Optional[str] = None
    entity: Optional[str] = None
    try:
        fields_resp = session.get(
            rest_url, headers=headers, auth=oauth, timeout=timeout,
        )
        if fields_resp.status_code == 200:
            data = _json(fields_resp) or {}
            loc = data.get("location")
            if isinstance(loc, dict) and loc.get("id"):
                location = str(loc["id"])
            ent = data.get("entity")
            if isinstance(ent, dict) and ent.get("id"):
                entity = str(ent["id"])
        else:
            logger.warning(
                f"[netsuite_returns] REST fields fetch for cashsale {cs_id} "
                f"failed ({fields_resp.status_code})"
            )
    except Exception as exc:
        logger.warning(
            f"[netsuite_returns] REST fields fetch raised for cashsale {cs_id}: {exc}"
        )

    return {
        "id": cs_id,
        "tranid": row.get("tranid"),
        "location": location,
        "entity": entity,
    }


def _resolve_item_ids(
    session, oauth, base_url: str, items: List[Dict[str, Any]], timeout: int,
) -> List[Dict[str, Any]]:
    """Look up NetSuite item internal id by SKU via SuiteQL. Fail-fast on unresolved."""
    suiteql_url = f"{base_url}/services/rest/query/v1/suiteql"
    headers = {"Content-Type": "application/json", "Prefer": "transient"}

    resolved: List[Dict[str, Any]] = []
    for raw in items:
        sku = (raw.get("sku") or "").strip()
        if not sku:
            raise ValueError(f"item missing sku: {raw}")
        # SuiteQL string literal: escape single quotes.
        safe_sku = sku.replace("'", "''")
        q = f"SELECT id FROM item WHERE itemid = '{safe_sku}'"
        resp = session.post(
            suiteql_url, json={"q": q}, headers=headers, auth=oauth, timeout=timeout
        )
        if resp.status_code != 200:
            raise RuntimeError(
                f"SuiteQL lookup failed for sku={sku!r} (HTTP {resp.status_code}): {resp.text[:300]}"
            )
        rows = (_json(resp) or {}).get("items") or []
        if not rows:
            raise ValueError(f"no NetSuite item for sku={sku!r}")
        resolved.append({
            "item_id": str(rows[0].get("id")),
            "sku": sku,
            "quantity": int(_to_float(raw.get("quantity")) or 0),
            "restock_type": (raw.get("restock_type") or "no_restock"),
        })
    return resolved


def _adjust_rma_lines(
    session, oauth, base_url: str, rma_id: str,
    return_items: List[Dict[str, Any]],
    headers: Dict[str, str], timeout: int,
) -> None:
    """Reconcile RMA lines after !transform/returnauthorization.

    `!transform/returnauthorization` always copies every Cash Sale line. We
    must reconcile so the customer isn't credited for items they didn't
    return.
      - Physical inventory lines (InvtPart / Assembly / Kit / NonInvtPart)
        NOT in the return payload → close.
      - Physical inventory lines IN the payload with a different qty → patch
        quantity. (Never PATCH just `line` alone — clears qty/rate and breaks
        subsequent receipts.)
      - Every other line type (OthCharge, Discount, Service, Subtotal, Tax,
        Shipping, etc.) → leave alone. !transform copied them with their
        original amounts; they roll into the CreditMemo naturally so the
        customer gets refunded the full original-sale total. Manually
        closing them would (a) under-refund the customer and (b) force the
        RMA's terminal status to "Closed" instead of "Refunded".
    """
    get_url = (
        f"{base_url}/services/rest/record/v1/returnauthorization/{rma_id}"
        "?expandSubResources=true"
    )
    resp = session.get(get_url, headers=headers, auth=oauth, timeout=timeout)
    if resp.status_code != 200:
        logger.warning(f"[netsuite_returns] GET RMA {rma_id} failed ({resp.status_code}); skipping adjust")
        return

    rma_lines = []
    for row in (_json(resp) or {}).get("item", {}).get("items", []) or []:
        item_obj = row.get("item") or {}
        line_num = row.get("line")
        item_id = item_obj.get("id") if isinstance(item_obj, dict) else None
        if not item_id or line_num is None:
            continue
        # itemType comes through as either a dict {"id": "InvtPart", ...} or
        # a bare string on this REST shape; normalize to the .id form.
        it = row.get("itemType")
        if isinstance(it, dict):
            item_type = str(it.get("id") or it.get("refName") or "").strip()
        else:
            item_type = str(it or "").strip()
        rma_lines.append({
            "line": line_num,
            "item_id": str(item_id),
            "item_type": item_type,
            "quantity": _to_float(row.get("quantity")),
        })

    return_by_item = {ri["item_id"]: ri for ri in return_items}
    patches: List[Dict[str, Any]] = []
    skipped_non_physical = 0
    for rl in rma_lines:
        is_physical = rl["item_type"] in _PHYSICAL_LINE_ITEM_TYPES
        ri = return_by_item.get(rl["item_id"])
        if ri is None:
            # Not in the return payload. Close only physical inventory lines;
            # leave OthCharge / Discount / Service / etc. untouched so they
            # flow into the CreditMemo with original amounts.
            if is_physical:
                patches.append({"line": rl["line"], "isClosed": True})
            else:
                skipped_non_physical += 1
            continue
        # Line is being returned — patch qty only if it differs.
        if int(ri["quantity"]) != int(rl["quantity"]):
            patches.append({"line": rl["line"], "quantity": ri["quantity"]})

    if not patches:
        logger.info(
            f"[netsuite_returns] RMA {rma_id} lines already match "
            f"(non-physical lines left open: {skipped_non_physical}) — no PATCH"
        )
        return

    patch_url = f"{base_url}/services/rest/record/v1/returnauthorization/{rma_id}"
    pr = session.patch(
        patch_url, json={"item": {"items": patches}},
        headers=headers, auth=oauth, timeout=timeout,
    )
    if pr.status_code in (200, 204):
        closed = sum(1 for p in patches if p.get("isClosed"))
        qty = sum(1 for p in patches if "quantity" in p)
        logger.info(
            f"[netsuite_returns] RMA {rma_id} adjusted: {qty} qty, {closed} closed, "
            f"{skipped_non_physical} non-physical left open"
        )
    else:
        logger.warning(
            f"[netsuite_returns] RMA {rma_id} PATCH failed "
            f"({pr.status_code}): {pr.text[:300]}"
        )


def _create_item_receipt(
    session, oauth, base_url: str, rma_id: str,
    restock_items: List[Dict[str, Any]],
    location_id: Optional[str], memo: Optional[str],
    headers: Dict[str, str], timeout: int,
) -> Optional[str]:
    """Transform RMA → ItemReceipt for items being physically restocked.

    ItemReceipt has a static sublist: lines cannot be added, only referenced
    by `orderLine` (the RMA line number) with `itemreceive: true`.
    """
    # Map RMA item_id → RMA line number for orderLine references.
    get_url = (
        f"{base_url}/services/rest/record/v1/returnauthorization/{rma_id}"
        "?expandSubResources=true"
    )
    rma_resp = session.get(get_url, headers=headers, auth=oauth, timeout=timeout)
    if rma_resp.status_code != 200:
        raise RuntimeError(f"GET RMA {rma_id} failed ({rma_resp.status_code})")

    line_by_item: Dict[str, int] = {}
    for row in (_json(rma_resp) or {}).get("item", {}).get("items", []) or []:
        item_obj = row.get("item") or {}
        iid = item_obj.get("id") if isinstance(item_obj, dict) else None
        ln = row.get("line")
        if iid and ln is not None:
            line_by_item[str(iid)] = ln

    item_lines: List[Dict[str, Any]] = []
    for ri in restock_items:
        order_line = line_by_item.get(ri["item_id"])
        if order_line is None:
            logger.warning(
                f"[netsuite_returns] no RMA line for item {ri['item_id']} — skipping receipt line"
            )
            continue
        ln: Dict[str, Any] = {"orderLine": order_line, "itemreceive": True}
        if location_id:
            ln["location"] = {"id": location_id}
        item_lines.append(ln)

    if not item_lines:
        logger.info(f"[netsuite_returns] RMA {rma_id} no restock lines resolved — skipping ItemReceipt")
        return None

    payload: Dict[str, Any] = {"memo": memo or "Customer return received"}
    if location_id:
        payload["location"] = {"id": location_id}
    payload["item"] = {"items": item_lines}

    ir_url = (
        f"{base_url}/services/rest/record/v1/returnauthorization/"
        f"{rma_id}/!transform/itemreceipt"
    )
    resp = session.post(
        ir_url, json=payload, headers=headers, auth=oauth, timeout=timeout
    )
    if resp.status_code not in (200, 201, 204):
        raise RuntimeError(
            f"ItemReceipt POST failed (HTTP {resp.status_code}): {resp.text[:300]}"
        )
    ir_id = _id_from_location(resp) or (_json(resp) or {}).get("id")
    logger.info(f"[netsuite_returns] ItemReceipt created id={ir_id}")
    return str(ir_id) if ir_id else None


def _create_customer_refund(
    session, oauth, base_url: str, credit_memo_id: str, customer_id: str,
    amount: float, headers: Dict[str, str], timeout: int,
) -> Optional[str]:
    """Create a CustomerRefund applied to the CreditMemo."""
    url = f"{base_url}/services/rest/record/v1/customerrefund"
    payload = {
        "customer": {"id": customer_id},
        "apply": {"items": [{
            "doc": {"id": credit_memo_id},
            "apply": True,
            "amount": amount,
        }]},
    }
    resp = session.post(
        url, json=payload, headers=headers, auth=oauth, timeout=timeout
    )
    if resp.status_code not in (200, 201, 204):
        raise RuntimeError(
            f"CustomerRefund POST failed (HTTP {resp.status_code}): {resp.text[:300]}"
        )
    cr_id = _id_from_location(resp) or (_json(resp) or {}).get("id")
    logger.info(f"[netsuite_returns] CustomerRefund created id={cr_id}")
    return str(cr_id) if cr_id else None


# ──────────────────────────────────────────────────
# Small utilities
# ──────────────────────────────────────────────────


def _path(d: Dict[str, Any], dotted: str) -> Any:
    cur: Any = d
    for part in dotted.split("."):
        if not isinstance(cur, dict):
            return None
        cur = cur.get(part)
    return cur


def _to_float(v: Any) -> float:
    try:
        return float(v) if v not in (None, "") else 0.0
    except (TypeError, ValueError):
        return 0.0


def _id_from_location(response) -> Optional[str]:
    loc = response.headers.get("Location", "")
    if loc:
        return loc.rstrip("/").split("/")[-1]
    return None


def _json(response) -> Optional[Dict[str, Any]]:
    try:
        return response.json()
    except Exception:
        return None


def _body(response) -> str:
    try:
        return response.text or ""
    except Exception:
        return ""


def _timeout(ctx: WriterContext) -> int:
    cfg = ctx.entity_cfg or {}
    if "timeout" in cfg:
        try:
            return int(cfg["timeout"])
        except (TypeError, ValueError):
            pass
    nested = (
        cfg.get("writer", {})
        .get("rest", {})
        .get("entities", {})
        .get(ctx.entity, {})
    )
    try:
        return int(nested.get("timeout", 60))
    except (TypeError, ValueError):
        return 60


def _error(
    message: str,
    *,
    step: Optional[str] = None,
    details: Any = None,
    partial: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Build a HookResult.skip(...) payload that the strategy will map to FAILED."""
    out: Dict[str, Any] = {"status": "error", "code": 500, "message": message}
    data: Dict[str, Any] = {}
    if step:
        data["step"] = step
    if details is not None:
        data["details"] = details
    if partial:
        data["partial"] = partial
    if data:
        out["data"] = data
    return out
