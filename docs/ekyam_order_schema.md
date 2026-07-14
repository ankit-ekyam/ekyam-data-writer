# Ekyam Standard — Orders Schema

The `ekyam_standard` block on every stored order document in the `orders` collection must conform to this schema, regardless of source connector (Scayle, Shopify, Zoho, etc.).

**Rule:** Any field missing from the source must still be present as an empty placeholder (`""`, `{}`, `[]`, `false`, `0`) — never omitted — so downstream consumers can navigate the schema without existence checks.

**Connector-specific / source-native fields go under `custom`, never under `ekyam_standard`.**

## Field Reference

| Field | Type | Nested Fields | Enum / Constraints | Notes |
|---|---|---|---|---|
| `_id` | ObjectId | — | — | DB identity |
| `order_id` | String | — | Must be unique | Unique public identifier for the order |
| `order_number` | String | — | — | Human-readable order number |
| `customer` | Object | `id` (str, nullable), `name` (str), `email` (str), `phone` (str), `type` (str) | — | Denormalized snapshot of the buyer profile |
| `business_entity` | Object | `id` (str), `name` (str), `code` (str) | — | Denormalized object identifying the Organization/Tenant |
| `location` | Object | `id` (str), `name` (str) | — | [NEW] Denormalized source location (Store/Warehouse) |
| `sales_channel` | Object | `channel_id` (str), `name` (str), `type` (str), `status` (str) | type: `DTC`, `MARKETPLACE`, `POS`, `B2B`, `SOCIAL` | Source of the order |
| `order_type` | String | — | `STANDARD`, `PRE_ORDER`, `BACKORDER`, `GIFT`, `B2B`, `EXCHANGE`, `SUBSCRIPTION` | [TARIQ REQ] Categorization of order |
| `status` | String | — | `OPEN`, `COMPLETED`, `CANCELLED`, `ARCHIVED` | High-level lifecycle status |
| `payment_status` | String | — | `PAID`, `PENDING`, `PARTIALLY_PAID`, `FAILED`, `REFUNDED`, `PARTIALLY_REFUNDED`, `VOIDED` | [TARIQ REQ] Consolidated payment state |
| `fulfillment_status` | String | — | `UNFULFILLED`, `PARTIAL`, `SHIPPED`, `DELIVERED`, `PICKED_UP`, `RETURNED` | Consolidated shipping state |
| `is_guest` | Boolean | — | `true`, `false` | Flag for guest checkout |
| `is_refunded` | Boolean | — | `true`, `false` | [TARIQ REQ] Quick flag for refund analytics |
| `currency` | String | — | ISO codes: `USD`, `EUR`, `GBP`, `INR`, etc. | ISO Currency Code |
| `exchange_rate` | Float | — | Default: `1.0` | Rate to base tenant currency at time of purchase |
| `totals` | Object | `subtotal` (float), `shipping` (float), `tax` (float), `discounts` (float), `grand_total` (float), `total_cogs` (float) [NEW], `gross_margin` (float) [NEW], `balance_due` (float), `tax_breakdown` (array) [TEAM REQ] | tax_breakdown item: `{ "title": str, "rate": float, "amount": float }` | Financial summation & profitability |
| `order_items` | Array | `variant_id` (str), `product_id` (str), `sku` (str), `name_at_sale` (str), `quantity` (int), `price_per_unit` (float), `line_item_total` (float), `cost_per_unit` (float) [NEW], `line_item_cogs` (float) [NEW], `variations` (k:v obj), `physical_attributes` (obj) | — | List of purchased items |
| `payments` | Array | `payment_id` (str), `method` (str), `provider` (str), `amount` (float), `status` (str), `transaction_id` (str), `payment_date` (datetime) | status: `succeeded`, `failed`, `pending`; method: `credit_card`, `paypal`, `apple_pay`, `bnpl`, `cash`, `store_credit` | Payment transaction history |
| `shipments` | Array | `shipment_id` (str), `status` (str), `carrier` (str), `tracking_number` (str), `shipped_date` (datetime), `fulfillment_location` (obj), `items` (array subset), `shipping_address` (obj), `delivery_method` (str) | status: `shipped`, `delivered`, `out_for_delivery`, `ready_for_pickup` | Fulfillment groups & tracking |
| `shipping_address` | Object | `receiver_name` (str), `street` (str), `city` (str), `state` (str), `zip` (str), `country` (str), `phone` (str) | — | [NEW] Top-level snapshot of shipping info |
| `billing_address` | Object | `name` (str), `street` (str), `city` (str), `state` (str), `zip` (str), `country` (str) | — | [NEW] Snapshot of billing info |
| `applied_promotions` | Array | `promotion_id` (str), `code` (str), `name` (str), `type` (str), `amount` (float), `scope` (str) | type: `coupon`, `automatic`, `gift_card`; scope: `order`, `shipping`, `line_item` | Discounts applied |
| `device_metadata` | Object | `ip_address` (str), `user_agent` (str), `device_type` (str) | device_type: `mobile`, `desktop`, `tablet`, `iot`, `kiosk` | [TARIQ REQ] Source device info |
| `loyalty` | Object | `points_earned` (int), `points_redeemed` (int), `program_id` (str) | — | [TARIQ REQ] Loyalty transaction |
| `tags` | Array | — | Examples: `["VIP", "Fragile", "Fraud_Check"]` | Operational tags |
| `notes` | String | — | — | Unstructured text notes |
| `cancel_reason` | String | — | `customer_request`, `inventory_shortage`, `fraud`, `payment_declined`, `duplicate` | [TARIQ REQ] Reason for cancellation |
| `external_references` | Array | `source_system` (str), `identifier` (str) | — | Links to external systems |
| `created_at` | Date | — | — | System creation time (UTC) |
| `updated_at` | Date | — | — | Last update time (UTC) |
| `order_placed_at` | Date | — | — | Actual business time of purchase |
| `lifecycle_events` | Array | `status` (str), `changed_by` (str), `timestamp` (date), `reason` (str) | — | Audit log of status transitions |

## Gotchas

- **`[TARIQ REQ]` fields** — `order_type`, `payment_status`, `is_refunded`, `device_metadata`, `loyalty`, `cancel_reason` — always present, even as empty placeholders.
- **`[NEW]` fields** — `location`, `totals.total_cogs`, `totals.gross_margin`, `order_items[].cost_per_unit`, `order_items[].line_item_cogs`, `shipping_address`, `billing_address` — newer additions; many connectors won't populate these initially. Leave as `""` / `0` until enriched from a cost feed.
- **`totals.tax_breakdown`** is a `[TEAM REQ]` array — each item: `{ "title": "NY State", "rate": 0.04, "amount": 8.28 }`.
- **`shipments[].shipping_address`** is nested per shipment; `shipping_address` at the root is the top-level snapshot. They may differ for split shipments.
- **`payments`** stores the full transaction history — `payment_status` at root is the consolidated state derived from this array.
- **`exchange_rate`** defaults to `1.0` if the source does not provide it.
- **`status` enum translation** — source-specific values must be mapped to `OPEN`/`COMPLETED`/`CANCELLED`/`ARCHIVED` downstream. The resolver has no built-in translation.
- **Field order** in mapping docs should match this table — keeps diffs across connectors readable.
