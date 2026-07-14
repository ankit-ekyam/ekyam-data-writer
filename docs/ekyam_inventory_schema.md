# Ekyam Standard — Inventory Schema

The `ekyam_standard` block on every stored inventory document in the `inventory` collection must conform to this schema, regardless of source connector (Scayle, Shopify, Zoho, Netsuite, etc.).

**Rule:** Any field missing from the source must still be present as an empty placeholder (`""`, `{}`, `[]`) — never omitted — so downstream consumers can navigate the schema without existence checks.

**Connector-specific / source-native fields go under `custom`, never under `ekyam_standard`.**

## Field Reference

| Field | Type | Nested Fields | Notes |
|---|---|---|---|
| `_id` | ObjectId | — | DB identity; orchestrator sets this to `str(inventory_id)` for dedup |
| `inventory_id` | String | — | Unique identifier — typically the variant/SKU ID from the source system |
| `variant_id` | String | — | Links inventory → parent variant. For most sources same as `inventory_id` |
| `product_id` | String | — | Links inventory → parent product. Populated via `depends_on.inject_parent_fields` |
| `location_id` | String | — | Warehouse/location reference key from the source system |
| `location_name` | String | — | Human-readable name of the warehouse or fulfillment center |
| `location_type` | String | — | e.g. `"warehouse"`, `"store"`, `"3pl"` |
| `quantity` | Object | `total` (int), `sellable` (int), `reserved` (int) | Aggregate stock counts at this location |
| `reorder_point` | Integer | — | Stock level that triggers replenishment |
| `reorder_quantity` | Integer | — | Replenishment quantity per reorder cycle |
| `availability_status` | String | — | Pre-computed stock status: `"in_stock"`, `"low_stock"`, `"out_of_stock"` |
| `sellable_without_stock` | Boolean | — | Whether the item can be sold even when quantity is 0 (backorder flag) |
| `external_identifiers` | Array | `source_system` (str), `identifier` (str), `created_at_from_source` (str), `last_updated_from_source` (str), `updated_by_from_source` (str) | `source_system` must be a quoted literal in mapping: `"'scayle'"`, `"'shopify'"` |
| `created_at` | Datetime | — | |
| `updated_at` | Datetime | — | |
| `deleted` | Boolean | — | Default `false` literal |

## Gotchas

- **Field order** in the mapping doc should match this table — keeps diffs across connectors readable.
- **`product_id` injection** — populated by `depends_on.inject_parent_fields`. The source path resolves against the parent Mongo doc directly (not a flattened intermediate record).
- **Scayle has no dedicated `/stocks` endpoint** — inventory is fetched via `products/{product_id}/variants?with=stocks`. The inventory ReadConfig reuses the variants endpoint with a separate `entity_name: "inventory"` and maps `stocks[0].*` fields.
- **`stocks[0]` assumption** — Scayle returns an array of stock entries per variant. The current mapping takes only the first entry (`stocks[0]`). If a variant has stock at multiple warehouses, only the first is captured in `ekyam_standard`; the full array is preserved in `custom.all_stocks`.
- **`inventory_id` equals `variant_id`** for Scayle — both map to the variant's integer `id`. The Scayle API does not expose a separate inventory record ID.
- **Empty list placeholders (`[]`)** emit as `[{}]` in standardized output because `_handle_list` wraps the template in a one-element list. Cosmetic only.
- **Zoho inventory uses `$inc`** — Zoho sends quantity deltas (`quantity_adjusted`), not absolute stock levels. The consumer applies `$inc` on `aggregate_stock` rather than overwriting. Do not assume all connectors send absolute quantities.
