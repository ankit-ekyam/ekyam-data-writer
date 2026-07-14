# Ekyam Standard — Variants Schema

The `ekyam_standard` block on every stored variant document in the `variants` collection must conform to this schema, regardless of source connector (Scayle, Shopify, Zoho, Netsuite, etc.).

**Rule:** Any field missing from the source must still be present as an empty placeholder (`""`, `{}`, `[]`) — never omitted — so downstream consumers can navigate the schema without existence checks.

**Connector-specific / source-native fields go under `custom`, never under `ekyam_standard`.**

## Field Reference

| Field | Type | Nested Fields | Notes |
|---|---|---|---|
| `_id` | ObjectId | — | DB identity; orchestrator sets this to `str(variant_id)` for dedup |
| `variant_id` | String | — | Unique in source system |
| `product_id` | String | — | Links variant → parent product. Populated via `depends_on.inject_parent_fields` |
| `sku` | String | — | |
| `name` | String | — | |
| `list_price` | Object | `amount` (float), `currency` (str) | `amount` is float, not string |
| `variations` | Array | `color` (str), `material` (str) | Array of attribute objects |
| `physical_attributes` | Object | `weight` (int), `weight_unit` (str), `length` (int), `width` (float), `height` (float), `dimension_unit` (str) | |
| `inventory_summary` | Array | `location_id` (str), `location_name` (str), `location_type` (str), `total` (int), `sellable` (int), `reserved` (int) | Per-location stock |
| `sales_channels` | Array | `channel_id` (str), `channel_name` (str), `is_visible` (bool), `is_backorderable` (bool), `discountable` (bool), `min_order_quantity` (int), `max_order_quantity` (int), `shipping_class` (str), `fulfillment_type` (str) | |
| `external_identifiers` | Array | `source_system` (str), `identifier` (str), `created_at_from_source` (str), `last_updated_from_source` (str), `updated_by_from_source` (str) | `source_system` must be a quoted literal in mapping: `"'scayle'"`, `"'shopify'"` |
| `media` | Array | `type` (str), `url` (str), `alt_text` (str), `is_primary` (bool) | URLs must be HTTPS and publicly accessible |
| `variation_type` | String | — | e.g. `"color and material"` |
| `created_at` | Datetime | — | |
| `updated_at` | Datetime | — | |
| `status` | String | — | Enum: `active`, `inactive`, `pending`. Source values must be translated |
| `deleted` | Boolean | — | Default `false` literal |
| `barcode` | String | — | UPC/EAN/GTIN — used by POS, 3PLs, marketplaces. Scayle exposes as `ean` |
| `availability_status` | String | — | Pre-computed stock status for frontend/API/SEO. Drives checkout eligibility |
| `default_fulfillment_center_id` | String (UUID) | — | Links to Locations collection — default warehouse/store for fulfillment |
| `hazardous_material` | Boolean | — | Regulated items (batteries, chemicals, perishables). Affects shipping/customs/carrier rules |
| `reorder_point` | Integer | — | Stock level that triggers replenishment; ERP/auto-PO hook |
| `reorder_quantity` | Integer | — | Replenishment quantity; ERP/auto-PO hook |
| `lifecycle_stage` | String | — | Merchandising, markdown planning, clearance, supply chain |
| `search_keywords` | Array (String) | — | Extra descriptive tags beyond name/category — internal search & personalization |
| `compliance_info` | Array | (to be finalized) | Regional compliance: CE, FDA, child-safety certifications |

## Gotchas

- **Field order** in the mapping doc should match this table — keeps diffs across connectors readable.
- **`product_id` injection** — populated by `depends_on.inject_parent_fields`. The source path resolves against the parent Mongo doc directly (not a flattened intermediate record).
- **`status` enum** — the resolver has no built-in value translation. Source values like Scayle's `"live"` flow through verbatim. Translate downstream or document in `custom`.
- **Empty list placeholders (`[]`)** emit as `[{}]` in standardized output because `_handle_list` wraps the template in a one-element list. Cosmetic only.
- **`search_keywords` and `variations`** — current mapping DSL has no primitive-array syntax; use `[]` placeholder or object-array until DSL adds it.
- Fields that a source genuinely can't populate (e.g. Scayle `/products/{id}/variants` only returns `id`, `ean`, `referenceKey`, `merchantReferenceKeys`, `isComposite`) stay as `""` / `{}` / `[]` until an enrichment reader is added.
