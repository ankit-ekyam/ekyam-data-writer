# Ekyam Standard — Products Schema

The `ekyam_standard` block on every stored product document in the `products` collection must conform to this schema, regardless of source connector (Scayle, Shopify, Zoho, Netsuite, etc.).

**Rule:** Any field missing from the source must still be present as an empty placeholder (`""`, `{}`, `[]`) — never omitted — so downstream consumers can navigate the schema without existence checks.

**Connector-specific / source-native fields go under `custom`, never under `ekyam_standard`.**

## Field Reference

| Field | Type | Nested Fields | Notes |
|---|---|---|---|
| `_id` | ObjectId | — | DB identity; orchestrator sets this to `str(product_id)` for dedup |
| `product_id` | String | — | Unique in source e-commerce system |
| `sku` | String | — | Product-level SKU (may be on variant for many sources) |
| `name` | String | — | |
| `short_description` | String | — | |
| `description` | String | — | |
| `categories` | Array | `category_id` (str), `name` (str), `slug` (str) | |
| `collections` | Array | `collection_id` (str), `name` (str), `slug` (str) | |
| `partners` | Array | `partner_id` (str), `type` (str), `name` (str) | |
| `list_price` | Object | `amount` (str), `currency` (str) | |
| `aggregate_stock` | Object | `total` (int), `sellable` (int), `reserved` (int) | |
| `attribute_set_id` | String | — | |
| `physical_attributes` | Object | `weight` (int), `weight_unit` (str), `length` (int), `width` (float), `height` (float), `dimension_unit` (str) | |
| `tags` | Array | — | |
| `compliances` | Array | `name` (str), `type` (str), `period_days` (int), `terms` (str), `notes` (str) | Warranty/compliance info |
| `handling_instructions` | Array | `type` (str), `instruction` (str) | |
| `external_identifiers` | Array | `source_system` (str), `identifier` (str), `created_at_from_source` (str), `last_updated_from_source` (str), `updated_by_from_source` (str) | `source_system` must be a quoted literal in mapping: `"'scayle'"`, `"'shopify'"` |
| `variants` | Array | `variant_id` (str), `name` (str), `sku` (str), `variations` (object: `{color, material}`) | For most sources variants live in their own collection — leave as `[]` |
| `media` | Array | `type` (str), `url` (str), `alt_text` (str), `is_primary` (bool) | |
| `marketing` | Object | `seo` (object: `meta_title`, `meta_description`, `url_slug`), `social_media` (object: `og_title`, `og_description`) | |
| `status` | String | — | Enum: `active`, `inactive`, `pending`. Source values must be translated |
| `deleted` | Boolean | — | Default `false` literal |
| `created_at` | Datetime | — | |
| `updated_at` | Datetime | — | |
| `brand` | Object | `id` (str), `name` (str) | |
| `cost_of_goods_sold` | Object | `amount` (float), `currency` (str) | Needed for margin/GMROI |
| `msrp` | Object | `amount` (float), `currency` (str) | Anchor pricing / manufacturer rules |
| `launch_date` | Datetime | — | Lifecycle/seasonal planning |
| `inventory_location_breakdown` | Array | — | Location-level stock for omnichannel fulfillment. Links to Locations collection |
| `tax_category_id` | String | — | Jurisdiction-aware tax |
| `return_policy` | Object | (to be finalized) | |
| `priority_ranking` | Integer/Float | — | Merchandising/sort priority |

## Gotchas

- **Field order** in the mapping doc should match this table — keeps diffs across connectors readable.
- **`status` enum** — the resolver has no built-in value translation. Source values like Scayle's `"live"` flow through verbatim. Translate in a downstream transformation step or document the mapping in the connector's `custom` block.
- **Empty list placeholders (`[]`)** emit as `[{}]` in standardized output because `_handle_list` wraps the template in a one-element list. Cosmetic only.
- **`_get_simple_path`** only matches one `[N]` per dotted segment — `paths[0][0]` returns the element at `paths[0]` (an array), not the first string inside it.
- Fields that a source genuinely can't populate (e.g. Scayle `/products` doesn't return price, stock, or media at the root) stay as `""` / `{}` / `[]` until an enrichment reader is added.
