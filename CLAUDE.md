# Data Writer Service

## Role
Consumes standardized entity data from Kafka and pushes it to external destination platforms via their APIs.

## Key Directories
- `plugins/strategies/` — The strategy engine (current architecture). Contains the strategies, router, hooks, auth providers, and the unified transformer.
- `plugins/strategies/hooks/` — Connector-specific business logic (`*_hooks.py`)
- `plugins/strategies/auth/` — Pluggable auth providers (OAuth1/2, API key, access token)
- `write_pipeline.py` — `process_event()` entry point; forks between the strategy engine and the legacy plugin path
- `messaging/kafka_manager.py` — Kafka consumer
- `models/mongo_repository.py` — MongoDB access (templates, credentials, ID mappings, status updates)
- `main.py` — Kafka message handler + HTTP config endpoints
- `plugins/registry.py`, `plugins/{zoho,shopify,netsuite,fluent_commerce}/` — **Legacy** per-connector writer plugins (being phased out)

## How It Fits in the Architecture
- Consumes **Kafka `out.*` topics** (published by data_reader_service or transformation-service)
- Writes to external destinations: Shopify (REST + GraphQL), Zoho, Netsuite, Fluent Commerce, Scayle, D365 Business Central
- Updates `workflow_run_entities` collection in MongoDB for status tracking
- Reads `WriterConfig` from org MongoDB DB (synced by connector-service)
- Reads encrypted credentials from `Connector` collection, decrypts via AES
- Manages ID mappings between Ekyam IDs and external platform IDs in MongoDB
- Does NOT publish back to Kafka

## Writer Architecture (Strategy + Hooks)
The current architecture replaces per-connector writer subclasses with a config-driven
**strategy engine**. Connector-specific behavior lives in hooks and auth providers, not in
inheritance.

Pipeline (per record):
```
Kafka Message → process_event() (write_pipeline.py)
  → ConvertToDestinationStandard  (unified, config-driven transformer)
  → FieldValidator
  → StrategyRouter.resolve()       (picks strategy + auth + hooks for connector)
  → RestWriterStrategy / GraphQLWriterStrategy .execute()
       calls IConnectorHooks at defined pipeline points
```

Components:
- **Strategies** — `RestWriterStrategy`, `GraphQLWriterStrategy`. Registered in the
  `WRITER_STRATEGIES` registry via `@accept_class("rest" | "graphql")`
  (`plugins/strategies/accept_writer_classes.py`). Both implement `IWriterStrategy`.
- **StrategyRouter** (`plugins/strategies/strategy_router.py`) — Resolves, per connector:
  strategy type (from `template.writer_strategy` / `template.writer.strategy`, falling back
  to `_DEFAULT_STRATEGY_MAP`), the auth provider (`_AUTH_PROVIDERS`), the hooks class
  (`_HOOKS`), and parallel-execution config (`_PARALLEL_DEFAULTS` / `_MAX_WORKERS`).
  To onboard a connector, add it to these maps + register a hooks class.
- **Hooks** (`IConnectorHooks` in `plugins/strategies/hooks/base.py`) — Per-connector class
  (e.g. `ZohoHooks`, `ShopifyHooks`, `ShopifyGraphqlHooks`, `NetsuiteHooks`, `FluentHooks`,
  `ScayleHooks`, `D365Hooks`). All methods default to no-ops; override only what's needed.
  Hook points, in order: `pre_process` → `resolve_destination_id` → `adjust_operation`
  → `before_request` → `build_url` → `build_payload` → (`on_auth_failure`)
  → `after_success` / `on_error`. Basic ID mapping is handled centrally by the strategy
  via `get_response_id_map()`.
- **Auth providers** (`plugins/strategies/auth/`) — `APIKeyAuthProvider`, `OAuth1AuthProvider`,
  `OAuth2AuthProvider`, `OAuth2RefreshTokenAuth`, `OAuth2PasswordAuth`, `AccessTokenAuthProvider`.
- **WriterContext / HookResult** (`plugins/strategies/context.py`) — Mutable context threaded
  through the pipeline; `HookResult.cont()/skip()` lets hooks short-circuit.
- **ConvertToDestinationStandard** (`plugins/strategies/convert_to_destination_standard.py`) —
  Single connector-agnostic transformer driven by `entity_mappings` config in MongoDB
  (replaces the old per-connector transformer subclasses).

Use the `new-writer` skill to scaffold a new connector (hooks class, router registration,
WriterConfig inserts, dev script).

## Legacy Plugin Path (deprecated)
The older `@register_writer("...")` plugins (`WRITER_PLUGINS` in `plugins/registry.py`) are
still wired as a fallback in `process_event()` for connectors not yet migrated to the strategy
engine. The legacy path raises on failure; the strategy engine writes COMPLETED/FAILED to
`workflow_run_entities` itself and returns a result dict. Prefer the strategy + hooks
architecture for all new work.

## Kafka Topics
- Input: `out.{org_name}.{connector_name}.{entity_name}`
- Subscription pattern: `^out\..*\..*\..*$`

## Architecture Note
This is an evolving architecture. Update this file when interactions or patterns change.
