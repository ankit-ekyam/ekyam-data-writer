"""
Strategy Router — resolves the correct writer strategy for a given connector+entity.

The writer strategy is determined from the MongoDB WriterConfig document
(template.writer.strategy field). This avoids hard-coding connector→strategy mappings.

Fallback: if no strategy is specified in config, uses a sensible default
based on the connector name.

Usage:
    router = StrategyRouter()
    strategy = router.resolve(connector_name, template)
    result = await strategy.execute(data, template, entity, ...)
"""

import logging
from typing import Any, Dict, Optional
from .accept_writer_classes import WRITER_STRATEGIES

from plugins.strategies.rest_strategy import RestWriterStrategy
from plugins.strategies.graphql_strategy import GraphQLWriterStrategy
from plugins.strategies.auth.api_key_auth import APIKeyAuthProvider
from plugins.strategies.auth.oauth1_auth import OAuth1AuthProvider
from plugins.strategies.auth.oauth2_auth import OAuth2AuthProvider
from plugins.strategies.auth.oauth2_refresh_token_auth import OAuth2RefreshTokenAuth
from plugins.strategies.auth.oauth2_password_auth import OAuth2PasswordAuth
from plugins.strategies.hooks.d365_hooks import D365Hooks
from plugins.strategies.hooks.fluent_hooks import FluentHooks
from plugins.strategies.hooks.netsuite_hooks import NetsuiteHooks
from plugins.strategies.hooks.shopify_hooks import ShopifyHooks
from plugins.strategies.hooks.zoho_hooks import ZohoHooks
from plugins.strategies.auth.access_token_auth import AccessTokenAuthProvider
from plugins.strategies.hooks.scayle_hooks import ScayleHooks
from plugins.strategies.hooks.shopify_graphql_hooks import ShopifyGraphqlHooks

logger = logging.getLogger(__name__)

# Default strategy mappings (used when WriterConfig doesn't specify a strategy)
_DEFAULT_STRATEGY_MAP = {
    "zoho": "rest",
    "shopify": "rest",
    "netsuite": "rest",
    "d365_business_central": "rest",
    "fluent_commerce": "graphql",
    "fluentcommerce": "graphql",
    "scayle": "rest",
    "shopify_graphql": "graphql",
}

# Auth provider factory
_AUTH_PROVIDERS = {
    "zoho": OAuth2AuthProvider,
    "shopify": APIKeyAuthProvider,
    "netsuite": OAuth1AuthProvider,
    "d365_business_central": OAuth2RefreshTokenAuth,
    "fluent_commerce": OAuth2PasswordAuth,
    "fluentcommerce": OAuth2PasswordAuth,
    "scayle": AccessTokenAuthProvider,
    "shopify_graphql": APIKeyAuthProvider,
}

# Hooks factory
_HOOKS = {
    "zoho": ZohoHooks,
    "shopify": ShopifyHooks,
    "netsuite": NetsuiteHooks,
    "d365_business_central": D365Hooks,
    "fluent_commerce": FluentHooks,
    "fluentcommerce": FluentHooks,
    "scayle": ScayleHooks,
    "shopify_graphql": ShopifyGraphqlHooks,
}

# Parallel execution defaults (NetSuite uses ThreadPoolExecutor)
_PARALLEL_DEFAULTS = {
    "zoho": False,
    "shopify": False,
    "netsuite": True,
    "d365_business_central": False,
    "fluent_commerce": False,
    "fluentcommerce": False,
    "scayle": True,
    "shopify_graphql": False,
}

# Max workers for parallel execution
_MAX_WORKERS = {
    "zoho": 1,
    "shopify": 10,
    "netsuite": 10,
    "d365_business_central": 5,
    "fluent_commerce": 5,
    "fluentcommerce": 5,
    "scayle": 10,
    "shopify_graphql": 1,
}


class StrategyRouter:
    """Resolves the correct RestWriterStrategy instance for a connector+entity pair.

    Resolution order:
    1. template.writer.strategy (from MongoDB WriterConfig)
    2. _DEFAULT_STRATEGY_MAP fallback

    Supported strategy types: "rest", "graphql" (via WRITER_STRATEGIES registry).
    """

    def resolve(
        self,
        connector_name: str,
        template: Optional[Dict[str, Any]] = None,
    ) -> RestWriterStrategy:
        """Resolve and instantiate the correct strategy for a connector.

        Args:
            connector_name: Connector identifier (e.g., "zoho", "shopify", "netsuite")
            template: MongoDB WriterConfig document (optional, for strategy override)

        Returns:
            Configured RestWriterStrategy instance.

        Raises:
            ValueError: If the connector is not supported or strategy type is unknown.
        """
        # --- Determine strategy type from config or defaults ---
        strategy_type = "rest"
        if template:
            # Check both root field 'writer_strategy' and nested 'writer.strategy'
            strategy_type = (
                template.get("writer_strategy", "")
                or template.get("writer", {}).get("strategy", "")
                or _DEFAULT_STRATEGY_MAP.get(connector_name, "rest")
            )

        if strategy_type not in WRITER_STRATEGIES:
            raise ValueError(
                f"Unsupported strategy type '{strategy_type}' for connector '{connector_name}'. "
                f"Registered strategies: {list(WRITER_STRATEGIES.keys())}"
            )

        # --- Resolve auth provider ---
        auth_cls = _AUTH_PROVIDERS.get(connector_name)
        if not auth_cls:
            raise ValueError(
                f"No auth provider registered for connector '{connector_name}'. "
                f"Supported connectors: {list(_AUTH_PROVIDERS.keys())}"
            )

        # --- Resolve hooks ---
        hooks_cls = _HOOKS.get(connector_name)
        if not hooks_cls:
            raise ValueError(
                f"No hooks registered for connector '{connector_name}'. "
                f"Supported connectors: {list(_HOOKS.keys())}"
            )

        # --- Resolve execution mode ---
        use_parallel = _PARALLEL_DEFAULTS.get(connector_name, False)
        max_workers = _MAX_WORKERS.get(connector_name, 10)

        # Override from template if specified
        if template:
            writer_cfg = template.get("writer", {})
            if "parallel" in writer_cfg:
                use_parallel = writer_cfg["parallel"]
            if "max_workers" in writer_cfg:
                max_workers = writer_cfg["max_workers"]

        WriterStrategyCls = WRITER_STRATEGIES[strategy_type]
        
        writer_strategy = WriterStrategyCls(
            auth_provider=auth_cls(),
            hooks=hooks_cls(),
            max_workers=max_workers,
            use_parallel=use_parallel,
        )

        # # --- Build strategy ---
        # strategy = RestWriterStrategy(
        #     auth_provider=auth_cls(),
        #     hooks=hooks_cls(),
        #     max_workers=max_workers,
        #     use_parallel=use_parallel,
        # )

        logger.info(
            f"[StrategyRouter] Resolved strategy for '{connector_name}': "
            f"type={strategy_type}, auth={auth_cls.__name__}, "
            f"hooks={hooks_cls.__name__}, parallel={use_parallel}, "
            f"max_workers={max_workers}"
        )

        return writer_strategy
