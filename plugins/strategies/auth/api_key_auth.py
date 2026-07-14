"""
API Key authentication provider for Shopify.

Shopify uses a static access token passed via the X-Shopify-Access-Token header.
No token refresh is supported — if a 401 occurs, the token is invalid.
"""

import logging
from typing import Any, Dict, Optional

from plugins.strategies.auth.base import IAuthProvider
from plugins.strategies.context import WriterContext

logger = logging.getLogger(__name__)


class APIKeyAuthProvider(IAuthProvider):
    """Shopify authentication: static API key in X-Shopify-Access-Token header."""

    async def authenticate(self, ctx: WriterContext) -> WriterContext:
        auth = ctx.auth_context or {}

        store_name = auth.get("storeName", "")
        if store_name:
            store_name = store_name.replace(".myshopify.com", "").strip("/")
        access_token = auth.get("accessToken")
        api_version = auth.get("apiVersion", "2024-01")

        if not store_name or not access_token:
            raise ValueError(
                "Invalid Shopify credentials. 'storeName' and 'accessToken' are required."
            )

        # Build base URL from template or default
        base_template = ctx.template.get("api", {}).get("base_url", "")
        if base_template:
            shop_domain = f"{store_name}.myshopify.com"
            base_url = (
                base_template.replace("{shop_domain}", shop_domain)
                .replace("{storeName}", store_name)
                .replace("{apiVersion}", api_version)
            )
        else:
            base_url = f"https://{store_name}.myshopify.com/admin/api/{api_version}"

        ctx.base_url = base_url.rstrip("/")
        ctx.access_token = access_token
        ctx.headers = {
            "X-Shopify-Access-Token": access_token,
            "Content-Type": "application/json",
        }

        logger.info(f"[APIKeyAuth] Authenticated for store '{store_name}', base_url={ctx.base_url}")
        return ctx

    async def on_auth_failure(self, ctx: WriterContext) -> Optional[str]:
        """Shopify API keys cannot be refreshed. A 401 means the token is invalid."""
        logger.error(
            "[APIKeyAuth] 401 Unauthorized — Shopify access token is invalid or revoked. "
            "No refresh mechanism available. Check the token in auth_context."
        )
        return None

    def build_auth_headers(self, access_token: str) -> Dict[str, str]:
        return {
            "X-Shopify-Access-Token": access_token,
            "Content-Type": "application/json",
        }
