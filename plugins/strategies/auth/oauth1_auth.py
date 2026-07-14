"""
OAuth1 authentication provider for NetSuite.

Uses requests-oauthlib OAuth1 with HMAC-SHA256 signature.
The OAuth1 object is stored in ctx.metadata["oauth1"] so hooks and
the strategy can pass it to requests calls via the `auth=` parameter.
"""

import logging
from typing import Any, Dict, Optional

from requests_oauthlib import OAuth1

from plugins.strategies.auth.base import IAuthProvider
from plugins.strategies.context import WriterContext

logger = logging.getLogger(__name__)


class OAuth1AuthProvider(IAuthProvider):
    """NetSuite OAuth1 authentication (HMAC-SHA256)."""

    def _build_oauth(self, auth_context: Dict[str, Any]) -> Optional[OAuth1]:
        """Build OAuth1 object from credentials. Returns None on missing keys."""
        try:
            return OAuth1(
                client_key=auth_context["consumerKey"],
                client_secret=auth_context["consumerSecret"],
                resource_owner_key=auth_context["tokenId"],
                resource_owner_secret=auth_context["tokenSecret"],
                realm=auth_context["realm"],
                signature_method="HMAC-SHA256",
            )
        except KeyError as e:
            logger.error(f"Incomplete NetSuite OAuth credentials: missing {e}")
            return None

    async def authenticate(self, ctx: WriterContext) -> WriterContext:
        auth = ctx.auth_context or {}

        oauth1 = self._build_oauth(auth)
        if not oauth1:
            raise ValueError("Invalid NetSuite OAuth1 credentials")

        # Build base URL from template with account ID interpolation
        base_url = ctx.template.get("api", {}).get("base_url", "")
        if not base_url:
            raise ValueError("Missing NetSuite base_url in template")

        ns_account_for_url = auth.get("accountId", "").replace("_", "-").lower()
        base_url = base_url.replace("{accountId}", ns_account_for_url).rstrip("/")

        ctx.base_url = base_url
        ctx.access_token = "oauth1"  # Sentinel — actual auth is via OAuth1 object
        ctx.headers = {
            "Accept": "application/json",
            "Content-Type": "application/json",
        }

        # Store OAuth1 object for use in request execution
        ctx.metadata["oauth1"] = oauth1

        logger.info(f"[OAuth1Auth] Authenticated for NetSuite account='{ns_account_for_url}'")
        return ctx

    async def on_auth_failure(self, ctx: WriterContext) -> Optional[str]:
        """NetSuite OAuth1 tokens cannot be refreshed at runtime."""
        logger.error(
            "[OAuth1Auth] 401 Unauthorized — NetSuite OAuth1 credentials are invalid. "
            "Token refresh is not supported. Check consumerKey, consumerSecret, "
            "tokenId, tokenSecret, and realm."
        )
        return None

    def build_auth_headers(self, access_token: str) -> Dict[str, str]:
        """NetSuite auth is handled by the OAuth1 object, not headers."""
        return {
            "Accept": "application/json",
            "Content-Type": "application/json",
        }
