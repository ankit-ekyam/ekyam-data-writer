"""
OAuth2 authentication provider for Zoho.

Handles the full Zoho OAuth2 lifecycle:
  - Token resolution: cached → stored (from DB) → fresh via refresh_token grant
  - Token caching with expiry buffer
  - Token refresh on 401 (with DB persistence)
  - Multi-region domain routing (com, eu, in, com.au, jp)

Ported from ZohoWriterPlugin._resolve_access_token / _force_refresh_token / _get_access_token
with the same logic preserved exactly.
"""

import time
import logging
from typing import Any, Dict, Optional

import requests

from models.mongo_repository import MongoRepository
from plugins.strategies.auth.base import IAuthProvider
from plugins.strategies.context import WriterContext

logger = logging.getLogger(__name__)

# Token cache expiry buffer (refresh 10 minutes before actual expiry)
_TOKEN_EXPIRY_BUFFER_SECS = 600
# Zoho access tokens last 3600 seconds (1 hour)
_ZOHO_TOKEN_LIFETIME_SECS = 3600

# Module-level token cache: persists across all calls.
# Keyed by refresh_token to support multiple orgs/connectors.
_token_cache: Dict[str, Dict[str, Any]] = {}

# Zoho domain mappings for different regions
ZOHO_DOMAINS = {
    "com": {"accounts": "accounts.zoho.com", "api": "www.zohoapis.com"},
    "eu": {"accounts": "accounts.zoho.eu", "api": "www.zohoapis.eu"},
    "in": {"accounts": "accounts.zoho.in", "api": "www.zohoapis.in"},
    "com.au": {"accounts": "accounts.zoho.com.au", "api": "www.zohoapis.com.au"},
    "jp": {"accounts": "accounts.zoho.jp", "api": "www.zohoapis.jp"},
}


class OAuth2AuthProvider(IAuthProvider):
    """Zoho OAuth2 authentication with refresh_token grant and multi-region support."""

    # --- Token cache helpers (identical to ZohoWriterPlugin) ---

    @staticmethod
    def _get_cached_token(refresh_token: str) -> Optional[str]:
        entry = _token_cache.get(refresh_token)
        if not entry:
            return None
        if time.time() >= entry["expires_at"]:
            del _token_cache[refresh_token]
            return None
        return entry["access_token"]

    @staticmethod
    def _cache_token(refresh_token: str, access_token: str):
        _token_cache[refresh_token] = {
            "access_token": access_token,
            "expires_at": time.time()
            + _ZOHO_TOKEN_LIFETIME_SECS
            - _TOKEN_EXPIRY_BUFFER_SECS,
        }

    @staticmethod
    def _invalidate_token(refresh_token: str):
        _token_cache.pop(refresh_token, None)

    # --- Core OAuth2 methods ---

    async def _fetch_access_token(
        self,
        accounts_domain: str,
        refresh_token: str,
        client_id: str,
        client_secret: str,
    ) -> Optional[str]:
        """Get access token using refresh_token grant."""
        token_url = f"https://{accounts_domain}/oauth/v2/token"
        payload = {
            "grant_type": "refresh_token",
            "refresh_token": refresh_token,
            "client_id": client_id,
            "client_secret": client_secret,
        }

        try:
            logger.info(f"[Zoho OAuth] POST {token_url} — requesting access token")
            response = requests.post(
                token_url,
                data=payload,
                headers={"Content-Type": "application/x-www-form-urlencoded"},
                timeout=20,
            )
            logger.info(f"[Zoho OAuth] Response status: {response.status_code}")

            if response.ok:
                token = response.json().get("access_token")
                logger.debug(
                    f"[Zoho OAuth] access_token: {'Present' if token else 'Missing'}"
                )
                return token

            logger.error(
                f"[Zoho OAuth] Token refresh FAILED — "
                f"Status: {response.status_code} | Response: {response.text}"
            )
            return None

        except Exception as e:
            logger.exception(f"[Zoho OAuth] Exception during token refresh: {e}")
            return None

    async def _resolve_access_token(
        self, auth: Dict[str, Any], domain_config: Dict[str, str]
    ) -> Optional[str]:
        """Resolve access token: cached → stored → refresh. Identical to ZohoWriterPlugin."""
        refresh_token = auth.get("refresh_token")
        client_id = auth.get("client_id") or auth.get("config", {}).get("clientId")
        client_secret = auth.get("client_secret") or auth.get("config", {}).get(
            "clientSecret"
        )

        logger.info(
            f"[_resolve_access_token] Credentials check — "
            f"refresh_token={'present' if refresh_token else 'MISSING'}, "
            f"client_id={'present' if client_id else 'MISSING'}, "
            f"client_secret={'present' if client_secret else 'MISSING'}, "
            f"stored_accessToken={'present' if auth.get('accessToken') else 'MISSING'}"
        )

        # 1. Try cached token
        if refresh_token:
            cached = self._get_cached_token(refresh_token)
            if cached:
                logger.info("[_resolve_access_token] Using cached token")
                return cached

        # 2. Try stored accessToken from DB
        stored_token = auth.get("accessToken")
        if stored_token:
            logger.info("[_resolve_access_token] Using stored accessToken from DB")
            return stored_token

        # 3. Refresh to get a new token
        if refresh_token and client_id and client_secret:
            logger.info(
                "[_resolve_access_token] Requesting fresh token via refresh_token grant"
            )
            new_token = await self._fetch_access_token(
                domain_config["accounts"], refresh_token, client_id, client_secret
            )
            if new_token:
                self._cache_token(refresh_token, new_token)
                logger.info("[_resolve_access_token] Fresh token obtained and cached")
                return new_token
            else:
                logger.warning(
                    "[_resolve_access_token] Token refresh failed — "
                    "refresh_token may be expired or revoked"
                )
        else:
            logger.warning(
                "[_resolve_access_token] Cannot refresh token — missing credentials. "
                "Ensure refresh_token, client_id, and client_secret are set in auth_context."
            )

        return None

    async def _force_refresh_token(
        self, auth: Dict[str, Any], domain_config: Dict[str, str]
    ) -> Optional[str]:
        """Force a token refresh (used after 401 unauthorized). Identical to ZohoWriterPlugin."""
        refresh_token = auth.get("refresh_token")
        client_id = auth.get("client_id") or auth.get("config", {}).get("clientId")
        client_secret = auth.get("client_secret") or auth.get("config", {}).get(
            "clientSecret"
        )

        if not (refresh_token and client_id and client_secret):
            logger.warning("Missing credentials for token refresh, returning None")
            return None

        self._invalidate_token(refresh_token)
        new_token = await self._fetch_access_token(
            domain_config["accounts"], refresh_token, client_id, client_secret
        )

        if new_token:
            self._cache_token(refresh_token, new_token)
            # Persist refreshed token to DB so it survives restarts
            db_name = auth.get("db_name")
            org_id = auth.get("org_id")
            connector_name = auth.get("connector_name", "zoho")
            if db_name and org_id:
                try:
                    await MongoRepository().update_access_token(
                        db_name=db_name,
                        org_id=org_id,
                        connector_name=connector_name,
                        new_access_token=new_token,
                    )
                except Exception as e:
                    logger.warning(f"Failed to persist refreshed token to DB: {e}")
        return new_token

    # --- IAuthProvider interface ---

    async def authenticate(self, ctx: WriterContext) -> WriterContext:
        auth = ctx.auth_context or {}
        domain = auth.get("domain", "com")
        domain_config = ZOHO_DOMAINS.get(domain, ZOHO_DOMAINS["com"])

        # Store domain_config in metadata for hooks (needed by Zoho-specific API calls)
        ctx.metadata["domain"] = domain
        ctx.metadata["domain_config"] = domain_config

        access_token = await self._resolve_access_token(auth, domain_config)
        if not access_token:
            raise ValueError(
                "No valid Zoho access token available. "
                "Provide refresh_token with client credentials or a valid accessToken."
            )

        # Build base URL from template or default
        api_base_template = ctx.template.get("api", {}).get("base_url", "")
        if api_base_template:
            base_url = api_base_template.replace("{domain}", domain)
        else:
            base_url = f"https://{domain_config['api']}/inventory/v1"

        ctx.base_url = base_url.rstrip("/")
        ctx.access_token = access_token
        ctx.headers = self.build_auth_headers(access_token)

        logger.info(
            f"[OAuth2Auth] Authenticated for Zoho domain='{domain}', base_url={ctx.base_url}"
        )
        return ctx

    async def on_auth_failure(self, ctx: WriterContext) -> Optional[str]:
        auth = ctx.auth_context or {}
        domain_config = ctx.metadata.get("domain_config", ZOHO_DOMAINS["com"])

        logger.warning(
            "[OAuth2Auth] 401 Unauthorized — attempting token refresh..."
        )
        new_token = await self._force_refresh_token(auth, domain_config)
        if new_token:
            ctx.access_token = new_token
            logger.info("[OAuth2Auth] Token refreshed successfully")
        else:
            logger.error(
                "[OAuth2Auth] Token refresh failed. Check refresh_token, "
                "client_id, and client_secret."
            )
        return new_token

    def build_auth_headers(self, access_token: str) -> Dict[str, str]:
        return {
            "Authorization": f"Zoho-oauthtoken {access_token}",
            "Content-Type": "application/json",
        }
