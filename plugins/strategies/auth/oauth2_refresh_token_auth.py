"""
Generic OAuth2 refresh_token authentication provider.

Config-driven — works for any connector that uses refresh_token grant.
All connector-specific values come from WriterConfig template.auth and auth_context.

Config (from template.auth in WriterConfig):
  token_url:           Token endpoint with {placeholders} interpolated from auth_context
                       e.g., "https://login.microsoftonline.com/{tenantId}/oauth2/v2.0/token"
  auth_header_prefix:  "Bearer" (default) — override if non-standard
  scope:               OAuth2 scope string (optional)

Credentials (from auth_context — decrypted Connector.headers):
  refresh_token / refreshToken
  client_id / clientId
  client_secret / clientSecret
  accessToken (cached, optional)
  + any {placeholder} values for token_url / base_url interpolation
"""

import time
import logging
from typing import Any, Dict, Optional

import requests

from models.mongo_repository import MongoRepository
from plugins.strategies.auth.base import IAuthProvider
from plugins.strategies.context import WriterContext

logger = logging.getLogger(__name__)

_TOKEN_EXPIRY_BUFFER_SECS = 600
_DEFAULT_TOKEN_LIFETIME_SECS = 3600

# Module-level token cache keyed by refresh_token
_token_cache: Dict[str, Dict[str, Any]] = {}


class OAuth2RefreshTokenAuth(IAuthProvider):
    """Generic OAuth2 refresh_token grant auth with caching and DB persistence."""

    # ── Token cache ──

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
    def _cache_token(refresh_token: str, access_token: str, expires_in: int = _DEFAULT_TOKEN_LIFETIME_SECS):
        _token_cache[refresh_token] = {
            "access_token": access_token,
            "expires_at": time.time() + expires_in - _TOKEN_EXPIRY_BUFFER_SECS,
        }

    @staticmethod
    def _invalidate_token(refresh_token: str):
        _token_cache.pop(refresh_token, None)

    # ── Credential helpers ──

    @staticmethod
    def _get_credential(auth: Dict, *keys: str) -> Optional[str]:
        for key in keys:
            val = auth.get(key)
            if val:
                return val
        return None

    def _resolve_token_url(self, template: Dict, auth: Dict) -> str:
        token_url = template.get("auth", {}).get("token_url", "") or auth.get("token_url", "")
        if not token_url:
            raise ValueError(
                "Missing token_url: set template.auth.token_url in WriterConfig "
                "or token_url in auth_context"
            )
        try:
            return token_url.format_map(auth)
        except KeyError as e:
            raise ValueError(f"token_url placeholder {e} not found in auth_context")

    def _resolve_base_url(self, template: Dict, auth: Dict) -> str:
        base_url = template.get("api", {}).get("base_url", "")
        if not base_url:
            return ""
        try:
            return base_url.format_map(auth).rstrip("/")
        except KeyError:
            return base_url.rstrip("/")

    # ── Token fetch ──

    def _fetch_access_token(
        self, token_url: str, refresh_token: str,
        client_id: str, client_secret: str, scope: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        payload = {
            "grant_type": "refresh_token",
            "refresh_token": refresh_token,
            "client_id": client_id,
            "client_secret": client_secret,
        }
        if scope:
            payload["scope"] = scope

        try:
            logger.info(f"[OAuth2] POST {token_url} — requesting access token")
            response = requests.post(
                token_url, data=payload,
                headers={"Content-Type": "application/x-www-form-urlencoded"},
                timeout=20,
            )
            if response.ok:
                data = response.json()
                if data.get("access_token"):
                    return data
                logger.error(f"[OAuth2] Token response missing access_token: {data}")
                return None

            logger.error(f"[OAuth2] Token refresh FAILED [{response.status_code}]: {response.text}")
            return None
        except Exception as e:
            logger.exception(f"[OAuth2] Exception during token refresh: {e}")
            return None

    # ── Token resolution: cached → stored → refresh ──

    async def _resolve_access_token(self, auth: Dict, token_url: str, scope: Optional[str]) -> Optional[str]:
        refresh_token = self._get_credential(auth, "refresh_token", "refreshToken")
        client_id = self._get_credential(auth, "client_id", "clientId")
        client_secret = self._get_credential(auth, "client_secret", "clientSecret")

        # 1. Try in-memory cached token (has expiry tracking)
        if refresh_token:
            cached = self._get_cached_token(refresh_token)
            if cached:
                logger.info("[OAuth2] Using cached token")
                return cached

        # 2. Try refreshing via refresh_token (preferred over stored token
        #    because the stored token has no expiry metadata and may be stale)
        if refresh_token and client_id and client_secret:
            logger.info("[OAuth2] Requesting fresh token via refresh_token grant")
            result = self._fetch_access_token(token_url, refresh_token, client_id, client_secret, scope)
            if result:
                self._cache_token(refresh_token, result["access_token"], result.get("expires_in", _DEFAULT_TOKEN_LIFETIME_SECS))
                return result["access_token"]
            logger.warning("[OAuth2] Refresh failed, falling back to stored token")

        # 3. Last resort: stored accessToken from DB (no expiry info, may be expired)
        stored = self._get_credential(auth, "accessToken", "access_token")
        if stored:
            logger.info("[OAuth2] Using stored accessToken from DB (no expiry check)")
            return stored

        logger.warning("[OAuth2] Cannot resolve access token — check credentials")
        return None

    async def _force_refresh_token(self, auth: Dict, token_url: str, scope: Optional[str]) -> Optional[str]:
        refresh_token = self._get_credential(auth, "refresh_token", "refreshToken")
        client_id = self._get_credential(auth, "client_id", "clientId")
        client_secret = self._get_credential(auth, "client_secret", "clientSecret")

        if not (refresh_token and client_id and client_secret):
            return None

        self._invalidate_token(refresh_token)
        result = self._fetch_access_token(token_url, refresh_token, client_id, client_secret, scope)
        if not result:
            return None

        token = result["access_token"]
        self._cache_token(refresh_token, token, result.get("expires_in", _DEFAULT_TOKEN_LIFETIME_SECS))

        db_name = auth.get("db_name")
        org_id = auth.get("org_id")
        connector_name = auth.get("connector_name")
        if db_name and org_id and connector_name:
            try:
                await MongoRepository().update_access_token(
                    db_name=db_name, org_id=org_id,
                    connector_name=connector_name,
                    new_access_token=token,
                )
            except Exception as e:
                logger.warning(f"[OAuth2] Failed to persist refreshed token: {e}")

        return token

    # ── IAuthProvider interface ──

    async def authenticate(self, ctx: WriterContext) -> WriterContext:
        auth = ctx.auth_context or {}
        template = ctx.template or {}
        auth_config = template.get("auth", {})

        token_url = self._resolve_token_url(template, auth)
        scope = auth_config.get("scope")
        header_prefix = auth_config.get("auth_header_prefix", "Bearer")

        ctx.metadata["_oauth2_token_url"] = token_url
        ctx.metadata["_oauth2_scope"] = scope
        ctx.metadata["_oauth2_header_prefix"] = header_prefix

        access_token = await self._resolve_access_token(auth, token_url, scope)
        if not access_token:
            raise ValueError("No valid access token available. Check refresh_token + client credentials.")

        ctx.base_url = self._resolve_base_url(template, auth)
        ctx.access_token = access_token
        ctx.headers = self.build_auth_headers(access_token, header_prefix)

        logger.info(f"[OAuth2] Authenticated: base_url={ctx.base_url}, header_prefix={header_prefix}")
        return ctx

    async def on_auth_failure(self, ctx: WriterContext) -> Optional[str]:
        auth = ctx.auth_context or {}
        token_url = ctx.metadata.get("_oauth2_token_url", "")
        scope = ctx.metadata.get("_oauth2_scope")

        logger.warning("[OAuth2] 401 — attempting token refresh...")
        new_token = await self._force_refresh_token(auth, token_url, scope)
        if new_token:
            ctx.access_token = new_token
            logger.info("[OAuth2] Token refreshed successfully")
        else:
            logger.error("[OAuth2] Token refresh failed")
        return new_token

    def build_auth_headers(self, access_token: str, prefix: str = "Bearer") -> Dict[str, str]:
        return {
            "Authorization": f"{prefix} {access_token}",
            "Content-Type": "application/json",
        }
