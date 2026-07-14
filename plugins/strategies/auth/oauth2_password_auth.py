"""
OAuth2 password grant authentication provider (e.g., Fluent Commerce).

Fetches a Bearer token using client credentials + username/password
from the auth_context, then populates the WriterContext with headers
and base URL.
"""

import logging
from typing import Any, Dict, Optional

import requests

from plugins.strategies.auth.base import IAuthProvider
from plugins.strategies.context import WriterContext

logger = logging.getLogger(__name__)


class OAuth2PasswordAuth(IAuthProvider):
    """OAuth2 password grant authentication (e.g., Fluent Commerce).

    Reads from auth_context:
      - host: Base host (e.g., https://myorg.sandbox.api.fluentretail.com)
      - client_id, client_secret, username, password
      - scope (optional, defaults to "api")
    """

    async def authenticate(self, ctx: WriterContext) -> WriterContext:
        auth = ctx.auth_context or {}
        host = auth.get("host")
        if not host:
            raise ValueError("Missing 'host' in auth_context for OAuth2 password grant")

        # Prefer explicit graphql_url or base_url from template api config
        template_api = ctx.template.get("api", {}) if ctx.template else {}
        ctx.base_url = template_api.get("graphql_url") or template_api.get("base_url") or host

        token = self._fetch_token(
            oauth_url=f"{host}/oauth/token",
            client_id=auth.get("client_id") or auth.get("clientId"),
            client_secret=auth.get("client_secret") or auth.get("clientSecret"),
            username=auth.get("username"),
            password=auth.get("password"),
            scope=auth.get("scope", "api"),
        )

        if not token:
            raise ValueError("Failed to obtain OAuth token via password grant")

        ctx.access_token = token
        ctx.headers = self.build_auth_headers(token)
        return ctx

    async def on_auth_failure(self, ctx: WriterContext) -> Optional[str]:
        """On 401, re-fetch the token (password grant always gets fresh token)."""
        auth = ctx.auth_context or {}
        host = auth.get("host")
        if not host:
            return None

        token = self._fetch_token(
            oauth_url=f"{host}/oauth/token",
            client_id=auth.get("client_id") or auth.get("clientId"),
            client_secret=auth.get("client_secret") or auth.get("clientSecret"),
            username=auth.get("username"),
            password=auth.get("password"),
            scope=auth.get("scope", "api"),
        )
        if token:
            ctx.access_token = token
        return token

    def build_auth_headers(self, access_token: str) -> Dict[str, str]:
        return {
            "Authorization": f"Bearer {access_token}",
            "Content-Type": "application/json",
        }

    def _fetch_token(
        self,
        oauth_url: str,
        client_id: Optional[str],
        client_secret: Optional[str],
        username: Optional[str],
        password: Optional[str],
        scope: str = "api",
    ) -> Optional[str]:
        payload = {
            "grant_type": "password",
            "username": username,
            "password": password,
            "scope": scope,
            "client_id": client_id,
            "client_secret": client_secret,
        }
        headers = {"Content-Type": "application/x-www-form-urlencoded"}

        response = requests.post(oauth_url, data=payload, headers=headers, timeout=20)

        if response.ok:
            return response.json().get("access_token")

        logger.error(
            f"OAuth password grant FAILED [{response.status_code}]: {response.text}"
        )
        return None
