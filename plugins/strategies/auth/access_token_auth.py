"""
Access Token authentication provider.

Uses a static access token passed via a configurable header (default: `X-Access-Token`).
Base URL is resolved from the WriterConfig template's `api.base_url` field
(keeping everything dynamic/per-tenant — no hardcoding in code).

Token refresh is not supported — a 401 means the token is invalid/revoked
and requires manual regeneration.
"""

import logging
from typing import Dict, Optional

from plugins.strategies.auth.base import IAuthProvider
from plugins.strategies.context import WriterContext

logger = logging.getLogger(__name__)


class AccessTokenAuthProvider(IAuthProvider):
    """Static access token authentication via configurable header."""

    async def authenticate(self, ctx: WriterContext) -> WriterContext:
        try:
            auth = ctx.auth_context or {}

            # accessToken comes from the Connector document (decrypted by MongoRepository)
            access_token = auth.get("accessToken")
            if not access_token:
                raise ValueError(
                    "Invalid credentials. 'accessToken' is required in auth_context."
                )

            # Base URL resolution order:
            # 1. auth_context.baseUrl (Connector doc override — future-proof)
            # 2. template.api.base_url (per-org WriterConfig template)
            # 3. auth_context.tenantSpace (compose default if only tenant given)
            template = ctx.template if isinstance(ctx.template, dict) else {}
            base_url = (
                auth.get("baseUrl")
                or template.get("base_url")
                or template.get("api", {}).get("base_url")
                or (
                    f"https://{auth.get('tenantSpace')}.admin.api.scayle.cloud/api/admin/v1"
                    if auth.get("tenantSpace")
                    else None
                )
            )

            if not base_url:
                raise ValueError(
                    "base_url not configured. "
                    "Set it via template.api.base_url or auth_context.baseUrl / tenantSpace."
                )

            # Allow template placeholders like {tenantSpace} to be filled from auth_context
            tenant_space = auth.get("tenantSpace")
            if tenant_space and "{tenantSpace}" in base_url:
                base_url = base_url.replace("{tenantSpace}", tenant_space)

            ctx.base_url = base_url.rstrip("/")
            ctx.access_token = access_token
            ctx.headers = self.build_auth_headers(access_token, auth)

            logger.info(f"[AccessTokenAuth] Authenticated, base_url={ctx.base_url}")
            return ctx
        except ValueError:
            raise  # Re-raise validation errors as-is
        except Exception as e:
            logger.error(f"[AccessTokenAuth] Authentication failed: {e}")
            raise ValueError(f"Access token authentication error: {e}") from e

    async def on_auth_failure(self, ctx: WriterContext) -> Optional[str]:
        """Static tokens cannot be refreshed — a 401 means the token is invalid."""
        logger.error(
            "[AccessTokenAuth] 401 Unauthorized — access token is invalid or revoked. "
            "No refresh mechanism available. Regenerate the token and update "
            "the Connector document."
        )
        return None

    def build_auth_headers(self, access_token: str, auth: Dict = None) -> Dict[str, str]:
        """Build auth headers. Header name is configurable via auth_context.header_name."""
        header_name = (auth or {}).get("header_name", "X-Access-Token")
        return {
            header_name: access_token,
            "Content-Type": "application/json",
            "Accept": "application/json",
        }
