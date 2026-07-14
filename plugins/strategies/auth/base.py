"""
Abstract base class for authentication providers.

Each provider knows how to:
  1. Build the initial auth headers and base URL
  2. Refresh credentials on 401 (if applicable)
  3. Update headers after a credential refresh
"""

from abc import ABC, abstractmethod
from typing import Any, Dict, Optional, Tuple

from plugins.strategies.context import WriterContext


class IAuthProvider(ABC):
    """Interface for authentication providers used by RestWriterStrategy."""

    @abstractmethod
    async def authenticate(self, ctx: WriterContext) -> WriterContext:
        """Resolve credentials, set ctx.headers, ctx.base_url, ctx.access_token.

        This is called once at the start of a push() call and applies
        to all records in the batch.

        Args:
            ctx: Writer context with auth_context and template populated.

        Returns:
            The same ctx with headers, base_url, and access_token populated.
        """
        pass

    @abstractmethod
    async def on_auth_failure(self, ctx: WriterContext) -> Optional[str]:
        """Called when the destination returns 401.

        Should attempt to refresh the credential (e.g., OAuth2 token refresh).

        Args:
            ctx: Current writer context.

        Returns:
            New access token string if refresh succeeded, None otherwise.
        """
        pass

    @abstractmethod
    def build_auth_headers(self, access_token: str) -> Dict[str, str]:
        """Build the auth-specific portion of HTTP headers given a token.

        This is called after on_auth_failure() to rebuild headers with
        the fresh token.
        """
        pass
