"""
Shared context objects passed through the REST writer pipeline.

WriterContext carries all state needed by the strategy and hooks.
HookResult allows hooks to short-circuit the pipeline or modify the record.
"""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

import requests


@dataclass
class WriterContext:
    """Shared mutable context passed through every stage of the writer pipeline.

    The strategy populates base fields; hooks can read/write `metadata`
    to share state across hook calls within a single record push.
    """

    # --- Core fields (set by the strategy from the caller) ---
    record: Dict[str, Any]
    template: Dict[str, Any]
    entity: str
    auth_context: Dict[str, Any]
    connector_name: str
    operation: str
    event_type: Optional[str]
    item_id: Optional[str]
    run_id: Optional[str]
    db_name: Optional[str]
    webhook_source: Optional[str]

    # --- Resolved at runtime by the strategy ---
    resolved_destination_id: Optional[str] = None
    access_token: Optional[str] = None
    base_url: Optional[str] = None
    headers: Dict[str, str] = field(default_factory=dict)

    # --- HTTP session (shared across records within a single push call) ---
    session: Optional[requests.Session] = None

    # --- Hook-managed state (hooks can store arbitrary data here) ---
    # Examples: variant_meta, domain_config, oauth1_auth object, etc.
    metadata: Dict[str, Any] = field(default_factory=dict)

    # --- Entity configuration from template ---
    entity_cfg: Optional[Dict[str, Any]] = None


@dataclass
class HookResult:
    """Return value from hooks that can short-circuit the pipeline.

    If `proceed` is False, the strategy stops processing this record
    and returns `result` to the caller.
    """

    proceed: bool = True
    result: Optional[Dict[str, Any]] = None

    @staticmethod
    def skip(result: Dict[str, Any]) -> "HookResult":
        """Convenience: skip further processing and return a custom result."""
        return HookResult(proceed=False, result=result)

    @staticmethod
    def cont() -> "HookResult":
        """Convenience: continue processing."""
        return HookResult(proceed=True)
