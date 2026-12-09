"""Compatibility re-export of QuantPlatformKit's routine digest routing.

The implementation lives in the pinned QuantPlatformKit dependency. This
module remains as the Schwab import path so callers and tests do not need to
change while the duplicated source snapshot is removed.
"""

from __future__ import annotations

from quant_platform_kit.notifications.digest_routing import (
    daily_digest_enabled,
    defer_routine_cycle_to_digest,
    immediate_plugin_signals,
    routine_notification,
)

__all__ = [
    "daily_digest_enabled",
    "defer_routine_cycle_to_digest",
    "immediate_plugin_signals",
    "routine_notification",
]
