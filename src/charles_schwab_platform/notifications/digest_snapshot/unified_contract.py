"""Compatibility re-export of QuantPlatformKit's notification contract.

The implementation lives in the pinned QuantPlatformKit dependency. This
module remains as the Schwab import path so callers and tests do not need to
change while the duplicated source snapshot is removed.
"""

from __future__ import annotations

from quant_platform_kit.notifications.unified_contract import (
    EVENT_KINDS,
    ORDER_EVENT_KINDS,
    ROUTINE_EVENT_KINDS,
    SGT,
    BusinessWindow,
    CandidatePersistenceError,
    IncidentDecision,
    IncidentMarkerStore,
    IncidentTracker,
    NotificationEvent,
    Route,
    RoutingResult,
    _digest,
    _identity_present,
    effective_notification_mode,
    order_identity_digest,
    route_notification_event,
    routine_dedupe_key,
    select_notification_route,
    sgt_business_window,
    unified_notification_enabled,
)

__all__ = [
    "BusinessWindow",
    "CandidatePersistenceError",
    "EVENT_KINDS",
    "IncidentDecision",
    "IncidentMarkerStore",
    "IncidentTracker",
    "NotificationEvent",
    "ORDER_EVENT_KINDS",
    "ROUTINE_EVENT_KINDS",
    "Route",
    "RoutingResult",
    "SGT",
    "effective_notification_mode",
    "order_identity_digest",
    "route_notification_event",
    "routine_dedupe_key",
    "select_notification_route",
    "sgt_business_window",
    "unified_notification_enabled",
]
