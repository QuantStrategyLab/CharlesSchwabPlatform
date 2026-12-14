"""Quiet-skip policy for the scheduled Schwab account-facts sync outside probe hours."""

from __future__ import annotations

from datetime import datetime
from zoneinfo import ZoneInfo

_QUIET_REASONS = frozenset({"report_unavailable", "probe_report_stale", "observation_out_of_window"})
QUIET_MESSAGE = "skipped:probe_not_due_market_closed"


def probe_not_due(now: datetime) -> bool:
    """True while no fresh probe report can exist: weekends and Monday before the 09:35 ET probe."""
    eastern = now.astimezone(ZoneInfo("America/New_York"))
    return eastern.weekday() >= 5 or (eastern.weekday() == 0 and (eastern.hour, eastern.minute) < (9, 35))


def finish_skipped(scheduled: bool, now: datetime, message: str, reason: object) -> int:
    """Print the skip and return the exit code: 0 only for scheduled runs when no probe is due."""
    if scheduled and reason in _QUIET_REASONS and probe_not_due(now):
        print(QUIET_MESSAGE)
        return 0
    print(message)
    return 2
