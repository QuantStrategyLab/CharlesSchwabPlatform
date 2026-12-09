"""Thin Schwab adapter delegating digest-candidate projection to QuantPlatformKit."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime

from quant_platform_kit.notifications.digest_candidates import (
    _ROUTINE_ACTIONS,
    _ROUTINE_ROUTES,
    cycle_evidence,
    project_reports as _qpk_project_reports,
    routine_observation_counts,
    summary_evidence,
)


def project_reports(
    reports: Sequence[Mapping],
    *,
    expected_target: Mapping,
    opaque_account_uid: str,
    target_id: str,
    now: datetime,
) -> dict:
    """Project Schwab reports via QuantPlatformKit with Schwab block-reason hook."""
    annotator = None
    if expected_target.get("platform_id") == "schwab":
        from charles_schwab_platform.notifications.block_reason import latest_block_reason
        from charles_schwab_platform.notifications.report_projection_support import project_run_summary as _run

        def _annotate(sources: Sequence[Mapping]):
            return latest_block_reason(
                {"conflicts": [], "runs": [_run(report, now) for report in sources]},
                sources,
            )

        annotator = _annotate
    return _qpk_project_reports(
        reports,
        expected_target=expected_target,
        opaque_account_uid=opaque_account_uid,
        target_id=target_id,
        now=now,
        annotate_block_reason=annotator,
    )


__all__ = [
    "_ROUTINE_ACTIONS",
    "_ROUTINE_ROUTES",
    "cycle_evidence",
    "project_reports",
    "routine_observation_counts",
    "summary_evidence",
]
