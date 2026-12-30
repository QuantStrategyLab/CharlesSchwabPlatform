"""Approved risk reasons in archived reports."""
import copy
from datetime import datetime, timezone

import pytest

from charles_schwab_platform.notifications import unified
from charles_schwab_platform.notifications.approved_gates import approved_block_reasons, report_gate_reasons
from test_runtime_daily_report_projection import report

NOW = datetime(2026, 10, 5, 13, tzinfo=timezone.utc)
CONSECUTIVE = dict(reason_code="consecutive_loss_limit_exceeded", observed_value=6, limit=5)
DAILY = dict(reason_code="daily_loss_limit_exceeded", observed_value=80, limit=60, equity_usd=2000)


def execution(reasons):
    return dict(execution_status="blocked", no_op_reason="strategy_risk_rejected",
        broker_submission_done=False, notification_approved_gates=copy.deepcopy(reasons))


def source_report(reasons):
    summary = dict(execution(reasons), orders_submitted_count=0, orders_pending_count=0)
    source = report("risk_blocked", started_at="2026-10-05T12:00:00Z", finished_at="2026-10-05T12:01:00Z", summary=summary)
    source["runtime_target"].update(platform_id="schwab", service_name=source["service_name"],
        deployment_selector="synthetic-slot", dry_run_only=False)
    return source


@pytest.mark.parametrize("outer_status", ["ok", "error"])
@pytest.mark.parametrize("reasons", [[CONSECUTIVE], [DAILY], [CONSECUTIVE, DAILY]])
def test_archive_projects_approved_block_receipt(reasons, outer_status):
    source = source_report(reasons)
    source["status"] = outer_status
    assert report_gate_reasons(source, observed_at=NOW) == reasons
    projection = unified._project_runs([source], expected_target=source["runtime_target"],
        opaque_account_uid="fake-opaque", target_id="fake-target", now=NOW)
    assert projection["runs"][0]["approved_gate_reasons"] == reasons


@pytest.mark.parametrize("key", ["fail_reason", "plugin_error", "persistence_error", "market_data_retry_required", "notification_error"])
def test_approved_gate_cannot_hide_other_execution_failures(key):
    value = execution([CONSECUTIVE])
    value[key] = "synthetic unrelated issue"
    assert approved_block_reasons(value, order_count=0) == []
    value = execution([CONSECUTIVE])
    value["signal_metadata"] = {key: "synthetic unrelated issue"}
    assert approved_block_reasons(value, order_count=0) == []
