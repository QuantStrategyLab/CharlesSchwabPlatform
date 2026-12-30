"""Archived gate evidence through the digest exporter and pinned QRS reader."""
import copy
import json
from datetime import timedelta

import pytest

from charles_schwab_platform.notifications import unified
from quant_platform_kit.common.execution_receipts import build_execution_receipt
from test_notification_approved_gates import CONSECUTIVE, DAILY, execution
from test_notification_qrs_roundtrip import SOURCE_AT, producer as make_producer, qrs_roundtrip


@pytest.fixture
def producer(monkeypatch):
    return make_producer.__wrapped__(monkeypatch)


def archived_run(producer, reasons, *, change=None):
    target = json.loads(producer.env["RUNTIME_TARGET_JSON"])
    target["execution_mode"] = "live"
    producer.env["RUNTIME_TARGET_JSON"] = json.dumps(target)
    data = dict(execution(reasons), orders_submitted_count=0, orders_pending_count=0,
                notification_digest={"schema_version": "qsl.notification_cycle.v1", "order_count": 0,
                                     "fill_count": None, "routine": True, "dry_run": False})
    source = dict(schema_version="runtime_report.v1", platform="charles_schwab", strategy_profile="strategy-a",
        service_name="synthetic-service", runtime_target=target, dry_run=False, errors=[], summary=data,
        status="ok", run_id="synthetic-run", started_at=SOURCE_AT.isoformat(),
        finished_at=(SOURCE_AT + timedelta(minutes=1)).isoformat(),
        runtime_release_receipt={"attestation_state": "self_attested", "strategy_release": {"strategy_revision": "a" * 40}})
    if CONSECUTIVE in reasons:
        data["notification_block_reason"] = copy.deepcopy(CONSECUTIVE)
    if change == "unknown_block":
        data["no_op_reason"] = "unknown_risk_gate"
    if change == "order_error":
        data["order_errors"] = ["synthetic order error"]
        source["errors"].append("synthetic order error")
    source["execution_receipt"] = build_execution_receipt(platform="schwab", strategy_profile="strategy-a",
        strategy_revision="a" * 40, execution_mode="live", outcome="risk_blocked", observed_at=source["finished_at"])
    if change == "missing_receipt":
        source.pop("execution_receipt")
    producer.reports.append(source)
    return source


@pytest.mark.parametrize("reasons", [[DAILY], [CONSECUTIVE], [CONSECUTIVE, DAILY]], ids=["daily", "consecutive", "both"])
@pytest.mark.parametrize("locale", ["zh", "en"])
def test_archived_approved_gates_reach_final_qrs(monkeypatch, tmp_path, producer, reasons, locale):
    source = archived_run(producer, reasons)
    before = copy.deepcopy(source)
    producer.reports.append(copy.deepcopy(source))
    assert producer.export(producer.env)["uploaded"] is True
    output = producer.uploads[-1]
    assert len(output["runs"]) == 1
    assert output["runs"][0]["approved_gate_reasons"] == reasons
    runs, summary, text, receipt, _ = qrs_roundtrip(monkeypatch, tmp_path, [output, copy.deepcopy(output)], locale=locale)
    assert source == before and source["platform"] == "charles_schwab"
    assert summary["immediate_events"] == 0
    assert runs[0]["approved_gate_reasons"] == reasons
    assert receipt["runs"][0]["approved_gate_reasons"] == tuple(reasons)
    assert receipt["run_count"] == 1 and runs[0]["order_count"] == 0
    assert runs[0]["fill_count"] == source["summary"]["notification_digest"].get("fill_count")
    for reason in reasons:
        if reason == DAILY:
            assert ("日亏损上限" if locale == "zh" else "Daily-loss gate") in text
            assert ("80≥60" if locale == "zh" else "80>=60") in text
            assert "2000" in text
        else:
            assert ("连亏熔断" if locale == "zh" else "Consecutive-loss gate") in text
            assert "6>5" in text
    assert ("本轮未下单" if locale == "zh" else "No order this run") in text


@pytest.mark.parametrize("change", ["unknown_block", "missing_receipt", "order_error"])
def test_other_failures_do_not_project_approved_gates(monkeypatch, tmp_path, producer, change):
    source = archived_run(producer, [DAILY], change=change)
    before = copy.deepcopy(source)
    producer.export(producer.env)
    output = producer.uploads[-1]
    assert "approved_gate_reasons" not in output["runs"][0]
    runs, summary, _, receipt, _ = qrs_roundtrip(monkeypatch, tmp_path, [output, copy.deepcopy(output)])
    assert source == before and len(runs) == receipt["run_count"] == 1
    assert not receipt["runs"][0]["approved_gate_reasons"]


@pytest.mark.parametrize("nested_alias", [False, True])
def test_notification_alias_copy_preserves_report_and_all_other_bindings(producer, nested_alias):
    source = archived_run(producer, [DAILY])
    if nested_alias:
        source["runtime_target"]["platform_id"] = "charles_schwab"
    before = copy.deepcopy(source)
    producer.export(producer.env)
    assert source == before
    assert len(producer.uploads[-1]["runs"]) == 1
    for key, wrong in (("strategy_profile", "other"), ("service_name", "other"), ("account_selector", ["other"]),
                       ("account_scope", "other"), ("deployment_selector", "other"), ("dry_run_only", True), ("platform_id", "other")):
        changed = copy.deepcopy(source)
        changed["runtime_target"][key] = wrong
        # Direct validator entry point must reject every non-alias mismatch;
        # archive filtering may skip mismatched protected targets first.
        with pytest.raises(ValueError, match="candidate_source_identity_mismatch"):
            unified._project_runs([changed], expected_target=json.loads(producer.env["RUNTIME_TARGET_JSON"]),
                opaque_account_uid="opaque-a", target_id="target-a", now=SOURCE_AT)
    assert source == before
