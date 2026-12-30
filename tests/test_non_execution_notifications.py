"""Admission-blocked HTTP calls remain non-runs; no broker or notification calls."""
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json

import pytest

from charles_schwab_platform.notifications import unified
from test_unified_notification_storage import fake_gcs as _fake_gcs


@pytest.fixture
def candidate_store(monkeypatch):
    return _fake_gcs.__wrapped__(monkeypatch)

NOW = datetime(2026, 10, 28, 2, tzinfo=timezone.utc)
TARGET = dict(platform_id="schwab", strategy_profile="core", service_name="test-service",
              account_scope="test-scope", account_selector=["test-selector"],
              deployment_selector="test-slot", dry_run_only=False)


def skipped_report():
    return dict(schema_version="runtime_report.v1", platform="schwab", strategy_profile="core",
                service_name="test-service", runtime_target=deepcopy(TARGET), dry_run=False,
                run_id="blocked-request", started_at=NOW.isoformat(), status="skipped", summary={},
                diagnostics={"skip_reason": "runtime_execution_not_admitted"})


def project(report):
    return unified._project_runs([report], expected_target=TARGET, opaque_account_uid="opaque-test",
                                 target_id="target-test", now=NOW)


def test_admission_block_projects_explicit_non_run_with_unknown_counts():
    row = project(skipped_report())["runs"][0]
    assert row["actually_ran"] is False
    assert row["cycle_count"] == 0
    assert row["order_count"] is None and row["fill_count"] is None
    assert row["source_run_id"] == "blocked-request"


@pytest.mark.parametrize("change", ["dry_run", "reason", "counts", "target"])
def test_non_run_does_not_relax_source_or_execution_evidence(change):
    report = skipped_report()
    if change == "dry_run":
        report["dry_run"] = True
    elif change == "reason":
        report["diagnostics"]["skip_reason"] = "unverified"
    elif change == "counts":
        report["summary"]["notification_digest"] = {"order_count": 1}
    else:
        report["runtime_target"]["account_scope"] = "other"
    with pytest.raises(ValueError):
        project(report)


def test_non_run_is_generation_checked_and_idempotent(candidate_store):
    objects, calls, _, base = candidate_store
    env = {**base, "DIGEST_STORE_TARGET": "primary-live"}
    store = unified.GCSNotificationStore(env, client=object())
    payload = project(skipped_report())
    assert unified.persist_projected_candidate(payload, env=env, store=store)
    writes = sum(method == "upload" for method, _, _ in calls)
    assert unified.persist_projected_candidate(payload, env=env, store=store)
    assert sum(method == "upload" for method, _, _ in calls) == writes
    saved = next(json.loads(body) for _, body in objects.values())
    assert len(saved["runs"]) == 1 and saved["runs"][0]["actually_ran"] is False


def test_non_run_conflict_is_not_overwritten(candidate_store):
    _, _, _, base = candidate_store
    env = {**base, "DIGEST_STORE_TARGET": "primary-live"}
    store = unified.GCSNotificationStore(env, client=object())
    payload = project(skipped_report())
    assert unified.persist_projected_candidate(payload, env=env, store=store)
    changed = deepcopy(payload)
    changed["runs"][0].update(actually_ran=True, cycle_count=1)
    with pytest.raises(ValueError):
        unified.persist_projected_candidate(changed, env=env, store=store)


def paused_report():
    return dict(
        schema_version="runtime_report.v1",
        platform="schwab",
        strategy_profile="core",
        service_name="test-service",
        runtime_target=deepcopy(TARGET),
        dry_run=True,
        run_id="paused-run",
        started_at=NOW.isoformat(),
        status="ok",
        errors=[],
        summary={
            "execution_status": "blocked",
            "no_op_reason": "rejected:runtime_risk_limits",
            "notification_digest": {
                "schema_version": "qsl.notification_cycle.v1",
                "dry_run": True,
                "routine": False,
            },
            "notification_events": [{"event_kind": "blocked_run"}],
        },
        diagnostics={
            "runtime_control": {
                "configured": True,
                "ok": True,
                "found": True,
                "trading_enabled": False,
                "observation_role": "paused",
                "execution_mode": "paused",
                "reason": "control_plane_paused",
            }
        },
    )


def test_control_plane_paused_projects_and_persists_canonical_paused_row(candidate_store):
    objects, _, _, base = candidate_store
    env = {**base, "DIGEST_STORE_TARGET": "primary-live"}
    store = unified.GCSNotificationStore(env, client=object())
    payload = project(paused_report())
    row = payload["runs"][0]
    assert row["actually_ran"] is False
    assert row["cycle_count"] == 0
    assert row["status"] == "ok"
    assert row["execution_status"] == "not_run"
    assert row["reason_code"] == "paused"
    assert row["order_count"] is None and row["fill_count"] is None
    assert row["notification_events"] == []
    assert unified.persist_projected_candidate(payload, env=env, store=store)
    saved = next(json.loads(body) for _, body in objects.values())
    assert saved["runs"][0]["reason_code"] == "paused"
    assert saved["runs"][0]["actually_ran"] is False


@pytest.mark.parametrize("mutation", ["status_error", "missing_pause_reason", "live_digest"])
def test_control_plane_paused_fail_closed_rejections(mutation):
    report = paused_report()
    if mutation == "status_error":
        report["status"] = "error"
    elif mutation == "missing_pause_reason":
        report["diagnostics"]["runtime_control"]["reason"] = "control_plane_active"
    else:
        report["summary"]["notification_digest"]["dry_run"] = False
    with pytest.raises(ValueError):
        project(report)


def test_emit_completed_candidates_retains_control_plane_paused_dry_run_report(candidate_store):
    """Completed-window archive export must retain scheduled /run control_plane_paused reports."""
    from quant_platform_kit.common.runtime_control_client import RuntimeControlDecision

    _, _, _, base = candidate_store
    window_time = datetime(2026, 12, 9, 20, 45, 15, tzinfo=timezone.utc)
    export_now = datetime(2026, 12, 10, 10, 30, 0, tzinfo=timezone.utc)
    decision = RuntimeControlDecision(
        configured=True, ok=True, found=True,
        observation_role="paused", execution_mode="paused",
        strategy_profile="core", trading_enabled=False,
        risk_tier=None, revision=1, reason="control_plane_paused",
    )
    paused_rep = {
        "schema_version": "runtime_report.v1",
        "platform": "schwab",
        "strategy_profile": "core",
        "service_name": "test-service",
        "runtime_target": deepcopy(TARGET),
        "dry_run": True,
        "run_id": "scheduled-paused-run",
        "started_at": window_time.isoformat(),
        "finished_at": (window_time + timedelta(seconds=1)).isoformat(),
        "status": "ok",
        "errors": [],
        "summary": {"execution_status": "no_op", "no_op_reason": "control_plane_paused",
                    "broker_submission_done": False, "orders_submitted_count": 0, "orders_pending_count": 0},
        "diagnostics": {
            "runtime_control": decision.to_diagnostics(),
            "skip_reason": "control_plane_paused",
        },
    }
    precheck_rep = {
        "schema_version": "runtime_report.v1",
        "platform": "schwab",
        "strategy_profile": "core",
        "service_name": "test-service",
        "runtime_target": deepcopy(TARGET),
        "dry_run": True,
        "run_id": "precheck-dry-run",
        "started_at": (window_time - timedelta(hours=6)).isoformat(),
        "finished_at": (window_time - timedelta(hours=6) + timedelta(seconds=1)).isoformat(),
        "status": "ok",
        "errors": [],
        "summary": {"execution_status": "no_op", "result": "no_op"},
        "diagnostics": {},
    }
    archive_files = {
        "gs://example-bucket/reports/charles_schwab/core/2026-12/20261209T204515Z.json": paused_rep,
        "gs://example-bucket/reports/charles_schwab/core/2026-12/20261209T144505Z.json": precheck_rep,
    }
    uploaded_payloads: dict[str, dict] = {}
    env = {
        **base,
        "RUNTIME_TARGET_ENABLED": "true",
        "SCHWAB_UNIFIED_NOTIFICATION_ENABLED": "true",
        "RUNTIME_TARGET_JSON": json.dumps(TARGET),
        "EXECUTION_REPORT_GCS_URI": "gs://example-bucket/reports",
        "DIGEST_CANDIDATES_GCS_URI": "gs://example-bucket/candidates",
        "DIGEST_OPAQUE_ACCOUNT_UID": "opaque-test",
        "DIGEST_TARGET_ID": "target-test",
        "DIGEST_STORE_TARGET": "primary-live",
        "DIGEST_NOTIFICATION_SCHEDULE_JSON": json.dumps(
            {"scheduler": {"main_time": "45 15 * * 1-5", "timezone": "America/New_York"}}
        ),
    }

    def fake_read(args):
        if args[0] == "ls":
            return [
                {"url": uri, "metadata": {"updated": rep["finished_at"]}}
                for uri, rep in sorted(archive_files.items())
            ]
        return archive_files[args[-1]]

    result = unified.emit_completed_candidates(
        env,
        now=export_now,
        read=fake_read,
        upload=lambda uri, body: uploaded_payloads.setdefault(uri, json.loads(body)) or True,
    )
    assert result["uploaded"] is True
    assert len(uploaded_payloads) == 1
    exported = next(iter(uploaded_payloads.values()))
    assert len(exported["runs"]) == 1
    row = exported["runs"][0]
    assert row["source_run_id"] == "scheduled-paused-run"
    assert row["actually_ran"] is False
    assert row["status"] == "ok"
    assert row["execution_status"] == "not_run"
    assert row["reason_code"] == "paused"
