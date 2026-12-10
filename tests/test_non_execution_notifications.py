"""Admission-blocked HTTP calls remain non-runs; no broker or notification calls."""
import ast
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from types import SimpleNamespace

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


@pytest.mark.parametrize("enabled,persist_fails", [(False, False), (True, False), (True, True)])
def test_actual_early_guard_persists_only_when_enabled_and_never_builds_client(monkeypatch, enabled, persist_fails):
    source = Path(__file__).resolve().parents[1] / "src" / "charles_schwab_platform" / "http_routes.py"
    node = next(x for x in ast.parse(source.read_text()).body if isinstance(x, ast.FunctionDef) and x.name == "_handle_schwab_cycle")
    calls = []
    monkeypatch.setattr(unified, "enabled", lambda: enabled)
    monkeypatch.setattr(unified, "persist_completed_report", lambda report: calls.append(("candidate", deepcopy(report))))

    def persist(report):
        calls.append(("archive", deepcopy(report)))
        if persist_fails:
            raise RuntimeError("private archive failure")
        return "synthetic-archive-ack"

    reporting = SimpleNamespace(build_log_context=lambda: object())
    surface = {
        "RUNTIME_SETTINGS": SimpleNamespace(runtime_target_enabled=False),
        "build_composer": lambda: SimpleNamespace(build_reporting_adapters=lambda: reporting),
        "build_execution_report": lambda context: skipped_report(),
        "finalize_runtime_report": lambda report, **values: report.update(values),
        "_runtime_revision_diagnostics": lambda **values: values,
        "persist_execution_report": persist,
        "run_strategy_core": lambda *args, **kwargs: pytest.fail("guard called strategy"),
    }

    def entry():
        return SimpleNamespace(**surface)

    namespace = {"entry": entry, **surface}
    exec(compile(ast.Module(body=[node], type_ignores=[]), str(source), "exec"), namespace)
    assert namespace["_handle_schwab_cycle"]() == ("Runtime Target Disabled", 200)
    assert [kind for kind, _ in calls] == ([] if not enabled else ["archive"] if persist_fails else ["archive", "candidate"])
    if enabled:
        assert calls[0][1]["status"] == "skipped"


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


def test_resolve_cycle_report_status_clean_pause_and_fail_closed_guards():
    from charles_schwab_platform.application.runtime_control_client import RuntimeControlDecision
    from charles_schwab_platform.application.runtime_report_summary import resolve_cycle_report_status

    paused_decision = RuntimeControlDecision(
        configured=True, ok=True, found=True, observation_role="paused",
        execution_mode="paused", strategy_profile="core", trading_enabled=False,
        risk_tier=None, revision=1, reason="control_plane_paused",
    )
    base_report = paused_report()
    base_summary = {"execution_status": "blocked", "orders_submitted_count": 0, "orders_pending_count": 0}
    assert resolve_cycle_report_status(base_report, base_summary, control_decision=paused_decision) == "ok"

    snapshot_decision = RuntimeControlDecision(
        configured=True, ok=True, found=True, observation_role="snapshot_only",
        execution_mode="snapshot_only", strategy_profile="core", trading_enabled=False,
        risk_tier=None, revision=1, reason="control_plane_snapshot_only",
    )
    snapshot_report = deepcopy(base_report)
    snapshot_report["diagnostics"]["runtime_control"].update(
        observation_role="snapshot_only", execution_mode="snapshot_only",
        reason="control_plane_snapshot_only",
    )
    assert resolve_cycle_report_status(snapshot_report, base_summary, control_decision=snapshot_decision) == "ok"

    # Fail-closed mutations must keep outer status='error' for blocked/error summaries
    fail_cases = [
        ({**deepcopy(base_report), "dry_run": False}, base_summary, paused_decision),
        ({**deepcopy(base_report), "errors": [{"message": "boom"}]}, base_summary, paused_decision),
        ({**deepcopy(base_report), "error_summary": {"errors": ["nested"]}}, base_summary, paused_decision),
        (base_report, {**base_summary, "orders_submitted_count": 1}, paused_decision),
        (base_report, {**base_summary, "orders_pending_count": 1}, paused_decision),
        (base_report, {**base_summary, "broker_submission_done": True}, paused_decision),
        (base_report, {**base_summary, "auth_expired": True}, paused_decision),
        (base_report, {**base_summary, "error": "strategy_failed"}, paused_decision),
        (base_report, {**base_summary, "execution_status": "error"}, paused_decision),
        (base_report, {**base_summary, "execution_status": "failed"}, paused_decision),
        (
            base_report,
            base_summary,
            RuntimeControlDecision(
                configured=True, ok=True, found=False, observation_role="paused",
                execution_mode="paused", strategy_profile="core", trading_enabled=False,
                risk_tier=None, revision=1, reason="account_not_found_in_control_plane",
            ),
        ),
    ]
    for mutated_report, mutated_summary, decision in fail_cases:
        assert resolve_cycle_report_status(mutated_report, mutated_summary, control_decision=decision) == "error"

    # Pending reconciliation is never treated as a clean pause override
    from charles_schwab_platform.application.runtime_report_summary import is_clean_control_paused_cycle
    assert is_clean_control_paused_cycle(
        base_report,
        {**base_summary, "execution_status": "pending_reconciliation", "orders_pending_count": 1},
        control_decision=paused_decision,
    ) is False


@pytest.mark.parametrize(
    ("is_paused", "summary_extra", "expected_status"),
    [
        (True, {}, "ok"),
        (False, {}, "error"),
        (True, {"orders_submitted_count": 1}, "error"),
        (True, {"orders_pending_count": 1}, "error"),
        (True, {"auth_expired": True}, "error"),
    ],
)
def test_handle_schwab_cycle_route_finalizes_clean_pause_and_fails_closed(
    monkeypatch, is_paused, summary_extra, expected_status
):
    from charles_schwab_platform.application.runtime_control_client import RuntimeControlDecision

    source = Path(__file__).resolve().parents[1] / "src" / "charles_schwab_platform" / "http_routes.py"
    node = next(
        x for x in ast.parse(source.read_text()).body
        if isinstance(x, ast.FunctionDef) and x.name == "_handle_schwab_cycle"
    )
    finalized = []
    decision = RuntimeControlDecision(
        configured=True, ok=True, found=True,
        observation_role="paused" if is_paused else "active",
        execution_mode="paused" if is_paused else "live",
        strategy_profile="core", trading_enabled=not is_paused,
        risk_tier=None, revision=1,
        reason="control_plane_paused" if is_paused else "control_plane_active",
    )
    report_obj = paused_report()
    report_obj["dry_run"] = is_paused
    report_obj["diagnostics"] = {}
    summary = {"execution_status": "blocked", "orders_submitted_count": 0, "orders_pending_count": 0, **summary_extra}
    reporting = SimpleNamespace(build_log_context=lambda: object())
    composer = SimpleNamespace(build_reporting_adapters=lambda: reporting, build_client=lambda: object())
    fake_entry = SimpleNamespace(
        RUNTIME_SETTINGS=SimpleNamespace(runtime_target_enabled=True, runtime_target=None),
        STRATEGY_PROFILE="core",
        SERVICE_NAME="test-service",
        build_composer=lambda **_kw: composer,
        build_execution_report=lambda _ctx, dry_run_only_override=None: report_obj,
        signal_provenance=SimpleNamespace(reset=lambda: None, snapshot=lambda: None),
        load_strategy_plugin_signals=lambda *_a, **_kw: ((), None),
        attach_strategy_plugin_report=lambda *_a, **_kw: None,
        _schwab_market_open_now=lambda: (True, None),
        _schwab_force_run_env=lambda: True,
        log_runtime_event=lambda *_a, **_kw: None,
        dca_execution_unsupported_reason=lambda *_a, **_kw: None,
        publish_strategy_plugin_alerts=lambda *_a, **_kw: None,
        run_strategy_core=lambda *_a, **_kw: SimpleNamespace(execution=summary, allocation={}, submitted_orders=(), trade_logs=()),
        _signal_diagnostics_from_result=lambda *_a, **_kw: {},
        build_signal_snapshot=lambda **_kw: {},
        _has_signal_snapshot_details=lambda *_a, **_kw: False,
        _summarize_cycle_result_for_report=lambda *_a, **_kw: dict(summary),
        attach_cycle_execution_receipt=lambda *_a, **_kw: None,
        _runtime_revision_diagnostics=lambda **_kw: {},
        finalize_runtime_report=lambda rep, **kw: finalized.append(kw["status"]) or rep.update(kw),
        attach_signal_data_provenance=lambda *_a, **_kw: None,
        attach_terminal_fallback_execution_receipt=lambda *_a, **_kw: None,
        persist_execution_report=lambda *_a, **_kw: "synthetic-report-path",
        _report_requires_digest_coverage=lambda *_a, **_kw: False,
    )
    monkeypatch.setattr(unified, "persist_completed_report", lambda *_a, **_kw: True)
    namespace = {
        "entry": lambda: fake_entry,
        "_apply_runtime_control_gate": lambda *_a, **_kw: (True if is_paused else None, decision),
        "os": __import__("os"),
    }
    exec(compile(ast.Module(body=[node], type_ignores=[]), str(source), "exec"), namespace)
    body, code = namespace["_handle_schwab_cycle"](dry_run_only_override=False)
    assert (body, code) == ("OK", 200)
    assert finalized == [expected_status]


def _exercise_explicit_pause_early_exit(monkeypatch, decision, *, run_id):
    source = Path(__file__).resolve().parents[1] / "src" / "charles_schwab_platform" / "http_routes.py"
    node = next(
        x for x in ast.parse(source.read_text()).body
        if isinstance(x, ast.FunctionDef) and x.name == "_handle_schwab_cycle"
    )
    report_obj = {
        "schema_version": "runtime_report.v1",
        "platform": "schwab",
        "strategy_profile": "core",
        "service_name": "test-service",
        "runtime_target": deepcopy(TARGET),
        "dry_run": True,
        "run_id": run_id,
        "started_at": NOW.isoformat(),
        "finished_at": (NOW + timedelta(seconds=1)).isoformat(),
        "errors": [],
        "diagnostics": {},
        "summary": {},
    }
    persisted = []
    candidates = []
    coverage_alerts = []
    reporting = SimpleNamespace(build_log_context=lambda: object())
    composer = SimpleNamespace(
        build_reporting_adapters=lambda: reporting,
        build_client=lambda: pytest.fail("explicit pause early exit must not build Schwab client"),
    )
    fake_entry = SimpleNamespace(
        RUNTIME_SETTINGS=SimpleNamespace(runtime_target_enabled=True, runtime_target=None),
        STRATEGY_PROFILE="core",
        SERVICE_NAME="test-service",
        build_composer=lambda **_kw: composer,
        build_execution_report=lambda _ctx, dry_run_only_override=None: report_obj,
        signal_provenance=SimpleNamespace(reset=lambda: None, snapshot=lambda: None),
        load_strategy_plugin_signals=lambda *_a, **_kw: pytest.fail("explicit pause early exit must not load plugins"),
        attach_strategy_plugin_report=lambda *_a, **_kw: None,
        log_runtime_event=lambda *_a, **_kw: None,
        run_strategy_core=lambda *_a, **_kw: pytest.fail("explicit pause early exit must not run strategy"),
        _runtime_revision_diagnostics=lambda **kw: dict(kw),
        finalize_runtime_report=lambda rep, **kw: rep.update(
            status=kw["status"],
            summary=kw["summary"],
            diagnostics={**(rep.get("diagnostics") or {}), **(kw.get("diagnostics") or {})},
        ),
        attach_signal_data_provenance=lambda *_a, **_kw: None,
        attach_terminal_fallback_execution_receipt=lambda *_a, **_kw: None,
        persist_execution_report=lambda rep, **_kw: persisted.append(deepcopy(rep)) or "synthetic-report-path",
        _report_requires_digest_coverage=lambda rep: True,
        _notify_digest_coverage_failure=lambda: coverage_alerts.append(True),
    )
    monkeypatch.setattr(unified, "persist_completed_report", lambda rep: candidates.append(deepcopy(rep)) or True)
    namespace = {
        "entry": lambda: fake_entry,
        "_apply_runtime_control_gate": lambda *_a, **_kw: (True, decision),
        "os": __import__("os"),
    }
    exec(compile(ast.Module(body=[node], type_ignores=[]), str(source), "exec"), namespace)
    body, code = namespace["_handle_schwab_cycle"]()
    return body, code, persisted, candidates, coverage_alerts


def test_handle_schwab_cycle_control_plane_paused_early_exits_and_passes_heartbeat(monkeypatch):
    from charles_schwab_platform.application.runtime_control_client import RuntimeControlDecision
    from scripts import execution_report_heartbeat as heartbeat

    decision = RuntimeControlDecision(
        configured=True, ok=True, found=True,
        observation_role="paused", execution_mode="paused",
        strategy_profile="core", trading_enabled=False,
        risk_tier=None, revision=1, reason="control_plane_paused",
    )
    body, code, persisted, candidates, coverage_alerts = _exercise_explicit_pause_early_exit(
        monkeypatch, decision, run_id="schwab-paused-early-exit",
    )
    assert (body, code) == ("Control Plane Paused", 200)
    assert coverage_alerts == []
    assert len(persisted) == 1 and len(candidates) == 1
    rep = persisted[0]
    assert rep["status"] == "ok"
    assert rep["summary"]["execution_status"] == "no_op"
    assert rep["summary"]["no_op_reason"] == "control_plane_paused"
    # Projection produces canonical paused row
    projected = project(rep)["runs"][0]
    assert projected["actually_ran"] is False
    assert projected["status"] == "ok"
    assert projected["execution_status"] == "not_run"
    assert projected["reason_code"] == "paused"
    assert projected["notification_events"] == []
    # Heartbeat accepts and quiets the paused report without alerts
    assert heartbeat._is_accepted_report(rep)[0] is True
    assert heartbeat._is_quiet_report(rep, now=NOW + timedelta(minutes=1)) is True


def test_handle_schwab_cycle_snapshot_only_early_exits_and_passes_heartbeat(monkeypatch):
    from charles_schwab_platform.application.runtime_control_client import (
        RuntimeControlDecision,
        is_explicit_control_plane_pause,
    )
    from scripts import execution_report_heartbeat as heartbeat

    decision = RuntimeControlDecision(
        configured=True, ok=True, found=True,
        observation_role="snapshot_only", execution_mode="snapshot_only",
        strategy_profile="core", trading_enabled=False,
        risk_tier=None, revision=1, reason="control_plane_snapshot_only",
    )
    assert is_explicit_control_plane_pause(decision) is True
    body, code, persisted, candidates, coverage_alerts = _exercise_explicit_pause_early_exit(
        monkeypatch, decision, run_id="schwab-snapshot-only-early-exit",
    )
    assert (body, code) == ("Control Plane Paused", 200)
    assert coverage_alerts == []
    assert len(persisted) == 1 and len(candidates) == 1
    rep = persisted[0]
    assert rep["status"] == "ok"
    assert rep["summary"]["execution_status"] == "no_op"
    assert rep["diagnostics"]["runtime_control"]["observation_role"] == "snapshot_only"
    # Projection folds explicit snapshot-only into the canonical paused row
    projected = project(rep)["runs"][0]
    assert projected["actually_ran"] is False
    assert projected["status"] == "ok"
    assert projected["execution_status"] == "not_run"
    assert projected["reason_code"] == "paused"
    assert projected["notification_events"] == []
    # Heartbeat accepts and quiets the snapshot-only report without alerts
    assert heartbeat._is_accepted_report(rep)[0] is True
    assert heartbeat._is_quiet_report(rep, now=NOW + timedelta(minutes=1)) is True


@pytest.mark.parametrize(
    ("override", "decision_kwargs"),
    [
        # Explicit /dry-run drill must still execute strategy even when Console confirms control_plane_paused
        (True, {"ok": True, "found": True, "trading_enabled": False, "observation_role": "paused", "reason": "control_plane_paused"}),
        (None, {"ok": False, "found": False, "trading_enabled": False, "observation_role": "paused", "reason": "control_plane_unreachable"}),
        (None, {"ok": True, "found": False, "trading_enabled": False, "observation_role": "paused", "reason": "account_not_found_in_control_plane"}),
        (None, {"ok": True, "found": True, "trading_enabled": True, "observation_role": "paused", "reason": "control_plane_paused"}),
        (None, {"ok": True, "found": True, "trading_enabled": False, "observation_role": "active", "reason": "control_plane_paused"}),
        (None, {"ok": True, "found": True, "trading_enabled": False, "observation_role": "paused", "reason": "paused"}),
    ],
)
def test_handle_schwab_cycle_does_not_early_exit_on_drill_or_control_errors(monkeypatch, override, decision_kwargs):
    from charles_schwab_platform.application.runtime_control_client import RuntimeControlDecision

    source = Path(__file__).resolve().parents[1] / "src" / "charles_schwab_platform" / "http_routes.py"
    node = next(
        x for x in ast.parse(source.read_text()).body
        if isinstance(x, ast.FunctionDef) and x.name == "_handle_schwab_cycle"
    )
    decision = RuntimeControlDecision(
        configured=True, execution_mode="paused",
        strategy_profile="core", risk_tier=None, revision=1,
        **decision_kwargs,
    )
    strategy_called = []
    report_obj = paused_report()
    report_obj["diagnostics"] = {}
    summary = {"execution_status": "no_op", "orders_submitted_count": 0, "orders_pending_count": 0}
    reporting = SimpleNamespace(build_log_context=lambda: object())
    composer = SimpleNamespace(build_reporting_adapters=lambda: reporting, build_client=lambda: object())
    fake_entry = SimpleNamespace(
        RUNTIME_SETTINGS=SimpleNamespace(runtime_target_enabled=True, runtime_target=None),
        STRATEGY_PROFILE="core",
        SERVICE_NAME="test-service",
        build_composer=lambda **_kw: composer,
        build_execution_report=lambda _ctx, dry_run_only_override=None: report_obj,
        signal_provenance=SimpleNamespace(reset=lambda: None, snapshot=lambda: None),
        load_strategy_plugin_signals=lambda *_a, **_kw: ((), None),
        attach_strategy_plugin_report=lambda *_a, **_kw: None,
        _schwab_market_open_now=lambda: (True, None),
        _schwab_force_run_env=lambda: True,
        log_runtime_event=lambda *_a, **_kw: None,
        dca_execution_unsupported_reason=lambda *_a, **_kw: None,
        publish_strategy_plugin_alerts=lambda *_a, **_kw: None,
        run_strategy_core=lambda *_a, **_kw: strategy_called.append(True) or SimpleNamespace(
            execution=summary, allocation={}, submitted_orders=(), trade_logs=()
        ),
        _signal_diagnostics_from_result=lambda *_a, **_kw: {},
        build_signal_snapshot=lambda **_kw: {},
        _has_signal_snapshot_details=lambda *_a, **_kw: False,
        _summarize_cycle_result_for_report=lambda *_a, **_kw: dict(summary),
        attach_cycle_execution_receipt=lambda *_a, **_kw: None,
        _runtime_revision_diagnostics=lambda **_kw: {},
        finalize_runtime_report=lambda rep, **kw: rep.update(kw),
        attach_signal_data_provenance=lambda *_a, **_kw: None,
        attach_terminal_fallback_execution_receipt=lambda *_a, **_kw: None,
        persist_execution_report=lambda *_a, **_kw: "synthetic-report-path",
        _report_requires_digest_coverage=lambda *_a, **_kw: False,
    )
    monkeypatch.setattr(unified, "persist_completed_report", lambda *_a, **_kw: True)
    namespace = {
        "entry": lambda: fake_entry,
        "_apply_runtime_control_gate": lambda *_a, **_kw: (True, decision),
        "os": __import__("os"),
    }
    exec(compile(ast.Module(body=[node], type_ignores=[]), str(source), "exec"), namespace)
    _body, code = namespace["_handle_schwab_cycle"](dry_run_only_override=override)
    assert code == 200
    assert strategy_called == [True]


@pytest.mark.parametrize(
    ("observation_role", "reason"),
    [
        ("paused", "control_plane_paused"),
        ("snapshot_only", "control_plane_snapshot_only"),
    ],
)
def test_real_explicit_pause_report_requires_digest_coverage_and_persists_canonical_candidate(
    candidate_store, monkeypatch, observation_role, reason,
):
    from charles_schwab_platform import notifications_runtime
    from charles_schwab_platform.application.runtime_control_client import RuntimeControlDecision
    from charles_schwab_platform.application.runtime_report_summary import build_control_plane_paused_summary

    objects, _, _, base = candidate_store
    env = {
        **base,
        "RUNTIME_TARGET_ENABLED": "true",
        "SCHWAB_UNIFIED_NOTIFICATION_ENABLED": "true",
        "RUNTIME_TARGET_JSON": json.dumps(TARGET),
        "DIGEST_OPAQUE_ACCOUNT_UID": "opaque-test",
        "DIGEST_TARGET_ID": "target-test",
        "DIGEST_STORE_TARGET": "primary-live",
    }
    decision = RuntimeControlDecision(
        configured=True, ok=True, found=True,
        observation_role=observation_role, execution_mode=observation_role,
        strategy_profile="core", trading_enabled=False,
        risk_tier=None, revision=1, reason=reason,
    )
    rep = {
        "schema_version": "runtime_report.v1",
        "platform": "schwab",
        "strategy_profile": "core",
        "service_name": "test-service",
        "runtime_target": deepcopy(TARGET),
        "dry_run": True,
        "run_id": f"real-{observation_role}-coverage-run",
        "started_at": NOW.isoformat(),
        "finished_at": (NOW + timedelta(seconds=1)).isoformat(),
        "status": "ok",
        "errors": [],
        "summary": build_control_plane_paused_summary(),
        "diagnostics": {"runtime_control": decision.to_diagnostics(), "skip_reason": reason},
    }
    # Real _report_requires_digest_coverage returns True for a clean explicit pause
    # and False on error/unpaused evidence.
    assert notifications_runtime._report_requires_digest_coverage(rep) is True
    assert notifications_runtime._report_requires_digest_coverage({**rep, "status": "error"}) is False
    assert notifications_runtime._report_requires_digest_coverage({**rep, "diagnostics": {}}) is False
    # Real persist_completed_report writes the canonical paused candidate to store.
    class _FixedDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return NOW + timedelta(seconds=5)

    monkeypatch.setattr(unified, "datetime", _FixedDateTime)
    store = unified.GCSNotificationStore(env, client=object())
    assert unified.persist_completed_report(rep, env=env, store=store) is True
    saved = next(json.loads(body) for _, body in objects.values())
    assert len(saved["runs"]) == 1
    assert saved["runs"][0]["actually_ran"] is False
    assert saved["runs"][0]["status"] == "ok"
    assert saved["runs"][0]["execution_status"] == "not_run"
    assert saved["runs"][0]["reason_code"] == "paused"
    assert saved["runs"][0]["notification_events"] == []


def test_emit_completed_candidates_retains_control_plane_paused_dry_run_report(candidate_store):
    """Completed-window archive export must retain scheduled /run control_plane_paused reports."""
    from charles_schwab_platform.application.runtime_control_client import RuntimeControlDecision
    from charles_schwab_platform.application.runtime_report_summary import build_control_plane_paused_summary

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
        "summary": build_control_plane_paused_summary(),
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
