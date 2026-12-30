"""Archive projection of acknowledged orders with unknown fills."""
import datetime as dt


def acknowledged_summary():
    return {"execution_status": "pending_reconciliation", "orders_submitted_count": 1,
            "broker_submission_done": True, "orders_pending_count": 1,
            "notification_digest": {"schema_version": "qsl.notification_cycle.v1", "order_count": 1,
                                    "fill_count": None, "routine": True, "dry_run": False}}


def test_archive_projection_preserves_ack_count_and_unknown_fill():
    from charles_schwab_platform.notifications.unified import _project_runs
    now = dt.datetime.now(dt.timezone.utc)
    target = {"platform_id": "schwab", "strategy_profile": "synthetic", "service_name": "synthetic-service",
              "account_scope": "live", "account_selector": ["live"], "deployment_selector": "live", "dry_run_only": False}
    report = {"schema_version": "runtime_report.v1", "platform": "charles_schwab", "strategy_profile": "synthetic",
              "service_name": "synthetic-service", "runtime_target": target, "status": "ok", "dry_run": False,
              "started_at": now.isoformat(), "run_id": "synthetic-run", "errors": [],
              "summary": acknowledged_summary()}
    report["summary"]["routine_observation_counts"] = {"watch": 1}
    rows = _project_runs([report], expected_target=target, opaque_account_uid="synthetic-account", target_id="synthetic-target", now=now)["runs"]
    assert len(rows) == 1
    assert rows[0]["source_run_id"] == "synthetic-run"
    assert rows[0]["order_count"] == 1
    assert rows[0]["fill_count"] is None
    assert rows[0]["execution_status"] == "order_submitted"
    assert rows[0]["routine_observation_counts"] == {"watch": 1}


def test_completed_window_export_reads_schwab_alias_with_bound_target():
    import json
    from charles_schwab_platform.notifications.unified import emit_completed_candidates
    now = dt.datetime(2026, 10, 30, 3, tzinfo=dt.timezone.utc)
    start = dt.datetime(2026, 10, 29, 20, tzinfo=dt.timezone.utc)
    target = {"platform_id": "schwab", "strategy_profile": "synthetic", "service_name": "synthetic-service",
              "account_scope": "live", "account_selector": ["live"], "deployment_selector": "live", "dry_run_only": False}
    report = {"schema_version": "runtime_report.v1", "platform": "charles_schwab", "strategy_profile": "synthetic",
              "service_name": "synthetic-service", "runtime_target": target, "status": "ok", "dry_run": False,
              "started_at": start.isoformat(), "run_id": "synthetic-run", "errors": [],
              "summary": acknowledged_summary()}
    uri = "gs://synthetic-reports/reports/charles_schwab/synthetic/2026-10/run.json"
    env = {"RUNTIME_TARGET_ENABLED": "true", "RUNTIME_TARGET_JSON": json.dumps(target),
           "EXECUTION_REPORT_GCS_URI": "gs://synthetic-reports/reports", "DIGEST_CANDIDATES_GCS_URI": "gs://synthetic-output/candidates",
           "DIGEST_STORE_TARGET": "synthetic", "DIGEST_OPAQUE_ACCOUNT_UID": "opaque", "DIGEST_TARGET_ID": "target"}
    listed, uploaded = [], []
    def read(args):
        if args[0] == "ls":
            listed.append(args[-1])
            return [{"url": uri, "metadata": {"updated": start.isoformat()}}] if "/2026-10/" in args[-1] else []
        assert args == ["cat", uri]
        return report
    result = emit_completed_candidates(env, now=now, read=read, upload=lambda uri, body: uploaded.append((uri, json.loads(body))))
    assert result["uploaded"] is True
    assert all("/charles_schwab/" in path for path in listed)
    assert len(uploaded) == 1 and uploaded[0][1]["runs"][0]["order_count"] == 1
    assert uploaded[0][1]["runs"][0]["fill_count"] is None
