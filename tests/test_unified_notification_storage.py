import copy
import datetime as dt
import json

import pytest
from google.api_core.exceptions import NotFound, PreconditionFailed
from google.cloud import storage

from charles_schwab_platform.notifications import unified
from charles_schwab_platform.notifications.digest_snapshot.unified_contract import NotificationEvent

NOW = dt.datetime(2026, 10, 16, 19, 45, tzinfo=dt.timezone.utc)


@pytest.fixture
def fake_gcs(monkeypatch):
    objects, calls = {}, []
    failures = {"lose_marker_response": False}

    class Blob:
        def __init__(self, uri):
            self.uri = uri
            self.generation = None

        def reload(self, **kwargs):
            calls.append(("reload", self.uri, kwargs))
            if self.uri not in objects:
                raise NotFound("synthetic missing object")
            self.generation = objects[self.uri][0]

        def download_as_text(self, **kwargs):
            calls.append(("download", self.uri, kwargs))
            generation, body = objects[self.uri]
            if kwargs.get("if_generation_match", generation) != generation:
                raise PreconditionFailed("synthetic conflict")
            return body

        def upload_from_string(self, body, **kwargs):
            calls.append(("upload", self.uri, kwargs))
            current = objects.get(self.uri, (0, None))[0]
            if kwargs.get("if_generation_match", current) != current:
                raise PreconditionFailed("synthetic conflict")
            objects[self.uri] = (current + 1, body)
            if failures["lose_marker_response"] and "/notification-markers/" in self.uri and "/events/" not in self.uri:
                failures["lose_marker_response"] = False
                raise TimeoutError("synthetic lost write response")

    monkeypatch.setattr(storage.Blob, "from_string", lambda uri, client: Blob(uri))
    env = {unified.FLAG: "true", "DIGEST_CANDIDATES_GCS_URI": "gs://synthetic-store/candidates"}
    return objects, calls, failures, env


@pytest.mark.parametrize("missing_source", [False, True])
@pytest.mark.parametrize("duplicate_source", [False, True, "conflict"])
def test_completed_archive_counts_runs_once_and_attaches_noncounting_facts(missing_source, duplicate_source):
    target = {"platform_id": "schwab", "strategy_profile": "strategy-a", "service_name": "synthetic-service",
        "account_scope": "synthetic", "account_selector": ["synthetic"], "deployment_selector": "synthetic-slot", "dry_run_only": False}
    env = {unified.FLAG: "true", "QSL_ROUTINE_NOTIFICATION_MODE": "immediate", "RUNTIME_TARGET_ENABLED": "true",
        "RUNTIME_TARGET_JSON": json.dumps(target), "DIGEST_STORE_TARGET": "synthetic-slot",
        "DIGEST_OPAQUE_ACCOUNT_UID": "opaque-a", "DIGEST_TARGET_ID": "target-a",
        "EXECUTION_REPORT_GCS_URI": "gs://synthetic-store/archive", "DIGEST_CANDIDATES_GCS_URI": "gs://synthetic-store/candidates"}
    source = {"schema_version": "runtime_report.v1", "platform": "schwab", "strategy_profile": "strategy-a",
        "service_name": "synthetic-service", "runtime_target": target, "dry_run": False, "status": "ok",
        "run_id": "source-run", "started_at": NOW.isoformat(), "summary": {"notification_digest": {
            "schema_version": "qsl.notification_cycle.v1", "order_count": 0, "fill_count": None, "routine": True, "dry_run": False}}}
    fact = NotificationEvent("routine_cycle", NOW, platform_id="schwab", target_id="target-a",
        opaque_account_uid="opaque-a", strategy_profile="strategy-a",
        source_run_id="missing-run" if missing_source else "source-run", order_count=0).to_candidate()
    source["summary"]["notification_events"] = [fact]
    def read(args):
        if args[0] == "ls":
            if "/notification-events/" in args[-1]:
                pytest.fail("archive projection must not list notification staging")
            return [{"url": "gs://synthetic-store/archive/charles_schwab/strategy-a/2026-10/" + name + ".json", "metadata": {"updated": NOW.isoformat()}}
                for name in (["source", "copy"] if duplicate_source else ["source"])]
        if "/notification-events/" in args[-1]:
            pytest.fail("archive projection must use its archived event facts")
        payload = copy.deepcopy(source)
        if duplicate_source == "conflict" and args[-1].endswith("copy.json"):
            payload["status"] = "error"
        return payload
    uploads = []
    if duplicate_source == "conflict" or missing_source:
        with pytest.raises(ValueError, match="source_run_conflict" if duplicate_source == "conflict" else "event_identity_unknown"):
            unified.emit_completed_candidates(env, now=NOW.replace(hour=23), read=read, upload=lambda *a: uploads.append(a))
        assert not uploads
        return
    result = unified.emit_completed_candidates(env, now=NOW.replace(hour=23), read=read, upload=lambda *a: uploads.append(a))
    assert result["uploaded"] and len(uploads) == 1
    row = json.loads(uploads[0][1])["runs"][0]
    assert row["cycle_count"] == 1 and row["order_count"] == (None if missing_source else 0) and row["fill_count"] is None
    assert row["notification_events"] == [fact]
    assert row["actually_ran"] is True
    assert row["source_run_id"] == "source-run"
    if missing_source:
        assert row["coverage_status"] == "unknown"
        assert row["reason_code"] == "notification_source_report_missing"


def test_archive_off_rejects_missing_target_without_event_reads():
    def forbidden(*a):
        pytest.fail("OFF must not do event/storage I/O")
    with pytest.raises(ValueError, match="candidate_target_enablement_unknown"):
        unified.emit_completed_candidates({}, read=forbidden, upload=forbidden)
