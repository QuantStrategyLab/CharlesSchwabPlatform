import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from scripts import publish_account_facts_from_reports as publisher

SYNTHETIC_CONSOLE_BASE_URL = "https://console.example.test"
SYNTHETIC_SYNC_URL = f"{SYNTHETIC_CONSOLE_BASE_URL}/api/account-facts/sync"


def _gcloud_result(items, *, returncode=0, stderr=""):
    return SimpleNamespace(
        returncode=returncode,
        stdout=json.dumps(items),
        stderr=stderr,
    )


def _valid_report(
    *,
    observed_at="2026-09-30T22:21:00Z",
    run_id="20260930T222000Z",
    started_at="2026-09-30T22:20:00Z",
    finished_at="2026-09-30T22:25:00Z",
):
    return {
        "schema_version": "runtime_report.v1",
        "platform": "charles_schwab",
        "project_id": publisher.PROJECT_ID,
        "service_name": "synthetic-service",
        "strategy_profile": publisher.STRATEGY_PROFILE,
        "account_scope": None,
        "status": "ok",
        "errors": [],
        "run_id": run_id,
        "started_at": started_at,
        "finished_at": finished_at,
        "runtime_target": {
            "strategy_profile": publisher.STRATEGY_PROFILE,
            "account_scope": "live",
            "account_selector": ["live"],
        },
        "diagnostics": {"runtime_revision": "service-00007-abc"},
        "summary": {
            "account_observation": {
                "account_hash": "synthetic-account-hash",
                "currency": None,
                "observed_at": observed_at,
                "net_assets": "123.45",
                "net_assets_source": "liquidationValue",
                "net_assets_currency": "USD",
                "net_assets_currency_source": "owner_confirmed",
            }
        },
    }


@pytest.mark.parametrize("scope,kind", [
    (17, "non_string"),
    ("US", "market_code"),
    ("synthetic-target", "looks_like_target_id"),
    ("ACCOUNT_CANARY_01234567890123456789", "hash_shaped"),
    ("paper", "mode_token"),
    ("ACCOUNT_CANARY:gs://URI_CANARY/path\nASSET_CANARY", "other_token"),
])
def test_scope_rejection_observability_keeps_only_produced_kind(scope, kind, capsys):
    prefix = "gs://example-bucket/execution-reports/charles_schwab/soxl_soxx_trend_income/"
    uri = prefix + "2026-09/20260930T222000Z.json"
    report = _valid_report()
    report["runtime_target"]["account_scope"] = scope
    report["summary"]["account_observation"]["account_hash"] = "ACCOUNT_CANARY"
    env = {
        "GITHUB_ACTIONS": "true", "GITHUB_EVENT_NAME": "schedule",
        "SCHWAB_ACCOUNT_FACTS_SYNC_TOKEN": "TOKEN_CANARY",
        "QSL_CONSOLE_BASE_URL": SYNTHETIC_CONSOLE_BASE_URL,
        "ACCOUNT_FACTS_SYNC_URL": SYNTHETIC_SYNC_URL,
        "SCHWAB_ACCOUNT_FACTS_REPORT_PREFIX": prefix,
        "SCHWAB_ACCOUNT_FACTS_SERVICE_NAME": "synthetic-service",
        "SCHWAB_NET_ASSETS_CURRENCY": "USD",
        "SCHWAB_ACCOUNT_FACTS_TARGET_ID": "synthetic-target",
    }
    with (
        patch.dict("os.environ", env, clear=True),
        patch.object(publisher, "_current_serving_revision", return_value="service-00007-abc"),
        patch.object(publisher, "_recent_report_uris", return_value=[uri]),
        patch.object(publisher, "_service_revision_matches", return_value=True),
        patch.object(publisher, "_read_report", return_value=report),
        patch.object(publisher, "_publish_once") as publish,
    ):
        # The real projection and formatter run through main; no invalid case may publish.
        assert publisher.main(["--latest-scheduled-report"]) == 2
    publish.assert_not_called()
    output = capsys.readouterr().out
    assert output == f"skipped:runtime_target_scope_mismatch:{kind}\n"
    assert "CANARY" not in output and "gs://" not in output


@pytest.mark.parametrize("suffix", [
    "absent", "blank", "live", "unknown", "mode_token:extra", "mode_token\n",
    "mode_token\nACCOUNT_CANARY", "gs://URI_CANARY/path", "ACCOUNT_CANARY", "",
])
def test_scope_rejection_observability_rejects_forged_suffixes(suffix):
    result = {
        "status": "skipped", "reason": f"runtime_target_scope_mismatch:{suffix}",
        "account_scope": "ACCOUNT_CANARY", "diagnostics": "ASSET_CANARY",
    }
    assert publisher._safe_result_text(result) == "skipped:unknown"


@pytest.mark.parametrize("result,expected", [
    ({"status": "published"}, "published"),
    ({"status": "unchanged", "reason": "observation_unchanged"}, "unchanged:observation_unchanged"),
    ({"status": "skipped", "reason": "report_invalid"}, "skipped:report_invalid"),
    ({"status": "skipped", "reason": "publish_failed", "http_status": 403}, "skipped:publish_failed:http_status=403"),
    ({"status": "skipped", "reason": "publish_failed", "category": "timeout"}, "skipped:publish_failed:category=timeout"),
])
def test_scope_rejection_observability_preserves_other_cli_results(result, expected):
    assert publisher._safe_result_text(result) == expected


def test_valid_same_cycle_observation_projects_with_native_time_and_empty_cash():
    prefix = "gs://example-bucket/execution-reports/charles_schwab/soxl_soxx_trend_income/"
    uri = prefix + "2026-09/20260930T222000Z.json"
    body = publisher.project_schwab_account_facts_history(
        _valid_report(),
        source_report_uri=uri,
        report_prefix=prefix,
        expected_service_name="synthetic-service",
        expected_runtime_revision="service-00007-abc",
        expected_target_id="synthetic-target",
        now=datetime(2026, 10, 1, 1, 20, tzinfo=timezone.utc),
    )

    assert body["schema_version"] == publisher.HISTORY_SCHEMA
    assert body["account_hash"] == "synthetic-account-hash"
    assert body["observed_started_at"] == "2026-09-30T22:21:00Z"
    assert body["observed_finished_at"] == "2026-09-30T22:21:00Z"
    assert body["broker_reported_balances"][0]["currency_source"] == "owner_confirmed"
    assert body["cash"] == []


def test_cash_and_raw_account_type_project_as_independent_same_report_facts():
    prefix = "gs://example-bucket/execution-reports/charles_schwab/soxl_soxx_trend_income/"
    report = _valid_report()
    report["summary"]["account_observation"].update(
        {
            "cash_balance": "123.4500",
            "cash_balance_source": "cashBalance",
            "cash_currency": "USD",
            "cash_currency_source": "owner_confirmed",
            "broker_account_type": "PROVIDER_UNKNOWN",
            "broker_account_type_source": "securitiesAccount.type",
        }
    )

    body = publisher.project_schwab_account_facts_history(
        report,
        source_report_uri=prefix + "2026-09/20260930T222000Z.json",
        report_prefix=prefix,
        expected_service_name="synthetic-service",
        expected_runtime_revision="service-00007-abc",
        expected_target_id="synthetic-target",
        expected_cash_currency="USD",
        now=datetime(2026, 10, 1, 1, 20, tzinfo=timezone.utc),
    )

    assert body["broker_reported_balances"] == [
        {
            "currency": "USD",
            "net_assets": "123.45",
            "source_tag": "liquidationValue",
            "currency_source": "owner_confirmed",
        }
    ]
    assert body["cash"] == [
        {
            "currency": "USD",
            "cash_balance": "123.4500",
            "source_tag": "cashBalance",
            "currency_source": "owner_confirmed",
        }
    ]
    assert body["broker_account_type"] == {
        "value": "PROVIDER_UNKNOWN",
        "source_tag": "securitiesAccount.type",
    }
    assert body["account_hash"] == "synthetic-account-hash"
    assert body["source_binding"]["id"] == publisher._binding_id(
        "synthetic-account-hash", "synthetic-service"
    )


def test_cash_requires_native_source_and_separate_exact_usd_confirmation():
    prefix = "gs://example-bucket/execution-reports/charles_schwab/soxl_soxx_trend_income/"
    uri = prefix + "2026-09/20260930T222000Z.json"
    cases = (
        {"cash_balance": "1.25", "cash_balance_source": "cashBalance"},
        {
            "cash_balance": "1.25",
            "cash_balance_source": "cashBalance",
            "cash_currency": "USD",
        },
        {
            "cash_balance": "1.25",
            "cash_balance_source": "cashBalance",
            "cash_currency": "USD",
            "cash_currency_source": "owner_confirmed_wrongly",
        },
        {
            "cash_balance": "1.25",
            "cash_balance_source": "cashAvailableForTrading",
            "cash_currency": "USD",
            "cash_currency_source": "owner_confirmed",
        },
        {
            "cash_balance": "1234567890123456.123456789",
            "cash_balance_source": "cashBalance",
            "cash_currency": "USD",
            "cash_currency_source": "owner_confirmed",
        },
        {
            "cash_balance": "1e999999999",
            "cash_balance_source": "cashBalance",
            "cash_currency": "USD",
            "cash_currency_source": "owner_confirmed",
        },
    )
    for additions in cases:
        report = _valid_report()
        report["summary"]["account_observation"].update(additions)
        body = publisher.project_schwab_account_facts_history(
            report,
            source_report_uri=uri,
            report_prefix=prefix,
            expected_service_name="synthetic-service",
            expected_runtime_revision="service-00007-abc",
            expected_target_id="synthetic-target",
            now=datetime(2026, 10, 1, 1, 20, tzinfo=timezone.utc),
        )
        assert body["cash"] == []
        assert body["broker_reported_balances"][0]["net_assets"] == "123.45"

    for configured_currency in (None, "EUR"):
        report = _valid_report()
        report["summary"]["account_observation"].update(
            {
                "cash_balance": "1.25",
                "cash_balance_source": "cashBalance",
                "cash_currency": "USD",
                "cash_currency_source": "owner_confirmed",
            }
        )
        body = publisher.project_schwab_account_facts_history(
            report,
            source_report_uri=uri,
            report_prefix=prefix,
            expected_service_name="synthetic-service",
            expected_runtime_revision="service-00007-abc",
            expected_target_id="synthetic-target",
            expected_cash_currency=configured_currency,
            now=datetime(2026, 10, 1, 1, 20, tzinfo=timezone.utc),
        )
        assert body["cash"] == []


def test_optional_raw_type_is_validated_but_legacy_report_remains_accepted():
    prefix = "gs://example-bucket/execution-reports/charles_schwab/soxl_soxx_trend_income/"
    uri = prefix + "2026-09/20260930T222000Z.json"
    for token in ("CASH", "MARGIN", "PROVIDER_UNKNOWN"):
        report = _valid_report()
        report["summary"]["account_observation"].update(
            {
                "broker_account_type": token,
                "broker_account_type_source": "securitiesAccount.type",
            }
        )
        body = publisher.project_schwab_account_facts_history(
            report,
            source_report_uri=uri,
            report_prefix=prefix,
            expected_service_name="synthetic-service",
            expected_runtime_revision="service-00007-abc",
            expected_target_id="synthetic-target",
            now=datetime(2026, 10, 1, 1, 20, tzinfo=timezone.utc),
        )
        assert body["broker_account_type"] == {
            "value": token,
            "source_tag": "securitiesAccount.type",
        }

    for token, source in (("bad token", "securitiesAccount.type"), ("MARGIN", "wrong_source")):
        report = _valid_report()
        report["summary"]["account_observation"].update(
            {"broker_account_type": token, "broker_account_type_source": source}
        )
        body = publisher.project_schwab_account_facts_history(
            report,
            source_report_uri=uri,
            report_prefix=prefix,
            expected_service_name="synthetic-service",
            expected_runtime_revision="service-00007-abc",
            expected_target_id="synthetic-target",
            now=datetime(2026, 10, 1, 1, 20, tzinfo=timezone.utc),
        )
        assert "status" not in body
        assert "broker_account_type" not in body

    legacy = _valid_report()
    body = publisher.project_schwab_account_facts_history(
        legacy,
        source_report_uri=uri,
        report_prefix=prefix,
        expected_service_name="synthetic-service",
        expected_runtime_revision="service-00007-abc",
        expected_target_id="synthetic-target",
        now=datetime(2026, 10, 1, 1, 20, tzinfo=timezone.utc),
    )
    assert "broker_account_type" not in body
    assert body["cash"] == []


def test_stale_snapshot_is_rejected_without_relabeling_time():
    prefix = "gs://example-bucket/execution-reports/charles_schwab/soxl_soxx_trend_income/"
    uri = prefix + "2026-09/20260929T222000Z.json"
    body = publisher.project_schwab_account_facts_history(
        _valid_report(
            observed_at="2026-09-29T22:21:00Z",
            run_id="20260929T222000Z",
            started_at="2026-09-29T22:20:00Z",
            finished_at="2026-09-29T22:25:00Z",
        ),
        source_report_uri=uri,
        report_prefix=prefix,
        expected_service_name="synthetic-service",
        expected_runtime_revision="service-00007-abc",
        expected_target_id="synthetic-target",
        now=datetime(2026, 10, 1, 11, 20, tzinfo=timezone.utc),
    )

    assert body == {"status": "skipped", "reason": "observation_out_of_window"}


def test_latest_report_selection_covers_delayed_previous_utc_day_and_months():
    prefix = "gs://example-bucket/execution-reports/charles_schwab/soxl_soxx_trend_income/"
    older = prefix + "2026-09/20260929T231000Z.json"
    newest = prefix + "2026-09/20260930T222000Z.json"
    calls = []

    def list_objects(command, **_kwargs):
        calls.append(command[4])
        if "20260929T" in command[4]:
            return _gcloud_result([{"url": older}])
        if "20260930T" in command[4]:
            return _gcloud_result([{"url": newest}])
        return _gcloud_result([], returncode=1, stderr="matched no objects")

    with patch.object(publisher.subprocess, "run", side_effect=list_objects):
        selected = publisher._latest_recent_report_uri(
            report_prefix=prefix,
            now=datetime(2026, 10, 1, 1, 20, tzinfo=timezone.utc),
        )

    assert selected == newest
    assert any("20260929T" in item for item in calls)
    assert any("20260930T" in item for item in calls)
    assert any("20261001T" in item for item in calls)


def test_ambiguous_latest_report_is_not_selected_or_skipped():
    prefix = "gs://example-bucket/execution-reports/charles_schwab/soxl_soxx_trend_income/"
    newest = prefix + "2026-09/20260930T222000Z.json"
    listing = _gcloud_result([newest, newest.replace("/execution-reports", "//execution-reports"),
                              prefix + "2026-09/20260930T221000Z.json"])
    with patch.object(publisher.subprocess, "run", return_value=listing):
        assert not publisher._recent_report_uris(
            report_prefix=prefix, now=datetime(2026, 10, 1, 1, 20, tzinfo=timezone.utc),
        )


def test_latest_report_listing_failure_does_not_fall_back_to_an_older_month():
    prefix = "gs://example-bucket/execution-reports/charles_schwab/soxl_soxx_trend_income/"

    def list_objects(command, **_kwargs):
        if "20260929T" in command[4]:
            return _gcloud_result(
                [], returncode=1, stderr="permission denied"
            )
        return _gcloud_result([{"url": prefix + "2026-10/20261001T001000Z.json"}])

    with patch.object(publisher.subprocess, "run", side_effect=list_objects):
        selected = publisher._latest_recent_report_uri(
            report_prefix=prefix,
            now=datetime(2026, 10, 1, 1, 20, tzinfo=timezone.utc),
        )

    assert selected is None


def test_empty_daily_prefix_handles_real_subprocess_bytes_output():
    prefix = "gs://example-bucket/execution-reports/charles_schwab/soxl_soxx_trend_income/"
    completed = SimpleNamespace(
        returncode=1,
        stdout="",
        stderr="matched no objects",
    )
    with patch.object(publisher.subprocess, "run", return_value=completed) as run:
        selected = publisher._latest_recent_report_uri(
            report_prefix=prefix,
            now=datetime(2026, 10, 1, 1, 20, tzinfo=timezone.utc),
        )

    assert selected is None
    assert run.call_count == 3
    assert all(call.kwargs.get("text") is True for call in run.call_args_list)


def test_untrusted_or_wrong_prefix_is_not_listed():
    with patch.object(publisher.subprocess, "run") as run:
        selected = publisher._latest_recent_report_uri(
            report_prefix="gs://example-bucket/other-platform/",
            now=datetime(2026, 10, 1, 1, 20, tzinfo=timezone.utc),
        )

    assert selected is None
    run.assert_not_called()


def test_current_serving_revision_allows_zero_percent_tag_without_percent():
    service = {
        "status": {
            "traffic": [
                {"revisionName": "service-00007-abc", "percent": 100},
                {"revisionName": "service-00006-def", "tag": "previous", "url": "https://example.invalid"},
            ]
        }
    }
    with patch.object(publisher, "_gcloud_json", return_value=service):
        assert publisher._current_serving_revision("service") == "service-00007-abc"
        assert publisher._service_revision_matches("service-00007-abc", "service")


def test_malformed_cloud_run_traffic_percent_is_rejected():
    for invalid_percent in (None, True, -1, 101, "100"):
        service = {
            "status": {
                "traffic": [
                    {"revisionName": "service-00007-abc", "percent": 100},
                    {"revisionName": "service-00006-def", "tag": "previous", "percent": invalid_percent},
                ]
            }
        }
        with patch.object(publisher, "_gcloud_json", return_value=service):
            assert publisher._current_serving_revision("service") is None


def test_scheduled_mode_is_rejected_outside_actions_without_remote_calls():
    with patch.dict("os.environ", {}, clear=True), patch.object(publisher.subprocess, "run") as run:
        assert publisher.main(["--latest-scheduled-report"]) == 2
    run.assert_not_called()


@pytest.mark.parametrize("event", ["schedule", "push", "pull_request", ""])
def test_manual_latest_requires_dispatch_without_remote_calls(event, capsys):
    with (
        patch.dict("os.environ", {"GITHUB_ACTIONS": "true", "GITHUB_EVENT_NAME": event}, clear=True),
        patch.object(publisher.subprocess, "run") as run,
    ):
        assert publisher.main(["--latest-report"]) == 2
    run.assert_not_called()
    assert capsys.readouterr().out == "skipped:dispatch_context_required\n"


def test_manual_latest_verifies_current_source_and_publishes_once(capsys):
    now = datetime.now(timezone.utc).replace(microsecond=0)
    stamp = now.isoformat().replace("+00:00", "Z")
    run_id = now.strftime("%Y%m%dT%H%M%SZ")
    prefix = "gs://example-bucket/execution-reports/charles_schwab/soxl_soxx_trend_income/"
    uri = prefix + now.strftime("%Y-%m/") + run_id + ".json"
    env = {
        "GITHUB_ACTIONS": "true", "GITHUB_EVENT_NAME": "workflow_dispatch",
        "SCHWAB_ACCOUNT_FACTS_SYNC_TOKEN": "TOKEN_CANARY",
        "QSL_CONSOLE_BASE_URL": SYNTHETIC_CONSOLE_BASE_URL,
        "ACCOUNT_FACTS_SYNC_URL": SYNTHETIC_SYNC_URL,
        "SCHWAB_ACCOUNT_FACTS_REPORT_PREFIX": prefix,
        "SCHWAB_ACCOUNT_FACTS_SERVICE_NAME": "synthetic-service",
        "SCHWAB_NET_ASSETS_CURRENCY": "USD",
        "SCHWAB_ACCOUNT_FACTS_TARGET_ID": "synthetic-target",
    }
    report = _valid_report(observed_at=stamp, run_id=run_id, started_at=stamp, finished_at=stamp)
    with (
        patch.dict("os.environ", env, clear=True),
        patch.object(publisher, "_current_serving_revision", return_value="service-00007-abc") as serving,
        patch.object(publisher, "_recent_report_uris", return_value=[uri]),
        patch.object(publisher, "_service_revision_matches", return_value=True) as verify,
        patch.object(publisher, "_read_report", return_value=report) as read,
        patch.object(publisher, "_publish_once", return_value={"status": "published"}) as publish,
    ):
        assert publisher.main(["--latest-report"]) == 0
    serving.assert_called_once_with("synthetic-service")
    verify.assert_called_once_with("service-00007-abc", "synthetic-service")
    read.assert_called_once_with(uri)
    publish.assert_called_once()
    assert capsys.readouterr().out == "published\n"


def test_manual_latest_rejects_explicit_revision_before_remote_calls(capsys):
    with (
        patch.dict("os.environ", {"GITHUB_ACTIONS": "true", "GITHUB_EVENT_NAME": "workflow_dispatch"}, clear=True),
        patch.object(publisher.subprocess, "run") as run,
    ):
        assert publisher.main(["--latest-report", "--expected-runtime-revision", "service-00007-abc"]) == 2
    run.assert_not_called()
    assert capsys.readouterr().out == "skipped:runtime_revision_invalid\n"


@pytest.mark.parametrize("mode,event", [
    ("--latest-scheduled-report", "schedule"),
    ("--latest-report", "workflow_dispatch"),
])
def test_latest_invalid_report_is_not_replaced_by_an_older_report(capsys, mode, event):
    prefix = "gs://example-bucket/execution-reports/charles_schwab/soxl_soxx_trend_income/"
    latest_uri = prefix + "2026-09/20260930T222000Z.json"
    env = {
        "GITHUB_ACTIONS": "true",
        "GITHUB_EVENT_NAME": event,
        "SCHWAB_ACCOUNT_FACTS_SYNC_TOKEN": "synthetic-token",
        "QSL_CONSOLE_BASE_URL": SYNTHETIC_CONSOLE_BASE_URL,
        "ACCOUNT_FACTS_SYNC_URL": SYNTHETIC_SYNC_URL,
        "SCHWAB_ACCOUNT_FACTS_REPORT_PREFIX": prefix,
        "SCHWAB_ACCOUNT_FACTS_SERVICE_NAME": "synthetic-service",
        "SCHWAB_NET_ASSETS_CURRENCY": "USD",
        "SCHWAB_ACCOUNT_FACTS_TARGET_ID": "synthetic-target",
    }
    with (
        patch.dict("os.environ", env, clear=True),
        patch.object(publisher, "_current_serving_revision", return_value="service-00007-abc"),
        patch.object(publisher, "_recent_report_uris", return_value=[latest_uri]),
        patch.object(publisher, "_service_revision_matches", return_value=True),
        patch.object(publisher, "_read_report", return_value={"status": "error"}) as read,
        patch.object(publisher, "_publish_once") as publish,
    ):
        assert publisher.main([mode]) == 2

    read.assert_called_once_with(latest_uri)
    publish.assert_not_called()
    assert capsys.readouterr().out == "skipped:report_invalid\n"


def _response(payload, *, status=200):
    class Response:
        def __init__(self):
            self.status = status

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def read(self):
            if isinstance(payload, bytes):
                return payload
            return json.dumps(payload).encode("utf-8")

    return Response()


def test_publish_once_distinguishes_new_and_unchanged_observations():
    for payload, expected in (
        ({"ok": True, "stored": True, "unchanged": False}, {"status": "published"}),
        (
            {"ok": True, "stored": True, "unchanged": True},
            {"status": "unchanged", "reason": "observation_unchanged"},
        ),
    ):
        opener = SimpleNamespace(open=lambda *_args, **_kwargs: _response(payload))
        with (
            patch.dict("os.environ", {"QSL_CONSOLE_BASE_URL": SYNTHETIC_CONSOLE_BASE_URL}, clear=True),
            patch.object(publisher, "build_opener", return_value=opener) as build,
        ):
            result = publisher._publish_once(
                {"synthetic": True}, sync_url=SYNTHETIC_SYNC_URL, token="synthetic-token"
            )
        assert result == expected
        build.assert_called_once()


def test_publish_once_rejects_invalid_or_false_response_without_leaking_body():
    sentinel = "PRIVATE_RESPONSE_SENTINEL"
    for payload in (
        b"not-json",
        {"ok": False, "stored": True, "unchanged": False, "detail": sentinel},
        {"ok": True, "stored": True, "detail": sentinel},
    ):
        opener = SimpleNamespace(open=lambda *_args, **_kwargs: _response(payload))
        with (
            patch.dict("os.environ", {"QSL_CONSOLE_BASE_URL": SYNTHETIC_CONSOLE_BASE_URL}, clear=True),
            patch.object(publisher, "build_opener", return_value=opener) as build,
        ):
            result = publisher._publish_once(
                {"synthetic": True}, sync_url=SYNTHETIC_SYNC_URL, token="synthetic-token"
            )
        assert result == {
            "status": "skipped",
            "reason": "publish_failed",
            "category": "response_invalid",
            "http_status": 200,
        }
        assert sentinel not in str(result)
        build.assert_called_once()


def test_main_treats_unchanged_as_success_without_relabeling_observation(capsys):
    prefix = "gs://example-bucket/execution-reports/charles_schwab/soxl_soxx_trend_income/"
    now = datetime.now(timezone.utc)
    archived_at = now.replace(second=0, microsecond=0)
    observed_at = archived_at + (now - archived_at) / 2
    run_id = archived_at.strftime("%Y%m%dT%H%M%SZ")
    uri = prefix + f"{archived_at:%Y-%m}/{run_id}.json"
    env = {
        "GITHUB_ACTIONS": "true",
        "GITHUB_EVENT_NAME": "workflow_dispatch",
        "SCHWAB_ACCOUNT_FACTS_SYNC_TOKEN": "synthetic-token",
        "QSL_CONSOLE_BASE_URL": SYNTHETIC_CONSOLE_BASE_URL,
        "ACCOUNT_FACTS_SYNC_URL": SYNTHETIC_SYNC_URL,
        "SCHWAB_ACCOUNT_FACTS_REPORT_PREFIX": prefix,
        "SCHWAB_ACCOUNT_FACTS_SERVICE_NAME": "synthetic-service",
        "SCHWAB_NET_ASSETS_CURRENCY": "USD",
        "SCHWAB_ACCOUNT_FACTS_TARGET_ID": "synthetic-target",
    }
    with (
        patch.dict("os.environ", env, clear=True),
        patch.object(publisher, "_service_revision_matches", return_value=True),
        patch.object(
            publisher,
            "_read_report",
            return_value=_valid_report(
                observed_at=observed_at.isoformat(),
                run_id=run_id,
                started_at=archived_at.isoformat(),
                finished_at=(archived_at + timedelta(minutes=1)).isoformat(),
            ),
        ),
        patch.object(
            publisher,
            "_publish_once",
            return_value={"status": "unchanged", "reason": "observation_unchanged"},
        ),
    ):
        assert publisher.main(["--report-uri", uri, "--expected-runtime-revision", "service-00007-abc"]) == 0

    assert capsys.readouterr().out == "unchanged:observation_unchanged\n"


def test_native_account_selector_matching_observation_projects():
    """Pinned native identity uses [account_hash], not legacy ["live"]."""
    prefix = "gs://example-bucket/execution-reports/charles_schwab/soxl_soxx_trend_income/"
    uri = prefix + "2026-09/20260930T222000Z.json"
    report = _valid_report()
    native_hash = report["summary"]["account_observation"]["account_hash"]
    report["runtime_target"]["account_selector"] = [native_hash]
    body = publisher.project_schwab_account_facts_history(
        report,
        source_report_uri=uri,
        report_prefix=prefix,
        expected_service_name="synthetic-service",
        expected_runtime_revision="service-00007-abc",
        expected_target_id="schwab-primary",
        now=datetime(2026, 10, 1, 1, 20, tzinfo=timezone.utc),
    )
    assert body.get("status") != "skipped"
    assert body["broker_reported_balances"][0]["net_assets"] == "123.45"
    assert body["target_id"] == "schwab-primary"


def test_native_account_selector_mismatch_skips():
    prefix = "gs://example-bucket/execution-reports/charles_schwab/soxl_soxx_trend_income/"
    uri = prefix + "2026-09/20260930T222000Z.json"
    report = _valid_report()
    report["runtime_target"]["account_selector"] = ["OTHER-NATIVE-HASH"]
    body = publisher.project_schwab_account_facts_history(
        report,
        source_report_uri=uri,
        report_prefix=prefix,
        expected_service_name="synthetic-service",
        expected_runtime_revision="service-00007-abc",
        expected_target_id="schwab-primary",
        now=datetime(2026, 10, 1, 1, 20, tzinfo=timezone.utc),
    )
    assert body == {"status": "skipped", "reason": "runtime_target_selector_mismatch"}


def test_absent_runtime_target_account_scope_with_native_selector_projects():
    """Some archive reports omit runtime_target.account_scope; native selector still binds live."""
    prefix = "gs://example-bucket/execution-reports/charles_schwab/soxl_soxx_trend_income/"
    uri = prefix + "2026-09/20260930T222000Z.json"
    report = _valid_report()
    native_hash = report["summary"]["account_observation"]["account_hash"]
    report["runtime_target"]["account_selector"] = [native_hash]
    report["runtime_target"].pop("account_scope", None)
    body = publisher.project_schwab_account_facts_history(
        report,
        source_report_uri=uri,
        report_prefix=prefix,
        expected_service_name="synthetic-service",
        expected_runtime_revision="service-00007-abc",
        expected_target_id="schwab-primary",
        now=datetime(2026, 10, 1, 1, 20, tzinfo=timezone.utc),
    )
    assert body.get("status") != "skipped"
    assert body["broker_reported_balances"][0]["net_assets"] == "123.45"


def test_explicit_non_live_runtime_target_scope_still_skipped():
    prefix = "gs://example-bucket/execution-reports/charles_schwab/soxl_soxx_trend_income/"
    uri = prefix + "2026-09/20260930T222000Z.json"
    report = _valid_report()
    report["runtime_target"]["account_scope"] = "paper"
    body = publisher.project_schwab_account_facts_history(
        report,
        source_report_uri=uri,
        report_prefix=prefix,
        expected_service_name="synthetic-service",
        expected_runtime_revision="service-00007-abc",
        expected_target_id="schwab-primary",
        now=datetime(2026, 10, 1, 1, 20, tzinfo=timezone.utc),
    )
    assert body == {"status": "skipped", "reason": "runtime_target_scope_mismatch:mode_token"}


def test_case_insensitive_live_scope_projects():
    prefix = "gs://example-bucket/execution-reports/charles_schwab/soxl_soxx_trend_income/"
    uri = prefix + "2026-09/20260930T222000Z.json"
    report = _valid_report()
    report["runtime_target"]["account_scope"] = "LIVE"
    body = publisher.project_schwab_account_facts_history(
        report,
        source_report_uri=uri,
        report_prefix=prefix,
        expected_service_name="synthetic-service",
        expected_runtime_revision="service-00007-abc",
        expected_target_id="schwab-primary",
        now=datetime(2026, 10, 1, 1, 20, tzinfo=timezone.utc),
    )
    assert body.get("status") != "skipped"
    assert body["broker_reported_balances"][0]["net_assets"] == "123.45"


def test_market_code_as_account_scope_skipped_with_kind():
    prefix = "gs://example-bucket/execution-reports/charles_schwab/soxl_soxx_trend_income/"
    uri = prefix + "2026-09/20260930T222000Z.json"
    report = _valid_report()
    report["runtime_target"]["account_scope"] = "US"
    body = publisher.project_schwab_account_facts_history(
        report,
        source_report_uri=uri,
        report_prefix=prefix,
        expected_service_name="synthetic-service",
        expected_runtime_revision="service-00007-abc",
        expected_target_id="schwab-primary",
        now=datetime(2026, 10, 1, 1, 20, tzinfo=timezone.utc),
    )
    assert body == {"status": "skipped", "reason": "runtime_target_scope_mismatch:market_code"}


def test_account_scope_equal_target_id_classified():
    prefix = "gs://example-bucket/execution-reports/charles_schwab/soxl_soxx_trend_income/"
    uri = prefix + "2026-09/20260930T222000Z.json"
    report = _valid_report()
    report["runtime_target"]["account_scope"] = "schwab-primary"
    body = publisher.project_schwab_account_facts_history(
        report,
        source_report_uri=uri,
        report_prefix=prefix,
        expected_service_name="synthetic-service",
        expected_runtime_revision="service-00007-abc",
        expected_target_id="schwab-primary",
        now=datetime(2026, 10, 1, 1, 20, tzinfo=timezone.utc),
    )
    assert body == {
        "status": "skipped",
        "reason": "runtime_target_scope_mismatch:looks_like_target_id",
    }


def test_account_scope_mode_token_classified():
    prefix = "gs://example-bucket/execution-reports/charles_schwab/soxl_soxx_trend_income/"
    uri = prefix + "2026-09/20260930T222000Z.json"
    report = _valid_report()
    report["runtime_target"]["account_scope"] = "paper"
    body = publisher.project_schwab_account_facts_history(
        report,
        source_report_uri=uri,
        report_prefix=prefix,
        expected_service_name="synthetic-service",
        expected_runtime_revision="service-00007-abc",
        expected_target_id="schwab-primary",
        now=datetime(2026, 10, 1, 1, 20, tzinfo=timezone.utc),
    )
    assert body == {
        "status": "skipped",
        "reason": "runtime_target_scope_mismatch:mode_token",
    }


def test_prepare_preserves_projected_external_flow_only_when_opted_in():
    from charles_schwab_platform.application.external_flow_snapshot import attach_external_flow_snapshot, collect_external_flow_snapshot
    from test_external_flow_snapshot import START, END, TX
    from unittest.mock import Mock
    client = Mock()
    client.get_transactions.return_value = SimpleNamespace(status_code=200, json=lambda: [TX])
    raw = collect_external_flow_snapshot(
        client, account_hash="synthetic-account-hash", period_start=START, period_end=END,
        currency="USD", enabled=True,
    )
    body = attach_external_flow_snapshot(
        {"account_hash": "synthetic-account-hash", "observed_finished_at": END}, raw, enabled=True,
    )
    assert publisher.prepare_sync_payload(body, include_external_flow=True)["externalFlow"] == body["externalFlow"]
    assert "externalFlow" not in publisher.prepare_sync_payload(body)


def test_main_uses_same_exact_opt_in_for_projection_and_prepare():
    from test_request_handling import _run_external_flow_probe
    _, _, report = _run_external_flow_probe()
    project = publisher.project_schwab_account_facts_history
    def fixed_projection(value, **kwargs):
        return project(value, **(kwargs | {"now": datetime(2026, 10, 1, 1, 20, tzinfo=timezone.utc)}))
    prefix = "gs://example-bucket/execution-reports/charles_schwab/soxl_soxx_trend_income/"
    env = {
        "GITHUB_ACTIONS": "true", "SCHWAB_ACCOUNT_FACTS_SYNC_TOKEN": "synthetic-token",
        "QSL_CONSOLE_BASE_URL": SYNTHETIC_CONSOLE_BASE_URL,
        "ACCOUNT_FACTS_SYNC_URL": SYNTHETIC_SYNC_URL, "SCHWAB_ACCOUNT_FACTS_REPORT_PREFIX": prefix,
        "SCHWAB_ACCOUNT_FACTS_SERVICE_NAME": "synthetic-service", "SCHWAB_NET_ASSETS_CURRENCY": "USD",
        "SCHWAB_ACCOUNT_FACTS_TARGET_ID": "synthetic-target",
    }
    for flag in ["true", "false", "TRUE", ""]:
        with (patch.dict("os.environ", env | {"SCHWAB_EXTERNAL_FLOW_EXPORT_ENABLED": flag}, clear=True),
              patch.object(publisher, "_service_revision_matches", return_value=True),
              patch.object(publisher, "_read_report", return_value=report),
              patch.object(publisher, "project_schwab_account_facts_history", side_effect=fixed_projection),
              patch.object(publisher, "_publish_once", return_value={"status": "published"}) as publish):
            assert publisher.main(["--report-uri", prefix + "2026-09/20260930T222000Z.json", "--expected-runtime-revision", "service-00007-abc"]) == 0
            assert ("externalFlow" in publish.call_args.args[0]) == (flag == "true")


@pytest.mark.parametrize("scope", [publisher.POSITIONS_SCOPE, "stocks_only"])
def test_external_flow_opt_in_preserves_independent_positions_opt_in(scope):
    from charles_schwab_platform.application.external_flow_snapshot import attach_external_flow_snapshot, collect_external_flow_snapshot
    from test_external_flow_snapshot import START, END, TX
    from unittest.mock import Mock
    client = Mock()
    client.get_transactions.return_value = SimpleNamespace(status_code=200, json=lambda: [TX])
    raw = collect_external_flow_snapshot(client, account_hash="synthetic-account-hash", period_start=START, period_end=END, currency="USD", enabled=True)
    report = _valid_report()
    report["account_external_flows"] = raw
    observation = report["summary"]["account_observation"]
    observation["broker_reported_positions_scope"] = scope
    observation["broker_reported_positions"] = [{"symbol": "SOXL", "quantity": "1", "market_value": "20", "currency": None}]
    if scope == "stocks_only":
        observation.update(
            broker_stock_inventory_status="available", broker_reported_positions_complete=False,
            broker_reported_positions_observed_at="2026-09-30T22:21:03Z",
        )
        observation["broker_reported_positions"][0]["currency"] = "USD"
    prefix = "gs://example-bucket/execution-reports/charles_schwab/soxl_soxx_trend_income/"
    kwargs = dict(source_report_uri=prefix + "2026-09/20260930T222000Z.json", report_prefix=prefix,
                  expected_service_name="synthetic-service", expected_runtime_revision="service-00007-abc",
                  expected_target_id="synthetic-target", now=datetime(2026, 10, 1, 1, 20, tzinfo=timezone.utc))
    projected = publisher.project_schwab_account_facts_history(report, external_flow_enabled=True, **kwargs)
    assert "broker_reported_positions" in projected
    for positions in [False, True]:
        for flow in [False, True]:
            payload = publisher.prepare_sync_payload(projected, include_positions=positions, include_external_flow=flow)
            assert ("broker_reported_positions" in payload) is positions
            assert ("externalFlow" in payload) is flow
            assert payload["observed_started_at"] == END
            assert payload["observed_finished_at"] == observation.get("broker_reported_positions_observed_at", END)
            if flow:
                assert payload["externalFlow"]["windows"][-1]["period_end"] == "2026-09-30T22:21:00.000Z"
    observation["net_assets_currency_source"] = None
    assert publisher.project_schwab_account_facts_history(report, external_flow_enabled=True, **kwargs)["reason"] == "net_assets_currency_unconfirmed"


@pytest.mark.parametrize("case", ["fresh", "stale", "missing", "weekend"])
def test_scheduled_probe_requires_a_fresh_lookback(case, capsys):
    from test_request_handling import _run_external_flow_probe
    from test_external_flow_snapshot import TX

    _, _, report = _run_external_flow_probe(rows=[TX | {"type": "ELECTRONIC_FUND", "time": "2026-09-10T10:00:00Z"}])
    if case == "missing":
        report.pop("account_external_flows")
    prefix = "gs://example-bucket/execution-reports/charles_schwab/soxl_soxx_trend_income/"
    env = {
        "GITHUB_ACTIONS": "true", "GITHUB_EVENT_NAME": "schedule",
        "SCHWAB_ACCOUNT_FACTS_SYNC_TOKEN": "synthetic-token", "QSL_CONSOLE_BASE_URL": SYNTHETIC_CONSOLE_BASE_URL,
        "ACCOUNT_FACTS_SYNC_URL": SYNTHETIC_SYNC_URL, "SCHWAB_ACCOUNT_FACTS_REPORT_PREFIX": prefix,
        "SCHWAB_ACCOUNT_FACTS_SERVICE_NAME": "synthetic-service", "SCHWAB_NET_ASSETS_CURRENCY": "USD",
        "SCHWAB_ACCOUNT_FACTS_TARGET_ID": "synthetic-target", "SCHWAB_EXTERNAL_FLOW_EXPORT_ENABLED": "true",
    }

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            if case == "weekend":  # Saturday: no fresh probe can exist, so the run exits quietly.
                return cls(2026, 10, 3, 23, 20, tzinfo=tz)
            return cls(2026, 10, 1, 23 if case == "stale" else 1, 20, tzinfo=tz)

    with (patch.dict("os.environ", env, clear=True),
          patch.object(publisher, "datetime", Clock),
          patch.object(publisher, "_current_serving_revision", return_value="service-00007-abc"),
          patch.object(publisher, "_recent_report_uris", return_value=[
              prefix + "2026-09/20260930T223000Z.json", prefix + "2026-09/20260930T222000Z.json"]),
          patch.object(publisher, "_service_revision_matches", return_value=True),
          patch.object(publisher, "_read_report", side_effect=[
              _valid_report() | {"diagnostics": {"skip_reason": "control_plane_paused"}}, report]),
          patch.object(publisher, "_publish_once", return_value={"status": "published"}) as publish):
        assert publisher.main(["--latest-scheduled-report"]) == (0 if case in {"fresh", "weekend"} else 2)
    if case == "fresh":
        flow = publish.call_args.args[0]["externalFlow"]
        assert flow["schema_version"] == "external_flow.v2"
        assert flow["windows"][9]["records"][0]["effective_at"] == "2026-09-10T10:00:00.000Z"
        assert "external_flow_record_count 1" in capsys.readouterr().out
    else:
        publish.assert_not_called()


# A completed risk pause supplies broker observations, not execution authority.
def _completed_risk_block(reasons):
    from quant_platform_kit.common.execution_receipts import build_execution_receipt
    from test_notification_approved_gates import execution

    source = _valid_report()
    source.update(status="error", dry_run=False, runtime_release_receipt={
        "attestation_state": "self_attested", "strategy_release": {"strategy_revision": "a" * 40},
    })
    source["runtime_target"]["execution_mode"] = "live"
    source["summary"].update(execution(reasons), orders_submitted_count=0, orders_pending_count=0)
    source["summary"]["account_observation"].update(
        cash_balance="12.34", cash_balance_source="cashBalance", cash_currency="USD",
        cash_currency_source="owner_confirmed", broker_reported_positions_scope="stocks_only",
        broker_reported_positions_complete=True,
        broker_reported_positions_observed_at=source["finished_at"],
        broker_reported_positions=[{"symbol": "FAKE", "quantity": "1", "market_value": "10.00", "currency": "USD"}],
    )
    source["execution_receipt"] = build_execution_receipt(
        platform="schwab", strategy_profile=source["strategy_profile"], strategy_revision="a" * 40,
        execution_mode="live", outcome="risk_blocked", observed_at=source["finished_at"],
    )
    return source


def _project_completed_risk_block(source):
    prefix = "gs://example-bucket/execution-reports/charles_schwab/soxl_soxx_trend_income/"
    return publisher.project_schwab_account_facts_history(
        source, source_report_uri=prefix + "2026-09/20260930T222000Z.json", report_prefix=prefix,
        expected_service_name=source["service_name"], expected_runtime_revision="service-00007-abc",
        expected_target_id="fake-target", expected_cash_currency="USD",
        now=datetime(2026, 10, 1, 1, 20, tzinfo=timezone.utc),
    )


@pytest.mark.parametrize("reason_codes", ["consecutive", "daily", "both"])
def test_completed_risk_block_preserves_account_facts_and_execution_rejection(reason_codes):
    import copy
    from charles_schwab_platform.notifications.approved_gates import report_gate_reasons
    from scripts.execution_report_heartbeat import _is_accepted_report
    from test_notification_approved_gates import CONSECUTIVE, DAILY

    reasons = {"consecutive": [CONSECUTIVE], "daily": [DAILY], "both": [CONSECUTIVE, DAILY]}[reason_codes]
    source = _completed_risk_block(reasons)
    before = copy.deepcopy(source)
    body = _project_completed_risk_block(source)
    assert body.get("schema_version") == publisher.HISTORY_SCHEMA
    legacy = copy.deepcopy(source)
    legacy["status"] = "ok"
    assert body == _project_completed_risk_block(legacy)
    assert body["broker_reported_balances"][0]["net_assets"] == "123.45"
    assert body["cash"][0]["cash_balance"] == "12.34"
    assert body["broker_reported_positions"][0]["symbol"] == "FAKE"
    assert _is_accepted_report(source)[0] is False
    assert report_gate_reasons(source, observed_at=datetime(2026, 10, 1, 1, 20, tzinfo=timezone.utc)) == reasons
    assert source == before


@pytest.mark.parametrize("fault", [
    "missing_receipt", "wrong_receipt", "wrong_outcome", "stale_receipt", "future_receipt", "wrong_revision",
    "unknown_status", "failed_status", "errors", "error", "pending", "orders", "broker", "unknown_execution",
    "missing_reasons", "invalid_reasons", "dry_run", "profile", "selector", "revision", "run_id", "currency",
    "stale_observation", "outside_report", "invalid_net_assets", "missing_runtime_target", "invalid_status",
])
def test_risk_block_account_facts_keep_receipt_identity_currency_and_freshness_gates(fault):
    from test_notification_approved_gates import CONSECUTIVE

    source = _completed_risk_block([CONSECUTIVE])
    if fault == "missing_receipt": source.pop("execution_receipt")
    if fault == "wrong_receipt": source["execution_receipt"]["strategy_profile"] = "fake-other"
    if fault == "wrong_outcome": source["execution_receipt"]["outcome"] = "no_action"
    if fault == "stale_receipt": source["execution_receipt"]["observed_at"] = "2026-09-30T22:19:00Z"
    if fault == "future_receipt": source["execution_receipt"]["observed_at"] = "2026-10-01T02:00:00Z"
    if fault == "wrong_revision": source["execution_receipt"]["strategy_revision"] = "b" * 40
    if fault == "invalid_status": source["status"] = {}
    if fault == "unknown_status": source["status"] = "unknown"
    if fault == "failed_status": source["status"] = "failed"
    if fault == "errors": source["errors"] = ["fake-error"]
    if fault == "error": source["error"] = "fake-error"
    if fault == "pending": source["summary"]["orders_pending_count"] = 1
    if fault == "orders": source["summary"]["orders_submitted_count"] = 1
    if fault == "broker": source["summary"]["broker_submission_done"] = True
    if fault == "unknown_execution": source["summary"]["execution_status"] = "unknown"
    if fault == "missing_reasons": source["summary"].pop("notification_approved_gates")
    if fault == "invalid_reasons": source["summary"]["notification_approved_gates"][0]["limit"] = 4
    if fault == "dry_run": source["dry_run"] = True
    if fault == "missing_runtime_target": source.pop("runtime_target")
    if fault == "profile": source["runtime_target"]["strategy_profile"] = "fake-other"
    if fault == "selector": source["runtime_target"]["account_selector"] = ["fake-other"]
    if fault == "revision": source["diagnostics"]["runtime_revision"] = "fake-other"
    if fault == "run_id": source["run_id"] = "fake-other"
    if fault == "currency": source["summary"]["account_observation"]["net_assets_currency"] = "EUR"
    if fault == "stale_observation": source["summary"]["account_observation"]["observed_at"] = "2026-09-28T22:21:00Z"
    if fault == "outside_report": source["summary"]["account_observation"]["observed_at"] = "2026-09-30T22:26:00Z"
    if fault == "invalid_net_assets": source["summary"]["account_observation"]["net_assets"] = "NaN"
    assert _project_completed_risk_block(source)["status"] == "skipped"


@pytest.mark.parametrize(
    "base_url",
    [
        None,
        "",
        "http://console.example.test",
        "https://console.example.test/api/account-facts/sync",
        "https://console.example.test?next=other",
        "https://console.example.test#frag",
        "https://user@console.example.test",
        "https://console.example.test:8443",
        "https://127.0.0.1",
        "https://localhost",
        " https://console.example.test",
    ],
)
def test_publish_once_fails_closed_when_console_origin_is_missing_or_invalid(base_url):
    env = {} if base_url is None else {"QSL_CONSOLE_BASE_URL": base_url}
    with (
        patch.dict("os.environ", env, clear=True),
        patch.object(publisher, "build_opener", side_effect=AssertionError("must not POST")),
    ):
        result = publisher._publish_once(
            {"synthetic": True}, sync_url=SYNTHETIC_SYNC_URL, token="synthetic-token"
        )
    assert result == {"status": "skipped", "reason": "publish_configuration_unavailable"}


@pytest.mark.parametrize(
    "sync_url",
    [
        "",
        "http://console.example.test/api/account-facts/sync",
        "https://other.example.test/api/account-facts/sync",
        "https://console.example.test/api/account-facts/sync?next=other",
        "https://console.example.test/api/other/sync",
    ],
)
def test_publish_once_rejects_mismatched_sync_url_against_configured_origin(sync_url):
    with (
        patch.dict("os.environ", {"QSL_CONSOLE_BASE_URL": SYNTHETIC_CONSOLE_BASE_URL}, clear=True),
        patch.object(publisher, "build_opener", side_effect=AssertionError("must not POST")),
    ):
        result = publisher._publish_once(
            {"synthetic": True}, sync_url=sync_url, token="synthetic-token"
        )
    assert result == {"status": "skipped", "reason": "publish_configuration_unavailable"}


def test_main_fails_closed_when_console_origin_missing(capsys):
    prefix = "gs://example-bucket/execution-reports/charles_schwab/soxl_soxx_trend_income/"
    env = {
        "GITHUB_ACTIONS": "true",
        "GITHUB_EVENT_NAME": "workflow_dispatch",
        "SCHWAB_ACCOUNT_FACTS_SYNC_TOKEN": "synthetic-token",
        "ACCOUNT_FACTS_SYNC_URL": SYNTHETIC_SYNC_URL,
        "SCHWAB_ACCOUNT_FACTS_REPORT_PREFIX": prefix,
        "SCHWAB_ACCOUNT_FACTS_SERVICE_NAME": "synthetic-service",
        "SCHWAB_NET_ASSETS_CURRENCY": "USD",
        "SCHWAB_ACCOUNT_FACTS_TARGET_ID": "synthetic-target",
    }
    with (
        patch.dict("os.environ", env, clear=True),
        patch.object(publisher.subprocess, "run", side_effect=AssertionError("must not run gcloud")),
    ):
        assert publisher.main(["--latest-report"]) == 2
    assert capsys.readouterr().out == "skipped:publish_configuration_unavailable\n"


@pytest.mark.parametrize(
    "evidence_url",
    [
        "https://console.example.test",
        "https://console.example.test/",
        "https://console.example.test/api/execution-evidence/sync",
    ],
)
def test_approved_console_origin_falls_back_safely_to_evidence_url(evidence_url):
    env = {
        "QSL_CONSOLE_BASE_URL": "",
        "EXECUTION_EVIDENCE_SYNC_URL": evidence_url,
    }
    assert publisher.approved_console_origin(env) == SYNTHETIC_CONSOLE_BASE_URL
    assert publisher.approved_sync_url(env) == SYNTHETIC_SYNC_URL


@pytest.mark.parametrize(
    "env",
    [
        {
            "QSL_CONSOLE_BASE_URL": "https://console.example.test/extra",
            "EXECUTION_EVIDENCE_SYNC_URL": "https://console.example.test/api/execution-evidence/sync",
        },
        {
            "QSL_CONSOLE_BASE_URL": "https://console.example.test/api/execution-evidence/sync",
            "EXECUTION_EVIDENCE_SYNC_URL": "https://console.example.test/api/execution-evidence/sync",
        },
        {
            "QSL_CONSOLE_BASE_URL": "",
            "EXECUTION_EVIDENCE_SYNC_URL": "https://console.example.test/unexpected",
        },
        {
            "QSL_CONSOLE_BASE_URL": "",
            "EXECUTION_EVIDENCE_SYNC_URL": "http://console.example.test/api/execution-evidence/sync",
        },
        {
            "QSL_CONSOLE_BASE_URL": "",
            "EXECUTION_EVIDENCE_SYNC_URL": "https://console.example.test/api/execution-evidence/sync?x=1",
        },
        {
            "QSL_CONSOLE_BASE_URL": "",
            "EXECUTION_EVIDENCE_SYNC_URL": "https://user@console.example.test/api/execution-evidence/sync",
        },
        {
            "QSL_CONSOLE_BASE_URL": "",
            "EXECUTION_EVIDENCE_SYNC_URL": "https://console.example.test:8443/api/execution-evidence/sync",
        },
    ],
)
def test_approved_console_origin_fails_closed_on_invalid_explicit_or_fallback_url(env):
    assert publisher.approved_console_origin(env) is None
    assert publisher.approved_sync_url(env) is None
    with (
        patch.dict("os.environ", env, clear=True),
        patch.object(publisher, "build_opener", side_effect=AssertionError("must not POST")),
    ):
        result = publisher._publish_once(
            {"synthetic": True}, sync_url=SYNTHETIC_SYNC_URL, token="synthetic-token"
        )
    assert result == {"status": "skipped", "reason": "publish_configuration_unavailable"}


@pytest.mark.parametrize("now,uris,expected_code,expected_out", [
    # Sunday 04:08 ET: Friday's probe is outside the 36h lookback and no newer probe exists.
    ((2026, 12, 13, 9, 8), [], 0, "skipped:probe_not_due_market_closed"),
    # Monday 04:32 ET, before the 09:35 ET probe.
    ((2026, 12, 14, 9, 32), [], 0, "skipped:probe_not_due_market_closed"),
    # Monday 09:40 ET: the probe was due and no report exists, so this stays a failure.
    ((2026, 12, 14, 14, 40), [], 2, "skipped:report_unavailable"),
    # Wednesday with no report is a real outage.
    ((2026, 12, 16, 9, 8), [], 2, "skipped:report_unavailable"),
])
def test_scheduled_run_skips_quietly_only_while_no_probe_is_due(now, uris, expected_code, expected_out, capsys):
    prefix = "gs://example-bucket/execution-reports/charles_schwab/soxl_soxx_trend_income/"
    env = {
        "GITHUB_ACTIONS": "true", "GITHUB_EVENT_NAME": "schedule",
        "SCHWAB_ACCOUNT_FACTS_SYNC_TOKEN": "synthetic-token", "QSL_CONSOLE_BASE_URL": SYNTHETIC_CONSOLE_BASE_URL,
        "ACCOUNT_FACTS_SYNC_URL": SYNTHETIC_SYNC_URL, "SCHWAB_ACCOUNT_FACTS_REPORT_PREFIX": prefix,
        "SCHWAB_ACCOUNT_FACTS_SERVICE_NAME": "synthetic-service", "SCHWAB_NET_ASSETS_CURRENCY": "USD",
        "SCHWAB_ACCOUNT_FACTS_TARGET_ID": "synthetic-target",
    }

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(*now, tzinfo=tz)

    with (patch.dict("os.environ", env, clear=True),
          patch.object(publisher, "datetime", Clock),
          patch.object(publisher, "_current_serving_revision", return_value="service-00007-abc"),
          patch.object(publisher, "_recent_report_uris", return_value=uris),
          patch.object(publisher, "_publish_once") as publish):
        assert publisher.main(["--latest-scheduled-report"]) == expected_code
    publish.assert_not_called()
    assert capsys.readouterr().out.strip() == expected_out


def test_probe_not_due_window_boundaries():
    utc = timezone.utc
    assert publisher._probe_not_due(datetime(2026, 12, 12, 21, 17, tzinfo=utc))      # Saturday
    assert publisher._probe_not_due(datetime(2026, 12, 14, 14, 34, tzinfo=utc))      # Mon 09:34 ET
    assert not publisher._probe_not_due(datetime(2026, 12, 14, 14, 35, tzinfo=utc))  # Mon 09:35 ET
    assert not publisher._probe_not_due(datetime(2026, 12, 11, 21, 17, tzinfo=utc))  # Friday evening
