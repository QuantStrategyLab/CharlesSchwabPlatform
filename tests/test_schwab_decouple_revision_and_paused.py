"""Unit tests for Schwab prior-revision projection opt-in and paused-schedule helper."""

from __future__ import annotations

from datetime import datetime, timezone

from scripts import publish_account_facts_from_reports as publisher
from scripts import runtime_daily_source_facts as source_facts


def _sample_report(revision: str = "schwab-example-service-00001-aaa") -> dict:
    return {
        "schema_version": "runtime_report.v1",
        "platform": publisher.PLATFORM,
        "project_id": publisher.PROJECT_ID,
        "service_name": "schwab-example-service",
        "strategy_profile": publisher.STRATEGY_PROFILE,
        "account_scope": publisher.ACCOUNT_SCOPE,
        "status": "ok",
        "errors": [],
        "started_at": "2026-10-13T11:55:00Z",
        "finished_at": "2026-10-13T11:59:58Z",
        "runtime_target": {
            "strategy_profile": publisher.STRATEGY_PROFILE,
            "account_scope": "live",
            "account_selector": list(publisher.ACCOUNT_SELECTOR),
        },
        "diagnostics": {
            "runtime_revision": revision,
        },
        "summary": {
            "account_observation": {
                "account_hash": "EXAMPLEHASH0001",
                "observed_at": "2026-10-13T11:58:00Z",
                "net_assets": "100.00",
                "cash": [{"currency": "USD", "amount": "100.00"}],
            }
        },
    }


def _kwargs() -> dict:
    return {
        "source_report_uri": "gs://example-bucket/reports/schwab/2026-10/20261013T115958Z.json",
        "report_prefix": "gs://example-bucket/reports/schwab",
        "expected_service_name": "schwab-example-service",
        "expected_runtime_revision": "schwab-example-service-00002-bbb",
        "expected_target_id": "schwab-example-live",
        "expected_cash_currency": "USD",
        "now": datetime(2026, 10, 13, 12, 0, 0, tzinfo=timezone.utc),
    }


def test_default_strict_revision_still_rejects_prior_revision():
    result = publisher.project_schwab_account_facts_history(
        _sample_report("schwab-example-service-00001-aaa"),
        **_kwargs(),
    )
    assert result["status"] == "skipped"
    assert result["reason"] == "runtime_revision_mismatch"


def test_allow_prior_revision_accepts_same_service_and_rejects_foreign_service():
    accepted = publisher.project_schwab_account_facts_history(
        _sample_report("schwab-example-service-00001-aaa"),
        allow_prior_revision=True,
        **_kwargs(),
    )
    assert accepted.get("status") != "skipped" or accepted.get("reason") != "runtime_revision_mismatch"

    foreign = publisher.project_schwab_account_facts_history(
        _sample_report("other-service-00001-aaa"),
        allow_prior_revision=True,
        **_kwargs(),
    )
    assert foreign["status"] == "skipped"
    assert foreign["reason"] == "runtime_revision_mismatch"


def test_is_paused_schedule_distinguishes_paused_from_errors():
    assert source_facts.is_paused_schedule(source_facts.SourceFacts("scheduler_paused", "rev-1")) is True
    assert source_facts.is_paused_schedule(source_facts.SourceFacts("scheduler_disabled", "rev-1")) is True
    assert source_facts.is_paused_schedule(source_facts.SourceFacts("verified", "rev-1")) is False
    assert source_facts.is_paused_schedule(source_facts.SourceFacts("service_unavailable")) is False
