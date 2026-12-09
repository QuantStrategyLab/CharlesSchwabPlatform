#!/usr/bin/env python3
"""Verify that an expected runtime report was written recently."""

from __future__ import annotations

import datetime as dt
import json
import os
import subprocess
import sys
import urllib.request
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pathlib import Path

from quant_platform_kit.common.execution_heartbeat_io import (
    base_report_uris,
    cat_gcs_json,
    describe_scheduler_job,
    enabled_value,
    env_bool,
    heartbeat_skip_reason_for_schedule,
    hydrate_runtime_target_schedules,
    list_gcs_objects,
    load_telegram_token_from_secret,
    month_segments,
    notice,
    notification_locale,
    object_updated_at,
    object_uri,
    parse_schedule_day_of_month_field,
    parse_timestamp,
    payload_account_scope,
    payload_matches,
    payload_service_name,
    report_errors,
    report_execution_status,
    report_globs,
    report_notification_failure,
    report_status,
    run_gcloud,
    runtime_target_enabled,
    runtime_target_payload,
    runtime_target_scheduler,
    scheduler_location,
    send_telegram,
    split_values,
    telegram_secret_project,
    write_assessment,
)

_ROOT = Path(__file__).resolve().parents[1]
for _path in (str(_ROOT / "src"), str(_ROOT)):
    if _path not in sys.path:
        sys.path.insert(0, _path)

from scripts.digest_coverage_warning import warn_coverage_unconfirmed  # noqa: E402
from charles_schwab_platform.notifications.receipt_alerts import render_receipt_alert  # noqa: E402
from charles_schwab_platform.notifications.unified import enabled as unified_enabled, publish_receipt, publish_approved_receipts  # noqa: E402
from charles_schwab_platform.notifications.approved_gates import report_gate_reasons  # noqa: E402
from quant_platform_kit.common.execution_receipts import attach_execution_receipt, validate_execution_receipt  # noqa: E402
from quant_platform_kit.common.operational_notification_localization import (  # noqa: E402
    format_operational_alert,
)
from quant_platform_kit.common.runtime_heartbeat_policy import filter_due_targets, filter_services_for_targets, load_runtime_targets, match_payload_target, runtime_target_configuration_has_enabled_targets, runtime_target_configuration_present, target_key, target_label, target_latest_due_at  # noqa: E402


DEFAULT_ACCEPT_STATUSES = {"ok", "skipped", "success", "completed", "no_action"}
DEFAULT_REJECT_STATUSES = {"error", "failed", "failure", "cancelled", "canceled", "timed_out"}
DEFAULT_ACCEPT_STAGES = {
    "DRY_RUN_COMPLETED",
    "FUNDING_BLOCKED",
    "NO_ACTION",
    "ORDERS_PLANNED",
    "PARTIAL_SUBMITTED",
    "RECONCILED",
    "SUBMITTED",
    "COMPLETED",
}
DEFAULT_REJECT_STAGES = {"ERROR", "EXECUTION_BLOCKED", "FAILED", "FAILURE"}


# Thin aliases keep existing module-level call sites and monkeypatches intact.
_write_assessment = write_assessment
_split_values = split_values
_env_bool = env_bool
_notification_locale = notification_locale


def _notice(key: str, /, **values: object) -> str:
    return notice(key, env={"NOTIFY_LANG": _notification_locale()}, **values)


_enabled_value = enabled_value
_parse_schedule_day_of_month_field = parse_schedule_day_of_month_field
_runtime_target_payload = runtime_target_payload
_runtime_target_enabled = runtime_target_enabled
_runtime_target_scheduler = runtime_target_scheduler
_heartbeat_skip_reason_for_schedule = heartbeat_skip_reason_for_schedule
_parse_timestamp = parse_timestamp
_month_segments = month_segments


def _base_report_uris() -> list[str]:
    # Schwab reports never include Firstrade's state bucket.
    return base_report_uris(include_firstrade_state_bucket=False)


def _load_required_services() -> list[str]:
    services = []
    enabled_target_services = []
    disabled_target_services = []
    for name in (
        "RUNTIME_HEARTBEAT_REQUIRED_SERVICES",
        "CLOUD_RUN_SERVICES",
        "CLOUD_RUN_SERVICE",
    ):
        services.extend(_split_values(os.environ.get(name)))

    raw_targets = (os.environ.get("CLOUD_RUN_SERVICE_TARGETS_JSON") or "").strip()
    if raw_targets:
        try:
            payload = json.loads(raw_targets)
            targets = payload.get("targets") if isinstance(payload, dict) else payload
            if isinstance(targets, list):
                for target in targets:
                    if not isinstance(target, dict):
                        continue
                    runtime_target = target.get("runtime_target") or target.get("runtime_target_json")
                    if isinstance(runtime_target, str):
                        try:
                            runtime_target = json.loads(runtime_target)
                        except json.JSONDecodeError:
                            runtime_target = {}
                    enabled_value = target.get("runtime_target_enabled")
                    if enabled_value is None:
                        enabled_value = target.get("RUNTIME_TARGET_ENABLED")
                    if enabled_value is None and isinstance(runtime_target, dict):
                        enabled_value = runtime_target.get("runtime_target_enabled")
                    for key in ("service", "service_name", "cloud_run_service"):
                        value = target.get(key) or (
                            runtime_target.get(key) if isinstance(runtime_target, dict) else None
                        )
                        if value:
                            target_services = _split_values(str(value))
                            if _enabled_value(enabled_value, default=True):
                                enabled_target_services.extend(target_services)
                            else:
                                disabled_target_services.extend(target_services)
                            break
        except json.JSONDecodeError:
            pass

    configured_targets = load_runtime_targets(os.environ, include_disabled=True)
    if configured_targets:
        enabled_target_services = [
            str(target.get("service") or "").strip()
            for target in configured_targets
            if target.get("enabled") is True
        ]
        disabled_target_services = [
            str(target.get("service") or "").strip()
            for target in configured_targets
            if target.get("enabled") is False
        ]

    services.extend(enabled_target_services)
    disabled = set(disabled_target_services) - set(enabled_target_services)
    seen = set()
    unique = []
    for service in services:
        if service not in seen and service not in disabled:
            seen.add(service)
            unique.append(service)
    return unique


def _report_globs(since: dt.datetime, now: dt.datetime) -> list[str]:
    return report_globs(since, now, base_uris=_base_report_uris())


_run_gcloud = run_gcloud
_scheduler_location = scheduler_location


def _gcloud_project_runner(project: str | None):
    def runner(args: list[str]) -> subprocess.CompletedProcess[str]:
        command = list(args)
        if project:
            command.extend(["--project", project])
        return _run_gcloud(command)

    return runner


def _describe_scheduler_job(
    job_name: str,
    *,
    project: str | None,
) -> dict[str, Any] | None:
    return describe_scheduler_job(
        job_name,
        project=project,
        location=_scheduler_location(),
        runner=_run_gcloud,
    )


def _hydrate_runtime_target_schedules(
    targets: list[dict[str, Any]],
    *,
    project: str | None,
) -> list[dict[str, Any]]:
    return hydrate_runtime_target_schedules(
        targets,
        project=project,
        describe_job=_describe_scheduler_job,
    )


def _list_gcs_objects(gcs_glob: str, *, project: str | None) -> list[dict[str, Any]]:
    return list_gcs_objects(gcs_glob, runner=_gcloud_project_runner(project))


def _cat_gcs_json(uri: str, *, project: str | None) -> dict[str, Any] | None:
    return cat_gcs_json(uri, runner=_gcloud_project_runner(project)) or None


_object_uri = object_uri
_object_updated_at = object_updated_at
_report_errors = report_errors


def _report_status(payload: dict[str, Any]) -> tuple[str, str]:
    summary = payload.get("summary")
    summary = summary if isinstance(summary, dict) else {}
    stage = str(payload.get("stage") or summary.get("stage") or "").strip()
    return report_status(payload), stage


_report_notification_failure = report_notification_failure
_payload_service_name = payload_service_name
_payload_account_scope = payload_account_scope


def _payload_matches(
    payload: dict[str, Any],
    required_services: list[str],
    *,
    required_targets: list[dict[str, Any]] | None = None,
) -> tuple[bool, str, str]:
    expected_platform = (os.environ.get("RUNTIME_HEARTBEAT_REPORT_PLATFORM") or "").strip().lower()
    if expected_platform:
        platform = str(payload.get("platform") or "").strip().lower()
        if platform != expected_platform:
            return False, "", f"platform={platform or '-'}"

    expected_scope = (os.environ.get("RUNTIME_HEARTBEAT_ACCOUNT_SCOPE") or "").strip().lower()
    if expected_scope:
        account_scope = _payload_account_scope(payload).lower()
        if account_scope != expected_scope:
            return False, "", f"account_scope={account_scope or '-'}"

    service_name = _payload_service_name(payload)
    if not payload_matches(
        payload,
        platform=expected_platform,
        services=required_services,
        account_scope=expected_scope,
    ):
        return False, service_name, f"service_name={service_name or '-'}"
    if required_targets:
        matched_target, reason = match_payload_target(payload, required_targets)
        if matched_target:
            return True, matched_target, reason
        target_services = {
            str(target.get("service") or "").strip()
            for target in required_targets
        }
        if service_name in target_services:
            return False, service_name, reason
    return True, service_name, "matched filters"


def _is_accepted_report(payload: dict[str, Any]) -> tuple[bool, str]:
    accepted_statuses = {
        value.lower()
        for value in (_split_values(os.environ.get("RUNTIME_HEARTBEAT_ACCEPT_STATUSES")) or DEFAULT_ACCEPT_STATUSES)
    }
    reject_statuses = {
        value.lower()
        for value in (_split_values(os.environ.get("RUNTIME_HEARTBEAT_REJECT_STATUSES")) or DEFAULT_REJECT_STATUSES)
    }
    accepted_stages = {
        value.upper()
        for value in (_split_values(os.environ.get("RUNTIME_HEARTBEAT_ACCEPT_STAGES")) or DEFAULT_ACCEPT_STAGES)
    }
    reject_stages = {
        value.upper()
        for value in (_split_values(os.environ.get("RUNTIME_HEARTBEAT_REJECT_STAGES")) or DEFAULT_REJECT_STAGES)
    }
    allow_errors = _env_bool("RUNTIME_HEARTBEAT_ACCEPT_REPORTS_WITH_ERRORS", False)

    status, stage = _report_status(payload)
    status_key = status.lower()
    stage_key = stage.upper()
    errors = _report_errors(payload)
    notification_failure = _report_notification_failure(payload)
    if errors and not allow_errors:
        return False, f"errors={len(errors)} status={status or '-'} stage={stage or '-'}"
    if notification_failure:
        return False, notification_failure
    if status_key in reject_statuses or stage_key in reject_stages:
        return False, f"rejected status={status or '-'} stage={stage or '-'}"
    summary = payload.get("summary")
    execution_status = str(
        (summary.get("execution_status") if isinstance(summary, dict) else None)
        or payload.get("execution_status")
        or ""
    ).strip().lower()
    if (
        execution_status in {"blocked", "error", "failed", "failure"}
        or execution_status.endswith("_blocked")
    ):
        return False, "rejected inner execution status"
    if status_key and status_key in accepted_statuses:
        return True, f"status={status}"
    if stage_key and stage_key in accepted_stages:
        return True, f"stage={stage}"
    if not status_key and not stage_key and not errors and not _env_bool("RUNTIME_HEARTBEAT_REQUIRE_STATUS", False):
        return True, "report exists"
    return False, f"unaccepted status={status or '-'} stage={stage or '-'}"


_telegram_secret_project = telegram_secret_project


def _telegram_token() -> str:
    direct_token = (os.environ.get("TELEGRAM_TOKEN") or os.environ.get("TG_TOKEN") or "").strip()
    if direct_token:
        return direct_token
    secret_name = (os.environ.get("TELEGRAM_TOKEN_SECRET_NAME") or "").strip()
    if not secret_name:
        return ""
    return load_telegram_token_from_secret(secret_name, runner=_run_gcloud) or ""


_report_execution_status = report_execution_status


def _market_closed_by_calendar(payload: dict[str, Any]) -> bool:
    """Recheck closure across the run; a producer's fail-closed fallback is not proof."""
    try:
        import pandas_market_calendars as mcal
        timezone = ZoneInfo(str(payload.get("market_timezone") or ""))
        started = _parse_timestamp(payload.get("started_at"), require_timezone=True)
        finished = _parse_timestamp(payload.get("finished_at"), require_timezone=True)
        if started is None or finished is None or finished < started:
            return False
        calendar = mcal.get_calendar(str(payload.get("market_calendar") or ""))
        if str(calendar.tz) != str(timezone):
            return False
        schedule = calendar.schedule(
            start_date=started.astimezone(timezone).date(),
            end_date=finished.astimezone(timezone).date(),
        )
        if len(schedule.index) == 0:
            return True
        for _day, session in schedule.iterrows():
            opened = _parse_timestamp(session.get("market_open"), require_timezone=True)
            closed = _parse_timestamp(session.get("market_close"), require_timezone=True)
            if opened is None or closed is None or closed <= opened:
                return False
            if started < closed and finished >= opened:
                return False
        return True
    except Exception:  # noqa: BLE001 - unreadable calendar must remain visible
        return False


def _is_proven_accepted_report(payload: dict[str, Any], *, now: dt.datetime) -> bool:
    """Use only the archive's cycle-produced proof; ACK does not mean filled."""
    summary = payload.get("summary")
    if (not isinstance(summary, dict) or payload.get("status") not in {"ok", "success", "completed"}
            or payload.get("dry_run") is not False or payload.get("platform") != "charles_schwab"
            or _report_execution_status(payload).lower() != "pending_reconciliation"):
        return False
    fact = summary.get("notification_digest")
    if not isinstance(fact, dict) or fact.get("schema_version") != "qsl.notification_cycle.v1":
        return False
    count = summary.get("orders_submitted_count")
    status_counts = summary.get("submitted_order_status_counts")
    if (type(count) is not int or count < 1 or type(summary.get("orders_pending_count")) is not int
            or summary.get("orders_pending_count") != count
            or summary.get("broker_submission_done") is not True
            or not isinstance(status_counts, dict) or not status_counts
            or any(key not in {"accepted", "submitted", "broker_acknowledged", "pending", "partially_filled"}
                   or type(value) is not int or value < 1 for key, value in status_counts.items())
            or sum(status_counts.values()) != count
            or fact.get("routine") is not True or fact.get("dry_run") is not False
            or type(fact.get("order_count")) is not int or fact.get("order_count") != count
            or fact.get("fill_count") is not None):
        return False
    started = _parse_timestamp(payload.get("started_at"), require_timezone=True)
    finished = _parse_timestamp(payload.get("finished_at"), require_timezone=True)
    if (started is None or finished is None or finished < started
            or finished > now + dt.timedelta(minutes=5)):
        return False
    diagnostics = payload.get("diagnostics")
    if not isinstance(diagnostics, dict):
        return False
    if (payload.get("errors") != [] or _report_errors(payload) or _report_notification_failure(payload)):
        return False
    if any(scope.get(key) for scope in (payload, summary, diagnostics) for key in (
        "notification_attention_reason_codes", "notification_order_issue", "reconciliation_required",
        "execution_blocked", "plugin_error", "persistence_error", "notification_error", "risk_flags",
    )):
        return False
    try:
        receipt = validate_execution_receipt(payload.get("execution_receipt"))
        attach_execution_receipt(dict(payload), receipt)
    except (ValueError, TypeError):
        return False
    return (receipt["outcome"] == "reconciliation_required"
            and receipt["platform"] == "schwab"
            and receipt["strategy_profile"] == payload.get("strategy_profile"))


def _is_quiet_report(payload: dict[str, Any], *, now: dt.datetime | None = None) -> bool:
    """Quiet a complete healthy receipt without duplicating the business notification."""
    if payload.get("errors") != [] or not isinstance(payload.get("errors"), list):
        return False
    if _report_errors(payload) or _report_notification_failure(payload):
        return False
    started = _parse_timestamp(payload.get("started_at"), require_timezone=True)
    finished = _parse_timestamp(payload.get("finished_at"), require_timezone=True)
    if started is None or finished is None or finished < started or (now is not None and finished > now + dt.timedelta(minutes=5)):
        return False
    summary = payload.get("summary")
    diagnostics = payload.get("diagnostics")
    if not isinstance(summary, dict) or not isinstance(diagnostics, dict):
        return False
    for scope in (payload, summary, diagnostics):
        scope_status = str(scope.get("status") or "").strip().lower()
        scope_stage = str(scope.get("stage") or "").strip().upper()
        if scope_status and scope_status not in {"ok", "success", "completed", "no_action", "skipped"}:
            return False
        if scope_stage == "FUNDING_BLOCKED" or (scope_stage and scope_stage not in DEFAULT_ACCEPT_STAGES):
            return False
        if any(scope.get(key) for key in (
            "pending_reconciliation", "reconciliation_required", "execution_blocked",
            "plugin_error", "persistence_error", "report_persistence_error", "notification_error",
        )):
            return False
        for key in ("orders_submitted_count", "orders_pending_count", "orders_filled_count", "orders_partially_filled_count"):
            if key in scope and (type(scope[key]) is not int or scope[key] < 0):
                return False
        execution_status = str(scope.get("execution_status") or "").strip().lower()
        if execution_status == "dry_run" and payload.get("dry_run") is not True:
            return False
        if execution_status and execution_status not in {"no_op", "no_action", "completed", "dry_run_completed", "dry_run", "executed", "submitted", "broker_acknowledged", "partially_filled", "pending"}:
            return False
    if "execution_receipt" in payload:
        try:
            receipt = validate_execution_receipt(payload["execution_receipt"])
        except (ValueError, TypeError):
            return False
        if (
            receipt["outcome"] in {"reconciliation_required", "failed", "risk_blocked"}
            or receipt["strategy_profile"] != payload.get("strategy_profile")
            or receipt["platform"] != {"interactive_brokers": "ibkr", "charles_schwab": "schwab"}.get(payload.get("platform"), payload.get("platform"))
        ):
            return False
    status, _stage = _report_status(payload)
    if status.lower() == "skipped":
        runtime_target = payload.get("runtime_target")
        closure_payload = dict(payload)
        for key in ("market", "market_calendar", "market_timezone"):
            nested = runtime_target.get(key) if isinstance(runtime_target, dict) else None
            if payload.get(key) and nested and payload[key] != nested:
                return False
            closure_payload[key] = payload.get(key) or nested
        if diagnostics.get("skip_reason") != "market_closed":
            return False
        for scope in (payload, summary, diagnostics):
            if any(scope.get(key) for key in (
                "orders_submitted", "submitted_orders", "orders_pending", "orders_filled",
                "orders_partially_filled", "option_orders_submitted", "option_orders_pending",
                "option_orders_filled", "option_orders_partially_filled",
            )):
                return False
            if any(scope.get(key, 0) != 0 for key in (
                "orders_submitted_count", "orders_pending_count", "orders_filled_count", "orders_partially_filled_count",
            )):
                return False
            if str(scope.get("execution_status") or "").lower() not in {"", "no_op", "no_action"}:
                return False
        if "execution_receipt" in payload and receipt["outcome"] not in {"not_due", "no_action", "no_signal", "no_rebalance"}:
            return False
        if not closure_payload.get("market") or not closure_payload.get("market_calendar"):
            return False
        try:
            ZoneInfo(str(closure_payload.get("market_timezone") or ""))
        except (ValueError, ZoneInfoNotFoundError):
            return False
        return _market_closed_by_calendar(closure_payload)
    return (
        status.lower() in {"ok", "success", "completed", "no_action"}
        and (str(summary.get("execution_status") or "").lower() in {"no_op", "no_action", "completed", "dry_run_completed", "dry_run", "executed", "submitted", "broker_acknowledged", "partially_filled", "pending"} or (not summary.get("execution_status") and "execution_receipt" in payload))
        and type(summary.get("orders_submitted_count")) is int
        and summary["orders_submitted_count"] >= 0
    )


def _send_telegram(message: str) -> bool:
    environment = dict(os.environ)
    token = _telegram_token()
    environment.pop("TELEGRAM_TOKEN_SECRET_NAME", None)
    if token:
        environment["TELEGRAM_TOKEN"] = token
    return send_telegram(message, env=environment, disable_link_preview=True)


def _workflow_run_url() -> str:
    if all(os.environ.get(key) for key in ("GITHUB_SERVER_URL", "GITHUB_REPOSITORY", "GITHUB_RUN_ID")):
        return f"{os.environ['GITHUB_SERVER_URL']}/{os.environ['GITHUB_REPOSITORY']}/actions/runs/{os.environ['GITHUB_RUN_ID']}"
    return ""


def _send_normal_heartbeat_legacy(name: str, detail: str, *, quiet_eligible: bool = True,
                                  attention_reason: str = "") -> int:
    if quiet_eligible:
        return 0
    message = format_operational_alert(
        locale=_notification_locale(), alert_type="execution_report_heartbeat", name=name,
        issues=["运行检查证据待核对" if _notification_locale() == "zh" else "Runtime check evidence needs review"],
        technical_details=[detail],
    )
    print(message)
    delivered_message = render_receipt_alert(
        locale=_notification_locale(), unconfirmed=True, workflow_url=_workflow_run_url(),
        attention_reason=attention_reason,
    )
    return 0 if _send_telegram(delivered_message[:3900]) else 1


def _send_normal_heartbeat(name: str, detail: str, *, quiet_eligible: bool = True,
                           recovery_at=None, attention_reason="", source_reports=()) -> int:
    def legacy():
        return _send_normal_heartbeat_legacy(name, detail, quiet_eligible=quiet_eligible,
                                             attention_reason=attention_reason)
    if not unified_enabled() and not quiet_eligible:
        return legacy()
    healthy = quiet_eligible and not attention_reason
    if unified_enabled() and healthy and source_reports and any(not report.get("execution_receipt") for report in source_reports):
        healthy = False
        attention_reason = "receipt_missing"
    message = render_receipt_alert(locale=_notification_locale(), unconfirmed=True,
                                   workflow_url=_workflow_run_url(), attention_reason=attention_reason)
    if healthy and source_reports:
        try:
            results = [publish_receipt(legacy, kind="healthy_heartbeat", reason="receipt_evidence_observed",
                recovered=recovery_at is not None, observed_at=recovery_at, source_report=report)
                for report in source_reports]
        except Exception:
            warn_coverage_unconfirmed(_send_telegram, _notification_locale())
            return 1
        return next((value for value in results if type(value) is int and value), 0)
    if healthy:
        return 0
    result = publish_receipt(
        legacy if healthy else lambda: _send_telegram(message),
        kind="healthy_heartbeat" if healthy else (attention_reason if attention_reason in {"order_status_unknown", "receipt_missing"} else "receipt_unacceptable"),
        reason=attention_reason or "receipt_evidence_unconfirmed",
        recovered=healthy and recovery_at is not None, observed_at=recovery_at,
    )
    # Receipt acceptance and workflow disposition are unchanged by routing.
    return result if type(result) is int else 0


def main(now: dt.datetime | None = None) -> int:
    project = (
        os.environ.get("RUNTIME_HEARTBEAT_GCP_PROJECT_ID")
        or os.environ.get("GCP_PROJECT_ID")
        or os.environ.get("GOOGLE_CLOUD_PROJECT")
    )
    name = os.environ.get("RUNTIME_HEARTBEAT_NAME") or os.environ.get("GITHUB_REPOSITORY") or "runtime"
    raw_target_enabled = (os.environ.get("RUNTIME_TARGET_ENABLED") or "").strip()
    explicit_disabled = bool(raw_target_enabled) and not _enabled_value(raw_target_enabled, default=True)
    if explicit_disabled or (
        not _runtime_target_enabled()
        and not runtime_target_configuration_has_enabled_targets(os.environ)
    ):
        _write_assessment("not_applicable", "runtime_target_disabled")
        print(f"Execution report heartbeat skipped for {name}: runtime target is disabled")
        return 0
    if (
        runtime_target_configuration_present(os.environ)
        and not runtime_target_configuration_has_enabled_targets(os.environ)
    ):
        _write_assessment("not_applicable", "no_enabled_runtime_target")
        print(
            f"Execution report heartbeat skipped for {name}: "
            "no enabled runtime target matches this heartbeat"
        )
        return 0
    lookback_hours = float(os.environ.get("RUNTIME_HEARTBEAT_LOOKBACK_HOURS") or "36")
    max_reports = int(os.environ.get("RUNTIME_HEARTBEAT_MAX_REPORTS_TO_READ") or "20")
    fail_workflow = _env_bool("RUNTIME_HEARTBEAT_FAIL_WORKFLOW_ON_ALERT", True)
    required_services = _load_required_services()

    now = now or dt.datetime.now(dt.timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=dt.timezone.utc)
    now = now.astimezone(dt.timezone.utc)
    since = now - dt.timedelta(hours=lookback_hours)
    due_since = now - dt.timedelta(hours=24)
    runtime_targets = load_runtime_targets(os.environ)
    try:
        runtime_targets = _hydrate_runtime_target_schedules(
            runtime_targets,
            project=project,
        )
    except RuntimeError as exc:
        _write_assessment("unavailable", "scheduler_policy_unavailable")
        message = format_operational_alert(
            locale=_notification_locale(),
            alert_type="execution_report_heartbeat",
            name=name,
            context={"lookback_hours": lookback_hours},
            issues=[_notice("heartbeat_scheduler_policy_error")],
            technical_details=[str(exc)],
        )
        print(message)
        delivered_message = render_receipt_alert(
            locale=_notification_locale(), scheduler_error=True, workflow_url=_workflow_run_url(),
        )
        publish_receipt(lambda: _send_telegram(delivered_message), kind="real_error", reason="scheduler_policy_unavailable")
        return 1 if fail_workflow else 0
    publication_grace_minutes = float(
        os.environ.get("RUNTIME_HEARTBEAT_PUBLICATION_GRACE_MINUTES") or "30"
    )
    if publication_grace_minutes < 0:
        raise ValueError("RUNTIME_HEARTBEAT_PUBLICATION_GRACE_MINUTES must be non-negative")
    due_targets, target_schedule_evaluated = filter_due_targets(
        runtime_targets,
        since=due_since,
        now=now,
        market_aware=_env_bool("RUNTIME_HEARTBEAT_MARKET_AWARE", True),
        publication_grace=dt.timedelta(minutes=publication_grace_minutes),
    )
    if runtime_targets and target_schedule_evaluated and not due_targets:
        _write_assessment("not_due", "no_due_runtime_schedule")
        target_names = ", ".join(target_label(target) for target in runtime_targets)
        schedule_reason = _heartbeat_skip_reason_for_schedule(due_since, now)
        print(
            f"Execution report heartbeat skipped for {name}: "
            + (
                schedule_reason
                or "no runtime target main schedule was due on an open market session "
                f"({target_names})"
            )
        )
        return _send_normal_heartbeat(name, _notice("heartbeat_no_scheduled_window_due"))
    if not runtime_targets:
        schedule_skip_reason = _heartbeat_skip_reason_for_schedule(due_since, now)
        if schedule_skip_reason:
            _write_assessment("not_due", "no_due_runtime_schedule")
            print(f"Execution report heartbeat skipped for {name}: {schedule_skip_reason}")
            return _send_normal_heartbeat(name, _notice("heartbeat_no_scheduler_run_due"))
    if due_targets:
        required_services = filter_services_for_targets(
            required_services,
            due_targets,
            all_targets=runtime_targets,
        )
    required_targets = [
        target
        for target in due_targets
        if not required_services or str(target.get("service") or "").strip() in required_services
    ]
    required_keys = [target_key(target) for target in required_targets]
    required_labels = {
        target_key(target): target_label(target)
        for target in required_targets
    }
    required_due_at = {
        target_key(target): due_at
        for target in required_targets
        if (due_at := target_latest_due_at(target)) is not None
    }
    target_services = {
        str(target.get("service") or "").strip()
        for target in required_targets
    }
    for service in required_services:
        if service not in target_services:
            required_keys.append(service)
            required_labels[service] = service
    if required_keys:
        max_reports = max(max_reports, min(200, len(required_keys) * 4))

    globs = _report_globs(since, now)
    if not globs:
        raise SystemExit("No heartbeat GCS report URI configured")

    objects: dict[str, tuple[str, dt.datetime]] = {}
    list_errors = []
    for gcs_glob in globs:
        try:
            for entry in _list_gcs_objects(gcs_glob, project=project):
                uri = _object_uri(entry)
                updated = _object_updated_at(entry)
                if uri and updated and updated >= since:
                    objects[uri] = (uri, updated)
        except RuntimeError as exc:
            list_errors.append(f"{gcs_glob}: {exc}")

    sorted_objects = sorted(objects.values(), key=lambda item: item[1], reverse=True)
    accepted = []
    accepted_by_service: dict[str, tuple[str, dt.datetime, str]] = {}
    inspected = []
    quiet_by_service = {}
    quiet_reports = []
    visible_report_details = []
    read_incomplete = False
    latest_report_seen = set()
    latest_services_seen = set()
    unreadable_objects = []
    latest_report_issues = []
    observations = []
    recovery_times = []
    notification_attention = []
    latest_block_reason = ""
    approved_latest = {}
    source_reports = []
    for uri, updated in sorted_objects[:max_reports]:
        payload = _cat_gcs_json(uri, project=project)
        if payload is None:
            unreadable_objects.append(updated)
            inspected.append(f"- {updated.isoformat()} {uri} unreadable")
            observations.append({"category": "unreadable", "updated": updated})
            continue
        matches, service_name, filter_reason = _payload_matches(
            payload,
            required_services,
            required_targets=required_targets,
        )
        if not matches:
            raw_service = _payload_service_name(payload)
            known_services = set(required_services) | target_services
            if raw_service in known_services and raw_service not in latest_services_seen:
                latest_services_seen.add(raw_service)
                latest_report_issues.append(f"{raw_service}: conflicting report identity ({filter_reason})")
            inspected.append(f"- {updated.isoformat()} {uri} skipped {filter_reason}")
            observations.append({"category": "identity_skipped", "updated": updated})
            continue
        if updated < due_since:
            inspected.append(f"- {updated.isoformat()} {uri} skipped predates current heartbeat window")
            observations.append({"category": "time_skipped", "updated": updated})
            continue
        latest_due_at = required_due_at.get(service_name)
        if latest_due_at is not None and updated < latest_due_at:
            inspected.append(
                f"- {updated.isoformat()} {uri} skipped "
                f"predates latest due schedule {latest_due_at.isoformat()}"
            )
            observations.append({"category": "time_skipped", "updated": updated})
            continue
        ok, reason = _is_accepted_report(payload)
        observations.append({
            "category": "accepted" if ok else (
                "blocked" if _report_execution_status(payload).lower() in {"blocked", "risk_blocked", "strategy_risk_rejected"}
                else "rejected"
            ),
            "updated": updated,
        })
        latest_services_seen.add(_payload_service_name(payload))
        is_latest_report = service_name not in latest_report_seen
        if is_latest_report:
            latest_report_seen.add(service_name)
            if not ok:
                if unified_enabled() and report_gate_reasons(payload, observed_at=now):
                    # Gate-only reports now carry outer error. Classify a copy
                    # with the legacy outer status so unrelated stage, error and
                    # delivery rejections still prevent notification deferral.
                    if _is_accepted_report({**payload, "status": "ok"}) == (False, "rejected inner execution status"):
                        approved_latest[service_name] = payload
                latest_report_issues.append(f"{service_name or name}: {reason}")
                if _report_execution_status(payload).lower() in {"blocked", "risk_blocked"}:
                    summary = payload.get("summary") or {}
                    latest_block_reason = str(summary.get("no_op_reason") or "blocked_run") if isinstance(summary, dict) else "blocked_run"
        inspected.append(f"- {updated.isoformat()} {uri} {reason}")
        if ok and is_latest_report:
            source_reports.append(payload)
            execution_status = _report_execution_status(payload).lower()
            proven_accepted = _is_proven_accepted_report(payload, now=now)
            quiet = proven_accepted or _is_quiet_report(payload, now=now)
            freshness_detail = ""
            if quiet and latest_due_at is not None:
                finished_at = _parse_timestamp(payload.get("finished_at"), require_timezone=True)
                if finished_at is None or finished_at < latest_due_at:
                    quiet = False
                    freshness_detail = "; payload finished_at predates latest due schedule"
            if not quiet and execution_status in {"unknown", "pending", "submitted", "broker_acknowledged", "partially_filled", "pending_reconciliation", "reconciliation_required"}:
                notification_attention.append("order_status_unknown")
            if not quiet:
                visible_report_details.append(
                    f"{service_name or name}: execution_status={_report_execution_status(payload) or 'unconfirmed'}; {reason}{freshness_detail}"
                )
            else:
                finished_at = _parse_timestamp(payload.get("finished_at"), require_timezone=True)
                if finished_at is not None:
                    recovery_times.append(finished_at)
            if required_keys:
                quiet_by_service.setdefault(service_name, quiet)
                accepted_by_service.setdefault(service_name, (uri, updated, reason))
            else:
                accepted.append((uri, updated, reason))
                quiet_reports.append(quiet)

    read_incomplete = bool(unreadable_objects)
    if (
        required_keys
        and all(key in accepted_by_service and quiet_by_service.get(key) for key in required_keys)
        and not latest_report_issues
    ):
        latest_complete_floor = min(accepted_by_service[key][1] for key in required_keys)
        read_incomplete = any(updated >= latest_complete_floor for updated in unreadable_objects)

    if required_keys:
        missing = [key for key in required_keys if key not in accepted_by_service]
        if not missing and not list_errors and not read_incomplete and not latest_report_issues:
            _write_assessment(
                "healthy" if all(quiet_by_service[key] for key in required_keys) and not notification_attention else "attention",
                "order_status_unknown" if notification_attention else (
                    "acceptable_report_observed" if all(quiet_by_service[key] for key in required_keys)
                    else "receipt_evidence_unconfirmed"
                ),
            )
            details = ", ".join(
                f"{required_labels[key]}@{accepted_by_service[key][1].isoformat()}"
                for key in required_keys
            )
            if visible_report_details:
                details += "; " + "; ".join(visible_report_details)
            print(f"Execution report heartbeat OK for {name}: {details}")
            return _send_normal_heartbeat(
                name, _notice("heartbeat_accepted_report", detail=details) if all(quiet_by_service[key] for key in required_keys) else details,
                quiet_eligible=all(quiet_by_service[key] for key in required_keys),
                recovery_at=min(recovery_times) if recovery_times else None,
                attention_reason="order_status_unknown" if notification_attention else "",
                source_reports=source_reports,
            )
    if accepted and not list_errors and not read_incomplete and not latest_report_issues:
        _write_assessment(
            "healthy" if all(quiet_reports) and not notification_attention else "attention",
            "order_status_unknown" if notification_attention else (
                "acceptable_report_observed" if all(quiet_reports) else "receipt_evidence_unconfirmed"
            ),
        )
        uri, updated, reason = accepted[0]
        print(
            f"Execution report heartbeat OK for {name}: {reason}, updated={updated.isoformat()}, uri={uri}"
        )
        return _send_normal_heartbeat(
            name,
            _notice("heartbeat_accepted_report", detail=f"{reason}, {updated.isoformat()}") if all(quiet_reports) else "; ".join(visible_report_details),
            quiet_eligible=all(quiet_reports),
            recovery_at=min(recovery_times) if recovery_times else None,
            attention_reason="order_status_unknown" if notification_attention else "",
            source_reports=source_reports,
        )

    _write_assessment(
        "unavailable" if list_errors or read_incomplete else "attention",
        "report_read_unavailable" if list_errors or read_incomplete else "acceptable_report_missing",
    )
    issues = []
    technical_details = list(latest_report_issues)
    if read_incomplete or latest_report_issues:
        issues.append(_notice("heartbeat_no_acceptable_report", count=min(len(sorted_objects), max_reports)))
    if list_errors:
        issues.append(_notice("heartbeat_list_failed"))
        technical_details.extend(list_errors[:3])
    if not sorted_objects:
        issues.append(_notice("heartbeat_no_recent_report", lookback_hours=f"{lookback_hours:g}"))
    elif required_keys:
        missing = [key for key in required_keys if key not in accepted_by_service]
        issues.append(
            _notice(
                "heartbeat_missing_acceptable_report",
                targets=", ".join(required_labels[key] for key in missing),
            )
        )
    else:
        issues.append(
            _notice(
                "heartbeat_no_acceptable_report",
                count=min(len(sorted_objects), max_reports),
            )
        )

    run_url = ""
    if os.environ.get("GITHUB_SERVER_URL") and os.environ.get("GITHUB_REPOSITORY") and os.environ.get("GITHUB_RUN_ID"):
        run_url = (
            f"{os.environ['GITHUB_SERVER_URL']}/{os.environ['GITHUB_REPOSITORY']}"
            f"/actions/runs/{os.environ['GITHUB_RUN_ID']}"
        )
    message = format_operational_alert(
        locale=_notification_locale(),
        alert_type="execution_report_heartbeat",
        name=name,
        context={"lookback_hours": f"{lookback_hours:g}"},
        issues=issues,
        recent_reports=inspected[:max_reports],
        technical_details=technical_details,
        workflow_url=run_url,
    )
    print(message)
    delivered_message = render_receipt_alert(
        locale=_notification_locale(), observations=observations,
        workflow_url=run_url, list_failed=bool(list_errors), missing=True,
        due_at=max(required_due_at.values()) if required_due_at else None,
    )[:3900]
    # A verified approved block is still rejected by the execution heartbeat.
    # Only its notification is deferred, after durable candidate publication.
    approved_only = (unified_enabled() and approved_latest and not list_errors and not read_incomplete
        and len(latest_report_issues) == len(approved_latest) and not notification_attention
        and (set(required_keys) <= set(approved_latest) | set(accepted_by_service) if required_keys
             else len(approved_latest) + len(accepted) == len(latest_report_seen))
        and (all(quiet_by_service.values()) if required_keys else all(quiet_reports)))
    if not approved_only or not publish_approved_receipts(list(approved_latest.values())):
        publish_receipt(lambda: _send_telegram(delivered_message),
            kind="receipt_unacceptable" if sorted_objects else "receipt_missing",
            reason=latest_block_reason or "execution_receipt_unacceptable")
    return 1 if fail_workflow else 0


if __name__ == "__main__":
    raise SystemExit(main())
