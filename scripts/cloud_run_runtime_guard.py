#!/usr/bin/env python3
"""Check Cloud Scheduler and Cloud Run logs, then notify Telegram on failures."""

from __future__ import annotations

import datetime as dt
import json
import os
import re
import subprocess
import sys
import time
import urllib.parse
import urllib.request
from types import SimpleNamespace
from typing import Any

from quant_platform_kit.cloud import _runtime_guard_checks as checks
from quant_platform_kit.cloud import cloud_run_runtime_guard as shared
from quant_platform_kit.cloud._runtime_guard_checks import RuntimeGuardProfile
from quant_platform_kit.common.operational_notification_localization import (
    format_operational_alert,
    operational_notification_text,
    resolve_operational_notification_locale,
)

try:
    from scripts import runtime_guard_alert_dedupe as alert_dedupe
except ModuleNotFoundError:  # executed as `python scripts/cloud_run_runtime_guard.py`
    import runtime_guard_alert_dedupe as alert_dedupe  # type: ignore[no-redef]


PROFILE = RuntimeGuardProfile(
    alert_name="Cloud Run",
    alert_name_from_env=True,
    include_project_in_alert_context=True,
    verbose_gcloud_errors=True,
    disable_link_preview=False,
    success_line_style="services",
    ignore_active_lkg_reconcile_gates=True,
)

ERROR_SEVERITIES = set(checks.ERROR_SEVERITIES)
FAILURE_WORDS = checks.FAILURE_WORDS
SCHEDULER_CLOUD_RUN_DEDUP_SECONDS = checks.SCHEDULER_CLOUD_RUN_DEDUP_SECONDS
DEFAULT_LOG_QUERY_MAX_ATTEMPTS = checks.DEFAULT_LOG_QUERY_MAX_ATTEMPTS
DEFAULT_LOG_QUERY_RETRY_SECONDS = checks.DEFAULT_LOG_QUERY_RETRY_SECONDS
_RETRYABLE_LOG_QUERY_MARKERS = checks.RETRYABLE_LOG_QUERY_MARKERS

_scheduler_job_pattern_for_services = checks.scheduler_job_pattern_for_services
_scheduler_job_names = checks.scheduler_job_names
_job_matches_service = checks.job_matches_service
_entry_job_name = checks.entry_job_name
_scheduler_entry_since = checks.scheduler_entry_since
_is_duplicate_scheduler_failure = checks.is_duplicate_scheduler_failure
_is_retryable_log_query_error = checks.is_retryable_log_query_error
_parse_timestamp = checks.parse_timestamp
_format_timestamp = checks.format_timestamp
_target_field = checks.target_field
_runtime_target = checks.runtime_target
_coerce_bool = checks.coerce_bool
_target_enabled = checks.target_enabled
_target_service_names = checks.target_service_names
_status = checks.entry_status
_entry_text = checks.entry_text
_request_path = checks.request_path
_is_success = checks.is_success


def _split_values(raw: str | None) -> list[str]:
    return checks.split_values(raw)


def _env_bool(name: str, default: bool = False) -> bool:
    return checks.env_bool(os.environ, name, default)


def _notification_locale() -> str:
    return resolve_operational_notification_locale(os.environ.get("NOTIFY_LANG"))


def _notice(key: str, /, **values: object) -> str:
    return operational_notification_text(_notification_locale(), key, **values)


def _load_services() -> list[str]:
    return checks.load_services(os.environ, PROFILE)


def _cloud_run_log_filter(service: str, since_text: str, region: str = "") -> str:
    return checks.cloud_run_log_filter(
        service, since_text, region, timestamp_last=PROFILE.timestamp_filter_last
    )


def _service_job_aliases(service: str) -> list[str]:
    service_name = str(service or "").strip()
    if not service_name:
        return []
    aliases = [service_name]
    if service_name.endswith("-service"):
        aliases.append(service_name.removesuffix("-service"))
    return list(dict.fromkeys(aliases))


def _services_without_success(
    services: list[str],
    success_count_by_service: dict[str, int],
    queried_services: set[str],
) -> list[str]:
    return [
        service
        for service in services
        if service in queried_services and success_count_by_service.get(service, 0) == 0
    ]


def _run_gcloud(args: list[str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(args, text=True, capture_output=True, check=False)


def _run_gcloud_json(args: list[str], context: str) -> Any:
    return shared._run_gcloud_json(args, context, _run_gcloud)


def _log_query_retry_config() -> tuple[int, float]:
    return checks.log_query_retry_config(os.environ)


def _run_gcloud_logging(project: str, log_filter: str, limit: int) -> list[dict[str, Any]]:
    settings = SimpleNamespace(project=project, log_limit=limit)
    return shared._run_logging(settings, log_filter, os.environ, _run_gcloud, time.sleep)


def _target_configuration() -> tuple[list[dict[str, Any]], dict[str, Any]]:
    return checks.target_configuration(os.environ)


def _target_payloads() -> list[dict[str, Any]]:
    targets, _defaults = _target_configuration()
    return targets


def _region_for_service(service: str) -> str:
    return checks.region_for_service(service, os.environ, PROFILE)


def _latest_ready_revision_started_at(project: str, service: str) -> dt.datetime | None:
    return shared._revision_started_at(
        project, service, _region_for_service(service), _run_gcloud
    )


def _cloud_run_log_since(project: str, service: str, fallback: dt.datetime) -> dt.datetime:
    try:
        revision_start = _latest_ready_revision_started_at(project, service)
    except RuntimeError as exc:
        print(
            f"Unable to resolve latest ready revision for {service}; using lookback window: {exc}",
            file=sys.stderr,
        )
        return fallback
    if revision_start and revision_start > fallback:
        return revision_start
    return fallback


def _is_ignorable_monitor_dispatch_capacity_warning(entry: dict[str, Any]) -> bool:
    return checks.is_ignorable_monitor_dispatch_capacity_warning(entry, os.environ)


def _live_continuity_state_from_runtime_target() -> str:
    return checks.live_continuity_state(os.environ)


def _is_ignorable_active_lkg_reconcile_gate_reject(entry: dict[str, Any]) -> bool:
    if not _env_bool("RUNTIME_GUARD_IGNORE_ACTIVE_LKG_RECONCILE_GATE_REJECTS", False):
        return False
    return checks.is_ignorable_active_lkg_reconcile_gate_reject(entry, os.environ)


def _is_failure(entry: dict[str, Any]) -> bool:
    return checks.is_failure(entry, os.environ, PROFILE)


def _labels(entry: dict[str, Any]) -> dict[str, Any]:
    resource = entry.get("resource") or {}
    labels = resource.get("labels") or {}
    return labels if isinstance(labels, dict) else {}


def _summarize(entry: dict[str, Any]) -> str:
    labels = _labels(entry)
    target = labels.get("service_name") or labels.get("job_id") or labels.get("job_name")
    timestamp = str(entry.get("timestamp") or "-")
    severity = str(entry.get("severity") or "-")
    status = _status(entry)
    status_text = f" status={status}" if status is not None else ""
    text = re.sub(r"\s+", " ", _entry_text(entry)).strip()
    if len(text) > 180:
        text = text[:177] + "..."
    suffix = f" {text}" if text else ""
    return f"- {timestamp} {target or '<unknown>'} severity={severity}{status_text}{suffix}"


def _telegram_secret_project() -> str | None:
    return (
        os.environ.get("RUNTIME_HEARTBEAT_GCP_PROJECT_ID")
        or os.environ.get("RUNTIME_GUARD_GCP_PROJECT_ID")
        or os.environ.get("GCP_PROJECT_ID")
        or os.environ.get("GOOGLE_CLOUD_PROJECT")
    )


def _load_telegram_token_from_secret() -> str:
    secret_name = (os.environ.get("TELEGRAM_TOKEN_SECRET_NAME") or "").strip()
    if not secret_name:
        return ""
    command = ["gcloud", "secrets", "versions", "access", "latest", "--secret", secret_name]
    project = _telegram_secret_project()
    if project:
        command.extend(["--project", project])
    result = _run_gcloud(command)
    if result.returncode != 0:
        detail = (result.stderr or result.stdout or "").strip()
        print(
            f"Unable to read Telegram token from Secret Manager: {detail or 'gcloud failed'}",
            file=sys.stderr,
        )
        return ""
    return result.stdout.strip()


def _telegram_token() -> str:
    direct_token = (os.environ.get("TELEGRAM_TOKEN") or os.environ.get("TG_TOKEN") or "").strip()
    if direct_token:
        return direct_token
    return _load_telegram_token_from_secret()


def _send_telegram(message: str) -> bool:
    targets: list[tuple[str, str]] = []

    token = _telegram_token()
    for chat_id in _split_values(os.environ.get("GLOBAL_TELEGRAM_CHAT_ID")):
        if token:
            targets.append((token, chat_id))

    unique_targets = list(dict.fromkeys(targets))
    if not unique_targets:
        print("No Telegram token/chat configured; unable to send runtime guard alert.", file=sys.stderr)
        return False

    ok = True
    base_url = "https://api.telegram.org"
    for token_value, chat_id in unique_targets:
        body = urllib.parse.urlencode({"chat_id": chat_id, "text": message}).encode()
        request = urllib.request.Request(
            f"{base_url.rstrip('/')}/bot{token_value}/sendMessage",
            data=body,
            method="POST",
        )
        try:
            with urllib.request.urlopen(request, timeout=15) as response:
                if response.status >= 400:
                    ok = False
                    print(f"Telegram returned HTTP {response.status}", file=sys.stderr)
        except Exception as exc:  # noqa: BLE001
            ok = False
            print(f"Telegram send failed: {type(exc).__name__}", file=sys.stderr)
    return ok


def main() -> int:
    project = (
        os.environ.get("RUNTIME_GUARD_GCP_PROJECT_ID")
        or os.environ.get("GCP_PROJECT_ID")
        or os.environ.get("GOOGLE_CLOUD_PROJECT")
    )
    if not project:
        raise SystemExit("GCP_PROJECT_ID or GOOGLE_CLOUD_PROJECT is required")

    name = os.environ.get("RUNTIME_GUARD_NAME") or os.environ.get("GITHUB_REPOSITORY") or "Cloud Run"
    lookback_minutes = int(os.environ.get("RUNTIME_GUARD_LOOKBACK_MINUTES") or "180")
    limit = int(os.environ.get("RUNTIME_GUARD_LOG_LIMIT") or "200")
    require_success = _env_bool("RUNTIME_GUARD_REQUIRE_SUCCESS", False)
    fail_workflow = _env_bool("RUNTIME_GUARD_FAIL_WORKFLOW_ON_ALERT", True)
    check_scheduler = _env_bool("RUNTIME_GUARD_CHECK_SCHEDULER", True)
    ignore_pre_ready_logs = _env_bool("RUNTIME_GUARD_IGNORE_PRE_READY_REVISION_LOGS", True)

    since = (
        dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=lookback_minutes)
    ).replace(microsecond=0)
    since_text = since.isoformat().replace("+00:00", "Z")

    issues: list[str] = []
    details: list[str] = []
    alert_event_ids: list[str] = []
    success_count = 0
    success_count_by_service: dict[str, int] = {}
    queried_services: set[str] = set()
    cloud_run_failures_by_service: dict[str, list[dict[str, Any]]] = {}
    service_since_by_name: dict[str, dt.datetime] = {}

    try:
        services = _load_services()
    except RuntimeError as exc:
        services = []
        issues.append(_notice("runtime_guard_service_configuration_error"))
        details.append(f"service configuration error: {exc}")
    scheduler_pattern = (
        os.environ.get("RUNTIME_GUARD_SCHEDULER_JOB_PATTERN")
        or _scheduler_job_pattern_for_services(services)
    )

    for service in services:
        service_since = _cloud_run_log_since(project, service, since) if ignore_pre_ready_logs else since
        service_since_by_name[service] = service_since
        service_since_text = _format_timestamp(service_since)
        log_filter = _cloud_run_log_filter(service, service_since_text, _region_for_service(service))
        try:
            entries = _run_gcloud_logging(project, log_filter, limit)
        except RuntimeError as exc:
            issues.append(_notice("runtime_guard_cloud_run_log_query_failed", service=service))
            details.append(f"Cloud Run log query failed for {service}: {exc}")
            continue
        queried_services.add(service)
        failures = [entry for entry in entries if _is_failure(entry)]
        cloud_run_failures_by_service[service] = failures
        service_success_count = sum(1 for entry in entries if _is_success(entry))
        success_count_by_service[service] = service_success_count
        success_count += service_success_count
        if failures:
            issues.append(
                _notice(
                    "runtime_guard_cloud_run_failure_logs",
                    count=len(failures),
                    service=service,
                )
            )
            details.extend(_summarize(entry) for entry in failures[:5])
            alert_event_ids.extend(alert_dedupe.event_id(entry) for entry in failures)

    if services and require_success:
        for service in _services_without_success(
            services,
            success_count_by_service,
            queried_services,
        ):
            issues.append(
                _notice(
                    "runtime_guard_no_successful_request",
                    service=service,
                    lookback_minutes=lookback_minutes,
                )
            )

    if check_scheduler and scheduler_pattern:
        log_filter = f'resource.type="cloud_scheduler_job" AND timestamp >= "{since_text}"'
        try:
            entries = _run_gcloud_logging(project, log_filter, limit)
            if scheduler_pattern:
                regex = re.compile(scheduler_pattern)
                entries = [
                    entry
                    for entry in entries
                    if regex.search(_entry_job_name(entry).rsplit("/", 1)[-1])
                ]
            failures = []
            for entry in entries:
                if not _is_failure(entry):
                    continue
                entry_timestamp = _parse_timestamp(entry.get("timestamp"))
                entry_since = _scheduler_entry_since(entry, service_since_by_name, since)
                if entry_timestamp and entry_timestamp < entry_since:
                    continue
                if _is_duplicate_scheduler_failure(
                    entry,
                    cloud_run_failures_by_service,
                ):
                    continue
                failures.append(entry)
            if failures:
                issues.append(
                    _notice(
                        "runtime_guard_scheduler_failure_logs",
                        count=len(failures),
                    )
                )
                details.extend(_summarize(entry) for entry in failures[:5])
                alert_event_ids.extend(alert_dedupe.event_id(entry) for entry in failures)
        except RuntimeError as exc:
            issues.append(_notice("runtime_guard_scheduler_log_query_failed"))
            details.append(f"Cloud Scheduler log query failed: {exc}")
    elif check_scheduler:
        print("Skipping Cloud Scheduler check because no scheduler job pattern could be derived.", file=sys.stderr)

    if not issues:
        alert_dedupe.clear_issues()
        service_text = ", ".join(services) if services else "<none configured>"
        print(
            f"Runtime guard OK for {name}: services={service_text}, lookback={lookback_minutes}m, successes={success_count}"
        )
        return 0

    run_url = ""
    if os.environ.get("GITHUB_SERVER_URL") and os.environ.get("GITHUB_REPOSITORY") and os.environ.get("GITHUB_RUN_ID"):
        run_url = (
            f"{os.environ['GITHUB_SERVER_URL']}/{os.environ['GITHUB_REPOSITORY']}"
            f"/actions/runs/{os.environ['GITHUB_RUN_ID']}"
        )
    message = format_operational_alert(
        locale=_notification_locale(),
        alert_type="runtime_guard",
        name=name,
        context={"project": project, "lookback_minutes": lookback_minutes},
        issues=issues,
        # Keep provider audit payloads in their source logs, including on pinned QPK.
        technical_details=(),
        workflow_url=run_url,
    )
    print(message)
    decision = alert_dedupe.decide(name=name, issues=issues, event_ids=alert_event_ids)
    print(decision.log_line())
    if not decision.send:
        print(f"Runtime guard alert suppressed as a repeat for {name}; no new failure entries.")
        return 1 if fail_workflow else 0
    _send_telegram(message[:3900])
    return 1 if fail_workflow else 0


if __name__ == "__main__":
    raise SystemExit(main())
