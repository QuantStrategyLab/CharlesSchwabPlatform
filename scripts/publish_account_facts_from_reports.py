"""Project and optionally publish one archived Schwab runtime observation."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
from collections.abc import Mapping
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

_SRC_DIR = Path(__file__).resolve().parents[1] / "src"
if _SRC_DIR.is_dir() and str(_SRC_DIR) not in sys.path:
    sys.path.insert(0, str(_SRC_DIR))

from charles_schwab_platform.notifications.report_projection_support import (  # noqa: E402
    MAX_POSITIONS as _MAX_POSITIONS,
    POSITIONS_KEYS,
    POSITIONS_SCOPE,
    ProjectionError as _ProjectionError,
    money_text as _money_text,
    project_positions as _project_positions,
)


HISTORY_SCHEMA = "schwab_account_snapshot_history.v1"
SNAPSHOT_SCHEMA = "schwab_account_snapshot.v1"
SOURCE_BINDING_KIND = "deployment_runtime_account"
ACCOUNT_FACTS_SYNC_PATH = "/api/account-facts/sync"
APPROVED_CONSOLE_BASE_URL_ENV = "QSL_CONSOLE_BASE_URL"
EXECUTION_EVIDENCE_SYNC_URL_ENV = "EXECUTION_EVIDENCE_SYNC_URL"
_EXPLICIT_ORIGIN_PATHS = frozenset({""})
_FALLBACK_EVIDENCE_PATHS = frozenset({"", "/", "/api/execution-evidence/sync"})
_CONSOLE_HOST_RE = re.compile(
    r"(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,63}\Z",
    re.ASCII,
)
USER_AGENT = "QSL-Schwab-AccountFacts/1.0"
PROJECT_ID = "charlesschwabquant"
REGION = "us-central1"
STRATEGY_PROFILE = "soxl_soxx_trend_income"
ACCOUNT_SCOPE = "live"
ACCOUNT_SELECTOR = ("live",)
_MARKET_SCOPE_TOKENS = frozenset({"US", "HK", "CN", "SG"})


def _runtime_account_scope_kind(
    value: object,
    *,
    expected_target_id: str | None = None,
) -> str:
    """Amount-free classification of runtime_target.account_scope (no raw value)."""
    if value is None:
        return "absent"
    if not isinstance(value, str):
        return "non_string"
    text = value.strip()
    if not text:
        return "blank"
    if text.lower() == ACCOUNT_SCOPE:
        return "live"
    if text.upper() in _MARKET_SCOPE_TOKENS:
        return "market_code"
    if (
        isinstance(expected_target_id, str)
        and expected_target_id.strip()
        and text == expected_target_id.strip()
    ):
        return "looks_like_target_id"
    # Opaque account hashes used elsewhere are long case-sensitive tokens.
    if len(text) >= 32 and all(ch.isalnum() or ch in "-_" for ch in text):
        return "hash_shaped"
    if text.lower() in {"paper", "dry_run", "dry-run", "prod", "production"}:
        return "mode_token"
    return "other_token"

PLATFORM = "charles_schwab"
MAX_AGE = timedelta(hours=36)
FUTURE_SKEW = timedelta(minutes=5)
_REPORT_PARTS = re.compile(r"^(\d{4}-\d{2})/(\d{8}T\d{6}Z)\.json$")
_DECIMAL_TEXT = re.compile(r"^-?(?:0|[1-9]\d*)(?:\.\d+)?$")
_ACCOUNT_TYPE_TOKEN = re.compile(r"[A-Za-z_]{1,32}\Z", re.ASCII)
_REVISION = re.compile(r"^[a-z][a-z0-9-]{0,62}$")
_REVISION_SUFFIX = re.compile(r"^-(\d{5})-[a-z0-9]{3}$", re.ASCII)


def _probe_not_due(now: datetime) -> bool:
    """True while no fresh probe report can exist: weekends and Monday before the 09:35 ET probe."""
    eastern = now.astimezone(ZoneInfo("America/New_York"))
    return eastern.weekday() >= 5 or (eastern.weekday() == 0 and (eastern.hour, eastern.minute) < (9, 35))


def _env_allow_prior_revision(env: Mapping[str, str] | None = None) -> bool:
    source = os.environ if env is None else env
    return source.get("SCHWAB_ACCOUNT_FACTS_ALLOW_PRIOR_REVISION", "").strip().lower() == "true"


def prepare_sync_payload(
    body: Mapping[str, Any], *, include_positions: bool = False, include_external_flow: bool = False,
) -> dict[str, Any]:
    """Keep only receiver fields from an already validated archive projection."""
    allowed = {
        "schema_version", "snapshot_schema_version", "account_scope", "target_id",
        "source_binding", "observed_started_at", "observed_finished_at",
        "snapshot_atomic", "observation_date", "broker_reported_balances", "cash",
        "account_hash", "broker_account_type",
    }
    if include_positions is True:
        allowed.update(POSITIONS_KEYS)
    if include_external_flow is True:
        allowed.add("externalFlow")
    return {key: value for key, value in body.items() if key in allowed}


def _instant(value: object) -> datetime:
    if not isinstance(value, str) or not value:
        raise _ProjectionError("invalid_observation_time")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            raise ValueError
        return parsed.astimezone(timezone.utc)
    except (OverflowError, ValueError):
        raise _ProjectionError("invalid_observation_time") from None


def _report_uri_parts(uri: str, report_prefix: str) -> tuple[str, str]:
    parsed = urlsplit(uri)
    expected = urlsplit(report_prefix)
    if (
        not _valid_report_prefix(report_prefix)
        or parsed.scheme != "gs"
        or not parsed.netloc
        or parsed.query
        or parsed.fragment
        or parsed.username is not None
        or parsed.password is not None
        or parsed.netloc != expected.netloc
    ):
        raise _ProjectionError("report_uri_invalid")
    path = parsed.path.lstrip("/")
    prefix_path = expected.path.lstrip("/")
    if not path.startswith(prefix_path):
        raise _ProjectionError("report_uri_invalid")
    match = _REPORT_PARTS.fullmatch(path[len(prefix_path):])
    if not match:
        raise _ProjectionError("report_uri_invalid")
    return match.group(1), match.group(2)


def _valid_report_prefix(report_prefix: str) -> bool:
    if (
        not isinstance(report_prefix, str)
        or not report_prefix
        or report_prefix.strip() != report_prefix
    ):
        return False
    expected = urlsplit(report_prefix)
    return not (
        expected.scheme != "gs"
        or not expected.netloc
        or expected.query
        or expected.fragment
        or expected.username is not None
        or expected.password is not None
        or not expected.path.endswith("/")
        or expected.path.lstrip("/")
        != "execution-reports/charles_schwab/soxl_soxx_trend_income/"
        or any(char in expected.path for char in "*?[]")
    )


def _binding_id(account_hash: str, service_name: str) -> str:
    binding = {
        "account_hash": account_hash,
        "account_scope": ACCOUNT_SCOPE,
        "account_selector": ACCOUNT_SCOPE,
        "currency_source": "owner_confirmed",
        "net_assets_currency": "USD",
        "platform": "schwab",
        "project_id": PROJECT_ID,
        "service_name": service_name,
    }
    canonical = json.dumps(
        binding,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


def project_schwab_account_facts_history(
    report: Mapping[str, Any],
    *,
    source_report_uri: str,
    report_prefix: str,
    expected_service_name: str,
    expected_runtime_revision: str,
    expected_target_id: str,
    expected_cash_currency: str | None = None,
    external_flow_enabled: bool = False,
    allow_prior_revision: bool = False,
    now: datetime,
) -> dict[str, Any]:
    """Return the strict Schwab history body or an amount-free skip reason."""
    try:
        if not isinstance(report, Mapping) or report.get("schema_version") != "runtime_report.v1":
            raise _ProjectionError("report_invalid")
        if (
            report.get("platform") != PLATFORM
            or report.get("project_id") != PROJECT_ID
            or not expected_service_name
            or report.get("service_name") != expected_service_name
            or report.get("strategy_profile") != STRATEGY_PROFILE
            or report.get("account_scope") not in (None, ACCOUNT_SCOPE)
            or report.get("status") not in ("ok", "error")
            or report.get("errors") != []
        ):
            raise _ProjectionError("report_identity_mismatch")
        runtime_target = report.get("runtime_target")
        if not isinstance(runtime_target, Mapping):
            raise _ProjectionError("runtime_target_mismatch")
        if runtime_target.get("strategy_profile") != STRATEGY_PROFILE:
            raise _ProjectionError("runtime_target_profile_mismatch")
        # Archive reports may omit runtime_target.account_scope (null/absent).
        # Accept None / blank / case-insensitive "live"; reject any other token.
        scope_kind = _runtime_account_scope_kind(
            runtime_target.get("account_scope"),
            expected_target_id=expected_target_id,
        )
        if scope_kind not in {"absent", "blank", "live"}:
            raise _ProjectionError(f"runtime_target_scope_mismatch:{scope_kind}")
        diagnostics = report.get("diagnostics")
        actual_revision = diagnostics.get("runtime_revision") if isinstance(diagnostics, Mapping) else None
        if not isinstance(diagnostics, Mapping) or not isinstance(actual_revision, str):
            raise _ProjectionError("runtime_revision_mismatch")
        if allow_prior_revision:
            actual_match = (
                _REVISION_SUFFIX.fullmatch(actual_revision[len(expected_service_name):])
                if actual_revision.startswith(expected_service_name)
                else None
            )
            expected_match = (
                _REVISION_SUFFIX.fullmatch(expected_runtime_revision[len(expected_service_name):])
                if expected_runtime_revision and expected_runtime_revision.startswith(expected_service_name)
                else None
            )
            actual_gen = int(actual_match.group(1)) if actual_match is not None else 0
            expected_gen = int(expected_match.group(1)) if expected_match is not None else 0
            if (
                _REVISION.fullmatch(actual_revision) is None
                or actual_match is None
                or expected_match is None
                or actual_gen < 1
                or actual_gen > expected_gen
                or (actual_gen == expected_gen and actual_revision != expected_runtime_revision)
            ):
                raise _ProjectionError("runtime_revision_mismatch")
        elif not expected_runtime_revision or actual_revision != expected_runtime_revision:
            raise _ProjectionError("runtime_revision_mismatch")
        if not isinstance(now, datetime) or now.tzinfo is None or now.utcoffset() is None:
            raise _ProjectionError("invalid_observation_time")
        current = now.astimezone(timezone.utc)
        if report.get("status") == "error":
            # A validated gate-only error still carries the broker observation.
            # Validate identity/time first and never relabel execution as healthy.
            from charles_schwab_platform.notifications.approved_gates import report_gate_reasons
            if not report_gate_reasons(report, observed_at=current):
                raise _ProjectionError("report_identity_mismatch")

        summary = report.get("summary")
        observation = summary.get("account_observation") if isinstance(summary, Mapping) else None
        if not isinstance(observation, Mapping):
            raise _ProjectionError("account_observation_missing")
        account_hash = observation.get("account_hash")
        if not isinstance(account_hash, str) or not account_hash or account_hash != account_hash.strip():
            raise _ProjectionError("account_identity_invalid")
        # Legacy ["live"] or native single-hash selector matching observation.
        selector = runtime_target.get("account_selector")
        if selector != list(ACCOUNT_SELECTOR):
            if (
                not isinstance(selector, list)
                or len(selector) != 1
                or not isinstance(selector[0], str)
                or not selector[0]
                or selector[0] != selector[0].strip()
                or selector[0] != account_hash
            ):
                raise _ProjectionError("runtime_target_selector_mismatch")
        if (
            observation.get("currency") is not None
            or observation.get("net_assets_currency") != "USD"
            or observation.get("net_assets_currency_source") != "owner_confirmed"
            or observation.get("net_assets_source") != "liquidationValue"
        ):
            raise _ProjectionError("net_assets_currency_unconfirmed")
        net_assets = _money_text(observation.get("net_assets"))
        observed_at = _instant(observation.get("observed_at"))
        started_at = _instant(report.get("started_at"))
        finished_at = _instant(report.get("finished_at"))
        if finished_at < started_at or observed_at < started_at or observed_at > finished_at:
            raise _ProjectionError("report_observation_mismatch")
        if observed_at < current - MAX_AGE or observed_at > current + FUTURE_SKEW:
            raise _ProjectionError("observation_out_of_window")

        cash: list[dict[str, str]] = []
        if (
            observation.get("cash_balance_source") == "cashBalance"
            and observation.get("cash_currency") == "USD"
            and observation.get("cash_currency_source") == "owner_confirmed"
            and expected_cash_currency == "USD"
        ):
            try:
                cash_balance = _money_text(observation.get("cash_balance"))
            except _ProjectionError:
                cash_balance = None
            if cash_balance is not None:
                cash = [
                    {
                        "currency": "USD",
                        "cash_balance": cash_balance,
                        "source_tag": "cashBalance",
                        "currency_source": "owner_confirmed",
                    }
                ]

        broker_account_type = None
        raw_account_type = observation.get("broker_account_type")
        if (
            isinstance(raw_account_type, str)
            and _ACCOUNT_TYPE_TOKEN.fullmatch(raw_account_type) is not None
            and observation.get("broker_account_type_source") == "securitiesAccount.type"
        ):
            broker_account_type = {
                "value": raw_account_type,
                "source_tag": "securitiesAccount.type",
            }

        report_month, report_run_id = _report_uri_parts(source_report_uri, report_prefix)
        if (
            report_month != started_at.strftime("%Y-%m")
            or report_run_id != report.get("run_id")
        ):
            raise _ProjectionError("report_provenance_mismatch")

        if not isinstance(expected_target_id, str) or not expected_target_id.strip():
            raise _ProjectionError("target_identity_unavailable")
        return_body = {
            "schema_version": HISTORY_SCHEMA,
            "snapshot_schema_version": SNAPSHOT_SCHEMA,
            "account_scope": ACCOUNT_SCOPE,
            "target_id": expected_target_id,
            "source_binding": {
                "kind": SOURCE_BINDING_KIND,
                "status": "bound",
                "id": _binding_id(account_hash, expected_service_name),
            },
            "observed_started_at": observation["observed_at"],
            "observed_finished_at": observation["observed_at"],
            "snapshot_atomic": False,
            "observation_date": observed_at.date().isoformat(),
            "broker_reported_balances": [
                {
                    "currency": "USD",
                    "net_assets": net_assets,
                    "source_tag": "liquidationValue",
                    "currency_source": "owner_confirmed",
                }
            ],
            "cash": cash,
            "account_hash": account_hash,
        }
        if broker_account_type is not None:
            return_body["broker_account_type"] = broker_account_type
        positions = _project_positions(observation)
        positions_observed_at = None
        if positions is not None and observation.get("broker_reported_positions_scope") == "stocks_only":
            try:
                positions_observed_at = _instant(observation.get("broker_reported_positions_observed_at"))
                if not observed_at <= positions_observed_at <= finished_at:
                    positions = None
            except _ProjectionError:
                positions = None
        if positions is not None:
            return_body["broker_reported_positions"] = positions
            return_body["broker_reported_positions_scope"] = observation["broker_reported_positions_scope"]
            if positions_observed_at is not None:
                return_body["broker_reported_positions_complete"] = False
                return_body["observed_finished_at"] = observation["broker_reported_positions_observed_at"]
        if external_flow_enabled is True:
            from charles_schwab_platform.application.external_flow_snapshot import attach_external_flow_snapshot
            try:
                return_body = attach_external_flow_snapshot(
                    return_body, report.get("account_external_flows"), enabled=True,
                )
            except (TypeError, ValueError, AttributeError) as exc:
                if str(exc) == "external_flow_day_too_large":
                    raise _ProjectionError("external_flow_day_too_large") from None
                raise _ProjectionError("external_flow_invalid") from None
        from charles_schwab_platform.application.forward_account_qualification import FORWARD_START, qualify_forward_account_report
        if observed_at >= FORWARD_START:
            return_body["forward_reconciliation"] = qualify_forward_account_report(report, observation, return_body)
        return return_body
    except _ProjectionError as exc:
        return {"status": "skipped", "reason": exc.reason}


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, request: Request, *_args: object, **_kwargs: object) -> None:
        return None


def _parse_console_origin(raw: object, *, allowed_paths: frozenset[str]) -> str | None:
    if not isinstance(raw, str) or not raw or raw != raw.strip():
        return None
    if any(ord(char) < 0x20 or ord(char) == 0x7F for char in raw):
        return None
    try:
        parsed = urlsplit(raw)
        port = parsed.port
    except ValueError:
        return None
    host = parsed.hostname or ""
    if (
        parsed.scheme != "https"
        or not host
        or parsed.netloc != host
        or parsed.username is not None
        or parsed.password is not None
        or port is not None
        or parsed.path not in allowed_paths
        or parsed.query
        or parsed.fragment
        or _CONSOLE_HOST_RE.fullmatch(host) is None
    ):
        return None
    return f"https://{host}"


def approved_console_origin(environ: Mapping[str, str] | None = None) -> str | None:
    """Return the canonical HTTPS console origin from protected configuration."""
    env = os.environ if environ is None else environ
    raw_origin = env.get(APPROVED_CONSOLE_BASE_URL_ENV)
    if raw_origin is not None and raw_origin != "":
        return _parse_console_origin(raw_origin, allowed_paths=_EXPLICIT_ORIGIN_PATHS)
    raw_fallback = env.get(EXECUTION_EVIDENCE_SYNC_URL_ENV)
    if raw_fallback is not None and raw_fallback != "":
        return _parse_console_origin(raw_fallback, allowed_paths=_FALLBACK_EVIDENCE_PATHS)
    return None


def approved_sync_url(environ: Mapping[str, str] | None = None) -> str | None:
    """Return the exact approved account-facts sync URL, or None if unavailable."""
    origin = approved_console_origin(environ)
    if origin is None:
        return None
    return f"{origin}{ACCOUNT_FACTS_SYNC_PATH}"


def _validated_approved_sync_url(url: object) -> str | None:
    if not isinstance(url, str) or not url or url != url.strip():
        return None
    if any(ord(char) < 0x20 or ord(char) == 0x7F for char in url):
        return None
    try:
        parsed = urlsplit(url)
        port = parsed.port
    except ValueError:
        return None
    host = parsed.hostname or ""
    if (
        parsed.scheme != "https"
        or not host
        or parsed.netloc != host
        or parsed.username is not None
        or parsed.password is not None
        or port is not None
        or parsed.path != ACCOUNT_FACTS_SYNC_PATH
        or parsed.query
        or parsed.fragment
        or _CONSOLE_HOST_RE.fullmatch(host) is None
    ):
        return None
    return f"https://{host}{ACCOUNT_FACTS_SYNC_PATH}"


def _publish_once(
    body: Mapping[str, Any],
    *,
    sync_url: str,
    token: str,
    expected_sync_url: str | None = None,
) -> dict[str, Any]:
    approved = (
        _validated_approved_sync_url(expected_sync_url)
        if expected_sync_url is not None
        else approved_sync_url()
    )
    if not approved or sync_url != approved or not token:
        return {"status": "skipped", "reason": "publish_configuration_unavailable"}
    request = Request(
        approved,
        data=json.dumps(body, ensure_ascii=True, separators=(",", ":")).encode("utf-8"),
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
            "User-Agent": USER_AGENT,
        },
        method="POST",
    )
    try:
        with build_opener(_NoRedirect()).open(request, timeout=15) as response:
            status = getattr(response, "status", None)
            if isinstance(status, int) and 200 <= status < 300:
                try:
                    payload = json.loads(response.read())
                except (AttributeError, TypeError, ValueError):
                    return {
                        "status": "skipped",
                        "reason": "publish_failed",
                        "category": "response_invalid",
                        "http_status": status,
                    }
                if (
                    not isinstance(payload, Mapping)
                    or payload.get("ok") is not True
                    or payload.get("stored") is not True
                    or not isinstance(payload.get("unchanged"), bool)
                ):
                    return {
                        "status": "skipped",
                        "reason": "publish_failed",
                        "category": "response_invalid",
                        "http_status": status,
                    }
                if payload["unchanged"]:
                    return {"status": "unchanged", "reason": "observation_unchanged"}
                return {"status": "published"}
            return {"status": "skipped", "reason": "publish_failed", "http_status": status}
    except HTTPError as exc:
        return {"status": "skipped", "reason": "publish_failed", "http_status": exc.code}
    except TimeoutError:
        return {"status": "skipped", "reason": "publish_failed", "category": "timeout"}
    except URLError:
        return {"status": "skipped", "reason": "publish_failed", "category": "url_error"}
    except OSError:
        return {"status": "skipped", "reason": "publish_failed", "category": "transport_error"}
    except Exception:
        return {"status": "skipped", "reason": "publish_failed", "category": "unknown"}


def _gcloud_json(*args: str) -> dict[str, Any] | None:
    try:
        result = subprocess.run(args, capture_output=True, check=False)
    except OSError:
        return None
    if result.returncode != 0:
        return None
    try:
        value = json.loads(result.stdout)
    except (TypeError, ValueError):
        return None
    return value if isinstance(value, dict) else None


def _service_traffic(service_name: str) -> dict[str, int] | None:
    service = _gcloud_json(
        "gcloud", "run", "services", "describe", service_name,
        "--project", PROJECT_ID, "--region", REGION, "--format=json",
    )
    if service is None:
        return None
    status = service.get("status")
    if not isinstance(status, Mapping):
        return None
    traffic = status.get("traffic")
    if not isinstance(traffic, list):
        return None
    total_percent = 0
    serving: dict[str, int] = {}
    for item in traffic:
        if not isinstance(item, Mapping):
            return None
        revision_name = item.get("revisionName")
        percent = item.get("percent")
        if "percent" not in item:
            tag = item.get("tag")
            if (
                not isinstance(tag, str)
                or re.fullmatch(r"[a-z0-9][a-z0-9-]{0,62}", tag) is None
                or not isinstance(revision_name, str)
                or not revision_name.strip()
            ):
                return None
            percent = 0
        if isinstance(percent, bool) or not isinstance(percent, int):
            return None
        if not 0 <= percent <= 100:
            return None
        total_percent += percent
        if percent:
            if not isinstance(revision_name, str) or not revision_name.strip():
                return None
            serving[revision_name] = serving.get(revision_name, 0) + percent
    if total_percent != 100 or len(serving) != 1:
        return None
    revision_name, percent = next(iter(serving.items()))
    return {revision_name: percent}


def _service_revision_matches(expected_revision: str, service_name: str) -> bool:
    traffic = _service_traffic(service_name)
    if traffic is None:
        return False
    return traffic.get(expected_revision) == 100


def _current_serving_revision(service_name: str) -> str | None:
    traffic = _service_traffic(service_name)
    if traffic is None:
        return None
    return next(iter(traffic))


def _listed_uri(item: object) -> str | None:
    if isinstance(item, str):
        return item.split("#", 1)[0]
    if isinstance(item, Mapping):
        uri = item.get("url")
        if isinstance(uri, str):
            return uri.split("#", 1)[0]
    return None


def _recent_report_uris(
    *,
    report_prefix: str,
    now: datetime,
) -> list[str]:
    if (
        not _valid_report_prefix(report_prefix)
        or not isinstance(now, datetime)
        or now.tzinfo is None
        or now.utcoffset() is None
    ):
        return []
    current = now.astimezone(timezone.utc)
    lower_bound = current - MAX_AGE
    upper_bound = current + FUTURE_SKEW
    cursor = lower_bound.date()
    last_date = upper_bound.date()
    candidates: dict[datetime, set[str]] = {}
    while cursor <= last_date:
        month = cursor.strftime("%Y-%m")
        glob = f"{report_prefix}{month}/{cursor:%Y%m%d}T*.json"
        try:
            result = subprocess.run(
                ("gcloud", "storage", "ls", "--json", glob, "--project", PROJECT_ID),
                capture_output=True,
                text=True,
                check=False,
            )
        except OSError:
            return []
        if result.returncode != 0:
            failure_text = (result.stderr or result.stdout or "").lower()
            if "matched no objects" in failure_text or "no urls matched" in failure_text:
                items = []
            else:
                return []
        else:
            try:
                items = json.loads(result.stdout)
            except (TypeError, ValueError):
                return []
        if not isinstance(items, list):
            return []
        for item in items:
            uri = _listed_uri(item)
            if uri is None:
                continue
            try:
                report_month, run_id = _report_uri_parts(uri, report_prefix)
                archived_at = datetime.strptime(run_id, "%Y%m%dT%H%M%SZ").replace(
                    tzinfo=timezone.utc
                )
            except (ValueError, _ProjectionError):
                continue
            if (
                report_month != month
                or archived_at.date() != cursor
                or not lower_bound <= archived_at <= upper_bound
            ):
                continue
            candidates.setdefault(archived_at, set()).add(uri)
        cursor += timedelta(days=1)
    uris = []
    for _, matches in sorted(candidates.items(), reverse=True):
        if len(matches) != 1:
            break  # Never choose between ambiguous archives or fall back past them.
        uris.append(next(iter(matches)))
    return uris


def _latest_recent_report_uri(*, report_prefix: str, now: datetime) -> str | None:
    uris = _recent_report_uris(report_prefix=report_prefix, now=now)
    return uris[0] if uris else None


def _latest_probe_report(*, report_prefix: str, now: datetime) -> tuple[str | None, Mapping[str, Any] | None]:
    # The 15:45 cycle can archive a pause or execution after the 15:35 probe.
    # Skip only identifiable cycle reports. Never retry an invalid probe with older data.
    for uri in _recent_report_uris(report_prefix=report_prefix, now=now):
        report = _read_report(uri)
        diagnostics = report.get("diagnostics") if report else None
        if (report and report.get("schema_version") == "runtime_report.v1"
                and "account_external_flows" not in report and isinstance(diagnostics, Mapping)
                and ("signal" in diagnostics or diagnostics.get("skip_reason") in ("control_plane_paused", "market_closed"))):
            continue
        return uri, report
    return None, None


def _read_report(uri: str) -> Mapping[str, Any] | None:
    try:
        result = subprocess.run(
            ("gcloud", "storage", "cat", uri, "--project", PROJECT_ID),
            capture_output=True,
            check=False,
        )
    except OSError:
        return None
    if result.returncode != 0:
        return None
    try:
        value = json.loads(result.stdout)
    except (TypeError, ValueError):
        return None
    return value if isinstance(value, Mapping) else None


def _safe_result_text(result: Mapping[str, Any]) -> str:
    status = result.get("status")
    reason = result.get("reason")
    if status == "published":
        return "published"
    if status == "unchanged" and reason == "observation_unchanged":
        return "unchanged:observation_unchanged"
    if status == "skipped" and isinstance(reason, str):
        prefix, _, scope_kind = reason.partition(":")
        if prefix == "runtime_target_scope_mismatch" and scope_kind in {
            "non_string", "market_code", "looks_like_target_id",
            "hash_shaped", "mode_token", "other_token",
        }:
            return f"skipped:{reason}"
    if status == "skipped" and isinstance(reason, str) and re.fullmatch(r"[a-z_]+", reason):
        http_status = result.get("http_status")
        if isinstance(http_status, int) and not isinstance(http_status, bool) and 100 <= http_status <= 599:
            return f"skipped:{reason}:http_status={http_status}"
        category = result.get("category")
        if isinstance(category, str) and category in {"timeout", "url_error", "transport_error", "unknown"}:
            return f"skipped:{reason}:category={category}"
        return f"skipped:{reason}"
    return "skipped:unknown"


def inspect_existing_inventory() -> dict[str, Any]:
    """Inspect one existing qualified report, without reading a sync/broker token."""
    source = os.getenv("GITHUB_SHA", "")
    result = {
        "schema_version": "schwab_existing_inventory_inspection.v1",
        "status": "skipped", "reason": "inventory_inspection_unavailable",
        "inspection_source_sha": source if re.fullmatch(r"[0-9a-f]{40}", source) else None,
        "serving_revision_sha256": None, "report_identity_verified": False,
        "inventory_status": "unknown", "inventory_diagnostics_present": False,
        "native_positions_present": None, "linked_positions_present": None,
        "native_positions_count": None, "projected_stock_count": None,
        "report_positions_present": None, "report_positions_count": None,
        "projected_positions_present": None, "payload_positions_retained": None,
        "include_positions_enabled": None,
        "broker_requested": False, "published": False, "notifications_requested": False,
    }
    try:
        if (os.getenv("GITHUB_EVENT_NAME") != "workflow_dispatch"
                or os.getenv("GITHUB_REF") != "refs/heads/main"
                or os.getenv("GITHUB_REPOSITORY") != "QuantStrategyLab/CharlesSchwabPlatform"
                or os.getenv("GITHUB_RUN_ATTEMPT") != "1"):
            result["reason"] = "inspection_context_required"
            return result
        prefix = os.getenv("SCHWAB_ACCOUNT_FACTS_REPORT_PREFIX", "")
        service = os.getenv("SCHWAB_ACCOUNT_FACTS_SERVICE_NAME", "")
        target = os.getenv("SCHWAB_ACCOUNT_FACTS_TARGET_ID", "")
        if not _valid_report_prefix(prefix) or not service or not target.strip():
            result["reason"] = "source_configuration_unavailable"
            return result
        if os.getenv("SCHWAB_NET_ASSETS_CURRENCY") != "USD":
            result["reason"] = "net_assets_currency_unconfirmed"
            return result
        revision = _current_serving_revision(service)
        if not isinstance(revision, str) or _REVISION.fullmatch(revision) is None:
            result["reason"] = "runtime_revision_readback_mismatch"
            return result
        result["serving_revision_sha256"] = hashlib.sha256(revision.encode()).hexdigest()
        now = datetime.now(timezone.utc)
        uri = _latest_recent_report_uri(report_prefix=prefix, now=now)
        if uri is None:
            result["reason"] = "report_unavailable"
            return result
        _report_uri_parts(uri, prefix)
        report = _read_report(uri)
        if report is None:
            result["reason"] = "report_unavailable"
            return result
        projected = project_schwab_account_facts_history(
            report, source_report_uri=uri, report_prefix=prefix,
            expected_service_name=service, expected_runtime_revision=revision,
            expected_target_id=target, expected_cash_currency=os.getenv("SCHWAB_CASH_CURRENCY"), now=now,
        )
        if projected.get("status") == "skipped":
            result["reason"] = _safe_result_text(projected).partition(":")[2]
            return result
        if _current_serving_revision(service) != revision:
            result["reason"] = "runtime_revision_readback_mismatch"
            return result
        observation = report["summary"]["account_observation"]
        diagnostics = observation.get("broker_stock_inventory_diagnostics")
        result["inventory_diagnostics_present"] = isinstance(diagnostics, Mapping)
        diagnostics = diagnostics if isinstance(diagnostics, Mapping) else {}
        inventory_status = observation.get("broker_stock_inventory_status")
        if inventory_status in {"available", "unknown", "read_failed"}:
            result["inventory_status"] = inventory_status
        for output, field in (("native_positions_present", "positions_field_present"),
                              ("linked_positions_present", "linked_positions_field_present")):
            value = diagnostics.get(field)
            result[output] = value if type(value) is bool else None
        for field, limit in (("native_positions_count", 512), ("projected_stock_count", _MAX_POSITIONS)):
            value = diagnostics.get(field)
            result[field] = value if type(value) is int and 0 <= value <= limit else None
        positions = observation.get("broker_reported_positions")
        include = os.getenv("SCHWAB_ACCOUNT_FACTS_INCLUDE_POSITIONS", "").strip().lower() == "true"
        payload = prepare_sync_payload(projected, include_positions=include)
        result.update(
            status="inspected", reason="existing_report_inspected", report_identity_verified=True,
            include_positions_enabled=include,
            report_positions_present="broker_reported_positions" in observation,
            report_positions_count=len(positions) if isinstance(positions, list) and len(positions) <= _MAX_POSITIONS else None,
            projected_positions_present="broker_reported_positions" in projected,
            payload_positions_retained="broker_reported_positions" in payload,
        )
    except Exception:
        # No native exception, report, account, URL or financial value may escape.
        result["reason"] = "inventory_inspection_failed"
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--latest-scheduled-report", action="store_true")
    mode.add_argument("--latest-report", action="store_true")
    mode.add_argument("--report-uri")
    parser.add_argument("--expected-runtime-revision")
    parser.add_argument("--inspect-only", action="store_true")
    args = parser.parse_args(argv)

    if os.getenv("GITHUB_ACTIONS") != "true":
        print("skipped:workflow_context_required")
        return 2
    if args.latest_scheduled_report and os.getenv("GITHUB_EVENT_NAME") != "schedule":
        print("skipped:schedule_context_required")
        return 2
    if args.latest_report and os.getenv("GITHUB_EVENT_NAME") != "workflow_dispatch":
        print("skipped:dispatch_context_required")
        return 2
    latest_report = args.latest_scheduled_report or args.latest_report
    if (
        (latest_report and args.expected_runtime_revision is not None)
        or (not latest_report and not args.expected_runtime_revision)
    ):
        print("skipped:runtime_revision_invalid")
        return 2
    if args.inspect_only:
        if not args.latest_report:
            print("skipped:inspection_requires_manual_latest_report")
            return 2
        inspected = inspect_existing_inventory()
        print(json.dumps(inspected, sort_keys=True))
        return 0 if inspected["status"] == "inspected" else 2
    token = os.getenv("SCHWAB_ACCOUNT_FACTS_SYNC_TOKEN", "")
    sync_url = os.getenv("ACCOUNT_FACTS_SYNC_URL", "")
    expected_sync_url = approved_sync_url()
    report_prefix = os.getenv("SCHWAB_ACCOUNT_FACTS_REPORT_PREFIX", "")
    service_name = os.getenv("SCHWAB_ACCOUNT_FACTS_SERVICE_NAME", "")
    if not token or not expected_sync_url or sync_url != expected_sync_url:
        print("skipped:publish_configuration_unavailable")
        return 2
    if not report_prefix or not service_name:
        print("skipped:source_configuration_unavailable")
        return 2
    if not _valid_report_prefix(report_prefix):
        print("skipped:source_configuration_unavailable")
        return 2
    if os.getenv("SCHWAB_NET_ASSETS_CURRENCY") != "USD":
        print("skipped:net_assets_currency_unconfirmed")
        return 2
    target_id = os.getenv("SCHWAB_ACCOUNT_FACTS_TARGET_ID", "")
    cash_currency = os.getenv("SCHWAB_CASH_CURRENCY")
    if not target_id.strip():
        print("skipped:target_identity_unavailable")
        return 2
    now = datetime.now(timezone.utc)
    report_uri = args.report_uri
    expected_revision = args.expected_runtime_revision
    if latest_report:
        expected_revision = _current_serving_revision(service_name)
        if not isinstance(expected_revision, str) or _REVISION.fullmatch(expected_revision) is None:
            print("skipped:runtime_revision_readback_mismatch")
            return 2
        if args.latest_scheduled_report:
            report_uri, report = _latest_probe_report(report_prefix=report_prefix, now=now)
        else:
            report_uri = _latest_recent_report_uri(report_prefix=report_prefix, now=now)
        if report_uri is None:
            if args.latest_scheduled_report and _probe_not_due(now):
                print("skipped:probe_not_due_market_closed")
                return 0
            print("skipped:report_unavailable")
            return 2
    if not isinstance(report_uri, str):
        print("skipped:report_uri_invalid")
        return 2
    try:
        _report_uri_parts(report_uri, report_prefix)
    except _ProjectionError as exc:
        print(f"skipped:{exc.reason}")
        return 2
    if not isinstance(expected_revision, str) or not _REVISION.fullmatch(expected_revision):
        print("skipped:runtime_revision_invalid")
        return 2
    if not _service_revision_matches(expected_revision, service_name):
        print("skipped:runtime_revision_readback_mismatch")
        return 2
    if not args.latest_scheduled_report:
        report = _read_report(report_uri)
    if report is None:
        print("skipped:report_unavailable")
        return 2
    include_external_flow = os.environ.get("SCHWAB_EXTERNAL_FLOW_EXPORT_ENABLED") == "true"
    projected = project_schwab_account_facts_history(
        report,
        source_report_uri=report_uri,
        report_prefix=report_prefix,
        expected_service_name=service_name,
        expected_runtime_revision=expected_revision,
        expected_target_id=target_id,
        expected_cash_currency=cash_currency,
        external_flow_enabled=include_external_flow,
        allow_prior_revision=_env_allow_prior_revision(),
        now=now,
    )
    if projected.get("status") == "skipped":
        print(_safe_result_text(projected))
        if (
            args.latest_scheduled_report
            and projected.get("reason") == "observation_out_of_window"
            and _probe_not_due(now)
        ):
            return 0
        return 2
    if args.latest_scheduled_report:
        if _instant(projected["observed_finished_at"]) <= now - timedelta(days=1):
            if _probe_not_due(now):
                print("skipped:probe_not_due_market_closed")
                return 0
            print("skipped:probe_report_stale")
            return 2
        flow = projected.get("externalFlow")
        if not flow or flow["schema_version"] != "external_flow.v2":
            print("skipped:external_flow_lookback_missing")
            return 2
        print("external_flow_record_count", sum(len(w["records"]) for w in flow["windows"]))
    history = prepare_sync_payload(
        projected,
        include_positions=os.environ.get("SCHWAB_ACCOUNT_FACTS_INCLUDE_POSITIONS", "").strip().lower() == "true",
        include_external_flow=include_external_flow,
    )
    result = _publish_once(
        history,
        sync_url=sync_url,
        token=token,
        expected_sync_url=expected_sync_url,
    )
    print(_safe_result_text(result))
    return 0 if result.get("status") in {"published", "unchanged"} else 2


if __name__ == "__main__":
    raise SystemExit(main())
