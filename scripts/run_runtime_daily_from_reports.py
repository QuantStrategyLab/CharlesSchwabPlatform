"""Explicit manual daily preparation; --publish additionally attempts one POST.

Unlike the pure caller's offline CLI, this entry reads cloud metadata and reports
when explicitly invoked. It prints classifications only, never source payloads.
"""

from __future__ import annotations

import datetime as dt
import json
import os
import sys
from collections.abc import Callable, Mapping
from typing import Any

if __package__ in {None, ""}:
    from pathlib import Path

    _root = Path(__file__).resolve().parents[1]
    for _path in (str(_root / "src"), str(_root)):
        if _path not in sys.path:
            sys.path.insert(0, _path)

from scripts import publish_runtime_daily_from_reports as caller
from scripts.publish_account_facts_from_reports import REGION, _REVISION_SUFFIX
from scripts.runtime_daily_source_facts import (
    SAFE_REASONS,
    effective_schedule,
    read_source_facts,
)
from scripts.schwab_native_identity import check_token_load_status, verify_native_identity

_ALLOW_PRIOR_REVISION_ENV = "SCHWAB_RUNTIME_DAILY_ALLOW_PRIOR_REVISION"

_PUBLICATION_REASONS = frozenset(
    {
        "projection_unavailable",
        "publish_configuration_unavailable",
        "source_identity_changed",
        "projection_budget_exceeded",
        "projection_changed",
        "projection_invalid",
        "publish_failed",
        "ack_invalid",
    }
)


_DAILY_SUMMARY_STATUSES = frozenset(
    {
        "reconciliation_required",
        "unknown",
        "blocked",
        "failed",
        "conflict",
        "read_incomplete",
        "insufficient",
    }
)
_NATIVE_IDENTITY_FAILURES = frozenset(
    {
        "configuration_invalid",
        "token_dependency_unavailable",
        "token_adc_unavailable",
        "token_permission_denied",
        "token_not_found",
        "token_version_unavailable",
        "token_network_unavailable",
        "token_load_failed",
        "token_invalid",
        "token_expired",
        "token_rejected",
        "native_account_access_denied",
        "native_identity_unavailable",
        "native_identity_response_invalid",
        "native_identity_ambiguous",
        "native_identity_mismatch",
    }
)


def _allow_prior_revision(environ: Mapping[str, str]) -> bool:
    """Opt-in tolerance for a prior same-service revision; strict by default."""
    value = environ.get(_ALLOW_PRIOR_REVISION_ENV)
    return isinstance(value, str) and value.strip().lower() == "true"


def _revision_service(revision: str) -> str | None:
    """Return the Cloud Run service prefix of a generated revision name."""
    parts = revision.rsplit("-", 2)
    if len(parts) != 3:
        return None
    service, generation, suffix = parts
    if (
        service
        and len(generation) == 5
        and generation.isascii()
        and generation.isdigit()
        and len(suffix) == 3
        and suffix.isascii()
        and suffix.isalnum()
        and suffix == suffix.lower()
    ):
        return service
    return None


def _expected_revision_conflict(
    expected: object, actual: object, *, allow_prior: bool
) -> bool:
    """Default keeps the exact pin; opt-in accepts a valid same-service revision."""
    if not expected:
        return False
    if (
        not isinstance(expected, str)
        or caller._REVISION.fullmatch(expected) is None
        or not isinstance(actual, str)
        or caller._REVISION.fullmatch(actual) is None
    ):
        return True
    if expected == actual:
        return False
    if not allow_prior:
        return True
    expected_service = _revision_service(expected)
    actual_service = _revision_service(actual)
    return (
        expected_service is None
        or actual_service is None
        or expected_service != actual_service
    )


def _prior_revision_rejected(
    expected_revision: str | None, actual_revision: object, service_name: str
) -> bool:
    """Mirror the account-facts prior-revision predicate for archived reports."""
    if (
        not isinstance(actual_revision, str)
        or caller._REVISION.fullmatch(actual_revision) is None
        or not actual_revision.startswith(service_name)
    ):
        return True
    actual_match = _REVISION_SUFFIX.fullmatch(actual_revision[len(service_name) :])
    if actual_match is None:
        return True
    actual_gen = int(actual_match.group(1))
    if actual_gen < 1:
        return True
    if expected_revision is None:
        return False
    expected_match = (
        _REVISION_SUFFIX.fullmatch(expected_revision[len(service_name) :])
        if expected_revision.startswith(service_name)
        else None
    )
    if expected_match is None:
        return True
    expected_gen = int(expected_match.group(1))
    return (
        actual_gen > expected_gen
        or (actual_gen == expected_gen and actual_revision != expected_revision)
    )


def _admit_revision_batch(
    batch: caller.ReadBatch,
    *,
    expected_revision: str | None,
    service_name: str,
    allow_prior: bool,
) -> caller.ReadBatch:
    """Keep only reports admitted by the configured revision mode."""
    entries: list[object] = []
    for entry in batch.entries:
        if isinstance(entry, Mapping):
            payload = entry.get("payload")
            diagnostics = (
                payload.get("diagnostics") if isinstance(payload, Mapping) else None
            )
            revision = (
                diagnostics.get("runtime_revision")
                if isinstance(diagnostics, Mapping)
                else None
            )
            if isinstance(revision, str):
                rejected = (
                    _prior_revision_rejected(
                        expected_revision, revision, service_name
                    )
                    if allow_prior
                    else revision != expected_revision
                )
                if rejected:
                    continue
        entries.append(entry)
    return caller.ReadBatch(
        entries, read_failed=batch.read_failed, truncated=batch.truncated
    )


def _sealed_projection_record(
    prepared: caller.PreparedDaily,
) -> dict[str, Any] | None:
    """Read the existing sealed projection; do not create admission metadata."""
    try:
        if prepared.reason != "prepared" or not caller._within_budget(
            prepared.projection
        ):
            return None
        body = caller._canonical_body(prepared.projection)
        if prepared._preparation_digest != caller._preparation_digest(
            body, prepared._source_binding_id
        ):
            return None
        projection = json.loads(body)
        records = projection.get("records")
        if (
            type(records) is not list
            or len(records) != 1
            or type(records[0]) is not dict
        ):
            return None
        status, runs = records[0].get("status"), records[0].get("runs")
        if (
            type(status) is not str
            or status not in _DAILY_SUMMARY_STATUSES
            or type(runs) is not list
            or len(runs) > caller.MAX_ITEMS
        ):
            return None
        return records[0]
    except Exception:
        return None


def _prepared_projection_summary(
    prepared: caller.PreparedDaily,
) -> dict[str, str | int]:
    record = _sealed_projection_record(prepared)
    if record is None:
        return {}
    return {
        "daily_status": record["status"],
        "projected_run_count": len(record["runs"]),
    }


def _zero_run_diagnostics(
    prepared: caller.PreparedDaily,
    *,
    batch: caller.ReadBatch,
    report_prefix: str,
    expected_runtime_revision: str | None,
    observed_at: dt.datetime,
) -> dict[str, int | bool]:
    """Supplement only sealed empty runs with bounded, fixed memory facts."""
    try:
        record = _sealed_projection_record(prepared)
        if record is None or record["runs"]:
            return {}
        counts = caller.diagnose_report_prefilter(
            batch=batch,
            report_prefix=report_prefix,
            expected_runtime_revision=expected_runtime_revision,
            observed_at=observed_at,
        )
        categories = {
            "zero_run_" + key for key in caller.PREFILTER_DIAGNOSTIC_CATEGORIES
        }
        scope_fields = {
            "zero_run_scope_" + key for key in caller.SCOPE_DIAGNOSTIC_FIELDS
        }
        integers = categories | scope_fields | {"zero_run_entries"}
        flags = {"zero_run_read_failed", "zero_run_truncated"}
        if (
            type(counts) is not dict
            or set(counts) != integers | flags
            or any(
                type(counts[key]) is not int or not 0 <= counts[key] <= caller.MAX_ITEMS
                for key in integers
            )
            or any(type(counts[key]) is not bool for key in flags)
            or type(batch) is not caller.ReadBatch
            or type(batch.entries) not in (list, tuple)
            or counts["zero_run_entries"] != len(batch.entries)
            or counts["zero_run_read_failed"] is not batch.read_failed
            or counts["zero_run_truncated"] is not batch.truncated
            or sum(counts[key] for key in categories) != counts["zero_run_entries"]
            or sum(counts[key] for key in scope_fields)
            != counts["zero_run_scope_invalid"]
        ):
            return {}
        excluded = record.get("excluded_reports")
        if type(excluded) is not list or any(
            type(item) is not dict
            or item.get("reason")
            not in {
                "other_business_date",
                "invalid_run_time",
                "missing_run_time",
                "inverted_run_time",
                "future_run_time",
            }
            for item in excluded
        ):
            return {}
        other_day = sum(item["reason"] == "other_business_date" for item in excluded)
        if other_day > counts["zero_run_provenance_passed"]:
            return {}
        return {**counts, "zero_run_other_business_date": other_day}
    except Exception:
        return {}


def _valid_mismatch_counts(counts: object) -> bool:
    if type(counts) is not dict or set(counts) != caller.IDENTITY_DIAGNOSTIC_KEYS:
        return False
    if any(
        type(value) is not int or not 0 <= value <= caller.MAX_ITEMS
        for value in counts.values()
    ):
        return False
    total = sum(
        counts[key]
        for key in (
            "mismatch_provenance_passed",
            "mismatch_provenance_failed",
            "mismatch_provenance_unknown",
        )
    )
    return (
        0 < total <= caller.MAX_ITEMS
        and counts["mismatch_passed_ascii_case_only"]
        <= counts["mismatch_provenance_passed"]
    )


def _protected_daily_identity_matches(
    environ: Mapping[str, str],
    *,
    account_hash: str,
    policy: Mapping[str, Any],
) -> bool | None:
    """Use the dedicated protected daily target only when it exactly matches.

    ``None`` means the Secret was not supplied and the caller must use the live
    native identity reader. A malformed or conflicting value fails closed.
    """
    private_raw = environ.get("SCHWAB_RUNTIME_DAILY_TARGET_JSON")
    if private_raw is None or private_raw == "":
        return None
    current_raw = environ.get("RUNTIME_TARGET_JSON")
    if (
        not isinstance(private_raw, str)
        or not private_raw
        or not isinstance(current_raw, str)
    ):
        return False
    try:
        private_target = caller._json_object(private_raw)
        current_target = caller._json_object(current_raw)
        if private_target != current_target:
            return False
        private_environ = dict(environ)
        private_environ["RUNTIME_TARGET_JSON"] = private_raw
        private_hash, private_policy = caller._select_identity(private_environ)
    except Exception:
        return False
    return private_hash == account_hash and private_policy == policy


def run_daily(
    environ: Mapping[str, str],
    *,
    publish: bool = False,
    verify_native_identity_only: bool = False,
    check_token_load_only: bool = False,
    observed_at: dt.datetime | None = None,
    fact_reader: Callable[..., Any] = read_source_facts,
    identity_reader: Callable[..., str] = verify_native_identity,
    token_load_checker: Callable[..., str] = check_token_load_status,
    archive_reader: Callable[..., Any] = caller.read_archive,
    publisher: Callable[..., Any] = caller.publish_prepared,
    session_dates_loader: Callable[..., Any] | None = None,
) -> dict[str, str | int]:
    try:
        if (
            type(publish) is not bool
            or type(verify_native_identity_only) is not bool
            or type(check_token_load_only) is not bool
        ):
            return {"status": "skipped", "reason": "invalid_mode"}
        if sum((publish, verify_native_identity_only, check_token_load_only)) > 1:
            return {"status": "skipped", "reason": "conflicting_modes"}
        now = (
            observed_at if observed_at is not None else dt.datetime.now(dt.timezone.utc)
        )
        if (
            not isinstance(now, dt.datetime)
            or now.tzinfo is None
            or now.utcoffset() is None
        ):
            return {"status": "skipped", "reason": "observation_time_invalid"}
        prefix = environ.get("SCHWAB_ACCOUNT_FACTS_REPORT_PREFIX")
        if environ.get("GCP_PROJECT_ID") != caller.PROJECT_ID:
            return {"status": "skipped", "reason": "source_configuration_invalid"}
        if check_token_load_only:
            try:
                token_status = token_load_checker(environ=environ, observed_at=now)
            except Exception:
                token_status = "token_load_failed"
            if token_status == "token_payload_valid":
                return {"status": "token_load_checked", "reason": token_status}
            reason = (
                token_status
                if isinstance(token_status, str)
                and token_status in _NATIVE_IDENTITY_FAILURES
                else "token_load_failed"
            )
            return {"status": "skipped", "reason": reason}
        if not verify_native_identity_only and (
            not caller._valid_report_prefix(prefix)
            or environ.get("GCP_REGION") != REGION
        ):
            return {"status": "skipped", "reason": "source_configuration_invalid"}
        try:
            expected_account_hash, policy = caller._select_identity(environ)
        except Exception:
            return {"status": "skipped", "reason": "source_identity_unavailable"}
        use_protected_daily_identity = False
        if publish:
            protected_identity = _protected_daily_identity_matches(
                environ, account_hash=expected_account_hash, policy=policy
            )
            if protected_identity is False:
                return {"status": "skipped", "reason": "source_identity_unavailable"}
            use_protected_daily_identity = protected_identity is True
        if publish or verify_native_identity_only:
            if not use_protected_daily_identity:
                try:
                    identity_status = identity_reader(
                        environ=environ,
                        expected_account_hash=expected_account_hash,
                        observed_at=now,
                    )
                except Exception:
                    identity_status = "native_identity_unavailable"
                if identity_status != "verified":
                    reason = (
                        identity_status
                        if isinstance(identity_status, str)
                        and identity_status in _NATIVE_IDENTITY_FAILURES
                        else "native_identity_unavailable"
                    )
                    return {"status": "skipped", "reason": reason}
            if verify_native_identity_only:
                return {"status": "native_identity_verified"}
        facts = fact_reader(environ)
        allow_prior = _allow_prior_revision(environ)
        expected = environ.get("EXPECTED_RUNTIME_REVISION")
        # Default keeps the existing pin-only check. Opt-in still rejects a
        # malformed present revision instead of silently dropping the pin.
        requires_revision = bool(expected) or (
            allow_prior and facts.runtime_revision is not None
        )
        if requires_revision and (
            not isinstance(facts.runtime_revision, str)
            or caller._REVISION.fullmatch(facts.runtime_revision) is None
        ):
            return {
                "status": "skipped",
                "reason": "service_revision_unavailable",
                "source_facts": facts.reason
                if facts.reason in SAFE_REASONS
                else "service_unavailable",
            }
        if _expected_revision_conflict(
            expected, facts.runtime_revision, allow_prior=allow_prior
        ):
            return {"status": "skipped", "reason": "service_revision_mismatch"}
        # Opt-in: admit valid archived reports from the same service at any revision.
        projection_revision = None if allow_prior else facts.runtime_revision
        raw_batch = archive_reader(report_prefix=prefix, observed_at=now)
        batch = raw_batch
        if allow_prior or isinstance(facts.runtime_revision, str):
            batch = _admit_revision_batch(
                raw_batch,
                expected_revision=facts.runtime_revision if isinstance(facts.runtime_revision, str) else None,
                service_name=caller.TARGET["service"],
                allow_prior=allow_prior,
            )
        prepared = caller.prepare_daily(
            environ=environ,
            batch=batch,
            report_prefix=prefix,
            expected_runtime_revision=projection_revision,
            observed_at=now,
            session_dates_loader=session_dates_loader,
            schedule_provider=lambda policy, **kwargs: effective_schedule(
                policy, facts=facts, **kwargs
            ),
        )
        if prepared.reason != "prepared" or prepared.projection is None:
            skipped: dict[str, str | int] = {
                "status": "skipped",
                "reason": prepared.reason,
            }
            if prepared.reason == "source_identity_mismatch":
                # Diagnose only after the original failure. No source reread,
                # admission change, projection mutation or publication follows.
                try:
                    counts = caller.diagnose_identity_mismatch(
                        environ=environ,
                        batch=raw_batch,
                        report_prefix=prefix,
                        expected_runtime_revision=projection_revision,
                        observed_at=now,
                    )
                    if _valid_mismatch_counts(counts):
                        skipped.update(counts)
                except Exception:
                    pass
            return skipped
        schedule = prepared.projection["records"][0]["schedule"]["state"]
        result = {
            "status": "prepared",
            "reason": "coverage_unconfirmed",
            "completeness": "incomplete",
            "schedule": schedule,
            "source_facts": facts.reason
            if facts.reason in SAFE_REASONS
            else "scheduler_unavailable",
        }
        result.update(_prepared_projection_summary(prepared))
        if result.get("projected_run_count") == 0:
            result.update(
                _zero_run_diagnostics(
                    prepared,
                    batch=raw_batch,
                    report_prefix=prefix,
                    expected_runtime_revision=projection_revision,
                    observed_at=now,
                )
            )
        if publish:
            expected_origin = caller.approved_console_origin(environ)
            expected_sync_url = (
                f"{expected_origin}{caller.RUNTIME_DAILY_SYNC_PATH}"
                if expected_origin
                else None
            )
            if not expected_sync_url:
                result["status"] = "skipped"
                result["reason"] = "publish_configuration_unavailable"
                return result
            publication_env = dict(environ)
            publication_env["QSL_CONSOLE_BASE_URL"] = expected_origin
            # A step-local daily route, not a change to legacy execution evidence.
            publication_env["EXECUTION_EVIDENCE_SYNC_URL"] = expected_sync_url
            outcome = publisher(prepared, environ=publication_env, publish=True)
            if outcome.get("status") == "stored_acknowledged":
                result["status"] = "stored_acknowledged"
                result["account_attribution"] = "receiver_reported_account"
            else:
                result["status"] = (
                    "skipped" if outcome.get("status") == "skipped" else "unconfirmed"
                )
                reason = outcome.get("reason")
                result["reason"] = (
                    reason
                    if reason in _PUBLICATION_REASONS
                    else "publication_unconfirmed"
                )
        return result
    except Exception:
        return {"status": "skipped", "reason": "operation_failed"}


def main(
    argv: list[str] | None = None,
    *,
    environ: Mapping[str, str] | None = None,
    operation: Callable[..., dict[str, str | int]] = run_daily,
) -> int:
    args = sys.argv[1:] if argv is None else argv
    if args and args[0] == "--capture-transactions-once":
        from scripts.capture_schwab_transactions_once import main as capture_main

        return capture_main(args[1:], environ=os.environ if environ is None else environ)
    if args not in (
        [],
        ["--publish"],
        ["--verify-native-identity"],
        ["--check-token-load"],
    ):
        print("skipped:unsupported_arguments")
        return 2
    try:
        result = operation(
            os.environ if environ is None else environ,
            publish=args == ["--publish"],
            verify_native_identity_only=args == ["--verify-native-identity"],
            check_token_load_only=args == ["--check-token-load"],
        )
        print(json.dumps(result, sort_keys=True))
        return (
            0
            if result.get("status")
            in {
                "prepared",
                "stored_acknowledged",
                "native_identity_verified",
                "token_load_checked",
            }
            else 2
        )
    except Exception:
        print("skipped:operation_failed")
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
