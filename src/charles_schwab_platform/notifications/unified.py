"""Project archived Schwab reports and persist completed digest candidates."""
from __future__ import annotations

import copy
import json
import os
from datetime import datetime, timezone

from quant_platform_kit.notifications.archive_backfill import validate_runtime_target

from .digest_snapshot.digest_candidates import project_reports
from .digest_snapshot.unified_contract import sgt_business_window, unified_notification_enabled

FLAG = "SCHWAB_UNIFIED_NOTIFICATION_ENABLED"


class CandidateStorageError(RuntimeError):
    """Bounded persistence diagnostics; never retain provider text for output."""

    def __init__(self, stage, error):
        from google.api_core.exceptions import (
            DeadlineExceeded, Forbidden, PreconditionFailed, Unauthorized,
        )
        self.stage = stage
        self.category = ("permission_denied" if isinstance(error, (Forbidden, Unauthorized)) else
                         "generation_conflict" if isinstance(error, PreconditionFailed) else
                         "timeout_unknown" if isinstance(error, (TimeoutError, DeadlineExceeded)) else
                         "json_invalid" if isinstance(error, json.JSONDecodeError) else
                         "serialization_invalid" if isinstance(error, (TypeError, ValueError)) else
                         "storage_unknown")
        super().__init__("candidate_persistence_failed")


# Public diagnostic vocabulary only. Never derive output keys or type labels
# from candidate content; unknown fields are represented by one boolean.
_CONFLICT_FIELDS = (
    "platform_id", "opaque_account_uid", "target_id", "strategy_profile",
    "business_day", "source_run_id", "actually_ran", "cycle_count",
    "order_count", "fill_count", "field_status", "status", "execution_status",
    "reason_code", "block_reason", "routine_observation_counts", "as_of",
    "scheduled_idle", "approved_gate_reasons",
)
_CONFLICT_TYPES = ("missing", "null", "boolean", "integer", "number", "string", "object", "array", "other")


def _diagnostic_type(row, field):
    if field not in row:
        return "missing"
    return {type(None): "null", bool: "boolean", int: "integer", float: "number",
            str: "string", dict: "object", list: "array"}.get(type(row[field]), "other")


class CandidateConflictError(ValueError):
    """A fixed source-conflict code with value-free comparison evidence."""

    def __init__(self, prior, candidate, canonical):
        super().__init__("notification_candidate_source_conflict")
        self._fields = []
        for field in _CONFLICT_FIELDS:
            prior_type = _diagnostic_type(prior, field)
            candidate_type = _diagnostic_type(candidate, field)
            raw_equal = prior_type == candidate_type and prior.get(field) == candidate.get(field)
            canonical_equal = ((field in prior) == (field in canonical)
                               and prior.get(field) == canonical.get(field))
            self._fields.append((field, prior_type, candidate_type, raw_equal, canonical_equal))
        # Do not retain raw rows, unknown names, hashes, locators or values.
        unlisted = (set(prior) | set(canonical)) - set(_CONFLICT_FIELDS) - {"notification_events"}
        self._unlisted_changed = any((field in prior) != (field in canonical)
                                    or prior.get(field) != canonical.get(field) for field in unlisted)

    def diagnostic(self):
        fields = []
        for field, prior_type, candidate_type, raw_equal, canonical_equal in self._fields[:len(_CONFLICT_FIELDS)]:
            if (type(field) is not str or field not in _CONFLICT_FIELDS
                    or type(prior_type) is not str or prior_type not in _CONFLICT_TYPES
                    or type(candidate_type) is not str or candidate_type not in _CONFLICT_TYPES
                    or type(raw_equal) is not bool or type(canonical_equal) is not bool):
                continue
            fields.append({"field": field, "prior_type": prior_type, "candidate_type": candidate_type,
                           "raw_equal": raw_equal, "canonical_equal": canonical_equal,
                           "classification": "changed" if not canonical_equal else
                           "equal" if raw_equal else "representation_only"})
        return {"fields": fields, "unlisted_fields_changed": self._unlisted_changed is True}


def enabled(env=None):
    return unified_notification_enabled(os.environ if env is None else env, FLAG)


def _stamp(value):
    stamp = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if stamp.tzinfo is None:
        raise ValueError("notification_time_timezone_missing")
    return stamp


class GCSNotificationStore:
    """Generation-conditional JSON writes; no local/in-process fallback."""
    def __init__(self, env=None, client=None):
        self.env = os.environ if env is None else env
        prefix = str(self.env.get("DIGEST_CANDIDATES_GCS_URI") or "").rstrip("/")
        if not prefix.startswith("gs://") or not prefix[5:].partition("/")[2] or any(c in prefix for c in "*?#\n "):
            raise ValueError("notification_store_configuration_missing")
        self.prefix = prefix + "/schwab"
        if client is None:
            from google.cloud import storage
            client = storage.Client()
        self.client = client

    def _blob(self, suffix):
        from google.cloud import storage
        return storage.Blob.from_string(self.prefix + "/" + suffix, client=self.client)


def _log_failure(reason):
    # Machine log only: no exception text, cloud paths or runtime identities.
    print(f"unified_notification_failed reason={reason} coverage=unknown", flush=True)


def _notification_report(report):
    # Composer identity is preserved in the archive. Only this notification
    # projection copy uses the contract's canonical platform spelling.
    value = copy.deepcopy(report)
    if value.get("platform") in {"charles_schwab", "schwab"}:
        value["platform"] = "schwab"
    target = value.get("runtime_target")
    if isinstance(target, dict) and target.get("platform_id") in {"charles_schwab", "schwab"}:
        target["platform_id"] = "schwab"
    return value


def _account_snapshots(report, target, now, *, allow_carryover=False, allow_live_probe=False, cutoff=None):
    """Use the archive's broker observation only for the configured account."""
    from charles_schwab_platform.notifications.report_projection_support import (
        POSITIONS_SCOPE,
        ProjectionError as _ProjectionError,
        account_hash_matches as _account_hash_matches,
        money_text as _money_text,
        project_positions as _project_positions,
    )

    try:
        if report.get("dry_run") is not False and not (
            allow_live_probe and report.get("dry_run") is True and target.get("dry_run_only") is False
        ):
            return []
        expected = target["runtime_risk_limits"]["binding"]["account_hash"]
        observation = report["summary"]["account_observation"]
        if not expected or not _account_hash_matches(expected, observation["account_hash"]):
            return []
        observed = _stamp(observation["observed_at"])
        started, finished = _stamp(report["started_at"]), _stamp(report["finished_at"])
        window = sgt_business_window(started)
        within_cutoff = observed < cutoff if cutoff is not None else (allow_carryover or observed < window.end)
        if not started <= observed <= finished <= now or not within_cutoff:
            return []
        snapshots = []
        if (observation.get("net_assets_source") == "liquidationValue"
                and observation.get("net_assets_currency") == "USD"
                and observation.get("net_assets_currency_source") == "owner_confirmed"):
            try:
                equity = float(_money_text(observation.get("net_assets")))
            except _ProjectionError:
                pass
            else:
                snapshots.append({"as_of": observed.isoformat(), "equity": equity, "equity_currency": "USD"})
        try:
            positions = _project_positions(observation)
            if (positions is None and observation.get("broker_reported_positions") == []
                    and observation.get("broker_reported_positions_scope") in {POSITIONS_SCOPE, "account"}
                    and observation.get("broker_reported_positions_complete") is not False):
                positions = []
            if positions is None:
                return snapshots
            scope = observation["broker_reported_positions_scope"]
            stamp = _stamp(observation.get("broker_reported_positions_observed_at", observed.isoformat()))
        except (KeyError, ValueError, TypeError, AttributeError):
            pass
        else:
            stamp_within_cutoff = stamp < cutoff if cutoff is not None else (allow_carryover or stamp < window.end)
            if observed <= stamp <= finished <= now and stamp_within_cutoff:
                holdings = [{"symbol": p["symbol"], "quantity": float(p["quantity"]), "asset_type": "security"}
                            for p in positions]
                extra = {"holdings": holdings, "holdings_scope": scope}
                if not holdings and (scope in {POSITIONS_SCOPE, "account"} or observation.get("broker_reported_positions_complete") is True):
                    extra["holdings_complete"] = True
                if snapshots and stamp == observed:
                    snapshots[0].update(extra)
                else:
                    snapshots.append({"as_of": stamp.isoformat(), **extra})
        return snapshots
    except (KeyError, ValueError, TypeError, AttributeError):
        return []


def _project_runs(reports, *, archived_risk_blocks=None, **kwargs):
    # The archive remains authoritative. Project each business run separately;
    # window totals must never be relabelled as one run or copied to every run.
    unique = {}
    for report in reports:
        key = report.get("run_id")
        if key in unique and unique[key] != report:
            raise ValueError("notification_source_run_conflict")
        unique[key] = report
    rows = []
    for run_id, report in sorted(unique.items()):
        payload = project_reports([_notification_report(report)], **kwargs)
        for row in payload["runs"]:
            row["source_run_id"] = run_id
            observations = (report.get("summary") or {}).get("routine_observation_counts")
            if observations is not None:
                allowed = {"watch", "opportunity_watch", "panic_reversal", "taco_rebound"}
                if (not isinstance(observations, dict) or any(
                    key not in allowed or type(count) is not int or count < 0
                    for key, count in observations.items()
                )):
                    raise ValueError("candidate_plugin_observations_invalid")
                row["routine_observation_counts"] = dict(observations)
            paused_not_run = row.get("actually_ran") is False and row.get("reason_code") == "paused"
            events = [] if paused_not_run else ((report.get("summary") or {}).get("notification_events") or [])
            if not isinstance(events, list):
                raise ValueError("notification_event_identity_unknown")
            row["notification_events"] = copy.deepcopy(events)
            row["field_status"] = {name: "known" if row.get(name) is not None else "unknown"
                for name in ("order_count", "fill_count", "cycle_count")}
            legacy_unknown = row.get("execution_status") == "execution_unknown"
            # The archive's outer success describes report completion, not the
            # inner execution outcome. Only change this notification copy.
            summary = report.get("summary") or {}
            statuses = set() if paused_not_run else {str(value).strip().lower() for value in
                        (summary.get("execution_status"), report.get("execution_status")) if value}
            if len(statuses) > 1:
                row.update(status="alert", execution_status="execution_unknown",
                           reason_code="inner_execution_conflict")
            elif statuses:
                status = statuses.pop()
                row["execution_status"] = status
                if status in {"submitted", "broker_acknowledged", "pending", "partially_filled", "pending_reconciliation"}:
                    row["execution_status"] = "order_submitted"
                elif status in {"blocked", "error", "failed", "failure", "strategy_risk_rejected",
                                "unknown", "execution_unknown", "reconciliation_required"} or status.endswith("_blocked"):
                    row.update(status="alert", reason_code="execution_evidence_missing_or_attention")
            receipt = report.get("execution_receipt")
            if isinstance(receipt, dict):
                try:
                    observed = _stamp(receipt.get("observed_at"))
                    started, finished = _stamp(report.get("started_at")), _stamp(report.get("finished_at"))
                    time_known = started.replace(microsecond=0) <= observed <= finished <= kwargs["now"]
                except (ValueError, TypeError, AttributeError):
                    time_known = False
                if not time_known:
                    # Do not move the business window, invent a tolerance or
                    # make a skewed receipt acceptable to live processing.
                    reason = row.get("reason_code")
                    row.update(status="alert", reason_code="+".join(filter(None, (reason, "receipt_time_unconfirmed"))))
                elif (archived_risk_blocks is not None and legacy_unknown
                        and row.get("execution_status") == "blocked" and receipt.get("outcome") == "risk_blocked"):
                    from charles_schwab_platform.notifications.report_projection_support import project_run_summary as _run
                    if _run(report, kwargs["now"])["evidence"]["receipt_state"] == "valid":
                        archived_risk_blocks.add(run_id)
            from .approved_gates import report_gate_reasons, render_gate_reasons
            approved = report_gate_reasons(report, observed_at=kwargs.get("now"))
            if approved:
                row.update(approved_gate_reasons=approved,
                    reason_text_zh=render_gate_reasons(approved, "zh"), reason_text_en=render_gate_reasons(approved, "en"))
            if archived_risk_blocks is not None:
                snapshots = _account_snapshots(report, kwargs["expected_target"], kwargs["now"])
                if snapshots:
                    row["account_daily_facts"] = {"snapshots": snapshots}
            rows.append(row)
    return {"schema_version": "qsl.digest_candidates.v1", "producer_status": "projected", "runs": rows}


def _run_identity(value):
    return tuple(value.get(name) for name in
        ("platform_id", "opaque_account_uid", "target_id", "strategy_profile", "source_run_id"))


def _canonical_candidate_row(row):
    """Normalize equivalent representations, retaining every factual field."""
    value = copy.deepcopy(row)
    for name in ("block_reason", "routine_observation_counts"):
        if value.get(name) is None:
            value.pop(name, None)
    statuses = dict(value.get("field_status") or {})
    for name in ("order_count", "fill_count", "cycle_count"):
        status = statuses.get(name)
        if status is None:
            statuses[name] = "known" if type(value.get(name)) is int else "unknown"
        elif status == "counts_unknown":
            statuses[name] = "unknown"
    value["field_status"] = statuses
    if value.get("as_of"):
        value["as_of"] = _stamp(value["as_of"]).astimezone(timezone.utc).isoformat()
    return value


def _reconcile_empty_holdings_facts(prior_facts, current_facts):
    """Allow an explicit empty-holdings coverage upgrade over an older legacy snapshot."""
    from charles_schwab_platform.notifications.report_projection_support import POSITIONS_SCOPE

    if (not isinstance(prior_facts, dict) or not isinstance(current_facts, dict)
            or {k: v for k, v in prior_facts.items() if k != "snapshots"}
            != {k: v for k, v in current_facts.items() if k != "snapshots"}):
        return None
    prior_snaps = prior_facts.get("snapshots")
    current_snaps = current_facts.get("snapshots")
    allowed_scopes = {POSITIONS_SCOPE, "account"}

    def _is_empty_enrichment(base, rich):
        if (not isinstance(base, list) or not isinstance(rich, list) or not base or not rich
                or not all(isinstance(s, dict) and isinstance(s.get("as_of"), str) for s in [*base, *rich])):
            return False
        if len(rich) == len(base):
            changed = False
            for b, r in zip(base, rich):
                if b == r:
                    continue
                extra = {"holdings": [], "holdings_scope": r.get("holdings_scope"), "holdings_complete": True}
                if (extra["holdings_scope"] in allowed_scopes
                        and not any(k in b for k in extra) and r == {**b, **extra}):
                    changed = True
                    continue
                return False
            return changed
        if len(rich) == len(base) + 1:
            for i, candidate in enumerate(rich):
                if (candidate.get("holdings") == []
                        and candidate.get("holdings_scope") in allowed_scopes
                        and candidate.get("holdings_complete") is True
                        and set(candidate) == {"as_of", "holdings", "holdings_scope", "holdings_complete"}
                        and rich[:i] + rich[i + 1:] == base):
                    return True
        return False

    if _is_empty_enrichment(prior_snaps, current_snaps):
        return current_facts
    if _is_empty_enrichment(current_snaps, prior_snaps):
        return prior_facts
    return None


def persist_projected_candidate(payload, *, env=None, store=None, archived_risk_blocks=()):
    """Merge archive-authoritative runs into one exact object, with one CAS."""
    import re
    from google.api_core.exceptions import NotFound
    env = os.environ if env is None else env
    slot = env.get("DIGEST_STORE_TARGET", "")
    rows = payload.get("runs")
    if (not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,40}", slot)
            or payload.get("schema_version") != "qsl.digest_candidates.v1"
            or not isinstance(rows, list) or not rows or len(rows) > 10000):
        raise ValueError("notification_candidate_invalid")
    scope = ("platform_id", "opaque_account_uid", "target_id", "strategy_profile", "business_day")
    identity = tuple(rows[0].get(k) for k in scope)
    if not all(isinstance(v, str) and v for v in identity) or identity[0] != "schwab":
        raise ValueError("notification_candidate_identity_unknown")
    from datetime import date
    date.fromisoformat(identity[-1])
    store = store or GCSNotificationStore(env)
    blob = store._blob(f"{identity[-1]}/{slot}.json")
    try:
        blob.reload(retry=None, timeout=30)
        generation = int(blob.generation)
        if getattr(blob, "size", 0) and int(blob.size) > 2 * 1024**2:
            raise ValueError("notification_candidate_budget_exceeded")
        previous = json.loads(blob.download_as_text(if_generation_match=generation, retry=None, timeout=30))
    except NotFound:
        generation, previous = 0, None
    except Exception as error:
        raise CandidateStorageError("candidate_read", error) from error
    if previous is not None and (not isinstance(previous, dict)
            or previous.get("schema_version") != "qsl.digest_candidates.v1"
            or not isinstance(previous.get("runs"), list)):
        raise ValueError("notification_candidate_history_unknown")
    merged = {}
    for row in [*((previous or {}).get("runs") or []), *rows]:
        executed = row.get("actually_ran") is True and row.get("cycle_count") == 1 if isinstance(row, dict) else False
        not_run = (isinstance(row, dict) and row.get("actually_ran") is False and row.get("cycle_count") == 0
                   and row.get("execution_status") == "not_run"
                   and row.get("reason_code") in {"runtime_execution_not_admitted", "market_closed", "paused"}
                   and row.get("order_count") is None and row.get("fill_count") is None)
        idle = (isinstance(row, dict) and row.get("actually_ran") is False and row.get("scheduled_idle") is True
                and row.get("reason_code") == "not_due" and row.get("cycle_count") == 0
                and row.get("order_count") is None and row.get("fill_count") is None
                and not row.get("source_run_id") and not row.get("notification_events"))
        if (not isinstance(row, dict) or tuple(row.get(k) for k in scope) != identity
                or not (executed or not_run or idle)
                or (not idle and (not isinstance(row.get("source_run_id"), str) or not row["source_run_id"]))):
            raise ValueError("notification_candidate_scope_conflict")
        key = ("idle", "") if idle else ("run", row["source_run_id"])
        current = _canonical_candidate_row(row)
        events = current.pop("notification_events", [])
        prior = dict(merged.get(key) or {})
        prior_events = prior.pop("notification_events", [])
        comparison = prior
        # Account facts are additive, separate from the run's execution result.
        # An older writer may omit them; competing facts must still agree.
        prior_facts = prior.get("account_daily_facts")
        current_facts = current.get("account_daily_facts")
        if prior and prior_facts is None and current_facts is not None:
            comparison = {**prior, "account_daily_facts": current_facts}
        elif prior_facts is not None and current_facts is None:
            current["account_daily_facts"] = prior_facts
        elif prior_facts is not None and current_facts is not None and prior_facts != current_facts:
            enriched_facts = _reconcile_empty_holdings_facts(prior_facts, current_facts)
            if enriched_facts is not None:
                comparison = {**comparison, "account_daily_facts": enriched_facts}
                current["account_daily_facts"] = enriched_facts
        # Reconcile an empty routine_observation_counts map ({}) with an omitted
        # or explicit-null field (already stripped by _canonical_candidate_row)
        # in either direction while keeping non-empty mismatches fail-closed.
        if prior:
            if (prior.get("routine_observation_counts") == {}
                    and "routine_observation_counts" not in current):
                current["routine_observation_counts"] = {}
            elif (current.get("routine_observation_counts") == {}
                    and "routine_observation_counts" not in prior):
                comparison = {**comparison, "routine_observation_counts": {}}
        if (current.get("execution_status") == "blocked"
                and row.get("source_run_id") in archived_risk_blocks
                and prior.get("execution_status") in ("execution_unknown", "blocked")):
            comparison = {**comparison, "execution_status": "blocked"}
        if prior and comparison != current:
            raise CandidateConflictError(prior, row, current)
        facts = {}
        for event in [*prior_events, *events]:
            if (not isinstance(event, dict) or not event.get("dedupe_key")
                    or tuple(event.get(k) for k in (*scope, "source_run_id")) != (*identity, row.get("source_run_id"))):
                raise ValueError("notification_event_identity_unknown")
            fact = dict(event)
            for nullable in ("incident_reason", "order_execution_digest", "expected_block_evidence", "order_count", "fill_count"):
                fact.setdefault(nullable, None)
            event_key = fact["dedupe_key"]
            if event_key in facts and facts[event_key] != fact:
                raise ValueError("notification_event_conflict")
            facts[event_key] = fact
        merged[key] = {**current, "notification_events": [facts[k] for k in sorted(facts)]}
    final = {"schema_version": "qsl.digest_candidates.v1", "producer_status": "projected",
             "runs": [merged[key] for key in sorted(merged)]}
    if final == previous:
        return True
    body = json.dumps(final, sort_keys=True, allow_nan=False)
    if len(body.encode()) > 2 * 1024**2 or len(merged) > 10000:
        raise ValueError("notification_candidate_budget_exceeded")
    try:
        blob.upload_from_string(body, content_type="application/json", if_generation_match=generation,
                                retry=None, timeout=30)
    except Exception as error:
        raise CandidateStorageError("candidate_write", error) from error
    return True


def persist_completed_report(report, *, env=None, store=None):
    """Called only after the existing report persistence succeeded."""
    env = os.environ if env is None else env
    try:
        if env.get("RUNTIME_TARGET_ENABLED") != "true":
            raise ValueError("notification_target_not_enabled")
        target = json.loads(env.get("RUNTIME_TARGET_JSON") or "{}")
        if target.get("platform_id") == "charles_schwab":
            target["platform_id"] = "schwab"
        # Fail closed on an incomplete protected target before projection.
        validate_runtime_target(target, require_live_only=True)
        payload = _project_runs([report], expected_target=target,
            opaque_account_uid=env.get("DIGEST_OPAQUE_ACCOUNT_UID", ""),
            target_id=env.get("DIGEST_TARGET_ID", ""), now=datetime.now(timezone.utc))
        return persist_projected_candidate(payload, env=env, store=store)
    except Exception:
        _log_failure("completed_report_candidate_unconfirmed")
        return False


def emit_completed_candidates(env, *, now=None, read=None, upload=None, required_runs=(), observed_events=()):
    """Export one archive-authoritative row per business run, with own facts."""
    from .digest_snapshot import digest_archive
    injected_read = read
    read = read or digest_archive._read
    configured = {**env, "QSL_ROUTINE_NOTIFICATION_MODE": "daily_digest"}
    published_runs = set()
    archived_risk_blocks = set()

    def project_completed(reports, **kwargs):
        from quant_platform_kit.common.runtime_control_client import (
            is_control_plane_paused_report,
        )

        selected = []
        for report in reports:
            if report.get("dry_run") is True and not is_control_plane_paused_report(report):
                continue
            summary = report.get("summary") or {}
            diagnostics = report.get("diagnostics") or {}
            # Existing /probe reports have this producer-specific balance-only
            # shape. Missing execution evidence alone never identifies a probe.
            probe = (report.get("status") == "ok" and "execution_receipt" not in report
                and not report.get("errors") and not (report.get("error_summary") or {}).get("errors")
                and {"account_observation", "buying_power", "total_equity"} <= summary.keys()
                and not {"notification_digest", "notification_events", "routine_observation_counts", "result"} & summary.keys()
                and "signal" not in diagnostics)
            if not probe:
                selected.append(report)
        return _project_runs(selected, archived_risk_blocks=archived_risk_blocks, **kwargs)

    def write(uri, body):
        payload = json.loads(body)
        rows = payload.get("runs", [])
        for row in rows:
            facts = {}
            for fact in [*row.get("notification_events", []), *(e for e in observed_events if e.get("source_run_id") == row.get("source_run_id"))]:
                identity = ("platform_id", "opaque_account_uid", "target_id", "strategy_profile", "business_day", "source_run_id")
                if (not isinstance(fact, dict) or fact.get("schema_version") != "qsl.notification_event.v1"
                        or any(fact.get(k) != row.get(k) for k in identity)
                        or fact.get("coverage_status") != "known" or not fact.get("dedupe_key")):
                    raise ValueError("notification_event_identity_unknown")
                key = fact["dedupe_key"]
                if key in facts and facts[key] != fact:
                    raise ValueError("notification_event_conflict")
                facts[key] = fact
            row["notification_events"] = list(facts.values())
        identities = {_run_identity(row) for row in rows if row.get("actually_ran") is True}
        for required in required_runs:
            if any(_run_identity(row)[:4] == required[:4] for row in rows) and required not in identities:
                raise ValueError("notification_observed_run_not_covered")
        projected = json.dumps(payload, allow_nan=False)
        if upload:
            upload(uri, projected)
        else:
            persist_projected_candidate(payload, env=configured, archived_risk_blocks=archived_risk_blocks)
        published_runs.update(identities)

    def notification_read(args):
        value = read(args)
        if args[0] == "cat" and isinstance(value, dict) and value.get("schema_version") == "runtime_report.v1":
            return _notification_report(value)
        return value

    result = digest_archive.emit(configured, now=now, read=notification_read, upload=write, projector=project_completed)
    if not set(required_runs) <= published_runs:
        raise ValueError("notification_observed_run_not_covered")
    return result
