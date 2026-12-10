"""Schwab producer/marker adapter for the notification-only QPK contract.

Private event facts are staged beside the existing archive producer. They are
not a second digest sender or a replacement for protected archive coverage.
"""
from __future__ import annotations

import copy
import hashlib
import inspect
import json
import os
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import replace
from datetime import datetime, timezone

from quant_platform_kit.notifications.archive_backfill import (
    extract_order_execution_digest,
    validate_runtime_target,
)
from quant_platform_kit.notifications.ordered_store import OrderedMarkerStore, StaleObservation

from .digest_snapshot.digest_candidates import project_reports
from .digest_snapshot.digest_routing import defer_routine_cycle_to_digest
from .digest_snapshot.unified_contract import (
    CandidatePersistenceError, IncidentTracker, NotificationEvent, order_identity_digest,
    route_notification_event, sgt_business_window, unified_notification_enabled,
)

FLAG = "SCHWAB_UNIFIED_NOTIFICATION_ENABLED"
_context = ContextVar("schwab_notification_report", default=None)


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


def _hash(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _stamp(value):
    stamp = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if stamp.tzinfo is None:
        raise ValueError("notification_time_timezone_missing")
    return stamp


@contextmanager
def notification_context(report):
    token = _context.set(report)
    try:
        yield
    finally:
        _context.reset(token)


def attention_run_context():
    """Pass actual run metadata to display; do not invent a console route."""
    report = _context.get() or {}
    return {"occurred_at": report.get("started_at"), "run_url": report.get("console_run_url")}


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

    def read(self, key):
        from google.api_core.exceptions import NotFound
        blob = self._blob("notification-markers/" + key + ".json")
        try:
            blob.reload(retry=None, timeout=30)
        except NotFound:
            return None, None
        generation = int(blob.generation)
        # A disappearing/changing object or an incomplete read is an error,
        # never permission to pretend the previous attempt did not exist.
        value = json.loads(blob.download_as_text(if_generation_match=generation, retry=None, timeout=30))
        if not isinstance(value, dict):
            raise ValueError("notification_marker_invalid")
        return generation, value

    def compare_and_set(self, key, version, value):
        from google.api_core.exceptions import PreconditionFailed
        blob = self._blob("notification-markers/" + key + ".json")
        try:
            blob.upload_from_string(json.dumps(value, allow_nan=False), content_type="application/json",
                if_generation_match=0 if version is None else version, retry=None, timeout=30)
            return True
        except PreconditionFailed:
            return False

    def persist(self, fact, projection=None):
        from google.api_core.exceptions import PreconditionFailed
        key = fact.get("dedupe_key")
        if not key or fact.get("coverage_status") != "known":
            return False
        # Staging is outside <platform>/<day>/<target>.json, so a partial cycle
        # can never replace the completed-window aggregate or inflate its runs.
        blob = self._blob(f"notification-markers/events/{fact['business_day']}/{key}.json")
        payload = {"schema_version": "qsl.notification_candidate_fact.v1", "event": fact, "projection": projection}
        body = json.dumps(payload, sort_keys=True, allow_nan=False)
        try:
            blob.upload_from_string(body, content_type="application/json", if_generation_match=0, retry=None, timeout=30)
        except PreconditionFailed:
            # A duplicate must prove identical evidence, not overwrite a conflict.
            if json.loads(blob.download_as_text(retry=None, timeout=30)) != payload:
                raise ValueError("notification_candidate_conflict")
        return True


class _OrderedStore(OrderedMarkerStore):
    """Keep the Schwab ``(store, event)`` constructor over the shared adapter."""

    def __init__(self, store, event):
        super().__init__(store, event.occurred_at)
        self.event = event


def event_for(kind, *, profile=None, reason=None, occurred_at=None, source_run_id=None,
              order_count=None, fill_count=None, order_digest=None, env=None, expected_block_evidence=None):
    env = os.environ if env is None else env
    report = _context.get() or {}
    try:
        target = json.loads(str(env.get("RUNTIME_TARGET_JSON") or "{}"))
    except ValueError:
        target = {}
    if not isinstance(target, dict):
        target = {}
    stamp = occurred_at or (_stamp(report["started_at"]) if report.get("started_at") else datetime.now(timezone.utc))
    return NotificationEvent(kind, stamp, platform_id="schwab",
        opaque_account_uid=env.get("DIGEST_OPAQUE_ACCOUNT_UID") or None,
        target_id=env.get("DIGEST_TARGET_ID") or None,
        strategy_profile=profile or report.get("strategy_profile") or target.get("strategy_profile") or env.get("STRATEGY_PROFILE") or None,
        source_run_id=source_run_id or report.get("run_id") or env.get("GITHUB_RUN_ID") or None,
        incident_reason=reason, order_count=order_count, fill_count=fill_count, order_execution_digest=order_digest,
        expected_block_evidence=expected_block_evidence)


def _log_failure(reason):
    # Machine log only: no exception text, cloud paths or runtime identities.
    print(f"unified_notification_failed reason={reason} coverage=unknown", flush=True)


_ACCEPTED_ORDER_STATUSES = frozenset({
    "accepted", "submitted", "broker_acknowledged", "pending", "partially_filled",
})


def _accepted_order_identity_missing(orders) -> bool:
    """Whether an accepted order lacks the ID needed to confirm its identity."""
    for order in orders:
        if not isinstance(order, dict):
            return True
        status = str(order.get("status") or "").lower()
        if status not in _ACCEPTED_ORDER_STATUSES:
            continue
        broker_id = order.get("broker_order_id") or order.get("order_id")
        if not isinstance(broker_id, str) or not broker_id.strip():
            return True
    return False


def _order_execution_digest(orders):
    """Delegate hashing to QPK while preserving Schwab's identity precedence.

    Schwab has always accepted either ``broker_order_id`` or ``order_id`` and
    required an identity on every order. Normalising each order to the QPK
    ``broker_order_id`` slot keeps that contract and leaves the all-identities
    rule and digest construction in the shared helper.
    """
    prepared = [
        {"broker_order_id": order.get("broker_order_id") or order.get("order_id") or None}
        if isinstance(order, dict) else None
        for order in orders
    ]
    return extract_order_execution_digest({"orders_submitted": prepared})


def _legacy_with_reason(legacy, reason):
    """Call the legacy sender with a reason when it can accept one.

    The legacy callback predates per-event routing and is normally zero-arg.
    A reason-aware callback lets the legacy path render a distinct message for
    each event (missing broker identity vs. a local session refusal) instead of
    sending the same cycle body twice.
    """
    if reason is None:
        return legacy()
    try:
        parameters = inspect.signature(legacy).parameters
    except (TypeError, ValueError):
        return legacy()
    if "reason" in parameters or any(
        parameter.kind is inspect.Parameter.VAR_KEYWORD
        for parameter in parameters.values()
    ):
        return legacy(reason=reason)
    return legacy()


def _record_notification_publish_failure(execution, *, event_kind, reason, error):
    """Record an alert that raised or was not delivered (error=None)."""
    if not isinstance(execution, dict):
        return
    failure = {
        "event_kind": str(event_kind or ""),
        "reason": str(reason or ""),
        "error_type": type(error).__name__ if error is not None else "not_delivered",
    }
    execution.setdefault("notification_publish_failures", []).append(failure)
    _log_failure(f"notification_publish_failed event={failure['event_kind']} error={failure['error_type']}")


def _incident(event, *, stream, state, severity, recovered, sender, store):
    if not all((event.platform_id, event.target_id, event.opaque_account_uid, event.strategy_profile, event.incident_reason)):
        raise ValueError("notification_identity_unknown")
    tracker = IncidentTracker(_OrderedStore(store, event))
    scope_key = "observation-" + _hash([event.platform_id, event.target_id, event.opaque_account_uid, event.strategy_profile, stream])
    version, prior = store.read(scope_key)
    if version is not None and (not isinstance(prior, dict) or
        prior.get("schema_version") != "qsl.notification_observation.v1" or
        not prior.get("observed_at") or not isinstance(prior.get("incident_reasons"), list) or
        any(not isinstance(reason, str) or not reason for reason in prior["incident_reasons"])):
        raise RuntimeError("notification_observation_history_incomplete")
    prior = prior or {}
    if prior.get("observed_at") and _stamp(prior["observed_at"]) > event.occurred_at:
        return False
    prior_reasons = list(prior.get("incident_reasons") or ())
    # Only an explicit current observation of this same stream can recover its
    # prior incident. A no-due check must never call this as recovery evidence.
    if recovered:
        for prior_reason in prior_reasons:
            tracker.observe(replace(event, incident_reason=prior_reason), state="recovered", severity=0, recovered=True)
    if recovered:
        decision = None
    else:
        decision = tracker.observe(event, state=state, severity=severity)
    current = {"schema_version": "qsl.notification_observation.v1", "observed_at": event.occurred_at.isoformat(),
        "incident_reasons": [] if recovered else list(dict.fromkeys([*prior_reasons, event.incident_reason]))}
    if not store.compare_and_set(scope_key, version, current):
        # The incident itself has already been reserved. Never send on a lost
        # observation race; a pending marker requires reconciliation.
        raise RuntimeError("notification_observation_concurrent_update")
    if decision is None or decision.action != "send":
        return False
    try:
        response = sender()
        acknowledged = response is True or isinstance(response, dict) and response.get("acknowledged") is True
        receipt = response.get("receipt_id") if isinstance(response, dict) else None
        if (not acknowledged or not isinstance(receipt, str) or not receipt.strip()
                or receipt.startswith("transport-ack:")
                or receipt in {decision.transition_key, event.to_candidate().get("dedupe_key")}):
            receipt = None
    except Exception:
        tracker.record_delivery(decision)
        raise
    # The existing transport exposes a boolean ACK, not a Telegram message ID.
    tracker.record_delivery(decision, receipt_id=receipt)
    version, marker = store.read(decision.incident_key)
    if not store.compare_and_set(decision.incident_key, version,
            {**marker, "transport_acknowledged": acknowledged}):
        raise RuntimeError("notification_marker_concurrent_update")
    return acknowledged


def route(event, *, legacy, immediate=None, stream="cycle", state="alert", severity=1,
          recovered=False, projection=None, store=None, env=None, candidate_details=None):
    env = os.environ if env is None else env
    routine = event.event_kind in {"routine_cycle", "healthy_heartbeat", "order_submitted", "fill"}
    if not enabled(env) and not routine:
        return legacy()
    persisted = False
    try:
        store = store or GCSNotificationStore(env)

        def persist(fact):
            nonlocal persisted
            persisted = store.persist({**fact, **(candidate_details or {})}, projection) is True
            return persisted

        def deliver():
            return _incident(event, stream=stream, state=state, severity=severity,
                recovered=recovered, sender=immediate or legacy, store=store)

        outcome = route_notification_event(event, env=env, flag_key=FLAG,
            persist_candidate=persist, legacy=legacy, immediate=deliver)
        if outcome.route == "digest_candidate" and recovered:
            _incident(event, stream=stream, state="healthy", severity=0, recovered=True, sender=lambda: False, store=store)
        if not outcome.candidate_persisted:
            _log_failure("candidate_write_unconfirmed")
        return outcome.result
    except CandidatePersistenceError:
        # Never turn a failed routine candidate write into silent success.
        _log_failure("candidate_write_unconfirmed")
        raise
    except StaleObservation:
        _log_failure("stale_observation")
        return False
    except Exception:
        # Incomplete marker history cannot authorize an untracked alert retry.
        _log_failure("marker_or_producer_unavailable")
        if routine and not persisted:
            raise CandidatePersistenceError("notification_candidate_write_unconfirmed")
        return False


def _cycle_projection(result, fact, config):
    report = copy.deepcopy(_context.get() or {})
    target = report.get("runtime_target")
    if not isinstance(target, dict) or target.get("platform_id") not in {"schwab", "charles_schwab"}:
        raise CandidatePersistenceError("notification_target_unknown")
    # Normalize only the notification copy of the established Schwab aliases.
    target["platform_id"] = "schwab"
    from charles_schwab_platform.application.runtime_report_summary import execution_report_status, summarize_execution_cycle_result
    summary = summarize_execution_cycle_result(result, dry_run=bool(config.dry_run_only),
        existing_summary=report.get("summary"))
    report.update(platform="schwab", status=execution_report_status(summary),
        dry_run=bool(config.dry_run_only), summary=summary)
    if report["dry_run"]:
        # Existing live archive acceptance is unchanged; previews are facts only.
        return {"schema_version": "qsl.digest_candidates.v1", "runs": [], "notification_events": [fact]}
    payload = _project_runs([report], expected_target=target, opaque_account_uid=fact["opaque_account_uid"],
        target_id=fact["target_id"], now=datetime.now(timezone.utc))
    for row in payload["runs"]:
        row["notification_events"] = [fact]
    return payload


def publish_cycle(result, *, config, legacy, coverage_failure=None):
    """Called after execution; only the notification callback is moved."""
    execution, orders = result.execution, tuple(result.submitted_orders or ())
    from .approved_gates import approved_block_reasons, render_gate_reasons
    approved = approved_block_reasons(execution, order_count=len(orders), dry_run=config.dry_run_only)
    if set(getattr(config, "notification_attention_reason_codes", ()) or ()) - {"account_new_risk_gate"}:
        approved = []
    healthy = defer_routine_cycle_to_digest(execution, submitted_order_count=len(orders),
        submitted_orders=orders, mode="daily_digest", include_orders=True)
    metadata = execution.get("signal_metadata") or {}
    metadata_healthy = isinstance(metadata, dict) and defer_routine_cycle_to_digest(
        {**metadata, "execution_status": metadata.get("execution_status") or "no_action"},
        submitted_order_count=0, mode="daily_digest", include_orders=True)
    from .accepted_orders import cycle_notification_evidence
    cycle_facts = cycle_notification_evidence(execution, orders, dry_run=config.dry_run_only)
    healthy = metadata_healthy and (healthy or cycle_facts.get("routine") is True)
    if getattr(config, "notification_attention_reason_codes", ()):
        healthy = False
    status = str(execution.get("execution_status") or ("no_action" if cycle_facts.get("routine") is True else "unknown"))
    # A local session-guard refusal is the cycle's terminal reason even when an
    # earlier order in the same cycle was acknowledged. Reporting it keeps the
    # accepted order visible while naming why the rest of the cycle stopped.
    session_guard_rejected = str(execution.get("session_guard_rejected") or "").strip()
    reason = str(session_guard_rejected or execution.get("no_op_reason") or status)
    preview_status = str(execution.get("execution_status") or "").lower()
    dry_run_healthy = config.dry_run_only and not getattr(config, "notification_attention_reason_codes", ()) and not execution.get("notification_order_issue") and preview_status in {"", "no_action", "no_op", "completed", "dry_run", "dry_run_completed"} and metadata_healthy and defer_routine_cycle_to_digest(
        {**execution, "execution_status": "no_action"}, submitted_order_count=0, mode="daily_digest", include_orders=True)
    if dry_run_healthy:
        # A preview is not an archived live run and must not demand live digest
        # coverage or emit a normal notification.
        return None
    missing_identity = _accepted_order_identity_missing(orders)
    if orders and healthy and not config.dry_run_only:
        kind = "order_submitted"
    elif dry_run_healthy or approved:
        kind = "routine_cycle"
    elif status == "blocked" or status.endswith("_blocked"):
        kind = "blocked_run"
    elif orders and not healthy:
        # A local refusal names why the cycle stopped, but it must not hide an
        # accepted order whose identity is still unknown: keep the existing
        # order_status_unknown outcome for that order and report the refusal
        # as its own event below.
        kind = "blocked_run" if session_guard_rejected and not missing_identity else "order_status_unknown"
        if session_guard_rejected and missing_identity:
            reason = status or "order_status_unknown"
    elif status in {"unknown", "pending", "pending_reconciliation", "reconciliation_required"} and not healthy:
        kind = "order_status_unknown"
    elif healthy and orders:
        kind = "order_submitted"
    elif healthy:
        kind = "routine_cycle"
    else:
        kind = "real_error"
    digest = _order_execution_digest(orders)
    if kind == "order_status_unknown" and digest:
        reason += ":" + digest
    event = event_for(kind, profile=config.strategy_profile, reason=reason,
        order_count=None if config.dry_run_only else len(orders),
        fill_count=cycle_facts["fill_count"], order_digest=digest)
    fact = event.to_candidate()
    if approved:
        fact.update(approved_gate_reasons=approved,
            reason_text_zh=render_gate_reasons(approved, "zh"), reason_text_en=render_gate_reasons(approved, "en"))
    execution.setdefault("notification_events", []).append(fact)
    refusal_event = None
    if session_guard_rejected and missing_identity and kind == "order_status_unknown":
        refusal_event = event_for(
            "blocked_run",
            profile=config.strategy_profile,
            reason=session_guard_rejected,
            order_count=None if config.dry_run_only else len(orders),
            fill_count=cycle_facts["fill_count"],
        )
        execution["notification_events"].append(refusal_event.to_candidate())
    try:
        projection = _cycle_projection(result, fact, config)
    except Exception:
        _log_failure("candidate_projection_failed")
        # An unconfirmed routine candidate is an operational failure, not a
        # reason to send the routine trade or heartbeat body immediately.
        if kind in {"routine_cycle", "order_submitted"}:
            if coverage_failure:
                coverage_failure()
                return False
            raise CandidatePersistenceError("notification_candidate_projection_failed")
        projection = None
    if kind in {"order_submitted", "routine_cycle"}:
        # Stage the fact now; the archived run remains authoritative for counts.
        try:
            store = GCSNotificationStore()
            if store.persist(fact, projection) is not True:
                raise CandidatePersistenceError("notification_candidate_write_unconfirmed")
            if healthy and enabled():
                _incident(event, stream="cycle", state="healthy", severity=0,
                    recovered=True, sender=lambda: False, store=store)
        except Exception:
            _log_failure("order_candidate_or_recovery_unconfirmed")
            if coverage_failure:
                coverage_failure()
                return False
            raise CandidatePersistenceError("notification_candidate_write_unconfirmed")
        return None
    primary_legacy_reason = "broker_order_id_missing" if missing_identity else (session_guard_rejected or None)
    def primary_route():
        return route(event, legacy=lambda: _legacy_with_reason(legacy, primary_legacy_reason), projection=projection, state=status, recovered=healthy,
            candidate_details={k: fact[k] for k in ("approved_gate_reasons", "reason_text_zh", "reason_text_en") if k in fact})

    if refusal_event is None:
        return primary_route()
    # Two alerts for one cycle: the unknown-identity alert stays authoritative
    # for the accepted order, and the refusal alert names why the rest of the
    # cycle stopped. The refusal is attempted even if the first alert raises;
    # errors still propagate afterwards. Undelivered alerts are recorded.
    try:
        primary_result = primary_route()
    except Exception as error:
        _record_notification_publish_failure(execution, event_kind=event.event_kind, reason=reason, error=error)
        _route_refusal(refusal_event, legacy, session_guard_rejected, execution)
        raise
    if primary_result is False:
        _record_notification_publish_failure(execution, event_kind=event.event_kind, reason=reason, error=None)
    _route_refusal(refusal_event, legacy, session_guard_rejected, execution)
    return primary_result


def _route_refusal(refusal_event, legacy, reason, execution):
    try:
        delivered = route(refusal_event, legacy=lambda: _legacy_with_reason(legacy, reason), projection=None, state="blocked")
    except Exception as error:
        _record_notification_publish_failure(execution, event_kind=refusal_event.event_kind, reason=reason, error=error)
        raise
    if delivered is False:
        _record_notification_publish_failure(execution, event_kind=refusal_event.event_kind, reason=reason, error=None)
    return delivered


def publish_incident(legacy, *, reason, profile=None, kind="real_error"):
    if not enabled():
        return legacy()
    return route(event_for(kind, profile=profile, reason=reason), legacy=legacy, state=kind)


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


def observe_attention_recovery(event):
    try:
        _incident(event, stream="attention", state="healthy", severity=0, recovered=True,
            sender=lambda: False, store=GCSNotificationStore())
    except Exception:
        _log_failure("attention_recovery_unconfirmed")


def stage_approved_gate_observation(*, profile, reasons):
    from .approved_gates import clean_gate_reasons
    reasons = clean_gate_reasons(reasons)
    if not enabled() or not reasons:
        return False
    try:
        event = event_for("expected_block_observed", profile=profile, reason="approved_gate_block",
            expected_block_evidence="approved-gate:" + _hash(reasons))
        # This is a completed gate observation, not a forecast of this run's
        # orders. Only the cycle/archive may establish the eventual counts.
        return GCSNotificationStore().persist({**event.to_candidate(), "approved_gate_reasons": reasons}) is True
    except Exception:
        _log_failure("approved_gate_observation_unconfirmed")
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
        from charles_schwab_platform.application.runtime_control_client import (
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


def _receipt_event(report, kind, reason):
    # A monitor run ID never identifies a business run. Keep the receipt's
    # start time too, so checks after 06:00 still attach to its source window.
    if not isinstance(report, dict) or not report.get("run_id") or not report.get("started_at"):
        raise ValueError("notification_receipt_source_unknown")
    raw = json.loads(os.environ.get("DIGEST_TARGET_BINDINGS_JSON") or "[]")
    bindings = [{**os.environ, **value} for value in raw] if raw else [os.environ]
    keys = ("platform_id", "strategy_profile", "service_name", "account_scope", "account_selector", "deployment_selector", "dry_run_only")
    source_target = dict(report.get("runtime_target") or {})
    if source_target.get("platform_id") == "charles_schwab":
        source_target["platform_id"] = "schwab"
    matches = []
    for binding in bindings:
        target = json.loads(str(binding.get("RUNTIME_TARGET_JSON") or "{}"))
        if isinstance(target, dict) and all(key in target and source_target.get(key) == target[key] for key in keys):
            matches.append(binding)
    if len(matches) != 1:
        raise ValueError("notification_receipt_binding_unknown")
    return event_for(kind, profile=report.get("strategy_profile"), reason=reason, env=matches[0],
        occurred_at=_stamp(report["started_at"]), source_run_id=report["run_id"])


def publish_approved_receipts(reports):
    from .approved_gates import report_gate_reasons
    try:
        required = []
        for report in reports:
            if not report_gate_reasons(report):
                return False
            event = _receipt_event(report, "routine_cycle", "approved_gate_block")
            required.append(_run_identity(event.to_candidate()))
        # The real archive export carries this run's validated gate reasons.
        # Do not write a second routine_cycle fact over the cycle's immutable key.
        return emit_completed_candidates(os.environ, required_runs=required).get("uploaded") is True
    except Exception:
        _log_failure("approved_receipt_candidate_unconfirmed")
        return False


def publish_receipt(legacy, *, kind, reason, recovered=False, observed_at=None, source_report=None):
    """Receipt acceptance and workflow disposition remain authoritative."""
    if kind == "healthy_heartbeat":
        try:
            event = _receipt_event(source_report, kind, reason)
            store = GCSNotificationStore()
            # Precheck /dry-run reports are intentionally excluded from live digest
            # candidates by emit_completed_candidates; do not require them as live runs.
            if isinstance(source_report, dict) and source_report.get("dry_run") is True:
                if recovered:
                    _incident(replace(event, occurred_at=observed_at or event.occurred_at), stream="receipt",
                        state="healthy", severity=0, recovered=True, sender=lambda: False, store=store)
                return None
            if store.persist(event.to_candidate()) is not True:
                raise CandidatePersistenceError("notification_receipt_fact_unconfirmed")
            # Publish after staging the observation, so the very same export
            # includes this receipt-linked fact rather than a monitor-only row.
            if emit_completed_candidates(os.environ, required_runs=[_run_identity(event.to_candidate())], observed_events=[event.to_candidate()]).get("uploaded") is not True:
                raise CandidatePersistenceError("notification_archive_write_unconfirmed")
            if recovered:
                _incident(replace(event, occurred_at=observed_at or event.occurred_at), stream="receipt",
                    state="healthy", severity=0, recovered=True, sender=lambda: False, store=store)
            return None
        except Exception:
            _log_failure("receipt_candidate_projection_failed")
            raise CandidatePersistenceError("notification_receipt_coverage_unconfirmed")
    if not enabled():
        return legacy()
    event = event_for(kind, reason=reason, occurred_at=observed_at)
    try:
        # Receipt incidents without a business run belong only to the durable
        # immediate incident path. A monitor job is never an archive run fact.
        return _incident(event, stream="receipt", state=kind, severity=1, recovered=recovered,
            sender=legacy, store=GCSNotificationStore())
    except StaleObservation:
        _log_failure("stale_observation")
    except Exception:
        _log_failure("receipt_marker_unavailable")
    return False
