from __future__ import annotations

from collections import Counter
from collections.abc import Iterable, Mapping

from charles_schwab_platform.application.account_new_risk_gate_support import copy_fuse_telemetry
from charles_schwab_platform.notifications.block_reason import clean_block_reason


def _as_mapping(value: object) -> dict[str, object]:
    if isinstance(value, Mapping):
        return dict(value)
    return {}


def _normalize_submitted_orders(result: object) -> tuple[dict[str, object], ...]:
    raw_orders = getattr(result, "submitted_orders", ()) or ()
    normalized: list[dict[str, object]] = []
    for raw in raw_orders:
        if isinstance(raw, Mapping):
            normalized.append(dict(raw))
    return tuple(normalized)


def _counter_by_key(items: Iterable[Mapping[str, object]], key: str) -> dict[str, int]:
    counter: Counter[str] = Counter()
    for item in items:
        value = str(item.get(key) or "").strip().lower()
        if value:
            counter[value] += 1
    return dict(counter)


def summarize_execution_cycle_result(
    result: object, *, dry_run: bool, existing_summary: Mapping | None = None,
) -> dict[str, object]:
    execution = _as_mapping(getattr(result, "execution", {}))
    submitted_orders = _normalize_submitted_orders(result)
    trade_logs = tuple(str(item) for item in (getattr(result, "trade_logs", ()) or ()) if str(item).strip())

    execution_status = str(execution.get("execution_status") or "").strip()
    no_op_reason = str(execution.get("no_op_reason") or "").strip()
    session_guard_rejected = str(execution.get("session_guard_rejected") or "").strip()
    pending_reconciliation = execution_status == "pending_reconciliation"
    summary: dict[str, object] = {
        "result": execution_status or ("dry_run" if dry_run and submitted_orders else "ok"),
        "execution_status": execution_status or None,
        "no_op_reason": no_op_reason or None,
        "orders_submitted_count": len(submitted_orders),
        "broker_submission_done": bool(execution.get("broker_submission_done")),
        "orders_pending_count": (
            int(execution.get("orders_pending_count") or len(submitted_orders))
            if pending_reconciliation
            else 0
        ),
        "order_events_count": 0 if pending_reconciliation else None,
        "orders_previewed_count": len(submitted_orders) if dry_run else 0,
        "dry_run_order_preview_available": bool(dry_run and submitted_orders),
        "dry_run_preview": bool(dry_run and submitted_orders),
        "notes_count": len(trade_logs),
        "submitted_order_status_counts": _counter_by_key(submitted_orders, "status"),
        "submitted_order_side_counts": _counter_by_key(submitted_orders, "side"),
        "submitted_order_type_counts": _counter_by_key(submitted_orders, "order_type"),
    }
    if session_guard_rejected:
        summary["session_guard_rejected"] = session_guard_rejected
    reason = clean_block_reason(execution.get("notification_block_reason"))
    if reason:
        summary["notification_block_reason"] = reason
    for field_name in ("signal_date", "effective_date", "execution_timing_contract"):
        value = execution.get(field_name)
        if value is not None and value != "":
            summary[field_name] = value
    copy_fuse_telemetry(summary, execution)
    notification_delivery_summary = _as_mapping(execution.get("notification_delivery_summary"))
    if notification_delivery_summary:
        summary["notification_delivery_summary"] = notification_delivery_summary
    notification_publish_failures = execution.get("notification_publish_failures")
    if notification_publish_failures:
        summary["notification_publish_failures"] = list(notification_publish_failures)
    from charles_schwab_platform.notifications.unified import enabled as unified_enabled
    from charles_schwab_platform.notifications.accepted_orders import cycle_notification_evidence
    raw_orders = tuple(getattr(result, "submitted_orders", ()) or ())
    summary["notification_digest"] = cycle_notification_evidence(execution, raw_orders, dry_run=dry_run)
    if not execution_status and not raw_orders:
        # Validate completion independently of dry-run digest eligibility. Keep
        # the original preview evidence above: no live orders or fills are proved.
        completion = cycle_notification_evidence(execution, raw_orders)
        if completion["routine"] is True:
            status = "dry_run_completed" if dry_run else "no_action"
            summary.update(result=status, execution_status=status)
    if unified_enabled() and execution.get("notification_approved_gates"):
        from charles_schwab_platform.notifications.approved_gates import clean_gate_reasons
        summary["notification_approved_gates"] = clean_gate_reasons(execution["notification_approved_gates"])
        if execution.get("notification_attention_reason_codes"):
            summary["notification_attention_reason_codes"] = list(execution["notification_attention_reason_codes"])
    if execution.get("notification_events"):
        summary["notification_events"] = execution["notification_events"]
    return {**dict(existing_summary or {}), **summary}


def execution_report_status(summary: Mapping) -> str:
    """Report completion must not claim success for blocked or unknown execution.

    Keep the runtime_report.v1 outer vocabulary (ok/error); precise execution
    outcomes remain in summary.execution_status. This grants no trading authority.
    """
    status = str(summary.get("execution_status") or "").strip().lower()
    healthy = {"no_action", "no_op", "completed", "executed", "submitted",
               "broker_acknowledged", "pending", "partially_filled", "pending_reconciliation",
               "dry_run", "dry_run_completed"}
    return "ok" if status in healthy else "error"


_CLEAN_PAUSED_EXECUTION_STATUSES = frozenset({
    "",
    "blocked",
    "no_action",
    "no_op",
    "dry_run",
    "dry_run_completed",
})


def is_explicit_control_plane_pause(control_decision: object | None) -> bool:
    """Return True only when Console explicitly confirmed account is paused."""
    from charles_schwab_platform.application.runtime_control_client import RuntimeControlDecision

    return (
        isinstance(control_decision, RuntimeControlDecision)
        and control_decision.configured is True
        and control_decision.ok is True
        and control_decision.found is True
        and control_decision.trading_enabled is False
        and str(control_decision.observation_role or "").strip().lower() == "paused"
        and str(control_decision.reason or "").strip() == "control_plane_paused"
    )


def build_control_plane_paused_summary() -> dict[str, object]:
    """Build canonical no-op execution summary for an explicit Console pause."""
    return {
        "result": "no_op",
        "execution_status": "no_op",
        "no_op_reason": "control_plane_paused",
        "orders_submitted_count": 0,
        "broker_submission_done": False,
        "orders_pending_count": 0,
        "order_events_count": 0,
        "orders_previewed_count": 0,
        "dry_run_order_preview_available": False,
        "dry_run_preview": False,
        "notes_count": 0,
        "notification_digest": {
            "schema_version": "qsl.notification_cycle.v1",
            "dry_run": True,
            "routine": False,
        },
    }


def is_clean_control_paused_cycle(
    report: Mapping[str, object] | None,
    execution_summary: Mapping[str, object] | None,
    control_decision: object | None = None,
) -> bool:
    """Return True only when an explicit Console pause produced a clean dry-run cycle."""
    from quant_platform_kit.common.runtime_control_client import is_control_plane_paused_report

    if not isinstance(report, Mapping) or not isinstance(execution_summary, Mapping):
        return False
    if not is_control_plane_paused_report(report):
        return False
    if control_decision is not None and not (
        getattr(control_decision, "ok", False) is True
        and getattr(control_decision, "found", False) is True
        and getattr(control_decision, "trading_enabled", True) is False
        and getattr(control_decision, "reason", None) == "control_plane_paused"
    ):
        return False
    if report.get("errors"):
        return False
    error_summary = report.get("error_summary")
    if isinstance(error_summary, Mapping) and error_summary.get("errors"):
        return False
    if any(
        execution_summary.get(key)
        for key in (
            "orders_submitted_count",
            "orders_pending_count",
            "broker_submission_done",
            "error",
            "errors",
            "auth_expired",
            "outcome_unknown",
            "submission_halted",
            "reconciliation_required",
        )
    ):
        return False
    exec_status = str(execution_summary.get("execution_status") or "").strip().lower()
    return exec_status in _CLEAN_PAUSED_EXECUTION_STATUSES


def resolve_cycle_report_status(
    report: Mapping[str, object] | None,
    execution_summary: Mapping[str, object],
    control_decision: object | None = None,
) -> str:
    """Resolve outer runtime_report.v1 status with fail-closed paused-dry-run handling."""
    if is_clean_control_paused_cycle(report, execution_summary, control_decision=control_decision):
        return "ok"
    return execution_report_status(execution_summary)
