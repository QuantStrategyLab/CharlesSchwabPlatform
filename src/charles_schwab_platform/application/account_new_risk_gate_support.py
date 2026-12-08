"""Charles Schwab adapter for QPK account-level NEW_RISK gate (fail-closed)."""

from __future__ import annotations

import json
import math
import os
from collections.abc import Mapping
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Any
from zoneinfo import ZoneInfo

from quant_platform_kit.common.broker_new_risk_gate_helpers import (
    resolve_fuse_readback_inputs,
)
from quant_platform_kit.risk.account_new_risk_gate import (
    AccountNewRiskGateError,
    InjectedReconciliationSnapshot,
    NewRiskAdmissionResult,
    NewRiskDisposition,
    evaluate_new_risk_admission,
)
from quant_platform_kit.risk.contracts import RuntimeRiskLimits
from quant_platform_kit.risk.cycle_new_risk_health import (
    CycleNewRiskHealthEvidence,
    apply_cycle_new_risk_health_axes,
)
from quant_platform_kit.risk.production_drift_new_risk import (
    resolve_production_drift_status_from_store,
)

ACCOUNT_NEW_RISK_GATE_ENV = "ACCOUNT_NEW_RISK_GATE"
_FUSE_STATE_SOURCE_ENV_KEYS = ("FUSE_READBACK_STATE_PATH", "FUSE_READBACK_STATE_URI")
_FUSE_CONTROL_ENV_KEYS = (
    "FUSE_READBACK_MODE",
    "FUSE_TRADE_DATE",
    "FUSE_OBSERVE_UNTIL",
    *_FUSE_STATE_SOURCE_ENV_KEYS,
)
_MAX_DAILY_LOSS_ENV_KEYS = ("SCHWAB_MAX_DAILY_LOSS_USD", "MAX_DAILY_LOSS_USD")

_DEFAULT_STRATEGY_PROFILE = "soxl_soxx_trend_income"
_DEFAULT_DOMAIN = "us_equity"

# Minimal carrier for gate-only daily-loss axis; not a production RRL binding.
_DAILY_LOSS_LIMIT_CARRIER_SYMBOL = "SPY"

_cycle_snapshot: InjectedReconciliationSnapshot | None = None
_cycle_market_timezone: str | None = None
_cycle_snapshot_controls_from_env: bool = False
_cycle_has_explicit_fuse_readback: bool = False

_FUSE_TELEMETRY_KEYS = (
    "fuse_readback_effective_mode",
    "fuse_readback_would_block",
    "fuse_readback_reason_codes",
    "fuse_readback_observe_window_expired",
)

_MARKET_DEFAULT_TIMEZONES = {
    "US": "America/New_York",
    "US_EQUITY": "America/New_York",
    "HK": "Asia/Hong_Kong",
    "HK_EQUITY": "Asia/Hong_Kong",
}


@dataclass(frozen=True)
class MaxDailyLossResolution:
    """Distinguish unconfigured vs resolvable vs illegal daily-loss limit inputs."""

    status: str  # absent | valid | invalid
    limit_usd: float | None = None
    reason: str | None = None


def is_account_new_risk_gate_enabled() -> bool:
    """Production default on; set ACCOUNT_NEW_RISK_GATE=0 only for tests."""
    return str(os.environ.get(ACCOUNT_NEW_RISK_GATE_ENV, "") or "").strip() != "0"


def _market_to_timezone(market: object) -> str | None:
    normalized = str(market or "").strip().upper()
    if not normalized:
        return None
    return _MARKET_DEFAULT_TIMEZONES.get(normalized)


def _timezone_from_mapping(source: Mapping[str, Any] | None) -> str | None:
    if not isinstance(source, Mapping):
        return None
    explicit_tz = str(source.get("market_timezone") or "").strip()
    if explicit_tz:
        return explicit_tz
    return _market_to_timezone(source.get("market"))


def _resolve_runtime_target_timezone_or_market() -> tuple[str | None, str]:
    raw_target = str(
        os.environ.get("QSL_RUNTIME_TARGET_JSON") or os.environ.get("RUNTIME_TARGET_JSON") or ""
    ).strip()
    if not raw_target:
        return None, ""
    try:
        payload = json.loads(raw_target)
    except ValueError:
        return None, ""
    if not isinstance(payload, Mapping):
        return None, ""
    return str(payload.get("market_timezone") or "").strip() or None, str(
        payload.get("market") or ""
    ).strip()


def _resolve_fuse_market_timezone(
    portfolio: Mapping[str, Any] | None = None,
    *,
    execution: Mapping[str, Any] | None = None,
) -> str:
    """Resolve authoritative market timezone from explicit metadata or runtime config."""
    metadata = _mapping_or_empty(portfolio.get("metadata")) if portfolio is not None else {}
    for source in (portfolio, metadata, execution):
        resolved = _timezone_from_mapping(source)
        if resolved:
            return resolved
    for env_key in ("SCHWAB_MARKET_TIMEZONE", "MARKET_TIMEZONE"):
        env_tz = str(os.environ.get(env_key) or "").strip()
        if env_tz:
            return env_tz
    target_tz, target_market = _resolve_runtime_target_timezone_or_market()
    if target_tz:
        return target_tz
    for candidate in (os.environ.get("SCHWAB_MARKET"), target_market, os.environ.get("MARKET")):
        tz = _market_to_timezone(candidate)
        if tz:
            return tz
    return "America/New_York"


def _current_fuse_trade_date(
    portfolio: Mapping[str, Any] | None = None,
    *,
    execution: Mapping[str, Any] | None = None,
    market_timezone: str | None = None,
) -> str:
    """Return current trading date in the configured market timezone (fail-closed if invalid)."""
    tz_name = str(market_timezone or "").strip() or _resolve_fuse_market_timezone(
        portfolio, execution=execution
    )
    try:
        tz = ZoneInfo(tz_name)
    except Exception:
        # Non-empty sentinel prevents resolve_fuse_readback_inputs from falling back to FUSE_TRADE_DATE.
        return "__INVALID_MARKET_TIMEZONE__"
    return datetime.now(tz).date().isoformat()


def attach_snapshot_fuse_metadata(portfolio: dict[str, Any], snapshot: Any) -> None:
    """Forward FUSE readback and market timezone from ``PortfolioSnapshot.metadata``.

    Decision controls (``fuse_mode``, ``fuse_observe_until``, ``fuse_trade_date``)
    are intentionally excluded because QPK ``resolve_fuse_readback_inputs`` reads
    them strictly from runtime environment / explicit controls.
    """
    snapshot_metadata = getattr(snapshot, "metadata", None)
    if not isinstance(snapshot_metadata, Mapping):
        return
    for key in ("fuse_enabled", "fuse_readback"):
        if key in snapshot_metadata:
            portfolio[key] = snapshot_metadata[key]
    for key in ("market_timezone", "market"):
        if key in snapshot_metadata and key not in portfolio:
            portfolio[key] = snapshot_metadata[key]


def fuse_telemetry_from_admission(admission: NewRiskAdmissionResult) -> dict[str, Any]:
    """Extract redacted FUSE-2 decision fields (including non-blocking observe telemetry)."""
    fuse_decision = getattr(admission, "fuse_decision", None)
    if fuse_decision is None:
        return {}
    return {
        "fuse_readback_effective_mode": fuse_decision.effective_mode,
        "fuse_readback_would_block": bool(fuse_decision.would_block),
        "fuse_readback_reason_codes": list(fuse_decision.reason_codes),
        "fuse_readback_observe_window_expired": bool(fuse_decision.observe_window_expired),
    }


def copy_fuse_telemetry(target: dict[str, Any], source: Mapping[str, Any] | None) -> None:
    """Copy non-blocking FUSE-2 telemetry fields when present."""
    if not isinstance(source, Mapping):
        return
    for key in _FUSE_TELEMETRY_KEYS:
        if key in source:
            target[key] = source[key]


def merge_fuse_telemetry(
    existing: Mapping[str, Any] | None,
    incoming: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """Merge FUSE telemetry across cycle checks without losing blocking evidence."""
    base = dict(existing or {})
    added = dict(incoming or {})
    if not added:
        return base
    if not base:
        return added
    merged_mode = (
        "enforce"
        if "enforce" in (base.get("fuse_readback_effective_mode"), added.get("fuse_readback_effective_mode"))
        else (added.get("fuse_readback_effective_mode") or base.get("fuse_readback_effective_mode"))
    )
    merged_reasons = list(
        dict.fromkeys(
            (
                *(base.get("fuse_readback_reason_codes") or ()),
                *(added.get("fuse_readback_reason_codes") or ()),
            )
        )
    )
    return {
        "fuse_readback_effective_mode": merged_mode,
        "fuse_readback_would_block": bool(
            base.get("fuse_readback_would_block") or added.get("fuse_readback_would_block")
        ),
        "fuse_readback_reason_codes": merged_reasons,
        "fuse_readback_observe_window_expired": bool(
            base.get("fuse_readback_observe_window_expired")
            or added.get("fuse_readback_observe_window_expired")
        ),
    }


def _snapshot_has_fuse_signal(snapshot: InjectedReconciliationSnapshot) -> bool:
    return (
        bool(snapshot.fuse_enabled)
        or snapshot.fuse_readback is not None
        or snapshot.fuse_trade_date is not None
        or snapshot.fuse_observe_until is not None
        or snapshot.fuse_mode != "enforce"
    )


def _resolve_fuse_inputs_for_portfolio(
    portfolio: Mapping[str, Any],
    projection: Mapping[str, Any],
    *,
    execution: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Resolve FUSE-2 inputs with native/account readback precedence and market trade date."""
    metadata = _mapping_or_empty(portfolio.get("metadata"))
    projection_for_fuse = (
        {key: value for key, value in projection.items() if key != "fuse_readback"}
        if ("fuse_readback" in portfolio or "fuse_readback" in metadata)
        else projection
    )
    explicit_fuse_enabled = bool(
        portfolio.get("fuse_enabled") or metadata.get("fuse_enabled") or projection.get("fuse_enabled")
    )
    base = resolve_fuse_readback_inputs(portfolio, projection_for_fuse)
    if not base.get("fuse_enabled") and not explicit_fuse_enabled:
        return base
    resolved = resolve_fuse_readback_inputs(
        portfolio,
        projection_for_fuse,
        current_trade_date=_current_fuse_trade_date(portfolio, execution=execution),
    )
    if explicit_fuse_enabled:
        resolved["fuse_enabled"] = True
    return resolved


def is_fuse_readback_active(
    portfolio: Mapping[str, Any] | None = None,
    *,
    execution: Mapping[str, Any] | None = None,
    snapshot: InjectedReconciliationSnapshot | None = None,
) -> bool:
    """Return True when runtime FUSE controls or any FUSE readback input/signal is active."""
    if snapshot is not None and _snapshot_has_fuse_signal(snapshot):
        return True
    if portfolio is not None:
        projection = _mapping_or_empty(portfolio.get("account_new_risk_snapshot"))
        if _resolve_fuse_inputs_for_portfolio(portfolio, projection, execution=execution).get("fuse_enabled"):
            return True
    return any(str(os.environ.get(key) or "").strip() for key in _FUSE_CONTROL_ENV_KEYS)


def is_effective_new_risk_gate_enabled(
    portfolio: Mapping[str, Any] | None = None,
    *,
    execution: Mapping[str, Any] | None = None,
    snapshot: InjectedReconciliationSnapshot | None = None,
) -> bool:
    """ACCOUNT_NEW_RISK_GATE=0 cannot disable active FUSE-2 readback enforcement."""
    return is_account_new_risk_gate_enabled() or is_fuse_readback_active(
        portfolio, execution=execution, snapshot=snapshot
    )


def _coerce_optional_float(value: object) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(number):
        return None
    return number


def _coerce_positive_float(value: object) -> float | None:
    """Accept only finite strictly positive floats."""
    number = _coerce_optional_float(value)
    return number if number is not None and number > 0.0 else None


def _risk_input(value: object) -> float | str | None:
    """Preserve invalidity without putting non-finite numbers into JSON."""
    if value is None:
        return None
    number = _coerce_optional_float(value)
    return number if number is not None else "INVALID_RISK_INPUT"


def _positive_limit_or_none(value: object) -> float | None:
    """Accept only finite positive limits; never invent a production default."""
    return _coerce_positive_float(value)


def _mapping_or_empty(value: object) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def _first_env_nonempty(*keys: str) -> str:
    for key in keys:
        value = str(os.environ.get(key) or "").strip()
        if value:
            return value
    return ""


def _first_nonempty_str(
    sources: tuple[Mapping[str, Any], ...],
    keys: tuple[str, ...],
    *,
    require_str: bool = True,
) -> str | None:
    for source in sources:
        for key in keys:
            value = source.get(key)
            if require_str:
                if isinstance(value, str) and value.strip():
                    return value.strip()
            elif value is not None and str(value).strip():
                return str(value).strip()
    return None


def _invalid_daily_loss(reason: str) -> MaxDailyLossResolution:
    return MaxDailyLossResolution(status="invalid", reason=reason)


def _prohibited_admission(reason_code: str) -> NewRiskAdmissionResult:
    return NewRiskAdmissionResult(
        disposition=NewRiskDisposition.NEW_RISK_PROHIBITED,
        reason_codes=(reason_code,),
    )


def _resolve_equity_usd(portfolio: Mapping[str, Any], execution: Mapping[str, Any] | None) -> float | None:
    """Map Schwab account equity from broker liquidation value or plan portfolio."""
    for key in ("total_equity", "total_strategy_equity"):
        equity = _coerce_positive_float(portfolio.get(key))
        if equity is not None:
            return equity
    equity = _coerce_positive_float(_mapping_or_empty(portfolio.get("broker_capital")).get("net_assets"))
    if equity is not None:
        return equity
    return _coerce_positive_float(_mapping_or_empty(execution).get("portfolio_total_equity"))


def _is_explicit_open(value: object) -> bool:
    return str(value or "").strip().upper() == "OPEN"


def _build_cycle_new_risk_health_evidence(
    portfolio: Mapping[str, Any],
    *,
    execution: Mapping[str, Any] | None,
    projection: Mapping[str, Any],
    equity_usd: float | None,
) -> CycleNewRiskHealthEvidence:
    """Derive cycle-health evidence from portfolio/execution facts available this cycle.

    Only explicit durable/metadata flags count as durable breaker evidence; the
    fail-closed default (missing equity) must never be mistaken for a durable
    circuit-breaker trip.
    """
    metadata = _mapping_or_empty(portfolio.get("metadata"))
    execution_map = _mapping_or_empty(execution)
    execution_metadata = _mapping_or_empty(execution_map.get("metadata"))

    unknown_pending = any(
        source.get(key)
        for source, key in (
            (portfolio, "unknown_pending_orders"),
            (metadata, "unknown_pending_orders"),
            (portfolio, "pending_reconciliation"),
            (metadata, "pending_reconciliation"),
            (execution_map, "pending_reconciliation"),
            (execution_metadata, "pending_reconciliation"),
        )
    )

    durable_breaker_open = any(
        _is_explicit_open(source.get(key))
        for source, key in (
            (portfolio, "durable_circuit_breaker_state"),
            (metadata, "durable_circuit_breaker_state"),
            (projection, "circuit_breaker_state"),
        )
    )

    digests_configured = bool(projection.get("digests_configured") or metadata.get("digests_configured"))
    digests_verified = any(
        source.get(key)
        for source in (projection, metadata)
        for key in ("digests_verified", "permits_active_lkg")
    )

    cycle_trip_open = bool(projection.get("cycle_trip_open") or metadata.get("cycle_trip_open"))

    return CycleNewRiskHealthEvidence(
        observation_ok=equity_usd is not None and equity_usd > 0.0,
        unknown_pending=unknown_pending,
        digests_configured=digests_configured,
        digests_verified=digests_verified,
        durable_breaker_open=durable_breaker_open,
        cycle_trip_open=cycle_trip_open,
    )


def build_account_new_risk_snapshot(
    portfolio: Mapping[str, Any],
    *,
    execution: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Build an explicit fail-closed projection from evidence available this cycle.

    Resolves equity first, then projects cycle-health axes (observation /
    reconciliation / circuit-breaker) from evidence available this cycle.
    Explicit keys already present on the incoming ``account_new_risk_snapshot``
    always win over the projected axes (tests / HITL overrides). Missing or
    non-positive equity keeps ``observation_ok=False``, which fails closed via
    ``EQUITY_UNKNOWN_FAIL_CLOSED`` in the gate regardless of the projected axes.
    """
    projection = dict(portfolio.get("account_new_risk_snapshot") or {})
    if "equity_usd" in projection:
        equity_usd = _coerce_optional_float(projection.get("equity_usd"))
    else:
        equity_usd = _resolve_equity_usd(portfolio, execution)

    evidence = _build_cycle_new_risk_health_evidence(
        portfolio,
        execution=execution,
        projection=projection,
        equity_usd=equity_usd,
    )
    projection = apply_cycle_new_risk_health_axes(projection, evidence)
    projection["equity_usd"] = equity_usd
    for key in ("peak_equity_usd", "drawdown_from_peak", "realized_vol"):
        if key in projection:
            projection[key] = _risk_input(projection[key])
        elif key in portfolio:
            projection[key] = _risk_input(portfolio[key])
    return projection


def _resolve_strategy_profile(sources: tuple[Mapping[str, Any], ...]) -> str:
    return (
        _first_nonempty_str(sources, ("strategy_profile",), require_str=True)
        or _first_env_nonempty("STRATEGY_PROFILE")
        or _DEFAULT_STRATEGY_PROFILE
    )


def _resolve_production_drift_status(portfolio: Mapping[str, Any], projection: Mapping[str, Any]) -> str | None:
    """Prefer explicit inject; else read-only PerformanceStore (Policy A). Fail-soft."""
    sources = (projection, portfolio, _mapping_or_empty(portfolio.get("metadata")))
    for source in sources:
        raw = source.get("production_drift_status")
        if raw is not None and raw != "":
            return str(raw).strip()
    profile = _resolve_strategy_profile(sources)
    domain = (
        _first_nonempty_str(sources, ("strategy_domain", "domain"), require_str=True)
        or _first_env_nonempty("STRATEGY_DOMAIN")
        or _DEFAULT_DOMAIN
    )
    return resolve_production_drift_status_from_store(
        strategy_profile=profile,
        domain=domain,
    )


def _resolve_explicit_daily_loss_usd(
    projection: Mapping[str, Any],
    portfolio: Mapping[str, Any],
    execution: Mapping[str, Any] | None,
) -> float | None:
    """Pass through an explicit daily_loss_usd fact only; never invent one."""
    for source in (projection, portfolio, _mapping_or_empty(execution)):
        if "daily_loss_usd" in source:
            return _coerce_optional_float(source.get("daily_loss_usd"))
    return None


def _runtime_risk_limits_policy() -> dict[str, Any] | None:
    raw_target = os.environ.get("RUNTIME_TARGET_JSON")
    if raw_target is None or not str(raw_target).strip():
        return None
    try:
        payload = json.loads(raw_target)
    except (TypeError, ValueError):
        return None
    if not isinstance(payload, dict):
        return None
    policy = payload.get("runtime_risk_limits")
    return policy if isinstance(policy, dict) else None


def resolve_max_daily_loss_usd_from_equity_schedule(
    equity_usd: float | None,
    schedule: object,
) -> float | None:
    """Map account equity to an absolute daily-loss limit via a pct schedule.

    Schedule entries are ordered by ascending ``equity_lte_usd`` (optional on the
    final catch-all). Small-equity tiers may use a larger pct; large-equity tiers
    a smaller pct. No approved production default lives in code — omit when the
    schedule is absent/invalid or equity is missing/non-positive.
    """
    equity = _coerce_positive_float(equity_usd)
    if equity is None or not isinstance(schedule, list) or not schedule:
        return None

    tiers: list[tuple[float, float]] = []
    catch_all_pct: float | None = None
    for raw in schedule:
        if not isinstance(raw, Mapping):
            return None
        pct = _coerce_optional_float(raw.get("max_daily_loss_pct"))
        if pct is None or pct <= 0.0 or pct > 1.0:
            return None
        if "equity_lte_usd" not in raw or raw.get("equity_lte_usd") is None:
            if catch_all_pct is not None:
                return None
            catch_all_pct = pct
            continue
        ceiling = _coerce_positive_float(raw.get("equity_lte_usd"))
        if ceiling is None:
            return None
        tiers.append((ceiling, pct))

    tiers.sort(key=lambda item: item[0])
    # Reject overlapping / non-increasing ceilings after sort duplicates.
    last_ceiling = 0.0
    for ceiling, _pct in tiers:
        if ceiling <= last_ceiling:
            return None
        last_ceiling = ceiling

    chosen_pct = next((pct for ceiling, pct in tiers if equity <= ceiling), catch_all_pct)
    return equity * chosen_pct if chosen_pct is not None else None


def _classify_equity_formula(
    equity_usd: float | None,
    formula: object,
) -> MaxDailyLossResolution:
    """Classify an explicit equity formula: valid limit, or invalid (never absent)."""
    if not isinstance(formula, Mapping):
        return _invalid_daily_loss("formula_not_mapping")
    equity = _coerce_positive_float(equity_usd)
    if equity is None:
        return _invalid_daily_loss("formula_equity_unavailable")
    pct_max = _coerce_optional_float(formula.get("pct_max"))
    pct_min = _coerce_optional_float(formula.get("pct_min"))
    if "equity_scale_usd" not in formula and "E0_usd" not in formula:
        return _invalid_daily_loss("formula_scale_missing")
    scale = _coerce_optional_float(
        formula.get("equity_scale_usd") if "equity_scale_usd" in formula else formula.get("E0_usd")
    )
    if pct_max is None or pct_min is None or scale is None:
        return _invalid_daily_loss("formula_params_invalid")
    if not (0.0 < pct_min <= pct_max <= 1.0):
        return _invalid_daily_loss("formula_bounds_invalid")
    if scale <= 0.0:
        return _invalid_daily_loss("formula_scale_non_positive")
    pct = pct_min + (pct_max - pct_min) * (scale / (scale + equity))
    return MaxDailyLossResolution(status="valid", limit_usd=equity * pct, reason="formula")


def resolve_max_daily_loss_usd_from_equity_formula(
    equity_usd: float | None,
    formula: object,
) -> float | None:
    """Smooth capital-dependent daily-loss budget.

    ``p(E) = pct_min + (pct_max - pct_min) * equity_scale / (equity_scale + E)``
    ``limit = p(E) * E``

    As equity shrinks, allowed daily-loss fraction approaches ``pct_max``; as equity
    grows it approaches ``pct_min``. ``equity_scale_usd`` is the transition scale
    (near E≈scale, fraction is about midway). No production defaults in code.
    Returns the limit only when valid; use ``_classify_equity_formula`` to distinguish
    illegal explicit config from a true absent axis.
    """
    classified = _classify_equity_formula(equity_usd, formula)
    return classified.limit_usd if classified.status == "valid" else None


def _classify_equity_schedule(
    equity_usd: float | None,
    schedule: object,
) -> MaxDailyLossResolution:
    """Classify an explicit equity schedule: valid limit, or invalid (never absent)."""
    equity = _coerce_positive_float(equity_usd)
    if equity is None:
        return _invalid_daily_loss("schedule_equity_unavailable")
    scheduled = resolve_max_daily_loss_usd_from_equity_schedule(equity, schedule)
    if scheduled is None:
        return _invalid_daily_loss("schedule_invalid")
    return MaxDailyLossResolution(status="valid", limit_usd=scheduled, reason="schedule")


def _equity_for_daily_loss_schedule(
    portfolio: Mapping[str, Any] | None,
) -> float | None:
    """Prefer session baseline equity when the fact producer attached it."""
    if portfolio is None:
        return None
    projection = _mapping_or_empty(portfolio.get("account_new_risk_snapshot"))
    for key in ("daily_loss_baseline_equity_usd", "equity_usd"):
        equity = _coerce_positive_float(projection.get(key))
        if equity is not None:
            return equity
    return _resolve_equity_usd(portfolio, None)


def _resolution_from_explicit_absolute(value: object) -> MaxDailyLossResolution:
    limit = _positive_limit_or_none(value)
    if limit is None:
        return _invalid_daily_loss("absolute_limit_invalid")
    return MaxDailyLossResolution(status="valid", limit_usd=limit, reason="absolute")


def resolve_max_daily_loss_resolution(
    portfolio: Mapping[str, Any] | None = None,
) -> MaxDailyLossResolution:
    """Resolve max daily-loss limit with absent/valid/invalid semantics.

    Priority:
    1. explicit absolute ``max_daily_loss_usd`` on snapshot/portfolio
    2. RUNTIME_TARGET absolute ``runtime_risk_limits.max_daily_loss_usd``
    3. RUNTIME_TARGET ``runtime_risk_limits.max_daily_loss_equity_formula`` (smooth)
    4. RUNTIME_TARGET ``runtime_risk_limits.max_daily_loss_equity_schedule`` (tiers)
    5. SCHWAB_MAX_DAILY_LOSS_USD / MAX_DAILY_LOSS_USD env absolutes

    Explicit keys that cannot resolve are ``invalid`` (fail closed) — never silent
    fallthrough to a looser source. No approved production default in code.
    """
    if portfolio is not None:
        projection = _mapping_or_empty(portfolio.get("account_new_risk_snapshot"))
        for source in (projection, portfolio):
            if "max_daily_loss_usd" in source:
                return _resolution_from_explicit_absolute(source.get("max_daily_loss_usd"))

    policy = _runtime_risk_limits_policy()
    if policy is not None:
        if "max_daily_loss_usd" in policy:
            return _resolution_from_explicit_absolute(policy.get("max_daily_loss_usd"))
        equity = _equity_for_daily_loss_schedule(portfolio)
        if "max_daily_loss_equity_formula" in policy:
            return _classify_equity_formula(equity, policy.get("max_daily_loss_equity_formula"))
        if "max_daily_loss_equity_schedule" in policy:
            return _classify_equity_schedule(equity, policy.get("max_daily_loss_equity_schedule"))

    env_raw = _first_env_nonempty(*_MAX_DAILY_LOSS_ENV_KEYS)
    if env_raw:
        return _resolution_from_explicit_absolute(env_raw)
    return MaxDailyLossResolution(status="absent")


def resolve_max_daily_loss_usd(
    portfolio: Mapping[str, Any] | None = None,
) -> float | None:
    """Resolve max_daily_loss_usd; omit the axis when unset or illegal.

    Prefer ``resolve_max_daily_loss_resolution`` when absent/invalid must differ.
    """
    resolution = resolve_max_daily_loss_resolution(portfolio)
    return resolution.limit_usd if resolution.status == "valid" else None


def _admission_for_daily_loss_resolution(
    portfolio: Mapping[str, Any],
    *,
    execution: Mapping[str, Any] | None = None,
) -> NewRiskAdmissionResult:
    """Build snapshot + limits; illegal explicit daily-loss config fails closed."""
    snapshot = build_snapshot_from_portfolio(portfolio, execution=execution)
    resolution = resolve_max_daily_loss_resolution(portfolio)
    if resolution.status == "invalid":
        return _prohibited_admission("DAILY_LOSS_UNKNOWN_FAIL_CLOSED")
    limits = runtime_risk_limits_for_daily_loss_axis(resolution.limit_usd)
    return evaluate_new_risk_admission(snapshot, limits)


def runtime_risk_limits_for_daily_loss_axis(
    max_daily_loss_usd: float | None,
) -> RuntimeRiskLimits | None:
    """Build admission-only limits carrying ``max_daily_loss_usd``, or omit.

    SPY/1.0 caps are a minimal legal RuntimeRiskLimits carrier for the gate only —
    not a production RRL binding and not an exposure raise.
    """
    if max_daily_loss_usd is None:
        return None
    symbol = _DAILY_LOSS_LIMIT_CARRIER_SYMBOL
    return RuntimeRiskLimits(
        allowed_symbols=(symbol,),
        product_leverage_factors={symbol: 1},
        nominal_caps={symbol: 1.0},
        total_nominal_exposure_cap=1.0,
        total_effective_exposure_cap=1.0,
        max_positions=1,
        max_daily_loss_usd=max_daily_loss_usd,
    )


def build_snapshot_from_portfolio(
    portfolio: Mapping[str, Any],
    *,
    execution: Mapping[str, Any] | None = None,
) -> InjectedReconciliationSnapshot:
    """Project an injected reconciliation snapshot from an existing portfolio read."""
    projection = build_account_new_risk_snapshot(portfolio, execution=execution)
    fuse_inputs = _resolve_fuse_inputs_for_portfolio(portfolio, projection, execution=execution)
    equity_usd = _coerce_optional_float(projection.get("equity_usd"))
    if equity_usd is None:
        equity_usd = _resolve_equity_usd(portfolio, execution)
    peak_equity_usd = _risk_input(projection.get("peak_equity_usd"))
    explicit_dd = _risk_input(projection.get("drawdown_from_peak"))
    return InjectedReconciliationSnapshot(
        observation_status=str(projection.get("observation_status") or "UNAVAILABLE"),
        reconciliation_status=str(projection.get("reconciliation_status") or "UNVERIFIED"),
        circuit_breaker_state=str(projection.get("circuit_breaker_state") or "OPEN"),
        equity_usd=equity_usd,
        peak_equity_usd=peak_equity_usd,
        drawdown_from_peak=explicit_dd,
        realized_vol=_risk_input(projection.get("realized_vol")),
        production_drift_status=_resolve_production_drift_status(portfolio, projection),
        daily_loss_usd=_resolve_explicit_daily_loss_usd(projection, portfolio, execution),
        fuse_enabled=bool(fuse_inputs["fuse_enabled"]),
        fuse_readback=fuse_inputs["fuse_readback"],
        fuse_trade_date=fuse_inputs["fuse_trade_date"],
        fuse_mode=fuse_inputs["fuse_mode"],
        fuse_observe_until=fuse_inputs["fuse_observe_until"],
        legacy_new_risk_switch_enabled=is_account_new_risk_gate_enabled(),
    )


def evaluate_portfolio_new_risk_admission(
    portfolio: Mapping[str, Any],
    *,
    execution: Mapping[str, Any] | None = None,
) -> NewRiskAdmissionResult:
    try:
        return _admission_for_daily_loss_resolution(portfolio, execution=execution)
    except AccountNewRiskGateError:
        return _prohibited_admission("SNAPSHOT_VALIDATION_FAIL_CLOSED")


def new_risk_buy_prohibited(result: NewRiskAdmissionResult) -> bool:
    return result.disposition == NewRiskDisposition.NEW_RISK_PROHIBITED


def apply_combined_scale_to_allocation_targets(
    allocation: Mapping[str, Any] | None,
    combined_scale: float | None,
) -> dict[str, Any]:
    """Shrink allocation targets by admission combined_scale; omit when scale missing."""
    from quant_platform_kit.risk.capital_risk_envelope import apply_combined_scale_to_targets

    allocation_out = dict(allocation or {})
    allocation_out["targets"] = apply_combined_scale_to_targets(
        allocation_out.get("targets"),
        combined_scale,
    )
    return allocation_out


_ATTENTION_PLATFORM = "schwab"
_OPERATIONAL_UNCERTAIN_REASONS = frozenset(
    {
        "EQUITY_UNKNOWN_FAIL_CLOSED",
        "SNAPSHOT_VALIDATION_FAIL_CLOSED",
        "RECONCILIATION_NOT_VERIFIED",
        "CIRCUIT_BREAKER_OPEN",
        "UNKNOWN_PENDING_ORDERS",
        "FUSE_READBACK_MISSING_FAIL_CLOSED",
        "FUSE_READBACK_STALE_FAIL_CLOSED",
        "FUSE_READBACK_INVALID_FAIL_CLOSED",
        "FUSE_READBACK_MODE_INVALID_FAIL_CLOSED",
        "FUSE_OBSERVE_WINDOW_INVALID_FAIL_CLOSED",
    }
)
_attention_sent_keys: set[str] = set()


def _resolve_attention_strategy_profile(portfolio: Mapping[str, Any]) -> str:
    projection = _mapping_or_empty(portfolio.get("account_new_risk_snapshot"))
    return _resolve_strategy_profile((projection, portfolio, _mapping_or_empty(portfolio.get("metadata"))))


def _resolve_attention_account_alias(
    portfolio: Mapping[str, Any],
    execution: Mapping[str, Any] | None,
    plan: Mapping[str, Any] | None = None,
) -> str:
    sources = (
        portfolio,
        _mapping_or_empty(portfolio.get("metadata")),
        _mapping_or_empty(execution),
        _mapping_or_empty(plan),
    )
    text = (
        _first_nonempty_str(
            sources,
            ("account_alias", "account_hash", "account_id", "account"),
            require_str=False,
        )
        or _first_env_nonempty("SCHWAB_ACCOUNT_HASH", "ACCOUNT_ALIAS", "RUNTIME_CONTROL_ACCOUNT_KEY")
    )
    if not text:
        return "unknown"
    return text[-8:] if len(text) > 8 else text


def _resolve_attention_production_drift_status(
    *,
    portfolio: Mapping[str, Any],
    snapshot: InjectedReconciliationSnapshot | None,
) -> str | None:
    if snapshot is not None:
        status = getattr(snapshot, "production_drift_status", None)
        if status is not None and str(status).strip():
            return str(status).strip()
    projection = _mapping_or_empty(portfolio.get("account_new_risk_snapshot"))
    return _resolve_production_drift_status(portfolio, projection)


def maybe_publish_attention_for_admission(
    admission: NewRiskAdmissionResult,
    *,
    portfolio: Mapping[str, Any],
    execution: Mapping[str, Any] | None = None,
    plan: Mapping[str, Any] | None = None,
    snapshot: InjectedReconciliationSnapshot | None = None,
    occurred_at: Any | None = None,
    run_url: str | None = None,
    dry_run_only: bool = False,
    telegram_sender: Any | None = None,
    log_message: Any = print,
) -> Mapping[str, int]:
    """Publish ACTION/HALT attention when NEW_RISK / ops axes require a page.

    Dedupes on transition keys within the process. Never grants live, raises RRL,
    or invents daily-loss facts.
    """

    try:
        from quant_platform_kit.risk.attention import (
            AttentionAxes,
            evaluate_attention,
            resolve_mandate_dd_budget,
        )
        from charles_schwab_platform.notifications.attention import publish_attention_telegram_transition
    except ImportError:
        try:
            log_message("attention_telegram_skipped reason=attention_api_unavailable")
        except TypeError:
            log_message("attention_telegram_skipped reason=attention_api_unavailable", flush=True)
        return {"sent": 0, "skipped": 1, "failed": 0}

    reasons = tuple(admission.reason_codes or ())
    prohibited = new_risk_buy_prohibited(admission)
    operational_uncertain = any(code in _OPERATIONAL_UNCERTAIN_REASONS for code in reasons)
    profile = _resolve_attention_strategy_profile(portfolio)
    drawdown = None if snapshot is None else snapshot.drawdown_from_peak
    decision = evaluate_attention(
        AttentionAxes(
            new_risk_prohibited=True if prohibited else None,
            production_drift_status=_resolve_attention_production_drift_status(
                portfolio=portfolio,
                snapshot=snapshot,
            ),
            operational_uncertain=True if operational_uncertain else None,
            drawdown_from_peak=drawdown,
            mandate_dd_budget=resolve_mandate_dd_budget(profile),
        )
    )
    notification_kwargs = {}
    from charles_schwab_platform.notifications.unified import enabled
    if enabled():
        from charles_schwab_platform.notifications.approved_gates import daily_gate_reasons
        approved = daily_gate_reasons(admission, snapshot, resolve_max_daily_loss_resolution(portfolio),
            (_runtime_risk_limits_policy() or {}).get("max_daily_loss_equity_formula"))
        if (approved and isinstance(execution, dict) and decision.level.value == "action"
                and set(decision.reason_codes) <= {"new_risk_prohibited"}):
            previous = execution.get("notification_approved_gates") or []
            execution["notification_approved_gates"] = previous if approved[0] in previous else [*previous, *approved]
            notification_kwargs["approved_gate_reasons"] = approved
    if dry_run_only and decision.level.value != "halt":
        return {"sent": 0, "skipped": 1, "failed": 0}
    effective_occurred_at = occurred_at
    effective_run_url = run_url
    if execution is not None:
        if effective_occurred_at is None:
            effective_occurred_at = execution.get("started_at") or execution.get("occurred_at")
        if effective_run_url is None:
            effective_run_url = execution.get("run_url") or execution.get("console_run_url")
    return publish_attention_telegram_transition(
        **notification_kwargs,
        decision=decision,
        platform=_ATTENTION_PLATFORM,
        account_alias=_resolve_attention_account_alias(portfolio, execution, plan),
        strategy_profile=profile,
        guard_reason_codes=reasons,
        daily_loss_context=_mapping_or_empty(portfolio.get("account_new_risk_snapshot")),
        occurred_at=effective_occurred_at,
        run_url=effective_run_url,
        previous_level=None,
        already_sent_keys=list(_attention_sent_keys),
        record_sent_key=_attention_sent_keys.add,
        telegram_sender=telegram_sender,
        log_message=log_message,
    )


def reset_attention_sent_keys_for_tests() -> None:
    _attention_sent_keys.clear()


def get_cycle_snapshot() -> InjectedReconciliationSnapshot | None:
    return _cycle_snapshot


def _portfolio_has_explicit_fuse_readback(portfolio: Mapping[str, Any] | None) -> bool:
    if not isinstance(portfolio, Mapping):
        return False
    if "fuse_readback" in portfolio:
        return True
    for nested_key in ("metadata", "account_new_risk_snapshot"):
        nested = portfolio.get(nested_key)
        if isinstance(nested, Mapping) and "fuse_readback" in nested:
            return True
    return False


def set_cycle_snapshot(
    snapshot: InjectedReconciliationSnapshot | None,
    *,
    portfolio: Mapping[str, Any] | None = None,
    execution: Mapping[str, Any] | None = None,
    market_timezone: str | None = None,
    controls_from_env: bool | None = None,
    has_explicit_fuse_readback: bool | None = None,
) -> None:
    global _cycle_snapshot, _cycle_market_timezone, _cycle_snapshot_controls_from_env, _cycle_has_explicit_fuse_readback
    _cycle_snapshot = snapshot
    if snapshot is None:
        _cycle_market_timezone = None
        _cycle_snapshot_controls_from_env = False
        _cycle_has_explicit_fuse_readback = False
        return
    _cycle_snapshot_controls_from_env = (
        bool(controls_from_env)
        if controls_from_env is not None
        else (portfolio is not None or execution is not None)
    )
    if has_explicit_fuse_readback is not None:
        _cycle_has_explicit_fuse_readback = bool(has_explicit_fuse_readback)
    elif portfolio is not None:
        _cycle_has_explicit_fuse_readback = _portfolio_has_explicit_fuse_readback(portfolio)
    else:
        _cycle_has_explicit_fuse_readback = snapshot.fuse_readback is not None
    if market_timezone is not None:
        _cycle_market_timezone = market_timezone
    elif portfolio is not None or execution is not None:
        _cycle_market_timezone = _resolve_fuse_market_timezone(portfolio, execution=execution)
    else:
        _cycle_market_timezone = None


@contextmanager
def account_new_risk_gate_cycle(portfolio: Mapping[str, Any], *, execution: Mapping[str, Any] | None = None):
    """Bind one portfolio projection for the current execution cycle."""
    previous = _cycle_snapshot
    previous_tz = _cycle_market_timezone
    previous_controls_from_env = _cycle_snapshot_controls_from_env
    previous_explicit = _cycle_has_explicit_fuse_readback
    set_cycle_snapshot(
        build_snapshot_from_portfolio(portfolio, execution=execution),
        portfolio=portfolio,
        execution=execution,
        controls_from_env=True,
        has_explicit_fuse_readback=_portfolio_has_explicit_fuse_readback(portfolio),
    )
    try:
        yield
    finally:
        set_cycle_snapshot(
            previous,
            market_timezone=previous_tz,
            controls_from_env=previous_controls_from_env,
            has_explicit_fuse_readback=previous_explicit,
        )


def evaluate_cycle_new_risk_admission() -> NewRiskAdmissionResult:
    if _cycle_snapshot is None:
        return _prohibited_admission("EQUITY_UNKNOWN_FAIL_CLOSED")
    snapshot = _cycle_snapshot
    runtime_inputs = resolve_fuse_readback_inputs(
        {}, {}, current_trade_date=_current_fuse_trade_date(market_timezone=_cycle_market_timezone)
    )
    env_fuse_active = any(str(os.environ.get(key) or "").strip() for key in _FUSE_CONTROL_ENV_KEYS)
    env_state_source_active = any(
        str(os.environ.get(key) or "").strip() for key in _FUSE_STATE_SOURCE_ENV_KEYS
    )
    legacy_enabled = snapshot.legacy_new_risk_switch_enabled if is_account_new_risk_gate_enabled() else False
    if env_fuse_active or _snapshot_has_fuse_signal(snapshot):
        if _cycle_snapshot_controls_from_env:
            fuse_mode = runtime_inputs["fuse_mode"]
            fuse_observe_until = runtime_inputs["fuse_observe_until"]
        else:
            env_mode = str(os.environ.get("FUSE_READBACK_MODE") or "").strip()
            env_observe_until = str(os.environ.get("FUSE_OBSERVE_UNTIL") or "").strip()
            fuse_mode = runtime_inputs["fuse_mode"] if env_mode else snapshot.fuse_mode
            fuse_observe_until = (
                runtime_inputs["fuse_observe_until"] if env_observe_until else snapshot.fuse_observe_until
            )
        fuse_readback = (
            runtime_inputs["fuse_readback"]
            if (env_state_source_active and not _cycle_has_explicit_fuse_readback)
            else snapshot.fuse_readback
        )
        snapshot = replace(
            snapshot,
            fuse_enabled=True,
            fuse_readback=fuse_readback,
            fuse_trade_date=runtime_inputs["fuse_trade_date"],
            fuse_mode=fuse_mode,
            fuse_observe_until=fuse_observe_until,
            legacy_new_risk_switch_enabled=legacy_enabled,
        )
    elif legacy_enabled != snapshot.legacy_new_risk_switch_enabled:
        snapshot = replace(snapshot, legacy_new_risk_switch_enabled=legacy_enabled)
    try:
        # Reuse cycle equity so explicit formula/schedule stay valid; missing equity
        # with an explicit config remains invalid → fail closed.
        portfolio_for_limit = {
            "account_new_risk_snapshot": {
                "equity_usd": snapshot.equity_usd,
            }
        }
        resolution = resolve_max_daily_loss_resolution(portfolio_for_limit)
        if resolution.status == "invalid":
            return _prohibited_admission("DAILY_LOSS_UNKNOWN_FAIL_CLOSED")
        limits = runtime_risk_limits_for_daily_loss_axis(resolution.limit_usd)
        return evaluate_new_risk_admission(snapshot, limits)
    except AccountNewRiskGateError:
        return _prohibited_admission("SNAPSHOT_VALIDATION_FAIL_CLOSED")
