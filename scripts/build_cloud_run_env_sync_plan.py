from __future__ import annotations

import argparse
import json
import os
import sys
from collections.abc import Mapping
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
QPK_SRC = ROOT.parent / "QuantPlatformKit" / "src"
UES_SRC = ROOT.parent / "UsEquityStrategies" / "src"
HES_SRC = ROOT.parent / "HkEquityStrategies" / "src"

if (QPK_SRC / "quant_platform_kit" / "common" / "cloud_run_env_sync.py").exists():
    sys.path.insert(0, str(QPK_SRC))

from quant_platform_kit.common.cloud_run_env_sync import (  # noqa: E402
    PLATFORM_CONFIG_ENV,
    TARGETS_JSON_ENV,
    coerce_env_value,
    coerce_mapping,
    derive_strategy_env_defaults,
    first_non_empty,
    has_catalog_marker,
    load_platform_config,
    load_target_entries,
    resolve_runtime_target,
    runtime_target_enabled,
    target_env_value,
    target_field,
)

# Keep the historical private helper available to existing callers.
_has_catalog_marker = has_catalog_marker


def _should_add_local_src(candidate: Path) -> bool:
    if candidate == QPK_SRC:
        return (candidate / "quant_platform_kit" / "common" / "runtime_target.py").exists()
    if candidate == UES_SRC:
        return _has_catalog_marker(
            candidate,
            "us_equity_strategies",
            "russell_top50_leader_rotation",
        )
    if candidate == HES_SRC:
        return _has_catalog_marker(
            candidate,
            "hk_equity_strategies",
            "hk_global_etf_tactical_rotation",
        )
    return True


for candidate in (ROOT, ROOT / "src", QPK_SRC, UES_SRC, HES_SRC):
    if not _should_add_local_src(candidate):
        continue
    candidate_str = str(candidate)
    if candidate_str not in sys.path:
        sys.path.insert(0, candidate_str)

from charles_schwab_platform.strategy_registry import (  # noqa: E402
    SCHWAB_PLATFORM,
    get_platform_profile_status_matrix,
    resolve_strategy_definition,
)
from us_equity_strategies.runtime_adapters import describe_platform_runtime_requirements  # noqa: E402


SHARED_TARGET_FALLBACK_ENV = frozenset(
    {
        "GLOBAL_TELEGRAM_CHAT_ID",
        "NOTIFY_LANG",
        "EXECUTION_REPORT_GCS_URI",
        "LIFECYCLE_PERFORMANCE_BUCKET",
    }
)
REQUIRED_ENV = (
    "GLOBAL_TELEGRAM_CHAT_ID",
    "NOTIFY_LANG",
)
PLATFORM_GENERIC_ENV = (
    "QSL_ROUTINE_NOTIFICATION_MODE",
    "SCHWAB_DRY_RUN_ONLY",
    "SCHWAB_FEATURE_SNAPSHOT_PATH",
    "SCHWAB_FEATURE_SNAPSHOT_MANIFEST_PATH",
    "SCHWAB_FEATURE_SNAPSHOT_FALLBACK_MODE",
    "SCHWAB_FEATURE_SNAPSHOT_FALLBACK_CACHE_DIR",
    "SCHWAB_FEATURE_SNAPSHOT_MAX_STALE_DAYS",
    "SCHWAB_STRATEGY_CONFIG_PATH",
    "SCHWAB_STRATEGY_PLUGIN_MOUNTS_JSON",
    "SCHWAB_MIN_RESERVED_CASH_USD",
    "SCHWAB_RESERVED_CASH_RATIO",
    "SCHWAB_CASH_ONLY_EXECUTION",
    "SCHWAB_SAFE_HAVEN_CASH_SUBSTITUTE_THRESHOLD_USD",
    "SCHWAB_MARKET_SIGNAL_HANDOFF_INDEX_URI",
    "SCHWAB_MARKET_SIGNAL_HANDOFF_MANIFEST_URI",
    "SCHWAB_MARKET_SIGNAL_CONSUMPTION_AUDIT_URI",
    "SCHWAB_MARKET_SIGNAL_CACHE_DIR",
    "SCHWAB_MARKET_SIGNAL_REQUIRED",
    "SCHWAB_MARKET_SIGNAL_FALLBACK_MODE",
    "SCHWAB_MARKET_SIGNAL_MAX_STALE_DAYS",
    "INCOME_THRESHOLD_USD",
    "QQQI_INCOME_RATIO",
    "INCOME_LAYER_ENABLED",
    "INCOME_LAYER_START_USD",
    "INCOME_LAYER_MAX_RATIO",
    "CASH_ONLY_EXECUTION",
    "RUNTIME_TARGET_ENABLED",
    "DUAL_DRIVE_UNLEVERED_SYMBOL",
    "EXECUTION_REPORT_GCS_URI",
    "GOOGLE_CLOUD_PROJECT",
    "LIFECYCLE_PERFORMANCE_BUCKET",
)
SCHEDULER_TIME_DEFAULTS = {
    "main_time": "45 15",
    "probe_time": "35 9,15",
    "precheck_time": "45 9",
}
SCHEDULER_TIME_ENV = {
    "main_time": "CLOUD_SCHEDULER_MAIN_TIME",
    "probe_time": "CLOUD_SCHEDULER_PROBE_TIME",
    "precheck_time": "CLOUD_SCHEDULER_PRECHECK_TIME",
}


# Strategy-derived vars: auto-populated from platform-config.json defaults.
_derive_strategy_env_defaults = derive_strategy_env_defaults


# All vars that can appear as env values (union of platform-generic + strategy-derived).
OPTIONAL_TARGET_ENV = PLATFORM_GENERIC_ENV + (
    "INCOME_LAYER_ENABLED",
    "INCOME_LAYER_START_USD",
    "INCOME_LAYER_MAX_RATIO",
    "INCOME_THRESHOLD_USD",
    "QQQI_INCOME_RATIO",
    "SPYI_INCOME_RATIO",
    "OPTION_OVERLAY_ENABLED",
    "OPTION_GROWTH_OVERLAY_ENABLED",
    "OPTION_INCOME_OVERLAY_ENABLED",
    "OPTION_INCOME_OVERLAY_RECIPE",
    "OPTION_INCOME_OVERLAY_START_USD",
    "OPTION_INCOME_OVERLAY_NAV_RISK_RATIO",
    "OPTION_GROWTH_OVERLAY_RECIPE",
    "OPTION_GROWTH_OVERLAY_START_USD",
    "OPTION_GROWTH_OVERLAY_NAV_BUDGET_RATIO",
    "DCA_MODE",
    "DCA_BASE_INVESTMENT_USD",
    "IBIT_ZSCORE_EXIT_ENABLED",
    "IBIT_ZSCORE_EXIT_MODE",
    "IBIT_ZSCORE_EXIT_PARKING_SYMBOL",
    "IBIT_ZSCORE_EXIT_RISK_REDUCED_EXPOSURE",
    "IBIT_ZSCORE_EXIT_RISK_OFF_EXPOSURE",
    "IBIT_ZSCORE_EXIT_ALLOW_OUTSIDE_EXECUTION_WINDOW",
)


def _load_platform_config(env: Mapping[str, str]) -> dict:
    """Load platform-config.json from env, the bundle, or QuantRuntimeSettings."""
    return load_platform_config(
        env,
        bundled_path=ROOT / "platform-config.json",
        gh_repo="QuantStrategyLab/QuantRuntimeSettings",
    )


def build_sync_plan(env: Mapping[str, str] = os.environ) -> dict[str, object]:
    platform_config = _load_platform_config(env)
    target_entries, defaults, per_service_mode = _load_target_entries(env)
    status_rows = {
        str(row["canonical_profile"]): {
            **row,
            **describe_platform_runtime_requirements(
                str(row["canonical_profile"]),
                platform_id=SCHWAB_PLATFORM,
            ),
        }
        for row in get_platform_profile_status_matrix()
    }
    planned_targets = [
        _build_target_plan(
            target=target,
            defaults=defaults,
            env=env,
            status_rows=status_rows,
            per_service_mode=per_service_mode,
            platform_config=platform_config,
        )
        for target in target_entries
    ]
    if not planned_targets:
        raise ValueError(
            f"{TARGETS_JSON_ENV}, CLOUD_RUN_SERVICES, or CLOUD_RUN_SERVICE is required"
        )
    return {
        "mode": "per_service" if per_service_mode else "legacy",
        "targets": planned_targets,
    }


_load_target_entries = load_target_entries


def _build_target_plan(
    *,
    target: Mapping[str, object],
    defaults: Mapping[str, object],
    env: Mapping[str, str],
    status_rows: Mapping[str, Mapping[str, object]],
    per_service_mode: bool,
    platform_config: dict,
) -> dict[str, object]:
    target_service = _first_non_empty(
        _entry_field(target, "service"),
        _entry_field(target, "service_name"),
        _entry_field(target, "cloud_run_service"),
    )
    target_declares_service = any(
        key in source
        for source in (target, _coerce_mapping(target.get("env") or {}))
        for key in ("service", "service_name", "cloud_run_service")
    )
    service_name = target_service or (
        None
        if target_declares_service
        else _first_non_empty(
            target_field(defaults, "service", "service_name", "cloud_run_service"),
        )
    )
    runtime_target = _resolve_runtime_target(target, defaults, env, per_service_mode)
    if not service_name:
        service_name = str(runtime_target.get("service_name") or "").strip()
    if not service_name:
        raise ValueError("Each Cloud Run sync target requires service/service_name")

    runtime_target_service = str(runtime_target.get("service_name") or "").strip()
    if runtime_target_service and runtime_target_service != service_name:
        raise ValueError(
            f"Target {service_name} runtime_target.service_name={runtime_target_service!r} does not match"
        )
    runtime_target["service_name"] = service_name

    raw_profile = str(runtime_target.get("strategy_profile") or "").strip()
    if not raw_profile:
        raise ValueError(f"Target {service_name} runtime_target.strategy_profile is required")
    definition = resolve_strategy_definition(raw_profile, platform_id=SCHWAB_PLATFORM)
    canonical_profile = definition.profile
    runtime_target["strategy_profile"] = canonical_profile

    status = status_rows.get(canonical_profile)
    if status is None:
        supported = ", ".join(sorted(status_rows))
        raise ValueError(
            f"Unsupported STRATEGY_PROFILE={raw_profile!r} for {service_name}; supported: {supported}"
        )
    if not status.get("eligible") or not status.get("enabled"):
        raise ValueError(
            f"STRATEGY_PROFILE={raw_profile!r} is not eligible/enabled for {service_name}: {status}"
        )

    # Resolve strategy defaults from platform-config.json
    strategies_cfg = platform_config.get("strategies", {}) if platform_config else {}
    strategy_config = strategies_cfg.get(canonical_profile, {})
    strategy_defaults = _derive_strategy_env_defaults(strategy_config)

    # Overrides from RUNTIME_TARGET_JSON take precedence over strategy defaults
    overrides = runtime_target.get("overrides") if isinstance(runtime_target, Mapping) else None
    if isinstance(overrides, Mapping):
        for key, value in overrides.items():
            strategy_defaults[str(key).upper()] = _coerce_env_value(value) or ""

    env_values: dict[str, str] = {}
    missing: list[str] = []
    for name in REQUIRED_ENV:
        value = _target_env_value(
            target,
            defaults,
            env,
            name,
            per_service_mode=per_service_mode,
            allow_shared_fallback=name in SHARED_TARGET_FALLBACK_ENV,
        )
        if value is None:
            missing.append(f"{service_name}:{name}")
        else:
            env_values[name] = value

    env_values["STRATEGY_PROFILE"] = canonical_profile
    from scripts.runtime_target_continuity import verify_target_continuity

    verify_target_continuity(runtime_target)
    env_values["RUNTIME_TARGET_JSON"] = json.dumps(
        runtime_target,
        separators=(",", ":"),
        sort_keys=True,
    )

    remove_env_vars: list[str] = []
    for name in OPTIONAL_TARGET_ENV:
        value = _target_env_value(
            target,
            defaults,
            env,
            name,
            per_service_mode=per_service_mode,
            allow_shared_fallback=name in SHARED_TARGET_FALLBACK_ENV,
        )
        if value is None and name == "SCHWAB_DRY_RUN_ONLY":
            dry_run_value = runtime_target.get("dry_run_only")
            if dry_run_value is not None:
                value = _coerce_env_value(dry_run_value)
        # 3. Strategy default from platform-config.json
        if value is None:
            value = strategy_defaults.get(name)
        # 4. Override from RUNTIME_TARGET_JSON.overrides
        if value is None and isinstance(overrides, Mapping):
            override_value = overrides.get(name) or overrides.get(name.lower())
            if override_value is not None:
                value = _coerce_env_value(override_value)

        if value is None:
            remove_env_vars.append(name)
        else:
            env_values[name] = value

    if _runtime_target_enabled(env_values):
        _validate_profile_inputs(
            service_name=service_name,
            env_values=env_values,
            status=status,
            missing=missing,
        )
    if missing:
        raise ValueError(
            "Cloud Run env sync target values are missing:\n"
            + "\n".join(f"  - {item}" for item in missing)
        )

    target_plan = {
        "service_name": service_name,
        "strategy_profile": canonical_profile,
        "env": env_values,
        "scheduler": _build_scheduler_plan(
            runtime_target=runtime_target,
            target=target,
            defaults=defaults,
            env=env,
            per_service_mode=per_service_mode,
        ),
        "remove_env_vars": sorted(set(remove_env_vars) - set(env_values)),
    }
    target_region = _first_non_empty(
        *(_entry_field(target, name) for name in ("region", "cloud_run_region", "location")),
        *(_entry_field(defaults, name) for name in ("region", "cloud_run_region", "location")),
        runtime_target.get("region"),
        runtime_target.get("cloud_run_region"),
        runtime_target.get("location"),
    )
    if target_region is not None:
        target_plan["region"] = str(target_region).strip()
    return target_plan


def _build_scheduler_plan(
    *,
    runtime_target: Mapping[str, object],
    target: Mapping[str, object],
    defaults: Mapping[str, object],
    env: Mapping[str, str],
    per_service_mode: bool,
) -> dict[str, str]:
    runtime_scheduler = runtime_target.get("scheduler") if isinstance(runtime_target, Mapping) else {}
    if not isinstance(runtime_scheduler, Mapping):
        runtime_scheduler = {}
    timezone = str(runtime_scheduler.get("timezone") or "").strip()
    if not timezone:
        timezone = "America/New_York"

    scheduler = {"timezone": timezone}
    for key, env_name in SCHEDULER_TIME_ENV.items():
        configured_value = _target_env_value(
            target,
            defaults,
            env,
            env_name,
            per_service_mode=per_service_mode,
            allow_shared_fallback=True,
        )
        scheduler[key] = str(runtime_scheduler.get(key) or configured_value or SCHEDULER_TIME_DEFAULTS[key])
    return scheduler


def _validate_profile_inputs(
    *,
    service_name: str,
    env_values: Mapping[str, str],
    status: Mapping[str, object],
    missing: list[str],
) -> None:
    if bool(status.get("requires_snapshot_artifacts")) and not env_values.get(
        "SCHWAB_FEATURE_SNAPSHOT_PATH"
    ):
        missing.append(f"{service_name}:SCHWAB_FEATURE_SNAPSHOT_PATH")
    if bool(status.get("requires_snapshot_manifest_path")) and not env_values.get(
        "SCHWAB_FEATURE_SNAPSHOT_MANIFEST_PATH"
    ):
        missing.append(f"{service_name}:SCHWAB_FEATURE_SNAPSHOT_MANIFEST_PATH")
    if (
        bool(status.get("requires_strategy_config_path"))
        and str(status.get("config_source_policy") or "none") == "env_only"
        and not env_values.get("SCHWAB_STRATEGY_CONFIG_PATH")
    ):
        missing.append(f"{service_name}:SCHWAB_STRATEGY_CONFIG_PATH")


def _runtime_target_enabled(env_values: Mapping[str, str]) -> bool:
    return runtime_target_enabled({}, env_values)


def _resolve_runtime_target(
    target: Mapping[str, object],
    defaults: Mapping[str, object],
    env: Mapping[str, str],
    per_service_mode: bool,
) -> dict[str, object]:
    # QPK derives per-service mode from CLOUD_RUN_SERVICE_TARGETS_JSON, which is
    # the same source that produced per_service_mode in _load_target_entries.
    return resolve_runtime_target(target, defaults, env)


def _target_env_value(
    target: Mapping[str, object],
    defaults: Mapping[str, object],
    env: Mapping[str, str],
    env_name: str,
    *,
    per_service_mode: bool,
    allow_shared_fallback: bool,
) -> str | None:
    return (
        target_env_value(
            target,
            defaults,
            env,
            env_name,
            allow_root_fallback=not per_service_mode or allow_shared_fallback,
        )
        or None
    )


def _target_field(
    target: Mapping[str, object],
    defaults: Mapping[str, object],
    name: str,
) -> object | None:
    found = target_field(target, name)
    if found is not None:
        return found
    # An explicit blank target value clears the field instead of inheriting a
    # default; preserve that legacy precedence before consulting defaults.
    for source in (target, _coerce_mapping(target.get("env") or {})):
        if name in source:
            return source[name]
    return target_field(defaults, name)


def _entry_field(entry: Mapping[str, object], name: str) -> object | None:
    for source in (entry, _coerce_mapping(entry.get("env") or {})):
        if name in source:
            return source[name]
    return None


_coerce_mapping = coerce_mapping


def _coerce_env_value(value: object) -> str | None:
    return coerce_env_value(value) or None


def _first_non_empty(*values: object | None) -> object | None:
    return first_non_empty(*values) or None


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--json", action="store_true", help="Print compact JSON.")
    args = parser.parse_args()

    try:
        plan = build_sync_plan()
    except Exception as exc:
        print(str(exc), file=sys.stderr)
        return 1

    if args.json:
        print(json.dumps(plan, separators=(",", ":"), sort_keys=True))
    else:
        print(json.dumps(plan, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
