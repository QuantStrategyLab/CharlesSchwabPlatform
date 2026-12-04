"""Small-account sizing and whole-share compatibility helpers for execution."""

from __future__ import annotations

from collections.abc import Mapping

from quant_platform_kit.common.small_account_compatibility import (
    DEFAULT_EXISTING_WHOLE_SHARE_RETENTION_SYMBOLS,
    DEFAULT_WHOLE_SHARE_BOOTSTRAP_MIN_TARGET_SHARE_RATIO_BY_SYMBOL,
    DEFAULT_WHOLE_SHARE_RETENTION_MIN_TARGET_SHARE_RATIO_BY_SYMBOL,
    SMALL_ACCOUNT_SAFE_HAVEN_CASH_SUBSTITUTE_LIMIT_USD as QPK_SMALL_ACCOUNT_SAFE_HAVEN_CASH_SUBSTITUTE_LIMIT_USD,
    apply_small_account_cash_compatibility,
)

DEFAULT_SAFE_HAVEN_CASH_SUBSTITUTE_THRESHOLD_USD = 1000.0
MIN_NOTIONAL_BUY_USD = 1.0
SMALL_ACCOUNT_SAFE_HAVEN_CASH_SUBSTITUTE_LIMIT_USD = QPK_SMALL_ACCOUNT_SAFE_HAVEN_CASH_SUBSTITUTE_LIMIT_USD
SMALL_ACCOUNT_EXISTING_WHOLE_SHARE_RETENTION_SYMBOLS = DEFAULT_EXISTING_WHOLE_SHARE_RETENTION_SYMBOLS
_SMALL_ACCOUNT_RETENTION_MIN_TARGET_SHARE_RATIO_DEFAULT = 0.85
# Merge platform-specific SOXX ratios on top of the QPK shared defaults (QQQM etc.).
SMALL_ACCOUNT_EXISTING_WHOLE_SHARE_RETENTION_MIN_TARGET_SHARE_RATIO_BY_SYMBOL = {
    **DEFAULT_WHOLE_SHARE_RETENTION_MIN_TARGET_SHARE_RATIO_BY_SYMBOL,
    "SOXX": 0.90,
}
SMALL_ACCOUNT_WHOLE_SHARE_BOOTSTRAP_MIN_TARGET_SHARE_RATIO_BY_SYMBOL = {
    **DEFAULT_WHOLE_SHARE_BOOTSTRAP_MIN_TARGET_SHARE_RATIO_BY_SYMBOL,
    "SOXX": 0.90,
}


def _limit_buy_premium_for_symbol(symbol, default_premium, premium_by_symbol=None) -> float:
    normalized_symbol = str(symbol or "").strip().upper()
    try:
        fallback = float(default_premium)
    except (TypeError, ValueError):
        fallback = 1.005
    if not isinstance(premium_by_symbol, dict):
        return fallback
    raw_value = premium_by_symbol.get(normalized_symbol)
    if raw_value is None:
        return fallback
    try:
        premium = float(raw_value)
    except (TypeError, ValueError):
        return fallback
    return premium if premium > 0.0 else fallback


def _limit_buy_price(symbol, price, default_premium, premium_by_symbol=None) -> float:
    return round(
        float(price) * _limit_buy_premium_for_symbol(symbol, default_premium, premium_by_symbol),
        2,
    )


def _noop_sleep(_seconds):
    return None


def _safe_haven_cash_symbols(*, portfolio: dict, allocation: dict) -> tuple[str, ...]:
    symbols: list[str] = []
    for symbol in allocation.get("safe_haven_symbols", ()):
        normalized = str(symbol or "").strip().upper()
        if normalized:
            symbols.append(normalized)
    cash_sweep_symbol = str(portfolio.get("cash_sweep_symbol") or "").strip().upper()
    if cash_sweep_symbol:
        symbols.append(cash_sweep_symbol)
    return tuple(dict.fromkeys(symbols))


def _small_account_drift_reference_targets(allocation: Mapping, *, portfolio: Mapping | None = None) -> dict:
    allocation = dict(allocation or {})
    targets = {
        str(symbol or "").strip().upper(): float(value or 0.0)
        for symbol, value in dict(allocation.get("targets") or {}).items()
    }
    candidate_symbols = tuple(
        dict.fromkeys(
            str(symbol or "").strip().upper()
            for symbol in tuple(allocation.get("risk_symbols", ()))
            + tuple(allocation.get("income_symbols", ()))
            if str(symbol or "").strip()
        )
    )
    if not candidate_symbols:
        safe_haven_symbols = set(_safe_haven_cash_symbols(portfolio=dict(portfolio or {}), allocation=allocation))
        candidate_symbols = tuple(symbol for symbol in targets if symbol not in safe_haven_symbols)
    return {symbol: targets.get(symbol, 0.0) for symbol in candidate_symbols if symbol in targets}


def _positive_target_total(targets: dict) -> float:
    total = 0.0
    for value in dict(targets or {}).values():
        try:
            total += max(0.0, float(value or 0.0))
        except (TypeError, ValueError):
            continue
    return total


def _apply_safe_haven_cash_substitution(
    *,
    plan,
    portfolio,
    allocation,
    threshold_usd,
) -> tuple[dict, dict]:
    threshold = max(0.0, float(threshold_usd or 0.0))
    target_values = {
        str(symbol).strip().upper(): float(value or 0.0)
        for symbol, value in dict(allocation.get("targets") or {}).items()
    }
    if threshold <= 0.0:
        return dict(plan or {}), {**dict(allocation or {}), "targets": target_values}

    changed = False
    for symbol in _safe_haven_cash_symbols(portfolio=portfolio, allocation=allocation):
        target_value = float(target_values.get(symbol, 0.0) or 0.0)
        if 0.0 < target_value < threshold:
            target_values[symbol] = 0.0
            changed = True
    adjusted_allocation = {**dict(allocation or {}), "targets": target_values}
    adjusted_plan = dict(plan or {})
    if changed:
        adjusted_plan["allocation"] = adjusted_allocation
    return adjusted_plan, adjusted_allocation


def _should_retain_existing_whole_share(symbol, *, target_value, price, quantity=0.0) -> bool:
    """Decide whether an existing whole-share position should be retained.

    Universal rule: if the account already holds this symbol (>0 shares) and the
    strategy wants to keep a meaningful fraction of a share (target >= 85% of
    1-share price), retain the position.  This prevents the sell-then-fail-to-rebuy
    cycle for small accounts where target < 1 share but still close to it.

    Genuine reductions (target << 1 share) are NOT blocked.
    The hardcoded lists act as overrides for symbols that need a different threshold.
    """
    normalized_symbol = str(symbol or "").strip().upper()
    held = float(quantity or 0.0)
    target = float(target_value or 0.0)
    quote_price = max(0.0, float(price or 0.0))

    # Universal: held + positive target + target close to 1-share price -> retain
    if held > 0.0 and target > 0.0 and quote_price > 0.0:
        if target >= quote_price * _SMALL_ACCOUNT_RETENTION_MIN_TARGET_SHARE_RATIO_DEFAULT:
            return True

    # Legacy whitelist -- unconditional retention (safety net)
    if normalized_symbol in SMALL_ACCOUNT_EXISTING_WHOLE_SHARE_RETENTION_SYMBOLS:
        return True

    # Legacy per-symbol ratio-based retention (override / tighter threshold)
    min_target_share_ratio = (
        SMALL_ACCOUNT_EXISTING_WHOLE_SHARE_RETENTION_MIN_TARGET_SHARE_RATIO_BY_SYMBOL.get(normalized_symbol)
    )
    if min_target_share_ratio is None:
        return False
    if quote_price <= 0.0:
        return False
    return target >= quote_price * float(min_target_share_ratio)


def _should_bootstrap_whole_share_buy(symbol, *, target_value, limit_price) -> bool:
    normalized_symbol = str(symbol or "").strip().upper()
    min_target_share_ratio = (
        SMALL_ACCOUNT_WHOLE_SHARE_BOOTSTRAP_MIN_TARGET_SHARE_RATIO_BY_SYMBOL.get(normalized_symbol)
    )
    if min_target_share_ratio is None:
        return False
    effective_limit_price = max(0.0, float(limit_price or 0.0))
    if effective_limit_price <= 0.0:
        return False
    return max(0.0, float(target_value or 0.0)) >= effective_limit_price * float(min_target_share_ratio)


def _should_top_up_existing_whole_share_buy(
    symbol,
    *,
    target_value,
    current_value,
    quantity=0.0,
    limit_price,
) -> bool:
    del symbol
    held_quantity = max(0.0, float(quantity or 0.0))
    effective_limit_price = max(0.0, float(limit_price or 0.0))
    if held_quantity < 1.0 or effective_limit_price <= 0.0:
        return False
    remaining_value = max(0.0, float(target_value or 0.0) - float(current_value or 0.0))
    if remaining_value <= 0.0 or remaining_value >= effective_limit_price:
        return False
    held_whole_shares = int(held_quantity)
    if held_whole_shares <= 0:
        return False
    target_quantity = max(0.0, float(target_value or 0.0)) / effective_limit_price
    return target_quantity >= held_whole_shares + 0.5


def _planned_buy_order_quantity(
    symbol,
    *,
    target_value,
    current_value,
    quantity=0.0,
    amount_to_spend,
    available_buying_power,
    limit_price,
    allow_top_up=False,
) -> int:
    effective_limit_price = max(0.0, float(limit_price or 0.0))
    if effective_limit_price <= 0.0:
        return 0
    planned_quantity = int(max(0.0, float(amount_to_spend or 0.0)) // effective_limit_price)
    if planned_quantity > 0:
        return planned_quantity
    if not allow_top_up:
        return 0
    if max(0.0, float(available_buying_power or 0.0)) < effective_limit_price:
        return 0
    if _should_top_up_existing_whole_share_buy(
        symbol,
        target_value=target_value,
        current_value=current_value,
        quantity=quantity,
        limit_price=effective_limit_price,
    ):
        return 1
    return 0


def _format_symbol_with_suffix(symbol, *, suffix=".US") -> str:
    normalized = str(symbol or "").strip().upper()
    if not normalized:
        return normalized
    if "." in normalized:
        return normalized
    normalized_suffix = str(suffix or "").strip().upper()
    return f"{normalized}{normalized_suffix}" if normalized_suffix else normalized


def _format_small_account_whole_share_bootstrap_notes(
    symbols,
    *,
    translator,
    symbol_suffix=".US",
) -> tuple[str, ...]:
    normalized_symbols = tuple(
        dict.fromkeys(
            _format_symbol_with_suffix(symbol, suffix=symbol_suffix)
            for symbol in tuple(symbols or ())
            if str(symbol or "").strip()
        )
    )
    if not normalized_symbols:
        return ()
    try:
        message = translator(
            "buy_lifted_small_account_whole_share",
            symbols=", ".join(normalized_symbols),
        )
    except Exception:
        message = ""
    if not message or message == "buy_lifted_small_account_whole_share":
        message = (
            f"ℹ️ [买入说明] {', '.join(normalized_symbols)} 目标金额接近 1 股；"
            "小账户整数股兼容，本轮允许按 1 股下单"
        )
    return (message,)



def _candidate_compatibility_symbols(*, portfolio: dict, allocation: Mapping, target_values: dict) -> tuple[str, ...]:
    candidate_symbols = tuple(
        dict.fromkeys(
            str(symbol or "").strip().upper()
            for symbol in tuple(allocation.get("risk_symbols", ()))
            + tuple(allocation.get("income_symbols", ()))
            if str(symbol or "").strip()
        )
    )
    if candidate_symbols:
        return candidate_symbols
    safe_haven_symbols = set(
        _safe_haven_cash_symbols(portfolio=portfolio, allocation=dict(allocation))
    )
    return tuple(
        str(symbol or "").strip().upper()
        for symbol in target_values
        if str(symbol or "").strip().upper() not in safe_haven_symbols
    )


def _can_bootstrap_whole_share(
    *,
    symbol: str,
    quantity: float,
    target_value: float,
    limit_price: float,
    estimated_buying_power: float,
) -> bool:
    # Skip bootstrap if the account cannot afford even 1 share at limit price.
    return (
        quantity <= 0.0
        and 0.0 < target_value < limit_price
        and limit_price > 0.0
        and estimated_buying_power >= limit_price
        and _should_bootstrap_whole_share_buy(symbol, target_value=target_value, limit_price=limit_price)
    )


def _adjust_small_account_candidate_targets(
    *,
    candidate_symbols: tuple[str, ...],
    compatibility_targets: dict[str, float],
    quote_prices: dict[str, float],
    quantities: dict[str, float],
    estimated_buying_power: float,
    limit_buy_premium: float,
    limit_buy_premium_by_symbol: dict | None,
) -> tuple[list[str], list[str]]:
    retained_symbols: list[str] = []
    bootstrap_symbols: list[str] = []
    for symbol in candidate_symbols:
        target_value = max(0.0, float(compatibility_targets.get(symbol, 0.0) or 0.0))
        price = max(0.0, float(quote_prices.get(symbol, 0.0) or 0.0))
        limit_price = (
            _limit_buy_price(symbol, price, limit_buy_premium, limit_buy_premium_by_symbol)
            if price > 0.0
            else 0.0
        )
        quantity = quantities.get(symbol, 0.0)
        if (
            _should_retain_existing_whole_share(symbol, target_value=target_value, price=price, quantity=quantity)
            and price > 0.0
            and 0.0 < target_value < price
            and quantity >= 1.0
        ):
            compatibility_targets[symbol] = price
            retained_symbols.append(symbol)
            continue
        if _can_bootstrap_whole_share(
            symbol=symbol,
            quantity=quantity,
            target_value=target_value,
            limit_price=limit_price,
            estimated_buying_power=estimated_buying_power,
        ):
            compatibility_targets[symbol] = limit_price
            bootstrap_symbols.append(symbol)
    return retained_symbols, bootstrap_symbols


def _normalize_symbol_float_map(raw: Mapping | None) -> dict[str, float]:
    return {
        str(symbol or "").strip().upper(): float(value or 0.0)
        for symbol, value in dict(raw or {}).items()
    }


def _build_adjusted_compatibility_payload(
    *,
    plan: Mapping | None,
    allocation: Mapping | None,
    compatibility,
    retained_symbols: list[str],
    bootstrap_symbols: list[str],
) -> tuple[dict, dict]:
    adjusted_allocation = {**dict(allocation or {}), "targets": compatibility.targets}
    adjusted_allocation.pop("small_account_whole_share_cash_notes", None)
    if compatibility.whole_share_substituted_symbols:
        adjusted_allocation["small_account_whole_share_substituted_symbols"] = compatibility.whole_share_substituted_symbols
    if compatibility.safe_haven_cash_substituted_symbols:
        adjusted_allocation["small_account_safe_haven_cash_substituted_symbols"] = tuple(compatibility.safe_haven_cash_substituted_symbols)
    if retained_symbols:
        adjusted_allocation["small_account_existing_whole_share_retained_symbols"] = tuple(dict.fromkeys(retained_symbols))
    if bootstrap_symbols:
        adjusted_allocation["small_account_whole_share_bootstrap_symbols"] = tuple(dict.fromkeys(bootstrap_symbols))
    if compatibility.cash_substitution_notes:
        adjusted_allocation["small_account_whole_share_cash_notes"] = tuple(compatibility.cash_substitution_notes)
    adjusted_plan = dict(plan or {})
    if (
        compatibility.whole_share_substituted_symbols
        or compatibility.safe_haven_cash_substituted_symbols
        or retained_symbols
        or bootstrap_symbols
    ):
        adjusted_plan["allocation"] = adjusted_allocation
    return adjusted_plan, adjusted_allocation


def _apply_small_account_whole_share_compatibility(
    *,
    plan,
    allocation,
    quotes,
    limit_buy_premium=1.005,
    limit_buy_premium_by_symbol=None,
) -> tuple[dict, dict]:
    target_values = dict(allocation.get("targets") or {})
    portfolio = dict((plan or {}).get("portfolio") or {})
    execution = dict((plan or {}).get("execution") or {})
    candidate_symbols = _candidate_compatibility_symbols(
        portfolio=portfolio,
        allocation=allocation,
        target_values=target_values,
    )
    quote_prices = {
        str(symbol).strip().upper(): float(quote.get("askPrice") or quote.get("lastPrice") or 0.0)
        for symbol, quote in dict(quotes or {}).items()
    }
    estimated_buying_power = max(
        0.0,
        float(portfolio.get("liquid_cash", 0.0) or 0.0) - float(execution.get("reserved_cash", 0.0) or 0.0),
    )
    quantities = _normalize_symbol_float_map(portfolio.get("quantities"))
    compatibility_targets = _normalize_symbol_float_map(target_values)
    retained_symbols, bootstrap_symbols = _adjust_small_account_candidate_targets(
        candidate_symbols=candidate_symbols,
        compatibility_targets=compatibility_targets,
        quote_prices=quote_prices,
        quantities=quantities,
        estimated_buying_power=estimated_buying_power,
        limit_buy_premium=limit_buy_premium,
        limit_buy_premium_by_symbol=limit_buy_premium_by_symbol,
    )
    compatibility = apply_small_account_cash_compatibility(
        compatibility_targets,
        quote_prices,
        candidate_symbols=candidate_symbols,
        safe_haven_cash_symbols=_safe_haven_cash_symbols(portfolio=portfolio, allocation=allocation),
        quantity_step=1.0,
        cash_substitute_limit_usd=SMALL_ACCOUNT_SAFE_HAVEN_CASH_SUBSTITUTE_LIMIT_USD,
    )
    return _build_adjusted_compatibility_payload(
        plan=plan,
        allocation=allocation,
        compatibility=compatibility,
        retained_symbols=retained_symbols,
        bootstrap_symbols=bootstrap_symbols,
    )
