"""Contract and characterization tests for CharlesSchwab execution sizing helpers."""

from __future__ import annotations

import unittest

from charles_schwab_platform.application import _execution_sizing_helpers as helpers
from charles_schwab_platform.application import execution_service
from quant_platform_kit.common import small_account_compatibility as qpk_compat


_HELPER_REEXPORTS = (
    "DEFAULT_SAFE_HAVEN_CASH_SUBSTITUTE_THRESHOLD_USD",
    "MIN_NOTIONAL_BUY_USD",
    "SMALL_ACCOUNT_EXISTING_WHOLE_SHARE_RETENTION_MIN_TARGET_SHARE_RATIO_BY_SYMBOL",
    "SMALL_ACCOUNT_EXISTING_WHOLE_SHARE_RETENTION_SYMBOLS",
    "SMALL_ACCOUNT_SAFE_HAVEN_CASH_SUBSTITUTE_LIMIT_USD",
    "SMALL_ACCOUNT_WHOLE_SHARE_BOOTSTRAP_MIN_TARGET_SHARE_RATIO_BY_SYMBOL",
    "_SMALL_ACCOUNT_RETENTION_MIN_TARGET_SHARE_RATIO_DEFAULT",
    "_apply_safe_haven_cash_substitution",
    "_apply_small_account_whole_share_compatibility",
    "_format_small_account_whole_share_bootstrap_notes",
    "_format_symbol_with_suffix",
    "_limit_buy_premium_for_symbol",
    "_limit_buy_price",
    "_noop_sleep",
    "_planned_buy_order_quantity",
    "_positive_target_total",
    "_safe_haven_cash_symbols",
    "_should_bootstrap_whole_share_buy",
    "_should_retain_existing_whole_share",
    "_should_top_up_existing_whole_share_buy",
    "_small_account_drift_reference_targets",
)

_QPK_REEXPORTS = (
    "DEFAULT_EXISTING_WHOLE_SHARE_RETENTION_SYMBOLS",
    "DEFAULT_WHOLE_SHARE_BOOTSTRAP_MIN_TARGET_SHARE_RATIO_BY_SYMBOL",
    "DEFAULT_WHOLE_SHARE_RETENTION_MIN_TARGET_SHARE_RATIO_BY_SYMBOL",
    "apply_small_account_cash_compatibility",
)


class CharlesSchwabExecutionSizingHelpersTests(unittest.TestCase):
    def test_reexport_surface_preserves_identity(self):
        for name in _HELPER_REEXPORTS:
            self.assertIs(getattr(execution_service, name), getattr(helpers, name))
        for name in _QPK_REEXPORTS:
            self.assertIs(getattr(execution_service, name), getattr(qpk_compat, name))
        self.assertEqual(
            execution_service.QPK_SMALL_ACCOUNT_SAFE_HAVEN_CASH_SUBSTITUTE_LIMIT_USD,
            qpk_compat.SMALL_ACCOUNT_SAFE_HAVEN_CASH_SUBSTITUTE_LIMIT_USD,
        )

    def test_whitelist_retain_true_with_zero_quantity_falls_through_to_bootstrap(self):
        plan = {
            "portfolio": {"liquid_cash": 120.0, "quantities": {"SOXX": 0.0}},
            "execution": {"reserved_cash": 0.0},
        }
        allocation = {
            "risk_symbols": ("SOXX",),
            "income_symbols": (),
            "targets": {"SOXX": 95.0},
        }
        quotes = {"SOXX": {"askPrice": 100.0, "lastPrice": 100.0}}
        self.assertTrue(
            helpers._should_retain_existing_whole_share(
                "SOXX", target_value=95.0, price=100.0, quantity=0.0
            )
        )

        adjusted_plan, adjusted_alloc = helpers._apply_small_account_whole_share_compatibility(
            plan=plan,
            allocation=allocation,
            quotes=quotes,
            limit_buy_premium=1.01,
        )
        self.assertEqual(adjusted_alloc["targets"]["SOXX"], 101.0)
        self.assertEqual(adjusted_alloc["small_account_whole_share_bootstrap_symbols"], ("SOXX",))
        self.assertNotIn("small_account_existing_whole_share_retained_symbols", adjusted_alloc)
        self.assertEqual(adjusted_plan["allocation"]["targets"]["SOXX"], 101.0)

    def test_bootstrap_blocked_when_buying_power_below_limit_price(self):
        plan = {
            "portfolio": {"liquid_cash": 110.0, "quantities": {"SOXX": 0.0}},
            "execution": {"reserved_cash": 15.0},
        }
        allocation = {
            "risk_symbols": ("SOXX",),
            "income_symbols": (),
            "targets": {"SOXX": 95.0},
        }
        quotes = {"SOXX": {"askPrice": 100.0, "lastPrice": 100.0}}

        _, adjusted_alloc = helpers._apply_small_account_whole_share_compatibility(
            plan=plan,
            allocation=allocation,
            quotes=quotes,
            limit_buy_premium=1.01,
        )
        self.assertNotIn("small_account_whole_share_bootstrap_symbols", adjusted_alloc)
        self.assertLess(adjusted_alloc["targets"]["SOXX"], 101.0)

    def test_retained_whole_share_sets_quote_price_instead_of_limit_price(self):
        plan = {
            "portfolio": {"liquid_cash": 200.0, "quantities": {"SOXX": 1.0}},
            "execution": {"reserved_cash": 0.0},
        }
        allocation = {
            "risk_symbols": ("SOXX",),
            "income_symbols": (),
            "targets": {"SOXX": 90.0},
        }
        quotes = {"SOXX": {"askPrice": 100.0, "lastPrice": 100.0}}

        _, adjusted_alloc = helpers._apply_small_account_whole_share_compatibility(
            plan=plan,
            allocation=allocation,
            quotes=quotes,
            limit_buy_premium=1.05,
        )
        self.assertEqual(adjusted_alloc["targets"]["SOXX"], 100.0)
        self.assertEqual(
            adjusted_alloc["small_account_existing_whole_share_retained_symbols"],
            ("SOXX",),
        )
        self.assertNotIn("small_account_whole_share_bootstrap_symbols", adjusted_alloc)

    def test_candidate_fallback_excludes_safe_haven_and_cash_sweep_symbols(self):
        portfolio = {"cash_sweep_symbol": "SGOV"}
        allocation = {
            "safe_haven_symbols": ("BIL",),
            "targets": {"BIL": 400.0, "SGOV": 300.0, "QQQM": 200.0},
        }
        candidates = helpers._candidate_compatibility_symbols(
            portfolio=portfolio,
            allocation=allocation,
            target_values=allocation["targets"],
        )
        self.assertEqual(candidates, ("QQQM",))


if __name__ == "__main__":
    unittest.main()
