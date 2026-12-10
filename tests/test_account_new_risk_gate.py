import json
import os
import sys
import unittest
from pathlib import Path
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
# Prefer installed QPK (site-packages / uv env). Sibling checkout is append-only
# fallback only — not pin proof. Authoritative pin checks use pytest -o pythonpath
# to an unmodified c7646a7168b3 export matching pyproject/uv.lock/qsl.toml; do not
# hardcode worktrees.
REPO_ROOT = ROOT.parent.parent if ROOT.parent.name == ".worktrees" else ROOT
for _qpk_src in (
    REPO_ROOT / "QuantPlatformKit" / "src",
    REPO_ROOT.parent / "QuantPlatformKit" / "src",
):
    if (_qpk_src / "quant_platform_kit").is_dir() and str(_qpk_src) not in sys.path:
        sys.path.append(str(_qpk_src))
        break

from charles_schwab_platform.application.account_new_risk_gate_support import (
    ACCOUNT_NEW_RISK_GATE_ENV,
    apply_combined_scale_to_allocation_targets,
    build_account_new_risk_snapshot,
    build_snapshot_from_portfolio,
    evaluate_portfolio_new_risk_admission,
    maybe_publish_attention_for_admission,
    new_risk_buy_prohibited,
    reset_attention_sent_keys_for_tests,
    set_cycle_snapshot,
)
from charles_schwab_platform.application.execution_service import execute_rebalance_cycle
from charles_schwab_platform.application.rebalance_service import run_strategy_core
from charles_schwab_platform.application.runtime_dependencies import SchwabRebalanceConfig, SchwabRebalanceRuntime
from charles_schwab_platform.notifications.telegram import build_translator
from quant_platform_kit.common.models import PortfolioSnapshot, QuoteSnapshot
from quant_platform_kit.common.port_adapters import (
    CallableExecutionPort,
    CallableMarketDataPort,
    CallableNotificationPort,
    CallablePortfolioPort,
)
from quant_platform_kit.risk.account_new_risk_gate import NewRiskDisposition


class AccountNewRiskGateSupportTests(unittest.TestCase):
    def tearDown(self) -> None:
        set_cycle_snapshot(None)
        reset_attention_sent_keys_for_tests()
        os.environ.pop(ACCOUNT_NEW_RISK_GATE_ENV, None)
        os.environ.pop("SCHWAB_MAX_DAILY_LOSS_USD", None)
        os.environ.pop("MAX_DAILY_LOSS_USD", None)
        os.environ.pop("RUNTIME_TARGET_JSON", None)
        os.environ.pop("QSL_RUNTIME_TARGET_JSON", None)
        os.environ.pop("FUSE_READBACK_MODE", None)
        os.environ.pop("FUSE_TRADE_DATE", None)
        os.environ.pop("FUSE_OBSERVE_UNTIL", None)
        os.environ.pop("SCHWAB_MARKET_TIMEZONE", None)
        os.environ.pop("SCHWAB_MARKET", None)
        os.environ.pop("MARKET_TIMEZONE", None)
        os.environ.pop("MARKET", None)

    def test_missing_equity_prohibits_fail_closed(self) -> None:
        portfolio = {"market_values": {"SOXL": 0.0}, "liquid_cash": 100.0}
        snapshot = build_account_new_risk_snapshot(portfolio)
        # Missing equity keeps observation_ok=False under cycle-health, which
        # still fails closed via EQUITY_UNKNOWN_FAIL_CLOSED below -- the
        # circuit-breaker axis is not durably OPEN here since there is no
        # explicit unknown-pending / durable-breaker evidence this cycle.
        self.assertEqual(snapshot["observation_status"], "UNAVAILABLE")
        self.assertIsNone(snapshot["equity_usd"])
        result = evaluate_portfolio_new_risk_admission(portfolio)
        self.assertTrue(new_risk_buy_prohibited(result))
        self.assertIn("EQUITY_UNKNOWN_FAIL_CLOSED", result.reason_codes)

    def test_unknown_pending_orders_prohibits_and_opens_breaker(self) -> None:
        portfolio = {
            "total_equity": 50_000.0,
            "unknown_pending_orders": True,
        }
        snapshot = build_account_new_risk_snapshot(portfolio)
        self.assertEqual(snapshot["circuit_breaker_state"], "OPEN")
        self.assertEqual(snapshot["reconciliation_status"], "UNVERIFIED")
        result = evaluate_portfolio_new_risk_admission(portfolio)
        self.assertTrue(new_risk_buy_prohibited(result))
        self.assertIn("CIRCUIT_BREAKER_OPEN", result.reason_codes)
        self.assertIn("RECONCILIATION_NOT_VERIFIED", result.reason_codes)

    def test_default_projection_without_equity_still_prohibits(self) -> None:
        """A bare portfolio with no equity and no explicit snapshot still fails closed."""
        result = evaluate_portfolio_new_risk_admission({})
        self.assertTrue(new_risk_buy_prohibited(result))
        self.assertIn("EQUITY_UNKNOWN_FAIL_CLOSED", result.reason_codes)

    def test_drawdown_brake_prohibits_new_risk(self) -> None:
        portfolio = {
            "total_equity": 85_000.0,
            "account_new_risk_snapshot": {
                "peak_equity_usd": 100_000.0,
            },
        }
        result = evaluate_portfolio_new_risk_admission(portfolio)
        self.assertTrue(new_risk_buy_prohibited(result))
        self.assertIn("DRAWDOWN_BRAKE_TRIPPED", result.reason_codes)

    def test_healthy_equity_only_portfolio_allows_new_risk(self) -> None:
        """A plain healthy-equity portfolio (no explicit snapshot) now derives
        COMPLETE/VERIFIED/CLOSED via cycle-health instead of failing closed on
        soft UNAVAILABLE/UNVERIFIED/OPEN defaults."""
        portfolio = {
            "total_equity": 50_000.0,
            "metadata": {"total_equity_source": "broker_liquidation_value"},
        }
        with patch(
            "charles_schwab_platform.application.account_new_risk_gate_support.resolve_production_drift_status_from_store",
            return_value=None,
        ):
            snapshot = build_account_new_risk_snapshot(portfolio)
            self.assertEqual(snapshot["observation_status"], "COMPLETE")
            self.assertEqual(snapshot["reconciliation_status"], "VERIFIED")
            self.assertEqual(snapshot["circuit_breaker_state"], "CLOSED")
            result = evaluate_portfolio_new_risk_admission(portfolio)
        self.assertEqual(result.disposition, NewRiskDisposition.ALLOW_NEW_RISK)

    def test_explicit_healthy_snapshot_allows_new_risk(self) -> None:
        portfolio = {
            "total_equity": 50_000.0,
            "account_new_risk_snapshot": {
                "observation_status": "COMPLETE",
                "reconciliation_status": "VERIFIED",
                "circuit_breaker_state": "CLOSED",
            },
        }
        result = evaluate_portfolio_new_risk_admission(portfolio)
        self.assertEqual(result.disposition, NewRiskDisposition.ALLOW_NEW_RISK)
        self.assertFalse(result.live_authority_granted)

    def test_snapshot_maps_total_equity_from_portfolio(self) -> None:
        snapshot = build_snapshot_from_portfolio({"total_equity": 12_345.0})
        self.assertEqual(snapshot.equity_usd, 12_345.0)

    def test_explicit_daily_loss_at_limit_prohibits_buy(self) -> None:
        portfolio = {
            "total_equity": 50_000.0,
            "metadata": {"total_equity_source": "broker_liquidation_value"},
            "account_new_risk_snapshot": {
                "daily_loss_usd": 100.0,
                "max_daily_loss_usd": 100.0,
            },
        }
        with patch(
            "charles_schwab_platform.application.account_new_risk_gate_support.resolve_production_drift_status_from_store",
            return_value=None,
        ):
            snapshot = build_snapshot_from_portfolio(portfolio)
            result = evaluate_portfolio_new_risk_admission(portfolio)
        self.assertEqual(snapshot.daily_loss_usd, 100.0)
        self.assertEqual(result.disposition, NewRiskDisposition.NEW_RISK_PROHIBITED)
        self.assertIn("DAILY_LOSS_LIMIT_EXCEEDED", result.reason_codes)
        self.assertTrue(new_risk_buy_prohibited(result))

    def test_unconfigured_daily_loss_limit_omits_axis(self) -> None:
        portfolio = {
            "total_equity": 50_000.0,
            "metadata": {"total_equity_source": "broker_liquidation_value"},
            # daily_loss fact absent / invalid must not invent a prohibit when
            # no max_daily_loss_usd is configured.
            "account_new_risk_snapshot": {"daily_loss_usd": float("nan")},
        }
        with patch(
            "charles_schwab_platform.application.account_new_risk_gate_support.resolve_production_drift_status_from_store",
            return_value=None,
        ):
            result = evaluate_portfolio_new_risk_admission(portfolio)
        self.assertEqual(result.disposition, NewRiskDisposition.ALLOW_NEW_RISK)
        self.assertNotIn("DAILY_LOSS_UNKNOWN_FAIL_CLOSED", result.reason_codes)
        self.assertNotIn("DAILY_LOSS_LIMIT_EXCEEDED", result.reason_codes)

    def test_configured_limit_without_daily_loss_fact_fails_closed(self) -> None:
        portfolio = {
            "total_equity": 50_000.0,
            "metadata": {"total_equity_source": "broker_liquidation_value"},
            "account_new_risk_snapshot": {"max_daily_loss_usd": 100.0},
        }
        with patch(
            "charles_schwab_platform.application.account_new_risk_gate_support.resolve_production_drift_status_from_store",
            return_value=None,
        ):
            result = evaluate_portfolio_new_risk_admission(portfolio)
        self.assertEqual(result.disposition, NewRiskDisposition.NEW_RISK_PROHIBITED)
        self.assertIn("DAILY_LOSS_UNKNOWN_FAIL_CLOSED", result.reason_codes)

    def test_equity_formula_smooths_from_aggressive_to_conservative(self) -> None:
        from charles_schwab_platform.application.account_new_risk_gate_support import (
            resolve_max_daily_loss_usd,
            resolve_max_daily_loss_usd_from_equity_formula,
        )

        formula = {"pct_max": 0.05, "pct_min": 0.01, "equity_scale_usd": 2000.0}
        # E=400 → p = 0.01 + 0.04 * 2000/2400 = 0.04333... → limit ≈ 17.333
        small = resolve_max_daily_loss_usd_from_equity_formula(400.0, formula)
        mid = resolve_max_daily_loss_usd_from_equity_formula(2000.0, formula)
        large = resolve_max_daily_loss_usd_from_equity_formula(20_000.0, formula)
        self.assertIsNotNone(small)
        self.assertIsNotNone(mid)
        self.assertIsNotNone(large)
        assert small is not None and mid is not None and large is not None
        self.assertAlmostEqual(small, 400.0 * (0.01 + 0.04 * 2000.0 / 2400.0))
        self.assertAlmostEqual(mid, 2000.0 * 0.03)
        self.assertAlmostEqual(large, 20_000.0 * (0.01 + 0.04 * 2000.0 / 22_000.0))
        # Fraction falls as equity rises.
        self.assertGreater(small / 400.0, mid / 2000.0)
        self.assertGreater(mid / 2000.0, large / 20_000.0)
        # Approved mid-equity point: E=2000 → limit exactly 60.
        self.assertAlmostEqual(mid, 60.0)

        portfolio = {
            "total_equity": 400.0,
            "metadata": {"total_equity_source": "broker_liquidation_value"},
            "account_new_risk_snapshot": {
                "daily_loss_usd": 18.0,
                "daily_loss_baseline_equity_usd": 400.0,
            },
        }
        target = json.dumps(
            {"runtime_risk_limits": {"max_daily_loss_equity_formula": formula}}
        )
        with patch.dict(os.environ, {"RUNTIME_TARGET_JSON": target}, clear=False):
            with patch(
                "charles_schwab_platform.application.account_new_risk_gate_support.resolve_production_drift_status_from_store",
                return_value=None,
            ):
                self.assertAlmostEqual(
                    resolve_max_daily_loss_usd(portfolio) or 0.0,
                    400.0 * (0.01 + 0.04 * 2000.0 / 2400.0),
                )
                result = evaluate_portfolio_new_risk_admission(portfolio)
        self.assertEqual(result.disposition, NewRiskDisposition.NEW_RISK_PROHIBITED)
        self.assertIn("DAILY_LOSS_LIMIT_EXCEEDED", result.reason_codes)

    def test_equity_formula_invalid_or_missing_equity_fails_closed_not_absent(self) -> None:
        from charles_schwab_platform.application.account_new_risk_gate_support import (
            resolve_max_daily_loss_resolution,
            resolve_max_daily_loss_usd_from_equity_formula,
        )

        healthy = {
            "total_equity": 2000.0,
            "metadata": {"total_equity_source": "broker_liquidation_value"},
            "account_new_risk_snapshot": {
                "observation_status": "COMPLETE",
                "reconciliation_status": "VERIFIED",
                "circuit_breaker_state": "CLOSED",
                "daily_loss_usd": 0.0,
                "daily_loss_baseline_equity_usd": 2000.0,
            },
        }
        cases = [
            {"pct_max": 0.05, "pct_min": 0.01, "equity_scale_usd": 0},
            {"pct_max": 0.05, "pct_min": 0.01, "equity_scale_usd": float("nan")},
            {"pct_max": 0.05, "pct_min": 0.01, "equity_scale_usd": True},
            {"pct_max": 0.01, "pct_min": 0.05, "equity_scale_usd": 2000.0},
            {"pct_max": 0.05, "pct_min": 0.01},  # missing scale
        ]
        for formula in cases:
            with self.subTest(formula=formula):
                self.assertIsNone(
                    resolve_max_daily_loss_usd_from_equity_formula(2000.0, formula)
                )
                target = json.dumps(
                    {
                        "runtime_risk_limits": {
                            "max_daily_loss_equity_formula": formula,
                            # Must not fall through to schedule when formula is explicit+illegal.
                            "max_daily_loss_equity_schedule": [
                                {"max_daily_loss_pct": 0.01},
                            ],
                        }
                    }
                )
                with patch.dict(os.environ, {"RUNTIME_TARGET_JSON": target}, clear=False):
                    with patch(
                        "charles_schwab_platform.application.account_new_risk_gate_support.resolve_production_drift_status_from_store",
                        return_value=None,
                    ):
                        resolution = resolve_max_daily_loss_resolution(healthy)
                        result = evaluate_portfolio_new_risk_admission(healthy)
                self.assertEqual(resolution.status, "invalid")
                self.assertEqual(result.disposition, NewRiskDisposition.NEW_RISK_PROHIBITED)
                self.assertTrue(new_risk_buy_prohibited(result))
                self.assertTrue(
                    set(result.reason_codes)
                    & {
                        "DAILY_LOSS_UNKNOWN_FAIL_CLOSED",
                        "SNAPSHOT_VALIDATION_FAIL_CLOSED",
                    }
                )

        # Legitimate formula present but equity missing → invalid, not omitted axis.
        missing_equity = {
            "account_new_risk_snapshot": {
                "observation_status": "COMPLETE",
                "reconciliation_status": "VERIFIED",
                "circuit_breaker_state": "CLOSED",
                "daily_loss_usd": 0.0,
            },
        }
        legal = {"pct_max": 0.05, "pct_min": 0.01, "equity_scale_usd": 2000.0}
        target = json.dumps(
            {"runtime_risk_limits": {"max_daily_loss_equity_formula": legal}}
        )
        with patch.dict(os.environ, {"RUNTIME_TARGET_JSON": target}, clear=False):
            with patch(
                "charles_schwab_platform.application.account_new_risk_gate_support.resolve_production_drift_status_from_store",
                return_value=None,
            ):
                resolution = resolve_max_daily_loss_resolution(missing_equity)
                result = evaluate_portfolio_new_risk_admission(missing_equity)
        self.assertEqual(resolution.status, "invalid")
        self.assertEqual(result.disposition, NewRiskDisposition.NEW_RISK_PROHIBITED)
        self.assertTrue(new_risk_buy_prohibited(result))

        # Truly absent daily-loss config remains optional (no invented axis).
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("RUNTIME_TARGET_JSON", None)
            with patch(
                "charles_schwab_platform.application.account_new_risk_gate_support.resolve_production_drift_status_from_store",
                return_value=None,
            ):
                resolution = resolve_max_daily_loss_resolution(healthy)
                result = evaluate_portfolio_new_risk_admission(healthy)
        self.assertEqual(resolution.status, "absent")
        self.assertEqual(result.disposition, NewRiskDisposition.ALLOW_NEW_RISK)

    def test_equity_schedule_uses_larger_pct_for_small_account(self) -> None:
        from charles_schwab_platform.application.account_new_risk_gate_support import (
            resolve_max_daily_loss_usd,
            resolve_max_daily_loss_usd_from_equity_schedule,
        )

        schedule = [
            {"equity_lte_usd": 500, "max_daily_loss_pct": 0.05},
            {"equity_lte_usd": 5000, "max_daily_loss_pct": 0.02},
            {"max_daily_loss_pct": 0.01},
        ]
        self.assertAlmostEqual(
            resolve_max_daily_loss_usd_from_equity_schedule(400.0, schedule) or 0.0,
            20.0,
        )
        self.assertAlmostEqual(
            resolve_max_daily_loss_usd_from_equity_schedule(2000.0, schedule) or 0.0,
            40.0,
        )
        self.assertAlmostEqual(
            resolve_max_daily_loss_usd_from_equity_schedule(20_000.0, schedule) or 0.0,
            200.0,
        )

        portfolio = {
            "total_equity": 400.0,
            "metadata": {"total_equity_source": "broker_liquidation_value"},
            "account_new_risk_snapshot": {
                "daily_loss_usd": 25.0,
                "daily_loss_baseline_equity_usd": 400.0,
            },
        }
        target = json.dumps(
            {
                "runtime_risk_limits": {
                    "max_daily_loss_equity_schedule": schedule,
                }
            }
        )
        with patch.dict(os.environ, {"RUNTIME_TARGET_JSON": target}, clear=False):
            with patch(
                "charles_schwab_platform.application.account_new_risk_gate_support.resolve_production_drift_status_from_store",
                return_value=None,
            ):
                self.assertAlmostEqual(resolve_max_daily_loss_usd(portfolio) or 0.0, 20.0)
                result = evaluate_portfolio_new_risk_admission(portfolio)
        self.assertEqual(result.disposition, NewRiskDisposition.NEW_RISK_PROHIBITED)
        self.assertIn("DAILY_LOSS_LIMIT_EXCEEDED", result.reason_codes)

    def test_snapshot_maps_production_drift_status_from_account_new_risk_snapshot(self) -> None:
        snapshot = build_snapshot_from_portfolio(
            {
                "total_equity": 10_000.0,
                "account_new_risk_snapshot": {"production_drift_status": "review"},
            }
        )
        self.assertEqual(snapshot.production_drift_status, "review")

    def test_production_drift_review_prohibits_new_risk(self) -> None:
        portfolio = {
            "total_equity": 50_000.0,
            "metadata": {"total_equity_source": "broker_liquidation_value"},
            "account_new_risk_snapshot": {"production_drift_status": "review"},
        }
        result = evaluate_portfolio_new_risk_admission(portfolio)
        self.assertEqual(result.disposition, NewRiskDisposition.NEW_RISK_PROHIBITED)
        self.assertIn("PRODUCTION_DRIFT_REVIEW", result.reason_codes)

    def test_production_drift_critical_prohibits_new_risk(self) -> None:
        portfolio = {
            "total_equity": 50_000.0,
            "metadata": {"total_equity_source": "broker_liquidation_value"},
            "account_new_risk_snapshot": {"production_drift_status": "critical"},
        }
        result = evaluate_portfolio_new_risk_admission(portfolio)
        self.assertEqual(result.disposition, NewRiskDisposition.NEW_RISK_PROHIBITED)
        self.assertIn("PRODUCTION_DRIFT_CRITICAL", result.reason_codes)

    def test_production_drift_invalid_status_prohibits_new_risk(self) -> None:
        portfolio = {
            "total_equity": 50_000.0,
            "metadata": {"total_equity_source": "broker_liquidation_value"},
            "account_new_risk_snapshot": {"production_drift_status": "invalid"},
        }
        result = evaluate_portfolio_new_risk_admission(portfolio)
        self.assertEqual(result.disposition, NewRiskDisposition.NEW_RISK_PROHIBITED)
        self.assertIn("PRODUCTION_DRIFT_STATUS_INVALID_FAIL_CLOSED", result.reason_codes)

    def test_production_drift_status_prefers_account_snapshot_over_portfolio(self) -> None:
        portfolio = {
            "total_equity": 50_000.0,
            "metadata": {"total_equity_source": "broker_liquidation_value"},
            "production_drift_status": "healthy",
            "account_new_risk_snapshot": {"production_drift_status": "critical"},
        }
        result = evaluate_portfolio_new_risk_admission(portfolio)
        self.assertEqual(result.disposition, NewRiskDisposition.NEW_RISK_PROHIBITED)
        self.assertIn("PRODUCTION_DRIFT_CRITICAL", result.reason_codes)

    def test_production_drift_status_falls_back_to_portfolio(self) -> None:
        portfolio = {
            "total_equity": 50_000.0,
            "metadata": {"total_equity_source": "broker_liquidation_value"},
            "production_drift_status": "review",
        }
        result = evaluate_portfolio_new_risk_admission(portfolio)
        self.assertEqual(result.disposition, NewRiskDisposition.NEW_RISK_PROHIBITED)
        self.assertIn("PRODUCTION_DRIFT_REVIEW", result.reason_codes)

    def test_absent_production_drift_status_still_allows_when_healthy(self) -> None:
        portfolio = {
            "total_equity": 50_000.0,
            "metadata": {"total_equity_source": "broker_liquidation_value"},
        }
        with patch(
            "charles_schwab_platform.application.account_new_risk_gate_support.resolve_production_drift_status_from_store",
            return_value=None,
        ):
            result = evaluate_portfolio_new_risk_admission(portfolio)
        self.assertEqual(result.disposition, NewRiskDisposition.ALLOW_NEW_RISK)

    def test_store_critical_production_drift_prohibits_when_status_absent(self) -> None:
        portfolio = {
            "total_equity": 50_000.0,
            "metadata": {"total_equity_source": "broker_liquidation_value"},
        }
        with patch(
            "charles_schwab_platform.application.account_new_risk_gate_support.resolve_production_drift_status_from_store",
            return_value="critical",
        ) as store_resolver:
            result = evaluate_portfolio_new_risk_admission(portfolio)
        store_resolver.assert_called_once()
        self.assertEqual(result.disposition, NewRiskDisposition.NEW_RISK_PROHIBITED)
        self.assertIn("PRODUCTION_DRIFT_CRITICAL", result.reason_codes)

    def test_explicit_production_drift_status_skips_store_lookup(self) -> None:
        portfolio = {
            "total_equity": 50_000.0,
            "metadata": {"total_equity_source": "broker_liquidation_value"},
            "account_new_risk_snapshot": {"production_drift_status": "critical"},
        }
        with patch(
            "charles_schwab_platform.application.account_new_risk_gate_support.resolve_production_drift_status_from_store",
            return_value="review",
        ) as store_resolver:
            result = evaluate_portfolio_new_risk_admission(portfolio)
        store_resolver.assert_not_called()
        self.assertEqual(result.disposition, NewRiskDisposition.NEW_RISK_PROHIBITED)
        self.assertIn("PRODUCTION_DRIFT_CRITICAL", result.reason_codes)

    def test_rebalance_policy_a_store_read_is_fail_soft_when_unbound(self) -> None:
        """Gate may read PerformanceStore; unbound/empty probe must not invent bans."""
        plan = {
            "account_hash": "demo",
            "allocation": {
                "target_mode": "value",
                "strategy_symbols": (),
                "risk_symbols": (),
                "income_symbols": (),
                "safe_haven_symbols": (),
                "targets": {},
            },
            "portfolio": {
                "metadata": {
                    "strategy_domain": "us_equity",
                    "total_equity_source": "broker_liquidation_value",
                },
                "market_values": {},
                "quantities": {},
                "portfolio_rows": (),
                "total_equity": 50_000.0,
                "liquid_cash": 50_000.0,
                "cash_sweep_symbol": None,
            },
            "execution": {
                "trade_threshold_value": 10.0,
                "reserved_cash": 0.0,
                "signal_display": "No trade",
                "dashboard_text": "dashboard",
                "separator": "---",
                "signal_date": "2026-09-17",
                "effective_date": "2026-09-18",
            },
        }
        snapshot = PortfolioSnapshot(
            as_of="2026-09-17",
            total_equity=50_000.0,
            buying_power=50_000.0,
            positions=(),
            metadata={},
        )
        resolver = patch(
            "charles_schwab_platform.application.account_new_risk_gate_support.resolve_production_drift_status_from_store",
            return_value=None,
        )
        with resolver as store_resolver:
            result = run_strategy_core(
                runtime=SchwabRebalanceRuntime(
                    fetch_reference_history=lambda: [],
                    portfolio_port=CallablePortfolioPort(lambda: snapshot),
                    market_data_port=CallableMarketDataPort(quote_loader=lambda _symbol: None),
                    resolve_rebalance_plan=lambda **_kwargs: plan,
                    notifications=CallableNotificationPort(lambda _message: None),
                    execution_port_factory=lambda _account_hash: CallableExecutionPort(
                        lambda _order_intent: None
                    ),
                ),
                config=SchwabRebalanceConfig(
                    translator=build_translator("en"),
                    strategy_display_name="Demo",
                    limit_buy_premium=1.0,
                    sell_settle_delay_sec=0.0,
                    strategy_profile="demo_profile",
                ),
            )

        store_resolver.assert_called()
        self.assertNotIn(
            "production_drift_status",
            result.portfolio["account_new_risk_snapshot"],
        )

    def test_combined_scale_halves_allocation_targets(self) -> None:
        scaled = apply_combined_scale_to_allocation_targets(
            {"targets": {"SOXL": 0.6, "SOXX": 0.4}},
            0.5,
        )
        self.assertEqual(scaled["targets"], {"SOXL": 0.3, "SOXX": 0.2})

    def test_missing_combined_scale_leaves_targets(self) -> None:
        allocation = {"targets": {"SOXL": 0.6}}
        self.assertEqual(
            apply_combined_scale_to_allocation_targets(allocation, None)["targets"],
            {"SOXL": 0.6},
        )

    def test_attention_notify_on_new_risk_prohibit_dedupes(self) -> None:
        reset_attention_sent_keys_for_tests()
        portfolio = {
            "total_equity": 50_000.0,
            "strategy_profile": "soxl_soxx_trend_income",
            "account_new_risk_snapshot": {
                "production_drift_status": "critical",
            },
        }
        plan = {"account_hash": "FAKE0002"}
        admission = evaluate_portfolio_new_risk_admission(portfolio)
        self.assertTrue(new_risk_buy_prohibited(admission))
        self.assertIn("PRODUCTION_DRIFT_CRITICAL", admission.reason_codes)
        snapshot = build_snapshot_from_portfolio(portfolio)
        self.assertEqual(snapshot.production_drift_status, "critical")
        payloads: list[str] = []

        def _sender(*, text: str, alert_key: str | None = None, **_kwargs) -> bool:
            payloads.append(text)
            return True

        with unittest.mock.patch.dict(os.environ, {"NOTIFY_LANG": "zh"}, clear=False):
            counts = maybe_publish_attention_for_admission(
                admission,
                portfolio=portfolio,
                plan=plan,
                snapshot=snapshot,
                telegram_sender=_sender,
                log_message=lambda *_a, **_k: None,
            )
        self.assertEqual(counts.get("sent"), 1)
        self.assertEqual(len(payloads), 1)
        text = payloads[0]
        self.assertNotIn("FAKE0002", text)
        self.assertIn("生产偏离严重", text)
        self.assertNotIn("原因：new_risk_prohibited", text)
        self.assertIn("打开管理站处理恢复", text)
        self.assertNotIn("accept ≠ live", text)
        counts2 = maybe_publish_attention_for_admission(
            admission,
            portfolio=portfolio,
            plan=plan,
            snapshot=snapshot,
            telegram_sender=_sender,
            log_message=lambda *_a, **_k: None,
        )
        self.assertEqual(counts2.get("sent"), 0)
        self.assertEqual(counts2.get("skipped"), 1)
        self.assertEqual(len(payloads), 1)



class AccountNewRiskGateExecutionCycleTests(unittest.TestCase):
    def tearDown(self) -> None:
        set_cycle_snapshot(None)
        reset_attention_sent_keys_for_tests()
        os.environ.pop(ACCOUNT_NEW_RISK_GATE_ENV, None)
        os.environ.pop("RUNTIME_TARGET_JSON", None)
        os.environ.pop("QSL_RUNTIME_TARGET_JSON", None)
        os.environ.pop("SCHWAB_MAX_DAILY_LOSS_USD", None)
        os.environ.pop("MAX_DAILY_LOSS_USD", None)
        os.environ.pop("FUSE_READBACK_MODE", None)
        os.environ.pop("FUSE_TRADE_DATE", None)
        os.environ.pop("FUSE_OBSERVE_UNTIL", None)
        os.environ.pop("SCHWAB_MARKET_TIMEZONE", None)
        os.environ.pop("SCHWAB_MARKET", None)
        os.environ.pop("MARKET_TIMEZONE", None)
        os.environ.pop("MARKET", None)

    def _run_buy_cycle(self, *, portfolio_overrides=None):
        submitted_orders = []
        plan = {
            "account_hash": "demo",
            "allocation": {
                "target_mode": "value",
                "strategy_symbols": ("SOXL",),
                "risk_symbols": ("SOXL",),
                "income_symbols": (),
                "safe_haven_symbols": (),
                "targets": {"SOXL": 400.0},
            },
            "portfolio": {
                "market_values": {"SOXL": 0.0},
                "quantities": {"SOXL": 0},
                "total_equity": 50_000.0,
                "liquid_cash": 500.0,
                "cash_sweep_symbol": None,
            },
            "execution": {
                "trade_threshold_value": 10.0,
                "reserved_cash": 0.0,
            },
        }
        if portfolio_overrides:
            plan["portfolio"].update(portfolio_overrides)

        return execute_rebalance_cycle(
            client=object(),
            plan=plan,
            portfolio=plan["portfolio"],
            execution=plan["execution"],
            allocation=plan["allocation"],
            fetch_managed_snapshot=lambda _client: None,
            market_data_port=CallableMarketDataPort(
                quote_loader=lambda symbol: QuoteSnapshot(
                    symbol=symbol,
                    as_of="2026-08-24",
                    last_price=100.0,
                    ask_price=100.0,
                )
            ),
            load_plan=lambda _snapshot: (
                plan,
                plan["portfolio"],
                plan["execution"],
                plan["allocation"],
            ),
            execution_port=CallableExecutionPort(submitted_orders.append),
            translator=build_translator("en"),
            limit_buy_premium=1.0,
            sell_settle_delay_sec=0,
            publish_order_issue=lambda _message: None,
        ), submitted_orders

    def test_execution_cycle_blocks_buys_when_equity_missing(self) -> None:
        result, submitted_orders = self._run_buy_cycle(
            portfolio_overrides={
                "total_equity": None,
            }
        )
        self.assertEqual(submitted_orders, [])
        self.assertEqual(
            result.portfolio["account_new_risk_snapshot"]["observation_status"],
            "UNAVAILABLE",
        )
        self.assertTrue(any("Account new-risk gate" in log for log in result.trade_logs))


    def test_execution_cycle_blocks_buys_when_production_drift_review(self) -> None:
        result, submitted_orders = self._run_buy_cycle(
            portfolio_overrides={
                "account_new_risk_snapshot": {
                    "observation_status": "COMPLETE",
                    "reconciliation_status": "VERIFIED",
                    "circuit_breaker_state": "CLOSED",
                    "production_drift_status": "review",
                },
            }
        )
        self.assertEqual(submitted_orders, [])
        self.assertTrue(any("Account new-risk gate" in log for log in result.trade_logs))
        self.assertTrue(any("NEW_RISK_PROHIBITED" in log for log in result.trade_logs))

    def test_execution_cycle_zero_buy_submit_when_equity_formula_invalid(self) -> None:
        """Explicit illegal formula must not omit the daily-loss axis and allow buys."""
        formula = {"pct_max": 0.05, "pct_min": 0.01, "equity_scale_usd": 0}
        target = json.dumps(
            {"runtime_risk_limits": {"max_daily_loss_equity_formula": formula}}
        )
        with patch.dict(os.environ, {"RUNTIME_TARGET_JSON": target}, clear=False):
            with patch(
                "charles_schwab_platform.application.execution_service.attach_daily_loss_fact_to_portfolio",
                side_effect=lambda portfolio, **_kwargs: dict(portfolio),
            ):
                with patch(
                    "charles_schwab_platform.application.account_new_risk_gate_support.resolve_production_drift_status_from_store",
                    return_value=None,
                ):
                    _result, submitted_orders = self._run_buy_cycle(
                        portfolio_overrides={
                            "total_equity": 2000.0,
                            "account_new_risk_snapshot": {
                                "observation_status": "COMPLETE",
                                "reconciliation_status": "VERIFIED",
                                "circuit_breaker_state": "CLOSED",
                                "daily_loss_usd": 0.0,
                                "daily_loss_baseline_equity_usd": 2000.0,
                            },
                        }
                    )
        self.assertEqual(submitted_orders, [])
        self.assertTrue(any("NEW_RISK_PROHIBITED" in log for log in _result.trade_logs))

    def test_execution_cycle_zero_buy_submit_when_daily_loss_fact_omitted(self) -> None:
        """F2: configured limit + omitted/unverified daily-loss fact → zero buy submit."""

        def _omit_unverified_fact(portfolio, **_kwargs):
            out = dict(portfolio)
            snap = dict(out.get("account_new_risk_snapshot") or {})
            snap["max_daily_loss_usd"] = 100.0
            snap.pop("daily_loss_usd", None)
            out["account_new_risk_snapshot"] = snap
            return out

        with patch(
            "charles_schwab_platform.application.execution_service.attach_daily_loss_fact_to_portfolio",
            side_effect=_omit_unverified_fact,
        ):
            with patch(
                "charles_schwab_platform.application.account_new_risk_gate_support.resolve_production_drift_status_from_store",
                return_value=None,
            ):
                result, submitted_orders = self._run_buy_cycle(
                    portfolio_overrides={
                        "total_equity": 50_000.0,
                        "account_new_risk_snapshot": {
                            "observation_status": "COMPLETE",
                            "reconciliation_status": "VERIFIED",
                            "circuit_breaker_state": "CLOSED",
                        },
                    }
                )
        self.assertEqual(submitted_orders, [])
        self.assertTrue(any("NEW_RISK_PROHIBITED" in log for log in result.trade_logs))
        self.assertTrue(
            any("DAILY_LOSS_UNKNOWN_FAIL_CLOSED" in log for log in result.trade_logs)
        )

    def test_execution_cycle_passes_plan_account_hash_to_daily_loss_attach(self) -> None:
        """C1: attach must receive plan account_hash (same identity as order submit)."""
        captured: dict[str, object] = {}

        def _capture_attach(portfolio, **kwargs):
            captured["expected_account_hash"] = kwargs.get("expected_account_hash")
            return dict(portfolio)

        with patch(
            "charles_schwab_platform.application.execution_service.attach_daily_loss_fact_to_portfolio",
            side_effect=_capture_attach,
        ):
            with patch(
                "charles_schwab_platform.application.account_new_risk_gate_support.resolve_production_drift_status_from_store",
                return_value=None,
            ):
                _result, _submitted = self._run_buy_cycle(
                    portfolio_overrides={
                        "account_new_risk_snapshot": {
                            "observation_status": "COMPLETE",
                            "reconciliation_status": "VERIFIED",
                            "circuit_breaker_state": "CLOSED",
                        },
                    }
                )
        self.assertEqual(captured.get("expected_account_hash"), "demo")

    def test_execution_cycle_allows_buys_when_healthy(self) -> None:
        result, submitted_orders = self._run_buy_cycle(
            portfolio_overrides={
                "account_new_risk_snapshot": {
                    "observation_status": "COMPLETE",
                    "reconciliation_status": "VERIFIED",
                    "circuit_breaker_state": "CLOSED",
                },
            }
        )
        self.assertEqual(len(submitted_orders), 1)
        self.assertEqual(str(getattr(submitted_orders[0], "side", "")).lower(), "buy")
        self.assertTrue(any("disposition=ALLOW_NEW_RISK" in log for log in result.trade_logs))
        self.assertFalse(any("NEW_RISK_PROHIBITED" in log for log in result.trade_logs))

    def test_execution_cycle_prints_gate_axes_to_stdout(self) -> None:
        from io import StringIO
        from contextlib import redirect_stdout

        buf = StringIO()
        with redirect_stdout(buf):
            result, _submitted = self._run_buy_cycle(
                portfolio_overrides={
                    "account_new_risk_snapshot": {
                        "observation_status": "COMPLETE",
                        "reconciliation_status": "VERIFIED",
                        "circuit_breaker_state": "CLOSED",
                    },
                }
            )
        printed = buf.getvalue()
        self.assertIn("[Account new-risk gate]", printed)
        self.assertIn("observation=COMPLETE", printed)
        self.assertIn("reconciliation=VERIFIED", printed)
        self.assertIn("breaker=CLOSED", printed)
        self.assertTrue(any("disposition=ALLOW_NEW_RISK" in log for log in result.trade_logs))

    def test_execution_cycle_scales_targets_for_half_combined_scale(self) -> None:
        result, submitted_orders = self._run_buy_cycle(
            portfolio_overrides={
                "total_equity": 40_000.0,
                "account_new_risk_snapshot": {
                    "observation_status": "COMPLETE",
                    "reconciliation_status": "VERIFIED",
                    "circuit_breaker_state": "CLOSED",
                    "drawdown_from_peak": 0.075,
                },
            }
        )
        self.assertTrue(
            any("applied_to_allocation_targets" in log for log in result.trade_logs)
        )
        self.assertEqual(len(submitted_orders), 1)
        # Target value path: half envelope scale → half buy size from full target.
        self.assertEqual(submitted_orders[0].quantity, 2)

    def _run_synthetic_sell_cycle(self, *, resource_case):
        from dataclasses import replace
        from tempfile import TemporaryDirectory
        from quant_platform_kit.common.models import OrderIntent
        from test_rebalance_service import synthetic_sell_session

        submitted_orders = []
        plan = {
            "account_hash": "demo",
            "allocation": {
                "target_mode": "value",
                "strategy_symbols": ("SOXL",),
                "risk_symbols": ("SOXL",),
                "income_symbols": (),
                "safe_haven_symbols": (),
                "targets": {"SOXL": 0.0},
            },
            "portfolio": {
                "market_values": {"SOXL": 400.0},
                "quantities": {"SOXL": 4},
                "total_equity": None,
                "liquid_cash": 100.0,
                "cash_sweep_symbol": None,
            },
            "execution": {
                "trade_threshold_value": 10.0,
                "reserved_cash": 0.0,
                "signal_date": "2026-08-24",
                "effective_date": "2026-08-24",
                "execution_timing_contract": "same_session",
            },
        }
        # Explicit offline, single-proposal resource assumption; no production
        # producer/adoption claim, and no change to the shared fixture default.
        root = Path(self.enterContext(TemporaryDirectory()))
        native, session = synthetic_sell_session(root, plan, OrderIntent("SOXL", "sell", 4))
        if resource_case == "absent_context":
            session = None
        elif resource_case == "missing_proof":
            session.context = replace(session.context, resource_facts=None)
        elif resource_case in {"missing_sellable", "missing_original_obligations"}:
            facts = dict(session.context.resource_facts)
            if resource_case == "missing_sellable":
                facts["sellable_quantities"] = {}
            else:
                del facts["complete_original_obligations"]
            session.context = replace(session.context, resource_facts=facts)
        elif resource_case == "missing_plan_quantity":
            del plan["portfolio"]["quantities"]["SOXL"]
        else:
            self.assertEqual(resource_case, "complete")
        result = execute_rebalance_cycle(
            client=object(),
            plan=plan,
            portfolio=plan["portfolio"],
            execution=plan["execution"],
            allocation=plan["allocation"],
            fetch_managed_snapshot=lambda _client: None,
            market_data_port=CallableMarketDataPort(
                quote_loader=lambda symbol: QuoteSnapshot(
                    symbol=symbol,
                    as_of="2026-08-24",
                    last_price=100.0,
                    ask_price=100.0,
                )
            ),
            load_plan=lambda _snapshot: (
                plan,
                plan["portfolio"],
                plan["execution"],
                plan["allocation"],
            ),
            execution_port=CallableExecutionPort(submitted_orders.append),
            translator=build_translator("en"),
            limit_buy_premium=1.0,
            sell_settle_delay_sec=0,
            publish_order_issue=lambda _message: None,
            intent_continuity=session,
        )
        self.assertIn("account_new_risk_gate", result.execution["notification_attention_reason_codes"])
        self.assertTrue(new_risk_buy_prohibited(evaluate_portfolio_new_risk_admission(plan["portfolio"])))
        return result, submitted_orders, native, session

    def test_execution_cycle_allows_sell_when_buy_prohibited(self) -> None:
        result, submitted_orders, native, session = self._run_synthetic_sell_cycle(resource_case="complete")
        self.assertEqual(len(submitted_orders), 1)
        self.assertEqual(str(getattr(submitted_orders[0], "side", "")).lower(), "sell")
        self.assertEqual(submitted_orders[0].quantity, 4)
        self.assertEqual(len(session.current), 1)
        self.assertEqual(session.current[0].intent["routing_account_hash"], "demo")
        self.assertEqual(native.context.resource_facts["complete_original_obligations"], [])
        # The original append-only fake returns no ACK. Its one real transport
        # call therefore remains uncertain, never a fill or released resource.
        self.assertEqual(result.execution["execution_status"], "pending_reconciliation")
        self.assertEqual(native.store.events(session.current[0])[-1].state.value, "reconciliation_required")

    def test_execution_cycle_refuses_unproven_sell_when_buy_prohibited(self) -> None:
        for resource_case in ("absent_context", "missing_proof", "missing_sellable",
                              "missing_original_obligations", "missing_plan_quantity"):
            with self.subTest(resource_case=resource_case):
                result, submitted_orders, native, session = self._run_synthetic_sell_cycle(resource_case=resource_case)
                self.assertEqual(submitted_orders, [])
                self.assertEqual(result.submitted_orders, ())
                if resource_case == "missing_plan_quantity":
                    self.assertEqual(session.current, [])
                    self.assertEqual(json.loads(native.locator.read_registered().payload_json)["references"], [])
                else:
                    self.assertFalse(result.execution["broker_submission_done"])
                    self.assertIn("sell_resource_evidence_required", result.execution["notification_attention_reason_codes"])

    def test_gate_disabled_via_env_skips_buy_block(self) -> None:
        os.environ[ACCOUNT_NEW_RISK_GATE_ENV] = "0"
        result, submitted_orders = self._run_buy_cycle(
            portfolio_overrides={
                "total_equity": None,
            }
        )
        self.assertEqual(len(submitted_orders), 1)
        self.assertEqual(str(getattr(submitted_orders[0], "side", "")).lower(), "buy")
        self.assertFalse(any("Account new-risk gate" in log for log in result.trade_logs))


    def test_invalid_vol_does_not_liquidate_existing_target(self) -> None:
        result, orders = self._run_buy_cycle(portfolio_overrides={
            "market_values": {"SOXL": 400.0}, "quantities": {"SOXL": 4},
            "realized_vol": float("nan"),
        })
        self.assertEqual(orders, [])
        self.assertTrue(any("NEW_RISK_PROHIBITED" in log for log in result.trade_logs))


    def test_no_target_hard_brake_requires_registered_continuity(self) -> None:
        submitted_orders = []
        plan = {
            "account_hash": "demo",
            "allocation": {
                "target_mode": "value",
                "strategy_symbols": (),
                "risk_symbols": (),
                "income_symbols": (),
                "safe_haven_symbols": (),
                "targets": {},
            },
            "portfolio": {
                "market_values": {"SOXL": 400.0},
                "quantities": {"SOXL": 4},
                "total_equity": 40000,
                "peak_equity_usd": 50000,
                "realized_vol": float("nan"),
                "liquid_cash": 100.0,
                "cash_sweep_symbol": None,
            },
            "execution": {
                "trade_threshold_value": 10.0,
                "reserved_cash": 0.0,
            },
        }
        result = execute_rebalance_cycle(
            client=object(),
            plan=plan,
            portfolio=plan["portfolio"],
            execution=plan["execution"],
            allocation=plan["allocation"],
            fetch_managed_snapshot=lambda _client: None,
            market_data_port=CallableMarketDataPort(
                quote_loader=lambda symbol: QuoteSnapshot(
                    symbol=symbol,
                    as_of="2026-08-24",
                    last_price=100.0,
                    ask_price=100.0,
                )
            ),
            load_plan=lambda _snapshot: (
                plan,
                plan["portfolio"],
                plan["execution"],
                plan["allocation"],
            ),
            execution_port=CallableExecutionPort(submitted_orders.append),
            translator=build_translator("en"),
            limit_buy_premium=1.0,
            sell_settle_delay_sec=0,
            publish_order_issue=lambda _message: None,
        )
        self.assertEqual(submitted_orders, [])
        self.assertTrue(any("Account hard brake observed" in line for line in result.trade_logs))


def _clean_fuse_record(trade_date: str, *, fuse_latched: bool = False) -> dict:
    return {
        "trade_date": trade_date,
        "session_allowed": True,
        "session_state": "regular",
        "fuse_latched": fuse_latched,
        "fuse_level": "L1" if fuse_latched else "CLEAR",
        "blocks_orders": fuse_latched,
        "blocks_eligibility": fuse_latched,
        "calendar_version": "synthetic-calendar-v1",
        "spec_digest": "synthetic-spec-digest-001",
    }


class Fuse2ReadbackSchwabTests(unittest.TestCase):
    def tearDown(self) -> None:
        set_cycle_snapshot(None)
        reset_attention_sent_keys_for_tests()
        for key in (
            ACCOUNT_NEW_RISK_GATE_ENV,
            "RUNTIME_TARGET_JSON",
            "QSL_RUNTIME_TARGET_JSON",
            "FUSE_READBACK_MODE",
            "FUSE_TRADE_DATE",
            "FUSE_OBSERVE_UNTIL",
            "FUSE_READBACK_STATE_PATH",
            "FUSE_READBACK_STATE_URI",
            "SCHWAB_MARKET_TIMEZONE",
            "SCHWAB_MARKET",
            "MARKET_TIMEZONE",
            "MARKET",
        ):
            os.environ.pop(key, None)

    def test_fuse2_enforce_observe_expired_and_legacy_gate_bypass(self) -> None:
        from charles_schwab_platform.application import account_new_risk_gate_support as gate

        base_portfolio = {
            "total_equity": 50_000.0,
            "peak_equity_usd": 50_000.0,
            "metadata": {"total_equity_source": "broker_liquidation_value"},
        }
        with patch.object(gate, "resolve_production_drift_status_from_store", return_value=None):
            with patch.object(gate, "_current_fuse_trade_date", return_value="2026-11-27"):
                # Clean FUSE readback allows new risk.
                clean = {**base_portfolio, "fuse_readback": _clean_fuse_record("2026-11-27")}
                self.assertEqual(
                    evaluate_portfolio_new_risk_admission(clean).disposition,
                    NewRiskDisposition.ALLOW_NEW_RISK,
                )
                # Latched FUSE blocks even if ACCOUNT_NEW_RISK_GATE=0.
                os.environ[ACCOUNT_NEW_RISK_GATE_ENV] = "0"
                latched = {
                    **base_portfolio,
                    "fuse_readback": _clean_fuse_record("2026-11-27", fuse_latched=True),
                }
                self.assertTrue(gate.is_effective_new_risk_gate_enabled(latched))
                res_latched = evaluate_portfolio_new_risk_admission(latched)
                self.assertEqual(res_latched.disposition, NewRiskDisposition.NEW_RISK_PROHIBITED)
                self.assertIn("FUSE_LATCHED_BLOCKED", res_latched.reason_codes)

                # Stale FUSE readback under observe mode allows with telemetry.
                os.environ[ACCOUNT_NEW_RISK_GATE_ENV] = "1"
                os.environ["FUSE_READBACK_MODE"] = "observe"
                os.environ["FUSE_OBSERVE_UNTIL"] = "2026-12-11"
                stale = {**base_portfolio, "fuse_readback": _clean_fuse_record("2026-11-25")}
                res_observe = evaluate_portfolio_new_risk_admission(stale)
                self.assertEqual(res_observe.disposition, NewRiskDisposition.ALLOW_NEW_RISK)
                telemetry = gate.fuse_telemetry_from_admission(res_observe)
                self.assertEqual(telemetry["fuse_readback_effective_mode"], "observe")
                self.assertTrue(telemetry["fuse_readback_would_block"])
                self.assertIn("FUSE_READBACK_STALE_FAIL_CLOSED", telemetry["fuse_readback_reason_codes"])

                # Disabling ACCOUNT_NEW_RISK_GATE=0 still blocks tighter even during observe mode.
                os.environ[ACCOUNT_NEW_RISK_GATE_ENV] = "0"
                res_observe_disabled = evaluate_portfolio_new_risk_admission(stale)
                self.assertEqual(res_observe_disabled.disposition, NewRiskDisposition.NEW_RISK_PROHIBITED)
                self.assertIn("LEGACY_NEW_RISK_SWITCH_DISABLED", res_observe_disabled.reason_codes)

            # Expired observe window escalates to enforce.
            os.environ[ACCOUNT_NEW_RISK_GATE_ENV] = "1"
            with patch.object(gate, "_current_fuse_trade_date", return_value="2026-12-15"):
                res_expired = evaluate_portfolio_new_risk_admission(stale)
                self.assertEqual(res_expired.disposition, NewRiskDisposition.NEW_RISK_PROHIBITED)
                self.assertEqual(res_expired.fuse_decision.effective_mode, "enforce")
                self.assertTrue(res_expired.fuse_decision.observe_window_expired)
                self.assertIn("FUSE_READBACK_STALE_FAIL_CLOSED", res_expired.reason_codes)

    def test_fuse2_account_precedence_and_legacy_off_caller(self) -> None:
        from charles_schwab_platform.application import account_new_risk_gate_support as gate

        # Legacy FUSE-off + ACCOUNT_NEW_RISK_GATE=0 stays disabled even with FUSE_TRADE_DATE absent.
        os.environ[ACCOUNT_NEW_RISK_GATE_ENV] = "0"
        self.assertFalse(gate.is_effective_new_risk_gate_enabled({"total_equity": 50_000.0}))

        os.environ[ACCOUNT_NEW_RISK_GATE_ENV] = "1"
        with patch.object(gate, "resolve_production_drift_status_from_store", return_value=None):
            with patch.object(gate, "_current_fuse_trade_date", return_value="2026-11-27"):
                # Native None fuse_readback must override a clean projection cache and fail closed.
                override_none = {
                    "total_equity": 50_000.0,
                    "peak_equity_usd": 50_000.0,
                    "fuse_readback": None,
                    "account_new_risk_snapshot": {
                        "fuse_readback": _clean_fuse_record("2026-11-27"),
                    },
                }
                res_none = evaluate_portfolio_new_risk_admission(override_none)
                self.assertEqual(res_none.disposition, NewRiskDisposition.NEW_RISK_PROHIBITED)
                self.assertIn("FUSE_READBACK_MISSING_FAIL_CLOSED", res_none.reason_codes)

                # Native latched overrides clean projection cache.
                override_latched = {
                    "total_equity": 50_000.0,
                    "peak_equity_usd": 50_000.0,
                    "fuse_readback": _clean_fuse_record("2026-11-27", fuse_latched=True),
                    "account_new_risk_snapshot": {
                        "fuse_readback": _clean_fuse_record("2026-11-27"),
                    },
                }
                res_latched = evaluate_portfolio_new_risk_admission(override_latched)
                self.assertEqual(res_latched.disposition, NewRiskDisposition.NEW_RISK_PROHIBITED)
                self.assertIn("FUSE_LATCHED_BLOCKED", res_latched.reason_codes)

    def test_fuse2_cycle_timezone_midcycle_observe_removal_and_execution_cycle(self) -> None:
        from charles_schwab_platform.application import account_new_risk_gate_support as gate

        os.environ["QSL_RUNTIME_TARGET_JSON"] = '{"market": "HK"}'
        self.assertEqual(gate._resolve_fuse_market_timezone(), "Asia/Hong_Kong")
        os.environ["SCHWAB_MARKET"] = "US"
        self.assertEqual(gate._resolve_fuse_market_timezone(), "America/New_York")
        os.environ.pop("QSL_RUNTIME_TARGET_JSON", None)
        os.environ.pop("SCHWAB_MARKET", None)

        observed_tz: list[str | None] = []
        orig_trade_date = gate._current_fuse_trade_date
        with patch.object(gate, "resolve_production_drift_status_from_store", return_value=None):
            with patch.object(
                gate,
                "_current_fuse_trade_date",
                side_effect=lambda *a, **kw: observed_tz.append(kw.get("market_timezone")) or "2026-12-09",
            ):
                with gate.account_new_risk_gate_cycle(
                    {
                        "total_equity": 50_000.0,
                        "peak_equity_usd": 50_000.0,
                        "market_timezone": "Asia/Hong_Kong",
                        "fuse_readback": _clean_fuse_record("2026-12-09"),
                    }
                ):
                    gate.evaluate_cycle_new_risk_admission()
        self.assertEqual(observed_tz[-1], "Asia/Hong_Kong")
        self.assertIs(gate._current_fuse_trade_date, orig_trade_date)

        # Removing observe mid-cycle promotes evaluate_cycle_new_risk_admission to enforce immediately.
        os.environ[ACCOUNT_NEW_RISK_GATE_ENV] = "0"
        os.environ["FUSE_READBACK_MODE"] = "observe"
        os.environ["FUSE_OBSERVE_UNTIL"] = "2026-12-11"
        with patch.object(gate, "resolve_production_drift_status_from_store", return_value=None):
            with patch.object(gate, "_current_fuse_trade_date", return_value="2026-12-09"):
                with gate.account_new_risk_gate_cycle(
                    {
                        "total_equity": 50_000.0,
                        "peak_equity_usd": 50_000.0,
                        "fuse_readback": _clean_fuse_record("2026-12-09", fuse_latched=True),
                    }
                ):
                    os.environ.pop("FUSE_OBSERVE_UNTIL", None)
                    os.environ.pop("FUSE_READBACK_MODE", None)
                    res = gate.evaluate_cycle_new_risk_admission()
                    self.assertEqual(res.disposition, NewRiskDisposition.NEW_RISK_PROHIBITED)
                    self.assertIn("FUSE_LATCHED_BLOCKED", res.reason_codes)

        # End-to-end execute_rebalance_cycle: observe telemetry + ACCOUNT_NEW_RISK_GATE=0 cannot bypass active FUSE.
        os.environ[ACCOUNT_NEW_RISK_GATE_ENV] = "1"
        os.environ["FUSE_READBACK_MODE"] = "observe"
        os.environ["FUSE_OBSERVE_UNTIL"] = "2026-12-11"
        helper = AccountNewRiskGateExecutionCycleTests()
        with patch.object(gate, "resolve_production_drift_status_from_store", return_value=None):
            with patch.object(gate, "_current_fuse_trade_date", return_value="2026-12-09"):
                result_obs, orders_obs = helper._run_buy_cycle(
                    portfolio_overrides={
                        "fuse_readback": _clean_fuse_record("2026-12-08"),
                    }
                )
        self.assertEqual(len(orders_obs), 1)
        self.assertEqual(result_obs.execution["fuse_readback_effective_mode"], "observe")
        self.assertTrue(result_obs.execution["fuse_readback_would_block"])
        self.assertIn("FUSE_READBACK_STALE_FAIL_CLOSED", result_obs.execution["fuse_readback_reason_codes"])

        os.environ[ACCOUNT_NEW_RISK_GATE_ENV] = "0"
        os.environ["FUSE_READBACK_MODE"] = "enforce"
        os.environ.pop("FUSE_OBSERVE_UNTIL", None)
        with patch.object(gate, "resolve_production_drift_status_from_store", return_value=None):
            with patch.object(gate, "_current_fuse_trade_date", return_value="2026-12-09"):
                result_enf, orders_enf = helper._run_buy_cycle(
                    portfolio_overrides={
                        "fuse_readback": _clean_fuse_record("2026-12-09", fuse_latched=True),
                    }
                )
        self.assertEqual(orders_enf, [])
        self.assertTrue(any("FUSE_LATCHED_BLOCKED" in log for log in result_enf.trade_logs))

    def test_fuse2_snapshot_metadata_transport_and_telemetry(self) -> None:
        from charles_schwab_platform.application import rebalance_service
        from charles_schwab_platform.application import account_new_risk_gate_support as gate

        os.environ[ACCOUNT_NEW_RISK_GATE_ENV] = "0"
        plan = {
            "account_hash": "demo",
            "allocation": {
                "target_mode": "value",
                "strategy_symbols": ("SOXL",),
                "risk_symbols": ("SOXL",),
                "income_symbols": (),
                "safe_haven_symbols": (),
                "targets": {"SOXL": 400.0},
            },
            "portfolio": {
                "market_values": {"SOXL": 0.0},
                "quantities": {},
                "portfolio_rows": (("SOXL",),),
                "total_equity": 50_000.0,
                "liquid_cash": 500.0,
                "cash_sweep_symbol": None,
            },
            "execution": {
                "trade_threshold_value": 10.0,
                "reserved_cash": 0.0,
                "signal_display": "Buy SOXL",
                "dashboard_text": "dashboard",
                "separator": "---",
                "signal_date": "2026-12-09",
                "effective_date": "2026-12-09",
            },
        }
        snapshot = PortfolioSnapshot(
            as_of="2026-12-09",
            total_equity=50_000.0,
            buying_power=500.0,
            positions=(),
            metadata={
                "account_hash": "demo",
                "fuse_readback": _clean_fuse_record("2026-12-09", fuse_latched=True),
            },
        )
        submitted = []
        recorded: list[dict[str, object]] = []
        attention_calls: list[dict[str, object]] = []
        with (
            patch.object(gate, "resolve_production_drift_status_from_store", return_value=None),
            patch.object(gate, "_current_fuse_trade_date", return_value="2026-12-09"),
            patch.object(
                rebalance_service,
                "try_record_platform_execution",
                side_effect=lambda _p, payload, **_kw: recorded.append(payload),
            ),
            patch.object(
                gate,
                "maybe_publish_attention_for_admission",
                side_effect=lambda *_a, **_kw: attention_calls.append(_kw) or {"sent": 0, "skipped": 1, "failed": 0},
            ),
            patch(
                "charles_schwab_platform.application.execution_service.maybe_publish_attention_for_admission",
                side_effect=lambda *_a, **_kw: attention_calls.append(_kw) or {"sent": 0, "skipped": 1, "failed": 0},
            ),
        ):
            result = run_strategy_core(
                runtime=SchwabRebalanceRuntime(
                    fetch_reference_history=lambda: [],
                    portfolio_port=CallablePortfolioPort(lambda: snapshot),
                    market_data_port=CallableMarketDataPort(
                        quote_loader=lambda symbol: QuoteSnapshot(
                            symbol=symbol, as_of="2026-12-09", last_price=100.0, ask_price=100.0
                        )
                    ),
                    resolve_rebalance_plan=lambda **_kwargs: plan,
                    notifications=CallableNotificationPort(lambda _message: None),
                    execution_port_factory=lambda _account_hash: CallableExecutionPort(submitted.append),
                ),
                config=SchwabRebalanceConfig(
                    translator=build_translator("en"),
                    strategy_display_name="Demo",
                    limit_buy_premium=1.0,
                    sell_settle_delay_sec=0.0,
                    strategy_profile="demo_profile",
                ),
            )
        self.assertEqual(submitted, [])
        self.assertEqual(result.execution.get("execution_status"), "blocked")
        self.assertIn("FUSE_LATCHED_BLOCKED", result.execution["fuse_readback_reason_codes"])
        self.assertEqual(len(recorded), 1)
        self.assertEqual(recorded[0]["execution_status"], "blocked")
        self.assertIn("FUSE_LATCHED_BLOCKED", recorded[0]["fuse_readback_reason_codes"])

    def test_fuse2_invalid_timezone_and_post_sell_refresh_hardening(self) -> None:
        from tempfile import TemporaryDirectory
        from quant_platform_kit.common.models import ExecutionReport, OrderIntent
        from test_rebalance_service import synthetic_sell_session
        from charles_schwab_platform.application import account_new_risk_gate_support as gate

        # 1. Invalid market_timezone must fail closed even when FUSE_TRADE_DATE env matches stale record.
        os.environ["FUSE_TRADE_DATE"] = "2026-11-25"
        os.environ[ACCOUNT_NEW_RISK_GATE_ENV] = "1"
        with patch.object(gate, "resolve_production_drift_status_from_store", return_value=None):
            res_bad_tz = evaluate_portfolio_new_risk_admission(
                {
                    "total_equity": 50_000.0,
                    "peak_equity_usd": 50_000.0,
                    "market_timezone": "Mars/Olympus_Mons",
                    "fuse_readback": _clean_fuse_record("2026-11-25"),
                }
            )
        self.assertEqual(res_bad_tz.disposition, NewRiskDisposition.NEW_RISK_PROHIBITED)
        self.assertIn("FUSE_READBACK_STALE_FAIL_CLOSED", res_bad_tz.reason_codes)
        os.environ.pop("FUSE_TRADE_DATE", None)

        # 2. Post-sell refresh: attempt 1 healthy & attempt 2 latched (same buying power) still blocks buys + retains reasons.
        submitted = []
        plan_template = {
            "account_hash": "demo",
            "allocation": {
                "target_mode": "value",
                "strategy_symbols": ("SOXL", "BOXX"),
                "risk_symbols": ("SOXL",),
                "income_symbols": (),
                "safe_haven_symbols": ("BOXX",),
                "targets": {"SOXL": 0.0, "BOXX": 1000.0},
            },
            "portfolio": {
                "market_values": {"SOXL": 400.0, "BOXX": 0.0},
                "quantities": {"SOXL": 4, "BOXX": 0},
                "total_equity": 50_000.0,
                "peak_equity_usd": 50_000.0,
                "liquid_cash": 100.0,
                "cash_sweep_symbol": "BOXX",
                "fuse_readback": _clean_fuse_record("2026-12-09"),
            },
            "execution": {
                "trade_threshold_value": 10.0,
                "reserved_cash": 0.0,
            },
        }
        root = Path(self.enterContext(TemporaryDirectory()))
        _native, session = synthetic_sell_session(root, plan_template, OrderIntent("SOXL", "sell", 4))
        refresh_portfolios = [
            {**plan_template["portfolio"], "market_values": {"SOXL": 0.0, "BOXX": 0.0}, "quantities": {"SOXL": 0, "BOXX": 0}, "liquid_cash": 2000.0, "fuse_readback": _clean_fuse_record("2026-12-09")},
            {**plan_template["portfolio"], "market_values": {"SOXL": 0.0, "BOXX": 0.0}, "quantities": {"SOXL": 0, "BOXX": 0}, "liquid_cash": 2000.0, "fuse_readback": _clean_fuse_record("2026-12-09", fuse_latched=True)},
        ]
        # Make first refresh not break loop early (lower buying power than previous), second equal.
        refresh_portfolios[0]["liquid_cash"] = 50.0
        refresh_portfolios[1]["liquid_cash"] = 50.0
        load_calls = {"n": 0}

        def _load_refreshed(_snap):
            idx = min(load_calls["n"], len(refresh_portfolios) - 1)
            load_calls["n"] += 1
            p_next = {**plan_template, "portfolio": dict(refresh_portfolios[idx])}
            return p_next, p_next["portfolio"], dict(p_next["execution"]), dict(p_next["allocation"])

        def _submit_ok(orders_list):
            def _fn(order_intent):
                orders_list.append(order_intent)
                return ExecutionReport(
                    symbol=order_intent.symbol,
                    side=order_intent.side,
                    quantity=order_intent.quantity,
                    status="accepted",
                    broker_order_id="oid-1",
                    raw_payload={},
                )
            return _fn

        with patch.object(gate, "resolve_production_drift_status_from_store", return_value=None):
            with patch.object(gate, "_current_fuse_trade_date", return_value="2026-12-09"):
                result_refresh = execute_rebalance_cycle(
                    client=object(),
                    plan=plan_template,
                    portfolio=dict(plan_template["portfolio"]),
                    execution=dict(plan_template["execution"]),
                    allocation=dict(plan_template["allocation"]),
                    fetch_managed_snapshot=lambda _c: None,
                    market_data_port=CallableMarketDataPort(
                        quote_loader=lambda s: QuoteSnapshot(symbol=s, as_of="2026-12-09", last_price=100.0, ask_price=100.0)
                    ),
                    load_plan=_load_refreshed,
                    execution_port=CallableExecutionPort(_submit_ok(submitted)),
                    translator=build_translator("en"),
                    limit_buy_premium=1.0,
                    sell_settle_delay_sec=0,
                    post_sell_refresh_attempts=2,
                    post_sell_refresh_interval_sec=0.0,
                    publish_order_issue=lambda _m: None,
                    intent_continuity=session,
                )
        self.assertEqual([o.side for o in submitted], ["sell"])
        self.assertTrue(result_refresh.execution["fuse_readback_would_block"])
        self.assertIn("FUSE_LATCHED_BLOCKED", result_refresh.execution["fuse_readback_reason_codes"])

        # 3. Refreshed snapshot dropping fuse_readback or setting fuse_enabled=False keeps cycle fuse active and fails closed;
        #    and GCS runtime reports are loaded at most once across initial + post-sell polling retries.
        from charles_schwab_platform.application import daily_loss_fact_producer

        load_calls["n"] = 0
        _native2, session2 = synthetic_sell_session(Path(self.enterContext(TemporaryDirectory())), plan_template, OrderIntent("SOXL", "sell", 4))
        dropped_port = {
            **{k: v for k, v in plan_template["portfolio"].items() if k != "fuse_readback"},
            "fuse_enabled": False,
        }
        submitted2 = []
        gcs_calls = {"n": 0}
        with (
            patch.object(gate, "resolve_production_drift_status_from_store", return_value=None),
            patch.object(gate, "_current_fuse_trade_date", return_value="2026-12-09"),
            patch.object(
                daily_loss_fact_producer,
                "load_recent_runtime_reports_from_gcs",
                side_effect=lambda **_kw: gcs_calls.__setitem__("n", gcs_calls["n"] + 1) or (),
            ),
        ):
            result_drop = execute_rebalance_cycle(
                client=object(),
                plan=plan_template,
                portfolio=dict(plan_template["portfolio"]),
                execution=dict(plan_template["execution"]),
                allocation=dict(plan_template["allocation"]),
                fetch_managed_snapshot=lambda _c: None,
                market_data_port=CallableMarketDataPort(
                    quote_loader=lambda s: QuoteSnapshot(symbol=s, as_of="2026-12-09", last_price=100.0, ask_price=100.0)
                ),
                load_plan=lambda _s: ({**plan_template, "portfolio": dict(dropped_port)}, dict(dropped_port), dict(plan_template["execution"]), dict(plan_template["allocation"])),
                execution_port=CallableExecutionPort(_submit_ok(submitted2)),
                translator=build_translator("en"),
                limit_buy_premium=1.0,
                sell_settle_delay_sec=0,
                post_sell_refresh_attempts=3,
                post_sell_refresh_interval_sec=0.0,
                publish_order_issue=lambda _m: None,
                intent_continuity=session2,
            )
        self.assertEqual([o.side for o in submitted2], ["sell"])
        self.assertEqual(gcs_calls["n"], 1)
        self.assertIn("FUSE_READBACK_MISSING_FAIL_CLOSED", result_drop.execution["fuse_readback_reason_codes"])

        # 4. Pre-submit FUSE rollover block records zero submitted orders (no pending_reconciliation).
        os.environ["FUSE_READBACK_MODE"] = "enforce"
        day_calls = {"n": 0}
        def _rollover_day(*_a, **_kw):
            day_calls["n"] += 1
            return "2026-12-09" if day_calls["n"] <= 2 else "2026-12-10"

        with patch.object(gate, "resolve_production_drift_status_from_store", return_value=None):
            with patch.object(gate, "_current_fuse_trade_date", side_effect=_rollover_day):
                res_submit_blk, submitted_blk = AccountNewRiskGateExecutionCycleTests()._run_buy_cycle(
                    portfolio_overrides={
                        "total_equity": 50_000.0,
                        "peak_equity_usd": 50_000.0,
                        "fuse_readback": _clean_fuse_record("2026-12-09"),
                    }
                )
        self.assertEqual(submitted_blk, [])
        self.assertEqual(res_submit_blk.submitted_orders, ())
        self.assertEqual(res_submit_blk.execution.get("execution_status"), "blocked")
        self.assertFalse(res_submit_blk.execution.get("broker_submission_done"))
        self.assertEqual(res_submit_blk.execution.get("orders_pending_count"), 0)
        self.assertIn("FUSE_READBACK_STALE_FAIL_CLOSED", res_submit_blk.execution["fuse_readback_reason_codes"])

        # 5. Directly injected snapshot (without portfolio) preserves explicit observe controls when env unset.
        from dataclasses import replace as _dc_replace

        snap_obs = _dc_replace(
            build_snapshot_from_portfolio(
                {
                    "total_equity": 50_000.0,
                    "peak_equity_usd": 50_000.0,
                    "account_new_risk_snapshot": {
                        "observation_status": "COMPLETE",
                        "reconciliation_status": "VERIFIED",
                        "circuit_breaker_state": "CLOSED",
                    },
                    "fuse_readback": _clean_fuse_record("2026-12-08"),
                }
            ),
            fuse_mode="observe",
            fuse_observe_until="2026-12-10",
        )
        os.environ.pop("FUSE_READBACK_MODE", None)
        os.environ.pop("FUSE_OBSERVE_UNTIL", None)
        set_cycle_snapshot(snap_obs, market_timezone="America/New_York")
        with (
            patch.object(gate, "resolve_production_drift_status_from_store", return_value=None),
            patch.object(gate, "_current_fuse_trade_date", return_value="2026-12-09"),
        ):
            obs_submit_res = gate.evaluate_cycle_new_risk_admission()
        self.assertEqual(obs_submit_res.disposition, NewRiskDisposition.ALLOW_NEW_RISK)
        self.assertEqual(obs_submit_res.fuse_decision.effective_mode, "observe")
        self.assertTrue(obs_submit_res.fuse_decision.would_block)

    def test_fuse3_state_path_readback_allow_and_fail_closed(self) -> None:
        import tempfile
        from charles_schwab_platform.application import account_new_risk_gate_support as gate

        base_portfolio = {
            "total_equity": 50_000.0,
            "peak_equity_usd": 50_000.0,
            "metadata": {"total_equity_source": "broker_liquidation_value"},
        }
        with tempfile.TemporaryDirectory() as tmpdir:
            state_file = Path(tmpdir) / "fuse_readback.json"
            state_file.write_text(json.dumps(_clean_fuse_record("2026-12-09")), encoding="utf-8")
            with (
                patch.dict(os.environ, {"FUSE_READBACK_STATE_PATH": str(state_file)}, clear=False),
                patch.object(gate, "resolve_production_drift_status_from_store", return_value=None),
                patch.object(gate, "_current_fuse_trade_date", return_value="2026-12-09"),
            ):
                os.environ.pop("FUSE_READBACK_MODE", None)
                os.environ.pop("FUSE_TRADE_DATE", None)
                allowed = evaluate_portfolio_new_risk_admission(base_portfolio)
                self.assertEqual(allowed.disposition, NewRiskDisposition.ALLOW_NEW_RISK)

                state_file.unlink()
                os.environ[ACCOUNT_NEW_RISK_GATE_ENV] = "0"
                self.assertTrue(gate.is_effective_new_risk_gate_enabled(snapshot=None))
                blocked = evaluate_portfolio_new_risk_admission(base_portfolio)
                self.assertEqual(blocked.disposition, NewRiskDisposition.NEW_RISK_PROHIBITED)
                self.assertIn("FUSE_READBACK_MISSING_FAIL_CLOSED", blocked.reason_codes)

                # Mid-cycle external state update / deletion must refresh at evaluate_cycle_new_risk_admission().
                os.environ.pop(ACCOUNT_NEW_RISK_GATE_ENV, None)
                state_file.write_text(json.dumps(_clean_fuse_record("2026-12-09")), encoding="utf-8")
                with gate.account_new_risk_gate_cycle(base_portfolio):
                    self.assertEqual(
                        gate.evaluate_cycle_new_risk_admission().disposition,
                        NewRiskDisposition.ALLOW_NEW_RISK,
                    )
                    state_file.write_text(
                        json.dumps(_clean_fuse_record("2026-12-09", fuse_latched=True)),
                        encoding="utf-8",
                    )
                    latched_res = gate.evaluate_cycle_new_risk_admission()
                    self.assertEqual(latched_res.disposition, NewRiskDisposition.NEW_RISK_PROHIBITED)
                    self.assertIn("FUSE_LATCHED_BLOCKED", latched_res.reason_codes)
                    state_file.unlink()
                    missing_res = gate.evaluate_cycle_new_risk_admission()
                    self.assertEqual(missing_res.disposition, NewRiskDisposition.NEW_RISK_PROHIBITED)
                    self.assertIn("FUSE_READBACK_MISSING_FAIL_CLOSED", missing_res.reason_codes)

                # Explicit payload takes precedence over FUSE_READBACK_STATE_PATH throughout the cycle.
                with gate.account_new_risk_gate_cycle(
                    {**base_portfolio, "fuse_readback": _clean_fuse_record("2026-12-09")}
                ):
                    self.assertEqual(
                        gate.evaluate_cycle_new_risk_admission().disposition,
                        NewRiskDisposition.ALLOW_NEW_RISK,
                    )

    def test_attention_notify_forwards_occurred_at_control_key_and_dry_run_policy(self) -> None:
        from charles_schwab_platform.application import account_new_risk_gate_support as gate

        gate.reset_attention_sent_keys_for_tests()
        sent_texts: list[str] = []
        halt_portfolio = {
            "strategy_profile": "soxl_soxx_trend_income",
            "total_equity": 1000.0,
            "peak_equity_usd": 1000.0,
            "account_new_risk_snapshot": {"production_drift_status": "critical"},
        }
        halt_admission = gate.evaluate_portfolio_new_risk_admission(halt_portfolio)
        env = {
            "QSL_NOTIFY_LANG": "zh",
            "SCHWAB_ACCOUNT_HASH": "",
            "ACCOUNT_ALIAS": "",
            "RUNTIME_CONTROL_ACCOUNT_KEY": "live-syn02",
        }
        with (
            patch.dict(os.environ, env, clear=False),
            patch(
                "charles_schwab_platform.notifications.unified.attention_run_context",
                return_value={},
            ),
        ):
            counts = gate.maybe_publish_attention_for_admission(
                halt_admission,
                portfolio=halt_portfolio,
                snapshot=gate.build_snapshot_from_portfolio(halt_portfolio),
                occurred_at="2026-12-08T20:45:00+00:00",
                run_url="https://console.example.com/runs/syn-02",
                telegram_sender=lambda *, text, **_kw: sent_texts.append(text) or True,
                log_message=lambda *_a, **_k: None,
            )
        self.assertEqual(counts.get("sent"), 1)
        self.assertEqual(len(sent_texts), 1)
        body = sent_texts[0]
        self.assertIn("••02", body)
        self.assertIn("2026-12-09 04:45:00 SGT", body)
        self.assertIn("https://console.example.com/runs/syn-02", body)
        self.assertNotIn("账户未知", body)
        self.assertNotIn("运行时间：未知", body)
        self.assertNotIn("调用方未提供具体原因码", body)
        self.assertIn("PRODUCTION_DRIFT_CRITICAL", body)

        # attention_run_context() non-null occurred_at and run_url take precedence over explicit values
        gate.reset_attention_sent_keys_for_tests()
        override_texts: list[str] = []
        with (
            patch.dict(os.environ, env, clear=False),
            patch(
                "charles_schwab_platform.notifications.unified.attention_run_context",
                return_value={
                    "occurred_at": "2026-12-08T21:00:00+00:00",
                    "run_url": "https://console.example.com/runs/ctx-02",
                },
            ),
        ):
            override_counts = gate.maybe_publish_attention_for_admission(
                halt_admission,
                portfolio=halt_portfolio,
                snapshot=gate.build_snapshot_from_portfolio(halt_portfolio),
                occurred_at="2026-12-08T20:45:00+00:00",
                run_url="https://console.example.com/runs/syn-02",
                telegram_sender=lambda *, text, **_kw: override_texts.append(text) or True,
                log_message=lambda *_a, **_k: None,
            )
        self.assertEqual(override_counts.get("sent"), 1)
        self.assertIn("2026-12-09 05:00:00 SGT", override_texts[0])
        self.assertIn("https://console.example.com/runs/ctx-02", override_texts[0])

        # Dry-run suppresses routine ACTION pages while still paging HALT emergencies
        gate.reset_attention_sent_keys_for_tests()
        action_portfolio = {
            "strategy_profile": "soxl_soxx_trend_income",
            "total_equity": 1000.0,
            "peak_equity_usd": 1000.0,
            "account_new_risk_snapshot": {"production_drift_status": "review"},
        }
        action_admission = gate.evaluate_portfolio_new_risk_admission(action_portfolio)
        dry_run_texts: list[str] = []
        with patch.dict(os.environ, env, clear=False):
            action_counts = gate.maybe_publish_attention_for_admission(
                action_admission,
                portfolio=action_portfolio,
                snapshot=gate.build_snapshot_from_portfolio(action_portfolio),
                occurred_at="2026-12-08T20:45:00+00:00",
                dry_run_only=True,
                telegram_sender=lambda *, text, **_kw: dry_run_texts.append(text) or True,
                log_message=lambda *_a, **_k: None,
            )
            self.assertEqual(action_counts, {"sent": 0, "skipped": 1, "failed": 0})
            self.assertEqual(dry_run_texts, [])

            halt_counts = gate.maybe_publish_attention_for_admission(
                halt_admission,
                portfolio=halt_portfolio,
                snapshot=gate.build_snapshot_from_portfolio(halt_portfolio),
                occurred_at="2026-12-08T20:45:00+00:00",
                dry_run_only=True,
                telegram_sender=lambda *, text, **_kw: dry_run_texts.append(text) or True,
                log_message=lambda *_a, **_k: None,
            )
            self.assertEqual(halt_counts.get("sent"), 1)
            self.assertEqual(len(dry_run_texts), 1)

        # execute_rebalance_cycle forwards dry_run_only and UTC ISO occurred_at
        called: list[dict[str, object]] = []
        plan = {
            "account_hash": "demo",
            "allocation": {
                "target_mode": "value",
                "strategy_symbols": ("SOXL",),
                "risk_symbols": ("SOXL",),
                "income_symbols": (),
                "safe_haven_symbols": (),
                "targets": {"SOXL": 400.0},
            },
            "portfolio": {
                "market_values": {"SOXL": 0.0},
                "quantities": {"SOXL": 0},
                "total_equity": 50_000.0,
                "liquid_cash": 500.0,
                "cash_sweep_symbol": None,
                "account_new_risk_snapshot": {
                    "observation_status": "COMPLETE",
                    "reconciliation_status": "VERIFIED",
                    "circuit_breaker_state": "CLOSED",
                    "production_drift_status": "review",
                },
            },
            "execution": {"trade_threshold_value": 10.0, "reserved_cash": 0.0},
        }
        with patch(
            "charles_schwab_platform.application.execution_service.maybe_publish_attention_for_admission",
            side_effect=lambda *a, **kw: called.append(kw) or {"sent": 0, "skipped": 1, "failed": 0},
        ):
            for flag in (True, False):
                execute_rebalance_cycle(
                    client=object(),
                    plan=plan,
                    portfolio=dict(plan["portfolio"]),
                    execution=dict(plan["execution"]),
                    allocation=dict(plan["allocation"]),
                    fetch_managed_snapshot=lambda _client: None,
                    market_data_port=CallableMarketDataPort(
                        quote_loader=lambda symbol: QuoteSnapshot(
                            symbol=symbol, as_of="2026-08-24", last_price=100.0, ask_price=100.0
                        )
                    ),
                    load_plan=lambda _snapshot: (plan, plan["portfolio"], plan["execution"], plan["allocation"]),
                    execution_port=CallableExecutionPort(lambda _order: None),
                    translator=build_translator("en"),
                    limit_buy_premium=1.0,
                    sell_settle_delay_sec=0,
                    publish_order_issue=lambda _message: None,
                    dry_run_only=flag,
                )
        from datetime import datetime

        self.assertEqual(len(called), 2)
        self.assertIs(called[0]["dry_run_only"], True)
        self.assertIs(called[1]["dry_run_only"], False)
        for call_kw in called:
            raw_ts = call_kw.get("occurred_at")
            self.assertIsInstance(raw_ts, str)
            parsed = datetime.fromisoformat(str(raw_ts))
            self.assertIsNotNone(parsed.tzinfo)
            self.assertEqual(parsed.utcoffset().total_seconds(), 0)

    def test_attention_alias_truncation_halt_dry_run_and_none_execution(self) -> None:
        from charles_schwab_platform.application.account_new_risk_gate_support import (
            _resolve_attention_account_alias,
            maybe_publish_attention_for_admission,
        )
        from quant_platform_kit.risk.account_new_risk_gate import NewRiskAdmissionResult

        # Account identifier/hash must be truncated to at most 8 chars.
        with patch.dict(os.environ, {"SCHWAB_ACCOUNT_HASH": "0123456789ABCDEF"}, clear=False):
            alias = _resolve_attention_account_alias({"account_hash": "0123456789ABCDEF"}, None)
        self.assertEqual(alias, "89ABCDEF")
        self.assertLessEqual(len(alias), 8)

        # Dry-run non-HALT ACTION is suppressed while HALT is ALWAYS published (and execution=None never raises).
        reset_attention_sent_keys_for_tests()
        action_sent = []
        action_res = maybe_publish_attention_for_admission(
            NewRiskAdmissionResult(NewRiskDisposition.NEW_RISK_PROHIBITED, ("DAILY_LOSS_LIMIT_EXCEEDED",)),
            portfolio={"strategy_profile": "soxl_soxx_trend_income"},
            execution=None,
            dry_run_only=True,
            telegram_sender=lambda **kw: action_sent.append(kw) or True,
            log_message=lambda *_a, **_kw: None,
        )
        self.assertEqual(action_res["sent"], 0)
        self.assertEqual(action_sent, [])

        halt_cases = [
            (
                NewRiskAdmissionResult(NewRiskDisposition.NEW_RISK_PROHIBITED, ("PRODUCTION_DRIFT_CRITICAL",)),
                {"production_drift_status": "critical"},
            ),
            (
                NewRiskAdmissionResult(NewRiskDisposition.NEW_RISK_PROHIBITED, ("CIRCUIT_BREAKER_OPEN",)),
                {"observation_status": "COMPLETE"},
            ),
            (
                NewRiskAdmissionResult(NewRiskDisposition.NEW_RISK_PROHIBITED, ("RECONCILIATION_NOT_VERIFIED",)),
                {"observation_status": "COMPLETE"},
            ),
        ]
        for admission, snap in halt_cases:
            reset_attention_sent_keys_for_tests()
            sent = []
            result = maybe_publish_attention_for_admission(
                admission,
                portfolio={
                    "strategy_profile": "soxl_soxx_trend_income",
                    "account_new_risk_snapshot": snap,
                },
                execution=None,
                dry_run_only=True,
                telegram_sender=lambda **kw: sent.append(kw) or True,
                log_message=lambda *_a, **_kw: None,
            )
            self.assertEqual(result["sent"], 1, f"HALT dry-run suppressed for {admission.reason_codes}")
            self.assertEqual(len(sent), 1)

    def test_new_risk_buy_prohibited_fails_closed_on_none_and_malformed_result(self) -> None:
        from types import SimpleNamespace

        from quant_platform_kit.risk.account_new_risk_gate import (
            NewRiskAdmissionResult,
            NewRiskDisposition,
        )

        from charles_schwab_platform.application.account_new_risk_gate_support import (
            new_risk_buy_prohibited,
        )

        for bad_result in (None, SimpleNamespace()):
            with self.assertRaises(AttributeError):
                new_risk_buy_prohibited(bad_result)  # type: ignore[arg-type]

        prohibited = NewRiskAdmissionResult(
            disposition=NewRiskDisposition.NEW_RISK_PROHIBITED,
            reason_codes=("TEST",),
        )
        self.assertTrue(new_risk_buy_prohibited(result=prohibited))

    def test_apply_combined_scale_to_allocation_targets_wrapper(self) -> None:
        from charles_schwab_platform.application.account_new_risk_gate_support import (
            apply_combined_scale_to_allocation_targets,
        )

        scaled = apply_combined_scale_to_allocation_targets(
            {"targets": {"SPY": 0.5, "QQQ": 0.25}, "strategy": "demo"},
            0.5,
        )
        self.assertEqual(scaled["strategy"], "demo")
        self.assertAlmostEqual(scaled["targets"]["SPY"], 0.25)
        self.assertAlmostEqual(scaled["targets"]["QQQ"], 0.125)

        self.assertEqual(apply_combined_scale_to_allocation_targets({}, 0.5), {"targets": {}})
        self.assertEqual(apply_combined_scale_to_allocation_targets(None, 0.5), {"targets": {}})
        self.assertEqual(
            apply_combined_scale_to_allocation_targets({"targets": {"SPY": 0.5}}, None),
            {"targets": {"SPY": 0.5}},
        )
