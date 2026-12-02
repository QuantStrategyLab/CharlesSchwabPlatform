"""Offline checks for the US-equity regular-session order guard.

The runtime delegates its calendar decision to
``quant_platform_kit.markets.is_market_open_now`` (backed by
``pandas_market_calendars``); the HTTP strategy entrypoint refuses the whole
cycle when that guard says the regular session is closed, and the production
execution port re-checks the same calendar inside every ``submit_order``.

These tests are fully offline.  They freeze the QPK clock, exercise the real
NASDAQ calendar and the production ``cloud_run.is_market_open_now`` adapter,
and never call a real broker: route-level tests drive the production
composer/runtime wiring (the force-run regression only restores the cycle
service the shared harness stubs), and submission tests use a broker double
behind the production ``SchwabRuntimeBrokerAdapters.build_execution_port``
guard.
"""

from __future__ import annotations

import os
import types
import urllib.parse
import urllib.request
from dataclasses import replace
from datetime import datetime
from zoneinfo import ZoneInfo

import pytest
import requests

import quant_platform_kit.markets.sessions as qpk_sessions
from charles_schwab_platform.application import account_new_risk_gate_support as gate
from charles_schwab_platform.application.execution_service import execute_rebalance_cycle
from charles_schwab_platform.application.runtime_broker_adapters import (
    SchwabRuntimeBrokerAdapters,
)
from charles_schwab_platform.application.runtime_composer import SchwabRuntimeComposer
from charles_schwab_platform.application.runtime_dependencies import (
    SchwabRebalanceConfig,
    SchwabRebalanceRuntime,
)
from charles_schwab_platform.application.runtime_report_summary import (
    summarize_execution_cycle_result,
)
from charles_schwab_platform.entrypoints import cloud_run
from charles_schwab_platform.notifications.telegram import build_translator
from quant_platform_kit.common.models import ExecutionReport, OrderIntent, QuoteSnapshot
from quant_platform_kit.common.port_adapters import (
    CallableMarketDataPort,
    CallableNotificationPort,
    CallablePortfolioPort,
)
from quant_platform_kit.execution import SessionGuardRejected
from quant_platform_kit.risk.account_new_risk_gate import NewRiskDisposition
from quant_platform_kit.risk.fuse_readback import evaluate_fuse_readback

NY = ZoneInfo("America/New_York")
SYNTHETIC_REPORT_URI = "gs://example-synthetic-bucket/e7-session-guard/report.json"

_OFFLINE_STORAGE_ENV = (
    "EXECUTION_REPORT_GCS_URI",
    "EXECUTION_REPORT_CLOUD_URI",
    "QSL_EXECUTION_REPORT_GCS_URI",
    "QSL_EXECUTION_REPORT_CLOUD_URI",
    "LIFECYCLE_PERFORMANCE_BUCKET",
    "SCHWAB_EXECUTION_STATE_CLOUD_URI",
    "SCHWAB_EXECUTION_STATE_GCS_URI",
)


@pytest.fixture(autouse=True)
def _offline_storage_guard(monkeypatch):
    """Fail loudly if a session-guard test reaches cloud storage.

    The production drift check and the daily-loss fact producer both construct
    ``storage.Client()`` when their bucket/report env vars are present.  These
    tests are offline, so clear those inputs and replace the client factory;
    the GCS-isolation regression below installs its own in-memory double.
    """

    for key in (
        *_OFFLINE_STORAGE_ENV,
        "FUSE_READBACK_MODE",
        "FUSE_TRADE_DATE",
        "FUSE_OBSERVE_UNTIL",
        "FUSE_READBACK_STATE_PATH",
        "FUSE_READBACK_STATE_URI",
    ):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setattr(
        gate, "resolve_production_drift_status_from_store", lambda *_a, **_k: None
    )

    from google.cloud import storage

    client_attempts: list[tuple[object, ...]] = []

    def refuse_client(*args, **kwargs):
        client_attempts.append((args, kwargs))
        raise AssertionError("storage.Client() constructed in an offline test")

    monkeypatch.setattr(storage, "Client", refuse_client)
    yield
    # A guarded failure is often swallowed by fail-soft runtime helpers; the
    # teardown assertion still catches the forbidden construction attempt.
    assert client_attempts == []


@pytest.fixture(autouse=True)
def _isolated_lifecycle_history(tmp_path, monkeypatch):
    """Keep every PerformanceStore local write inside this test's tmp dir."""

    local_root = tmp_path / "lifecycle-history"
    monkeypatch.setenv("LIFECYCLE_LOCAL_ROOT", str(local_root))
    return local_root


def _redacted_host(url):
    """Keep only the host: request paths may carry a bot token."""
    return urllib.parse.urlsplit(str(url)).netloc or "<unparsed>"


@pytest.fixture(autouse=True)
def _no_external_alert_sends(monkeypatch):
    """Isolate Telegram transports; fail the test if any external send occurs.

    The account new-risk gate has its own Telegram sender.  Ambient
    ``FUSE_READBACK_MODE=enforce`` plus synthetic Telegram settings must never
    turn a session-guard regression into a real outbound alert.
    """

    external_sends: list[tuple[str, str]] = []

    def refuse_urlopen(request, *_args, **_kwargs):
        external_sends.append(("urllib", _redacted_host(getattr(request, "full_url", request))))
        raise AssertionError("external HTTP send attempted in an offline test")

    def refuse_post(url, *_args, **_kwargs):
        external_sends.append(("requests", _redacted_host(url)))
        raise AssertionError("external HTTP send attempted in an offline test")

    monkeypatch.setattr(urllib.request, "urlopen", refuse_urlopen)
    monkeypatch.setattr(requests, "post", refuse_post)

    from quant_platform_kit.risk import attention_notify

    def gate_sender_double(**_kwargs):
        # Keep the gate's decision path intact while its transport is inert.
        return False

    monkeypatch.setattr(
        attention_notify, "_default_telegram_sender", gate_sender_double
    )
    yield external_sends
    assert external_sends == []


_REAL_DATETIME = datetime


def _capture_lifecycle_local_writes(monkeypatch):
    """Record every PerformanceStore local write path for a regression test."""

    from quant_platform_kit.strategy_lifecycle.performance_store import PerformanceStore

    writes: list[object] = []
    real_write = PerformanceStore._write_local_json

    def record_local_write(self, key, payload):
        writes.append(self._local_path(key))
        return real_write(self, key, payload)

    monkeypatch.setattr(PerformanceStore, "_write_local_json", record_local_write)
    return writes


class _FrozenDateTimeMeta(type):
    """Keep ``isinstance(value, datetime)`` working under the frozen clock."""

    def __instancecheck__(cls, value):
        return isinstance(value, _REAL_DATETIME)


class _FrozenDateTime(_REAL_DATETIME, metaclass=_FrozenDateTimeMeta):
    """Class-level stand-in for ``qpk_sessions.datetime``."""

    _frozen: datetime | None = None

    @classmethod
    def now(cls, tz=None):  # noqa: ANN001 - mirrors datetime.now
        value = cls._frozen
        if value is None:
            raise RuntimeError("market clock is not frozen")
        return value.astimezone(tz) if tz is not None else value


def _freeze_market_clock(monkeypatch, frozen: datetime) -> type[_FrozenDateTime]:
    _FrozenDateTime._frozen = frozen
    monkeypatch.setattr(qpk_sessions, "datetime", _FrozenDateTime)
    return _FrozenDateTime


def _at(local_iso: str) -> datetime:
    return datetime.fromisoformat(local_iso).replace(tzinfo=NY)


# 2026-11-01 is the DST fall-back; 2027-03-14 is the DST spring-forward.
# 2026-11-27 and 2026-12-24 are NYSE/Nasdaq half days closing at 13:00 ET.
@pytest.mark.parametrize(
    ("local_iso", "expected_open"),
    [
        ("2026-11-30T09:29:59", False),
        ("2026-11-30T09:30:00", True),
        ("2026-11-30T15:59:59", True),
        ("2026-11-30T16:00:00", False),
        ("2026-11-27T09:29:59", False),
        ("2026-11-27T09:30:00", True),
        ("2026-11-27T12:59:59", True),
        ("2026-11-27T13:00:00", False),
        ("2026-12-24T12:59:59", True),
        ("2026-12-24T13:00:00", False),
        ("2026-12-04T20:30:00", False),
        ("2026-12-07T03:00:00", False),
        ("2026-12-05T12:00:00", False),
        ("2026-10-28T09:30:00", True),
        ("2026-10-28T16:00:00", False),
        ("2027-03-12T09:30:00", True),
        ("2027-03-12T16:00:00", False),
        ("2027-03-15T09:30:00", True),
        ("2027-03-15T16:00:00", False),
    ],
)
def test_runtime_regular_session_guard_boundaries(monkeypatch, local_iso, expected_open):
    _freeze_market_clock(monkeypatch, _at(local_iso))

    assert cloud_run.is_market_open_now() == (expected_open, None)


@pytest.mark.parametrize(
    ("local_date", "expected_offset_hours", "expected_tzname"),
    [
        pytest.param(
            "2026-10-28",
            -4,
            "EDT",
            id="EDT-before-2026-11-01-fall-back",
        ),
        pytest.param(
            "2026-11-30",
            -5,
            "EST",
            id="EST-after-2026-11-01-fall-back",
        ),
        pytest.param(
            "2027-03-12",
            -5,
            "EST",
            id="EST-before-2027-03-14-spring-forward",
        ),
        pytest.param(
            "2027-03-15",
            -4,
            "EDT",
            id="EDT-after-2027-03-14-spring-forward",
        ),
    ],
)
def test_runtime_session_guard_is_dst_sensitive(
    monkeypatch, local_date, expected_offset_hours, expected_tzname
):
    open_time = _at(f"{local_date}T09:30:00")
    close_time = _at(f"{local_date}T16:00:00")
    assert open_time.utcoffset().total_seconds() == expected_offset_hours * 3600
    assert open_time.tzname() == expected_tzname
    assert close_time.tzname() == expected_tzname

    _freeze_market_clock(monkeypatch, open_time)
    assert cloud_run.is_market_open_now() == (True, None)

    clock = _freeze_market_clock(monkeypatch, close_time)
    assert clock.now(NY) == close_time
    assert cloud_run.is_market_open_now() == (False, None)


def _session_blocked_readback(trade_date: str = "2026-12-07") -> dict:
    """Minimal contract-valid readback that blocks only on ``session_allowed``.

    A ``closed`` session state would force ``blocks_orders`` and
    ``blocks_eligibility`` to be true as well, which would make the emitted
    reason ambiguous.  Keeping those flags clear isolates
    ``FUSE_SESSION_BLOCKED`` as the sole cause.
    """

    return {
        "trade_date": trade_date,
        "session_allowed": False,
        "session_state": "regular",
        "fuse_latched": False,
        "fuse_level": "CLEAR",
        "blocks_orders": False,
        "blocks_eligibility": False,
        "calendar_version": "synthetic-calendar-v1",
        "spec_digest": "synthetic-spec-digest-001",
    }


def _clean_session_readback(trade_date: str = "2026-11-30") -> dict:
    """Contract-valid readback that lets orders through with FUSE enforced."""

    return {
        **_session_blocked_readback(trade_date),
        "session_allowed": True,
    }


def test_fuse_readback_emits_explicit_session_blocked_code():
    decision = evaluate_fuse_readback(
        _session_blocked_readback(),
        current_trade_date="2026-12-07",
    )

    assert decision.blocks_new_risk is True
    assert decision.reason_codes == ("FUSE_SESSION_BLOCKED",)


def test_session_blocked_fuse_readback_blocks_new_risk_in_schwab_gate(monkeypatch):
    for key in (
        "FUSE_READBACK_MODE",
        "FUSE_TRADE_DATE",
        "FUSE_OBSERVE_UNTIL",
        "FUSE_READBACK_STATE_PATH",
        "FUSE_READBACK_STATE_URI",
    ):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("ACCOUNT_NEW_RISK_GATE", "1")

    portfolio = {
        "total_equity": 50_000.0,
        "peak_equity_usd": 50_000.0,
        "metadata": {"total_equity_source": "broker_liquidation_value"},
        "fuse_readback": _session_blocked_readback(),
    }
    monkeypatch.setattr(
        gate, "resolve_production_drift_status_from_store", lambda *_a, **_k: None
    )
    monkeypatch.setattr(gate, "_current_fuse_trade_date", lambda *_a, **_k: "2026-12-07")
    result = gate.evaluate_portfolio_new_risk_admission(portfolio)

    assert result.disposition is NewRiskDisposition.NEW_RISK_PROHIBITED
    assert result.reason_codes == ("FUSE_SESSION_BLOCKED",)


def _load_route_module(monkeypatch):
    """Load the HTTP entrypoint with the real calendar adapter restored.

    ``test_request_handling.load_module`` installs a stub
    ``entrypoints.cloud_run`` that always reports the market open.  Restore the
    production adapter; the tests then freeze the QPK clock underneath it
    instead of replacing ``_schwab_market_open_now`` itself.
    """

    for key in (
        "SCHWAB_FORCE_RUN",
        "SCHWAB_UNIFIED_NOTIFICATION_ENABLED",
        "FUSE_READBACK_MODE",
        "FUSE_TRADE_DATE",
        "FUSE_OBSERVE_UNTIL",
        "FUSE_READBACK_STATE_PATH",
        "FUSE_READBACK_STATE_URI",
    ):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("SCHWAB_FORCE_RUN", "false")
    monkeypatch.setenv("SCHWAB_UNIFIED_NOTIFICATION_ENABLED", "false")

    from test_request_handling import load_module

    module = load_module()
    monkeypatch.setattr(module, "is_market_open_now", cloud_run.is_market_open_now)
    return module


def _install_offline_route_stubs(monkeypatch, module):
    """Stub every persistence/notification seam; keep reports in memory."""

    reports: list[dict] = []
    events: list[str] = []

    def persist_execution_report(report, **_kwargs):
        reports.append(dict(report))
        return SYNTHETIC_REPORT_URI

    def log_runtime_event(_context, event, **_fields):
        events.append(event)

    monkeypatch.setattr(module, "persist_execution_report", persist_execution_report)
    monkeypatch.setattr(module, "log_runtime_event", log_runtime_event)
    monkeypatch.setattr(module, "publish_strategy_plugin_alerts", lambda *_a, **_k: None)
    monkeypatch.setattr(module, "send_tg_message", lambda *_a, **_k: None)
    monkeypatch.setattr(module, "publish_notification", lambda *_a, **_k: None)
    monkeypatch.setattr(module, "_notify_runtime_error", lambda *_a, **_k: None)
    monkeypatch.setattr(module, "_publish_runtime_failure_notification", lambda *_a, **_k: None)
    monkeypatch.setattr(module, "_notify_digest_coverage_failure", lambda *_a, **_k: None)
    monkeypatch.setattr(module, "_report_requires_digest_coverage", lambda _report: False)
    monkeypatch.setattr(module, "attach_signal_data_provenance", lambda _report: None)
    monkeypatch.setattr(module, "attach_cycle_execution_receipt", lambda *_a, **_k: None)
    monkeypatch.setattr(
        module, "attach_terminal_fallback_execution_receipt", lambda *_a, **_k: None
    )
    monkeypatch.setattr(module, "load_strategy_plugin_signals", lambda: ((), None))
    monkeypatch.setattr(module, "attach_strategy_plugin_report", lambda *_a, **_k: None)

    import charles_schwab_platform.notifications.unified as unified

    monkeypatch.setattr(unified, "persist_completed_report", lambda _report, **_k: True)
    return reports, events


def _execution_result():
    return types.SimpleNamespace(
        execution={},
        allocation={},
        account_observation=None,
        submitted_orders=(),
        trade_logs=(),
    )


def _call_route(module):
    with module.app.test_request_context("/run", method="POST"):
        return module.handle_schwab()


_CLOSED_ROUTE_TIMES = (
    "2026-11-30T09:29:59",
    "2026-11-30T16:00:00",
    "2026-11-30T20:30:00",
    "2026-12-07T03:00:00",
    "2026-11-27T13:00:00",
    "2026-12-24T13:00:00",
    "2026-12-05T12:00:00",
)

_OPEN_ROUTE_TIMES = (
    "2026-11-30T09:30:00",
    "2026-11-30T15:59:59",
    "2026-11-27T12:59:59",
    "2026-12-24T12:59:59",
    "2026-10-28T09:30:00",
    "2027-03-15T09:30:00",
)


@pytest.mark.parametrize("local_iso", _CLOSED_ROUTE_TIMES)
def test_handle_schwab_refuses_non_regular_session_times(monkeypatch, local_iso):
    _freeze_market_clock(monkeypatch, _at(local_iso))
    module = _load_route_module(monkeypatch)
    reports, events = _install_offline_route_stubs(monkeypatch, module)
    invoked: list[str] = []
    monkeypatch.setattr(
        module,
        "run_strategy_core",
        lambda *_a, **_k: invoked.append(local_iso) or _execution_result(),
    )

    # The production adapter, not a test double, makes the decision.
    assert module._schwab_market_open_now() == (False, None)

    body, status = _call_route(module)

    assert (body, status) == ("Market Closed", 200)
    assert invoked == []
    assert "market_hours_check_failed" not in events
    assert "market_closed" in events
    assert reports[-1]["status"] == "skipped"
    assert reports[-1]["diagnostics"]["skip_reason"] == "market_closed"


@pytest.mark.parametrize("local_iso", _OPEN_ROUTE_TIMES)
def test_handle_schwab_runs_strategy_inside_regular_and_half_day_sessions(
    monkeypatch, local_iso
):
    _freeze_market_clock(monkeypatch, _at(local_iso))
    module = _load_route_module(monkeypatch)
    reports, events = _install_offline_route_stubs(monkeypatch, module)
    invoked: list[str] = []
    monkeypatch.setattr(
        module,
        "run_strategy_core",
        lambda *_a, **_k: invoked.append(local_iso) or _execution_result(),
    )

    assert module._schwab_market_open_now() == (True, None)

    body, status = _call_route(module)

    assert (body, status) == ("OK", 200)
    assert invoked == [local_iso]
    assert "market_closed" not in events
    assert reports  # the report stayed in memory and was not persisted remotely


def test_handle_schwab_calendar_exception_skips_strategy(monkeypatch):
    _freeze_market_clock(monkeypatch, _at("2026-11-30T10:00:00"))
    module = _load_route_module(monkeypatch)
    reports, events = _install_offline_route_stubs(monkeypatch, module)
    invoked: list[str] = []
    monkeypatch.setattr(
        module,
        "run_strategy_core",
        lambda *_a, **_k: invoked.append("called") or _execution_result(),
    )

    def failing_calendar(_name):
        raise RuntimeError("synthetic calendar failure")

    monkeypatch.setattr(cloud_run.mcal, "get_calendar", failing_calendar)

    body, status = _call_route(module)

    assert (body, status) == ("Market Closed", 200)
    assert "market_hours_check_failed" in events
    assert "market_closed" in events
    assert invoked == []
    assert reports[-1]["diagnostics"]["skip_reason"] == "market_closed"


class _BrokerDouble:
    """Offline broker double; never opens a broker connection."""

    def __init__(self) -> None:
        self.submitted: list[OrderIntent] = []
        self.cancelled: list[str] = []
        self.account_hashes: list[str] = []

    def submit_order(self, order_intent: OrderIntent) -> ExecutionReport:
        self.submitted.append(order_intent)
        return ExecutionReport(
            symbol=order_intent.symbol,
            side=order_intent.side,
            quantity=order_intent.quantity,
            status="accepted",
            broker_order_id="SYNTH-ACK",
            raw_payload={},
        )

    def submit_equity_order(
        self,
        _client,
        account_hash,
        order_intent: OrderIntent,
        *,
        pre_place_check=None,
    ):
        self.account_hashes.append(account_hash)
        if pre_place_check is not None:
            pre_place_check()
        return self.submit_order(order_intent)

    def cancel_order(self, order_id: str, account_hash: str | None = None) -> str:
        self.cancelled.append(order_id)
        self.cancel_account_hashes = getattr(self, "cancel_account_hashes", [])
        self.cancel_account_hashes.append(account_hash)
        return f"cancelled:{order_id}"


class _RejectingExecutionPort:
    """QPK-compatible port that raises a chosen guard reason."""

    def __init__(self, reason: str) -> None:
        self.reason = reason
        self.calls = 0

    def submit_order(self, _order_intent: OrderIntent) -> ExecutionReport:
        self.calls += 1
        raise SessionGuardRejected(self.reason)


def _guarded_production_port(broker: _BrokerDouble, *, now, client=None):
    adapters = SchwabRuntimeBrokerAdapters(
        managed_symbols=("SOXL", "SOXX"),
        fetch_account_snapshot_fn=lambda *_a, **_k: None,
        fetch_quotes_fn=lambda *_a, **_k: {},
        fetch_daily_price_history_fn=lambda *_a, **_k: [],
        submit_equity_order_fn=broker.submit_equity_order,
        clock=now,
    )
    return adapters.build_execution_port(
        broker if client is None else client, "synthetic-account"
    )


def _buy_plan():
    symbols = ("SOXL", "SOXX")
    portfolio = {
        "market_values": dict.fromkeys(symbols, 0.0),
        "quantities": dict.fromkeys(symbols, 0),
        "total_equity": 50_000.0,
        "liquid_cash": 5_000.0,
        "cash_sweep_symbol": None,
        "portfolio_rows": (),
    }
    allocation = {
        "target_mode": "value",
        "strategy_symbols": symbols,
        "risk_symbols": symbols,
        "income_symbols": (),
        "safe_haven_symbols": (),
        "targets": dict.fromkeys(symbols, 300.0),
    }
    execution = {
        "trade_threshold_value": 10.0,
        "reserved_cash": 0.0,
        "signal_display": "hold",
        "status_display": "",
        "dashboard_text": "",
        "separator": "---",
        "cash_only_execution": True,
    }
    plan = {
        "account_hash": "synthetic-account",
        "portfolio": portfolio,
        "allocation": allocation,
        "execution": execution,
    }
    return plan, portfolio, execution, allocation


def _run_buy_cycle(execution_port):
    plan, portfolio, execution, allocation = _buy_plan()

    def no_refresh(_client):
        raise AssertionError("a refused cycle must not refresh and resume")

    return execute_rebalance_cycle(
        client=object(),
        plan=plan,
        portfolio=portfolio,
        execution=execution,
        allocation=allocation,
        fetch_managed_snapshot=no_refresh,
        market_data_port=CallableMarketDataPort(
            quote_loader=lambda symbol: QuoteSnapshot(
                symbol=symbol,
                as_of=_at("2026-11-30T10:00:00"),
                last_price=100.0,
                ask_price=100.0,
            )
        ),
        load_plan=lambda _snapshot: (plan, portfolio, execution, allocation),
        execution_port=execution_port,
        translator=build_translator("en"),
        limit_buy_premium=1.0,
        sell_settle_delay_sec=0.0,
        publish_order_issue=lambda _message: None,
    )


class _FakeStorageBucket:
    def __init__(self) -> None:
        self.list_calls: list[str] = []

    def list_blobs(self, prefix: str):
        self.list_calls.append(prefix)
        return []


class _FakeStorageClient:
    instances: list["_FakeStorageClient"] = []

    def __init__(self) -> None:
        self.buckets: list[_FakeStorageBucket] = []
        type(self).instances.append(self)

    def bucket(self, _name: str) -> _FakeStorageBucket:
        bucket = _FakeStorageBucket()
        self.buckets.append(bucket)
        return bucket


def test_buy_cycle_uses_synthetic_report_uri_and_in_memory_storage(monkeypatch):
    """A configured report URI must never reach a real GCS client in tests."""

    from google.cloud import storage

    _FakeStorageClient.instances.clear()
    monkeypatch.setattr(storage, "Client", _FakeStorageClient)
    monkeypatch.setenv("EXECUTION_REPORT_GCS_URI", SYNTHETIC_REPORT_URI)

    result = _run_buy_cycle(_RejectingExecutionPort("FUSE_SESSION_BLOCKED"))

    assert result.execution["session_guard_rejected"] == "FUSE_SESSION_BLOCKED"
    assert len(_FakeStorageClient.instances) == 1
    client = _FakeStorageClient.instances[0]
    assert len(client.buckets) == 1
    assert len(client.buckets[0].list_calls) == 1
    expected_profile = (os.environ.get("STRATEGY_PROFILE") or "").strip() or "soxl_soxx_trend_income"
    assert client.buckets[0].list_calls[0] == (
        f"e7-session-guard/report.json/charles_schwab/{expected_profile}/"
    )


@pytest.mark.parametrize(
    ("admission_iso", "after_close_iso"),
    [
        pytest.param("2026-11-30T15:59:59", "2026-11-30T16:00:30", id="regular-session"),
        pytest.param("2026-11-27T12:59:59", "2026-11-27T13:00:30", id="half-day"),
    ],
)
def test_cycle_admitted_before_close_is_refused_at_submission_time(
    monkeypatch, admission_iso, after_close_iso
):
    _freeze_market_clock(monkeypatch, _at(admission_iso))
    # The old admission guard still says open at admission time.
    assert cloud_run.is_market_open_now() == (True, None)

    broker = _BrokerDouble()
    port = _guarded_production_port(broker, now=lambda: _at(after_close_iso))
    result = _run_buy_cycle(port)

    assert broker.submitted == []
    assert result.submitted_orders == ()
    assert result.execution["session_guard_rejected"] == "FUSE_SESSION_BLOCKED"
    assert result.execution["no_op_reason"] == "FUSE_SESSION_BLOCKED"
    assert result.execution["execution_status"] == "blocked"
    assert result.execution["broker_submission_done"] is False
    assert result.execution["orders_pending_count"] == 0
    assert any("FUSE_SESSION_BLOCKED" in log for log in result.trade_logs)
    summary = summarize_execution_cycle_result(result, dry_run=False)
    assert summary["session_guard_rejected"] == "FUSE_SESSION_BLOCKED"


@pytest.mark.parametrize(
    "reason",
    ["FUSE_SESSION_BLOCKED", "calendar_unresolved", "SESSION_CLOCK_INVALID"],
)
def test_rebalance_cycle_records_guard_reason_and_stops_after_first_refusal(reason):
    port = _RejectingExecutionPort(reason)
    result = _run_buy_cycle(port)

    # Two buys were eligible; the first refusal halts the rest of the cycle.
    assert port.calls == 1
    assert result.submitted_orders == ()
    assert result.execution["session_guard_rejected"] == reason
    assert result.execution["no_op_reason"] == reason
    assert result.execution["execution_status"] == "blocked"
    assert (reason,) in (result.execution["notification_attention_reason_codes"],)


def test_production_execution_port_submits_inside_regular_session():
    broker = _BrokerDouble()
    port = _guarded_production_port(broker, now=lambda: _at("2026-11-30T10:00:00"))
    order = OrderIntent(symbol="SOXL", side="buy", quantity=1.0)

    report = port.submit_order(order)

    assert report.status == "accepted"
    assert broker.submitted == [order]
    assert broker.account_hashes == ["synthetic-account"]


class _RecordingMarketClock:
    """Mutable market clock that records every guard read and build boundary."""

    def __init__(self, instant: datetime) -> None:
        self.instant = instant
        self.events: list[tuple[str, datetime]] = []

    def now(self) -> datetime:
        self.events.append(("clock", self.instant))
        return self.instant

    def advance_to(self, instant: datetime) -> None:
        self.instant = instant
        self.events.append(("order_build", instant))


class _RecordingSchwabClient:
    """Minimal Schwab client double; records when ``place_order`` is called."""

    def __init__(self, clock: _RecordingMarketClock) -> None:
        self.clock = clock
        self.placed: list[tuple[datetime, str, dict]] = []

    def place_order(self, account_hash, order):
        self.clock.events.append(("place", self.clock.instant))
        instant = self.clock.now()
        self.placed.append((instant, account_hash, order))
        return types.SimpleNamespace(
            status_code=201,
            text="",
            headers={"Location": "/orders/SYNTH-ACK"},
        )


def _production_limit_buy_port(
    monkeypatch,
    clock: _RecordingMarketClock,
    *,
    build_finishes_at: datetime,
):
    """Production port wired to the real QPK Schwab order builder.

    The stopwatch crossing happens inside the protected order-construction
    step, not before the port-level guard. The real builder is retained so the
    limit-price validation and Schwab order construction run unchanged.
    """
    import schwab.orders.equities as equities

    real_builder = equities.equity_buy_limit

    def slow_build(symbol, quantity, price):
        clock.advance_to(build_finishes_at)
        return real_builder(symbol, quantity, price)

    monkeypatch.setattr(equities, "equity_buy_limit", slow_build)

    from quant_platform_kit.schwab import submit_equity_order

    client = _RecordingSchwabClient(clock)
    adapters = SchwabRuntimeBrokerAdapters(
        managed_symbols=("SOXL",),
        fetch_account_snapshot_fn=lambda *_a, **_k: None,
        fetch_quotes_fn=lambda *_a, **_k: {},
        fetch_daily_price_history_fn=lambda *_a, **_k: [],
        submit_equity_order_fn=submit_equity_order,
        clock=clock.now,
    )
    return adapters.build_execution_port(client, "synthetic-account"), client


def _limit_buy_order() -> OrderIntent:
    return OrderIntent(
        symbol="SOXL",
        side="buy",
        quantity=1.0,
        order_type="limit",
        limit_price=10.0,
    )


def _guard_reads_after_order_build(clock: _RecordingMarketClock) -> list[datetime]:
    build_index = max(
        index for index, (kind, _instant) in enumerate(clock.events) if kind == "order_build"
    )
    reads: list[datetime] = []
    for kind, instant in clock.events[build_index + 1 :]:
        if kind == "place":
            break
        if kind == "clock":
            reads.append(instant)
    return reads


def test_submission_refused_when_order_construction_crosses_the_close(monkeypatch):
    """A limit buy that builds across 16:00 must never reach ``place_order``."""

    close = _at("2026-11-30T16:00:00")
    clock = _RecordingMarketClock(_at("2026-11-30T15:59:59.000"))
    port, client = _production_limit_buy_port(
        monkeypatch,
        clock,
        build_finishes_at=_at("2026-11-30T16:00:00.001"),
    )

    with pytest.raises(SessionGuardRejected) as caught:
        port.submit_order(_limit_buy_order())

    assert caught.value.reason == "FUSE_SESSION_BLOCKED"
    assert client.placed == []
    # The final guard read happened after construction and observed the close.
    final_reads = _guard_reads_after_order_build(clock)
    assert len(final_reads) == 2
    assert all(instant >= close for instant in final_reads)


def test_submission_inside_session_rechecks_after_order_construction(monkeypatch):
    """The broker is called only after a post-construction check before 16:00."""

    close = _at("2026-11-30T16:00:00")
    clock = _RecordingMarketClock(_at("2026-11-30T15:59:58.000"))
    port, client = _production_limit_buy_port(
        monkeypatch,
        clock,
        build_finishes_at=_at("2026-11-30T15:59:59.999"),
    )

    report = port.submit_order(_limit_buy_order())

    assert report.status == "accepted"
    assert len(client.placed) == 1
    called_at = client.placed[0][0]
    assert called_at < close
    # Without the post-construction check the pre-fix wiring calls the broker
    # with no guard read between order construction and place_order.
    final_reads = _guard_reads_after_order_build(clock)
    assert len(final_reads) == 2
    assert all(instant < close for instant in final_reads)
    assert clock.events.index(("place", called_at)) > clock.events.index(
        ("clock", final_reads[-1])
    )


def test_force_run_flag_does_not_bypass_submission_guard(monkeypatch):
    monkeypatch.setenv("SCHWAB_FORCE_RUN", "true")
    broker = _BrokerDouble()
    port = _guarded_production_port(broker, now=lambda: _at("2026-12-07T03:00:00"))

    with pytest.raises(SessionGuardRejected) as caught:
        port.submit_order(OrderIntent(symbol="SOXL", side="buy", quantity=1.0))

    assert caught.value.reason == "FUSE_SESSION_BLOCKED"
    assert broker.submitted == []


def _install_production_route_composer(monkeypatch, module, broker, now):
    """Wire the real composer/runtime path to an offline broker double.

    The route must reach the production composer (and therefore the production
    guarded execution-port factory) instead of a test-authored port.  Only
    durable execution de-duplication is disabled: it is unrelated to the
    session guard and would otherwise require an external claim store.
    """

    plan, portfolio, execution, allocation = _buy_plan()
    market_data_port = CallableMarketDataPort(
        quote_loader=lambda symbol: QuoteSnapshot(
            symbol=symbol,
            as_of=_at("2026-11-30T10:00:00"),
            last_price=100.0,
            ask_price=100.0,
        )
    )
    adapters = SchwabRuntimeBrokerAdapters(
        managed_symbols=("SOXL", "SOXX"),
        fetch_account_snapshot_fn=lambda *_a, **_k: None,
        fetch_quotes_fn=lambda *_a, **_k: {},
        fetch_daily_price_history_fn=lambda *_a, **_k: [],
        submit_equity_order_fn=broker.submit_equity_order,
        clock=now,
    )
    composer = SchwabRuntimeComposer(
        project_id=None,
        service_name="synthetic-schwab",
        secret_id="synthetic-token",
        app_key=None,
        app_secret=None,
        token_path="synthetic-token.json",
        strategy_profile="synthetic",
        strategy_domain="us_equity",
        strategy_display_name="Synthetic",
        strategy_display_name_localized="Synthetic",
        notify_lang="en",
        tg_token=None,
        tg_chat_id=None,
        managed_symbols=("SOXL", "SOXX"),
        benchmark_symbol="QQQ",
        signal_effective_after_trading_days=1,
        dry_run_only=False,
        limit_buy_premium=1.0,
        sell_settle_delay_sec=0.0,
        post_sell_refresh_attempts=1,
        post_sell_refresh_interval_sec=0.0,
        safe_haven_cash_substitute_threshold_usd=0.0,
        broker_adapters=types.SimpleNamespace(
            build_market_data_port=lambda _client: market_data_port,
            build_portfolio_port=lambda _client: CallablePortfolioPort(lambda: portfolio),
            build_execution_port=adapters.build_execution_port,
            build_order_status_fetcher=lambda *_a, **_k: None,
        ),
        strategy_adapters=types.SimpleNamespace(
            translator=build_translator("en"),
            fetch_reference_history=lambda _port: None,
            resolve_rebalance_plan=lambda **_kwargs: plan,
            build_strategy_plugin_notification_lines=lambda _signals: (),
            build_strategy_plugin_error_notification_lines=lambda _error: (),
        ),
        client_builder=lambda *_a, **_k: object(),
        run_id_builder=lambda: "synthetic-run",
        event_logger=lambda *_a, **_k: None,
        report_builder=lambda *_a, **_k: {},
        report_persister=lambda *_a, **_k: None,
        env_reader=lambda name, default="": {
            "SCHWAB_EXECUTION_STATE_CLOUD_URI": "gs://example-synthetic/execution-state",
        }.get(name, default),
        notification_builder=lambda **_kwargs: types.SimpleNamespace(
            notification_port=CallableNotificationPort(lambda _message: None),
            delivery_events=[],
        ),
        reporting_builder=lambda **_kwargs: types.SimpleNamespace(
            build_log_context=lambda: {}
        ),
    )
    build_config = SchwabRuntimeComposer.build_rebalance_config

    def build_config_without_durable_claim(self, **kwargs):
        return replace(
            build_config(self, **kwargs),
            execution_dedup_enabled=False,
            execution_state_store=None,
        )

    monkeypatch.setattr(
        SchwabRuntimeComposer,
        "build_rebalance_config",
        build_config_without_durable_claim,
    )
    finalized: list[dict] = []

    def capture_finalize(_report, **kwargs):
        finalized.append(dict(kwargs))

    monkeypatch.setattr(module, "build_composer", lambda **_kwargs: composer)
    monkeypatch.setattr(module, "build_execution_report", lambda *_a, **_k: {})
    monkeypatch.setattr(module, "finalize_runtime_report", capture_finalize)
    monkeypatch.setattr(module, "_runtime_revision_diagnostics", lambda **_kwargs: {})
    monkeypatch.setattr(module, "build_signal_snapshot", lambda **_kwargs: {})
    return composer, finalized


def test_force_run_keeps_admission_bypass_but_production_runtime_is_guarded(
    monkeypatch, _isolated_lifecycle_history, _no_external_alert_sends
):
    _freeze_market_clock(monkeypatch, _at("2026-12-07T03:00:00"))
    lifecycle_writes = _capture_lifecycle_local_writes(monkeypatch)
    module = _load_route_module(monkeypatch)
    _install_offline_route_stubs(monkeypatch, module)
    monkeypatch.setenv("SCHWAB_FORCE_RUN", "true")
    monkeypatch.setenv(
        "SCHWAB_EXECUTION_STATE_CLOUD_URI", "gs://example-synthetic/execution-state"
    )
    # The shared route harness stubs the summary builder; restore the real one
    # so the report assertion covers production summary fields.
    monkeypatch.setattr(
        module, "summarize_execution_cycle_result", summarize_execution_cycle_result
    )

    broker = _BrokerDouble()
    now = lambda: _at("2026-12-07T03:00:00")  # noqa: E731 - compact test clock
    # The shared route harness replaces the production cycle with a no-op;
    # restore the real service while keeping the production composer route.
    from charles_schwab_platform.application.rebalance_service import (
        run_strategy_core as run_rebalance_cycle,
    )

    monkeypatch.setattr(module, "run_rebalance_cycle", run_rebalance_cycle)
    composer, finalized = _install_production_route_composer(
        monkeypatch, module, broker, now
    )

    body, status = _call_route(module)

    # Force-run still bypasses admission, but the production composer/runtime
    # can only reach the broker through the guarded port, which refuses.
    assert (body, status) == ("OK", 200)
    assert broker.submitted == []
    assert finalized
    summary = finalized[-1]["summary"]
    assert summary["session_guard_rejected"] == "FUSE_SESSION_BLOCKED"
    assert summary["execution_status"] == "blocked"
    assert composer is not None
    assert _no_external_alert_sends == []
    assert lifecycle_writes
    assert all(path.is_relative_to(_isolated_lifecycle_history) for path in lifecycle_writes)


def test_handle_schwab_records_session_guard_rejection_in_report(monkeypatch):
    _freeze_market_clock(monkeypatch, _at("2026-11-30T10:00:00"))
    module = _load_route_module(monkeypatch)
    reports, events = _install_offline_route_stubs(monkeypatch, module)
    # The shared route harness stubs the summary builder; restore the real one
    # so the production report fields are exercised.
    monkeypatch.setattr(
        module, "summarize_execution_cycle_result", summarize_execution_cycle_result
    )
    result = types.SimpleNamespace(
        execution={
            "execution_status": "blocked",
            "no_op_reason": "FUSE_SESSION_BLOCKED",
            "session_guard_rejected": "FUSE_SESSION_BLOCKED",
            "broker_submission_done": False,
            "orders_pending_count": 0,
        },
        allocation={},
        account_observation=None,
        submitted_orders=(),
        trade_logs=("Order submission refused outside the regular session",),
    )
    monkeypatch.setattr(module, "run_strategy_core", lambda *_a, **_k: result)

    body, status = _call_route(module)

    assert (body, status) == ("OK", 200)
    assert reports[-1]["summary"]["session_guard_rejected"] == "FUSE_SESSION_BLOCKED"
    assert reports[-1]["summary"]["execution_status"] == "blocked"
    assert reports[-1]["diagnostics"]["session_guard_rejected"] == "FUSE_SESSION_BLOCKED"
    assert "market_closed" not in events


class _AcceptThenRefuseExecutionPort:
    """First buy is acknowledged; the next buy is refused locally at the close."""

    def __init__(
        self,
        broker_order_id: str | None = "SYNTH-ACK-1",
        refusal_reason: str = "FUSE_SESSION_BLOCKED",
    ) -> None:
        self.calls = 0
        self.broker_order_id = broker_order_id
        self.refusal_reason = refusal_reason
        self.accepted: list[OrderIntent] = []

    def submit_order(self, order_intent: OrderIntent) -> ExecutionReport:
        self.calls += 1
        if self.calls == 1:
            self.accepted.append(order_intent)
            return ExecutionReport(
                symbol=order_intent.symbol,
                side=order_intent.side,
                quantity=order_intent.quantity,
                status="accepted",
                broker_order_id=self.broker_order_id,
                raw_payload={},
            )
        raise SessionGuardRejected(self.refusal_reason)


def test_cycle_reports_accepted_order_and_close_refusal_reason(monkeypatch):
    monkeypatch.delenv("EXECUTION_REPORT_GCS_URI", raising=False)
    monkeypatch.delenv("SCHWAB_UNIFIED_NOTIFICATION_ENABLED", raising=False)
    monkeypatch.setenv("DIGEST_OPAQUE_ACCOUNT_UID", "synthetic-account")
    monkeypatch.setenv("DIGEST_TARGET_ID", "synthetic-target")
    monkeypatch.setenv("GITHUB_RUN_ID", "synthetic-run")
    port = _AcceptThenRefuseExecutionPort()

    result = _run_buy_cycle(port)

    # The acknowledged first order is still reported normally.
    assert len(port.accepted) == 1
    assert [order["status"] for order in result.submitted_orders] == ["accepted"]
    assert result.submitted_orders[0]["broker_order_id"] == "SYNTH-ACK-1"
    assert result.execution["orders_pending_count"] == 1
    # The refusal is the named reason, not an unknown broker outcome.
    assert result.execution["session_guard_rejected"] == "FUSE_SESSION_BLOCKED"
    assert result.execution["no_op_reason"] == "FUSE_SESSION_BLOCKED"
    assert result.execution["notification_attention_reason_codes"] == ("FUSE_SESSION_BLOCKED",)

    from charles_schwab_platform.notifications.unified import publish_cycle

    sent: list[str] = []
    config = types.SimpleNamespace(
        dry_run_only=False,
        strategy_profile="synthetic",
        notification_attention_reason_codes=(),
    )
    publish_cycle(result, config=config, legacy=lambda: sent.append("cycle"))

    event = result.execution["notification_events"][-1]
    assert event["event_kind"] == "blocked_run"
    assert event["incident_reason"] == "FUSE_SESSION_BLOCKED"
    assert event["order_count"] == 1
    assert sent == ["cycle"]


def test_cycle_keeps_missing_broker_id_and_reports_refusal_separately(monkeypatch):
    monkeypatch.delenv("EXECUTION_REPORT_GCS_URI", raising=False)
    monkeypatch.delenv("SCHWAB_UNIFIED_NOTIFICATION_ENABLED", raising=False)
    monkeypatch.setenv("DIGEST_OPAQUE_ACCOUNT_UID", "synthetic-account")
    monkeypatch.setenv("DIGEST_TARGET_ID", "synthetic-target")
    monkeypatch.setenv("GITHUB_RUN_ID", "synthetic-run")
    port = _AcceptThenRefuseExecutionPort(broker_order_id=None)

    result = _run_buy_cycle(port)

    # The 201 response without a Location header leaves the first identity
    # unknown; that is not converted into a bare close reason.
    assert "broker_order_id" not in result.submitted_orders[0]
    assert result.execution["session_guard_rejected"] == "FUSE_SESSION_BLOCKED"

    from charles_schwab_platform.notifications.unified import publish_cycle

    sent: list[str] = []
    translator = build_translator("en")

    def legacy(reason=None):
        # Mirror the production legacy composer: each event has its own body.
        if reason == "broker_order_id_missing":
            sent.append(translator("broker_order_id_missing"))
        elif reason == "FUSE_SESSION_BLOCKED":
            sent.append(translator("session_guard_refused", reason=reason))
        else:
            sent.append("cycle")

    config = types.SimpleNamespace(
        dry_run_only=False,
        strategy_profile="synthetic",
        notification_attention_reason_codes=(),
    )
    publish_cycle(result, config=config, legacy=legacy)

    events = result.execution["notification_events"]
    assert [event["event_kind"] for event in events] == [
        "order_status_unknown",
        "blocked_run",
    ]
    assert events[0]["incident_reason"] == "pending_reconciliation"
    assert events[1]["incident_reason"] == "FUSE_SESSION_BLOCKED"
    # Assert the message contents, not only the send count: the legacy path is
    # used when unified routing is disabled, and reusing one body would hide
    # either the missing broker identity or the local refusal.
    assert len(sent) == 2
    assert sent[0] != sent[1]
    assert "order id" in sent[0].lower()
    assert "missing" in sent[0].lower()
    assert "FUSE_SESSION_BLOCKED" in sent[1]
    assert "FUSE_SESSION_BLOCKED" not in sent[0]


@pytest.mark.parametrize("failure", ["raise", "not_delivered"])
def test_missing_id_publish_failure_keeps_refusal_alert_and_records_diagnostic(
    monkeypatch, failure,
):
    """A failed missing-ID alert must not suppress the separate refusal alert.

    An undelivered alert is recorded and the cycle returns; a raised error is
    still propagated (to the HTTP failure path) after the refusal is sent.
    """

    monkeypatch.setenv("SCHWAB_UNIFIED_NOTIFICATION_ENABLED", "false")
    monkeypatch.delenv("EXECUTION_REPORT_GCS_URI", raising=False)
    monkeypatch.setenv("DIGEST_OPAQUE_ACCOUNT_UID", "synthetic-account")
    monkeypatch.setenv("DIGEST_TARGET_ID", "synthetic-target")
    monkeypatch.setenv("GITHUB_RUN_ID", "synthetic-run")

    plan, portfolio, execution, allocation = _buy_plan()
    attempts: list[str] = []

    def flaky_send(message):
        attempts.append(message)
        if len(attempts) == 1:
            if failure == "raise":
                raise OSError("synthetic missing-ID publish failure")
            return False
        return True

    runtime = SchwabRebalanceRuntime(
        fetch_reference_history=lambda: None,
        portfolio_port=CallablePortfolioPort(lambda: portfolio),
        market_data_port=CallableMarketDataPort(
            quote_loader=lambda symbol: QuoteSnapshot(
                symbol=symbol,
                as_of=_at("2026-11-30T10:00:00"),
                last_price=100.0,
                ask_price=100.0,
            )
        ),
        resolve_rebalance_plan=lambda **_kwargs: plan,
        notifications=CallableNotificationPort(flaky_send),
        execution_port_factory=lambda _account_hash: _AcceptThenRefuseExecutionPort(
            broker_order_id=None
        ),
        order_status_fetcher_factory=lambda _account_hash: None,
    )
    config = SchwabRebalanceConfig(
        translator=build_translator("en"),
        strategy_display_name="Synthetic",
        limit_buy_premium=1.0,
        sell_settle_delay_sec=0.0,
        strategy_profile="synthetic",
        dry_run_only=False,
        cash_only_execution=True,
        notify_no_trade_cycles=True,
    )

    from charles_schwab_platform.application.rebalance_service import (
        run_strategy_core as run_cycle,
    )

    if failure == "raise":
        with pytest.raises(OSError):
            run_cycle(runtime=runtime, config=config)
        assert len(attempts) == 2
        assert "FUSE_SESSION_BLOCKED" in attempts[1]
        return
    result = run_cycle(runtime=runtime, config=config)

    assert result.execution["session_guard_rejected"] == "FUSE_SESSION_BLOCKED"
    assert len(attempts) == 2
    assert "missing order id" in attempts[0].lower()
    assert "FUSE_SESSION_BLOCKED" in attempts[1]
    failures = result.execution["notification_publish_failures"]
    assert len(failures) == 1
    assert failures[0]["event_kind"] == "order_status_unknown"
    assert failures[0]["reason"]
    assert failures[0]["error_type"] == "not_delivered"
    summary = summarize_execution_cycle_result(result, dry_run=False)
    assert summary["notification_publish_failures"] == failures


@pytest.mark.parametrize(
    ("reason", "expected_phrase", "forbidden_phrase"),
    [
        (
            "calendar_unresolved",
            "market calendar could not establish",
            "outside the regular session",
        ),
        (
            "SESSION_CLOCK_INVALID",
            "session clock could not establish",
            "outside the regular session",
        ),
        (
            "FUSE_SESSION_BLOCKED",
            "outside the regular session",
            "could not establish",
        ),
    ],
)
def test_mixed_order_refusal_message_states_the_real_reason(
    monkeypatch, reason, expected_phrase, forbidden_phrase
):
    """Calendar/clock uncertainty must not be reported as a closed session."""

    monkeypatch.setenv("SCHWAB_UNIFIED_NOTIFICATION_ENABLED", "false")
    monkeypatch.delenv("EXECUTION_REPORT_GCS_URI", raising=False)
    monkeypatch.setenv("DIGEST_OPAQUE_ACCOUNT_UID", "synthetic-account")
    monkeypatch.setenv("DIGEST_TARGET_ID", "synthetic-target")
    monkeypatch.setenv("GITHUB_RUN_ID", "synthetic-run")

    plan, portfolio, execution, allocation = _buy_plan()
    sent: list[str] = []

    runtime = SchwabRebalanceRuntime(
        fetch_reference_history=lambda: None,
        portfolio_port=CallablePortfolioPort(lambda: portfolio),
        market_data_port=CallableMarketDataPort(
            quote_loader=lambda symbol: QuoteSnapshot(
                symbol=symbol,
                as_of=_at("2026-11-30T10:00:00"),
                last_price=100.0,
                ask_price=100.0,
            )
        ),
        resolve_rebalance_plan=lambda **_kwargs: plan,
        notifications=CallableNotificationPort(
            lambda message: sent.append(message) or True
        ),
        execution_port_factory=lambda _account_hash: _AcceptThenRefuseExecutionPort(
            broker_order_id=None, refusal_reason=reason
        ),
        order_status_fetcher_factory=lambda _account_hash: None,
    )
    config = SchwabRebalanceConfig(
        translator=build_translator("en"),
        strategy_display_name="Synthetic",
        limit_buy_premium=1.0,
        sell_settle_delay_sec=0.0,
        strategy_profile="synthetic",
        dry_run_only=False,
        cash_only_execution=True,
        notify_no_trade_cycles=True,
    )

    from charles_schwab_platform.application.rebalance_service import (
        run_strategy_core as run_cycle,
    )

    result = run_cycle(runtime=runtime, config=config)

    assert result.execution["session_guard_rejected"] == reason
    assert len(sent) == 2
    refusal_message = sent[1]
    assert reason in refusal_message
    assert expected_phrase in refusal_message.lower()
    assert forbidden_phrase not in refusal_message.lower()


def test_cancel_after_close_reaches_broker_through_production_factory():
    broker = _BrokerDouble()
    port = _guarded_production_port(
        broker,
        now=lambda: _at("2026-11-30T16:30:00"),
        client=broker,
    )

    # Cancels pass through the guard's production delegate after the close.
    assert port.cancel_order("synthetic-order-1") == "cancelled:synthetic-order-1"
    assert broker.cancelled == ["synthetic-order-1"]
    assert broker.cancel_account_hashes == ["synthetic-account"]

    with pytest.raises(SessionGuardRejected):
        port.submit_order(OrderIntent(symbol="SOXL", side="buy", quantity=1.0))
    assert broker.submitted == []


def test_enforced_fuse_without_readback_never_posts_external_alert(
    monkeypatch, _no_external_alert_sends
):
    """The gate may page operationally, but no offline test may reach Telegram."""

    monkeypatch.setenv("SCHWAB_UNIFIED_NOTIFICATION_ENABLED", "false")
    monkeypatch.setenv("FUSE_READBACK_MODE", "enforce")
    monkeypatch.setenv("FUSE_TRADE_DATE", datetime.now(NY).date().isoformat())
    monkeypatch.setenv("TELEGRAM_TOKEN", "synthetic-token")
    monkeypatch.setenv("GLOBAL_TELEGRAM_CHAT_ID", "synthetic-chat")
    monkeypatch.setenv("STRATEGY_PLUGIN_ALERT_TELEGRAM_BOT_TOKEN", "synthetic-token")
    monkeypatch.setenv("STRATEGY_PLUGIN_ALERT_TELEGRAM_CHAT_IDS", "synthetic-chat")

    plan, portfolio, execution, allocation = _buy_plan()
    sent: list[str] = []
    runtime = SchwabRebalanceRuntime(
        fetch_reference_history=lambda: None,
        portfolio_port=CallablePortfolioPort(lambda: portfolio),
        market_data_port=CallableMarketDataPort(
            quote_loader=lambda symbol: QuoteSnapshot(
                symbol=symbol,
                as_of=_at("2026-11-30T10:00:00"),
                last_price=100.0,
                ask_price=100.0,
            )
        ),
        resolve_rebalance_plan=lambda **_kwargs: plan,
        notifications=CallableNotificationPort(
            lambda message: sent.append(message) or True
        ),
        execution_port_factory=lambda _account_hash: _RejectingExecutionPort(
            "FUSE_SESSION_BLOCKED"
        ),
        order_status_fetcher_factory=lambda _account_hash: None,
    )
    config = SchwabRebalanceConfig(
        translator=build_translator("en"),
        strategy_display_name="Synthetic",
        limit_buy_premium=1.0,
        sell_settle_delay_sec=0.0,
        strategy_profile="synthetic",
        dry_run_only=False,
        cash_only_execution=True,
        notify_no_trade_cycles=True,
    )

    from charles_schwab_platform.application.rebalance_service import (
        run_strategy_core as run_cycle,
    )

    result = run_cycle(runtime=runtime, config=config)

    # The gate still produced its fail-closed admission diagnostics...
    assert any("FUSE_READBACK_MISSING_FAIL_CLOSED" in log for log in result.trade_logs)
    # ...but its Telegram sender never reached an external transport.
    assert _no_external_alert_sends == []


def test_production_legacy_publisher_sends_distinct_missing_id_and_refusal_messages(
    monkeypatch, _isolated_lifecycle_history, _no_external_alert_sends
):
    """The production legacy composer must not send one cycle body twice."""

    monkeypatch.setenv("SCHWAB_UNIFIED_NOTIFICATION_ENABLED", "false")
    monkeypatch.delenv("EXECUTION_REPORT_GCS_URI", raising=False)
    monkeypatch.setenv("DIGEST_OPAQUE_ACCOUNT_UID", "synthetic-account")
    monkeypatch.setenv("DIGEST_TARGET_ID", "synthetic-target")
    monkeypatch.setenv("GITHUB_RUN_ID", "synthetic-run")
    # Reviewer environment: enforced FUSE readback plus synthetic Telegram
    # settings must never turn this offline regression into a real alert.
    current_trade_date = datetime.now(NY).date().isoformat()
    monkeypatch.setenv("FUSE_READBACK_MODE", "enforce")
    monkeypatch.setenv("FUSE_TRADE_DATE", current_trade_date)
    monkeypatch.setenv("TELEGRAM_TOKEN", "synthetic-token")
    monkeypatch.setenv("GLOBAL_TELEGRAM_CHAT_ID", "synthetic-chat")
    monkeypatch.setenv("STRATEGY_PLUGIN_ALERT_TELEGRAM_BOT_TOKEN", "synthetic-token")
    monkeypatch.setenv("STRATEGY_PLUGIN_ALERT_TELEGRAM_CHAT_IDS", "synthetic-chat")
    lifecycle_writes = _capture_lifecycle_local_writes(monkeypatch)

    plan, portfolio, execution, allocation = _buy_plan()
    portfolio["fuse_readback"] = _clean_session_readback(current_trade_date)
    sent: list[str] = []
    runtime = SchwabRebalanceRuntime(
        fetch_reference_history=lambda: None,
        portfolio_port=CallablePortfolioPort(lambda: portfolio),
        market_data_port=CallableMarketDataPort(
            quote_loader=lambda symbol: QuoteSnapshot(
                symbol=symbol,
                as_of=_at("2026-11-30T10:00:00"),
                last_price=100.0,
                ask_price=100.0,
            )
        ),
        resolve_rebalance_plan=lambda **_kwargs: plan,
        notifications=CallableNotificationPort(
            lambda message: sent.append(message) or True
        ),
        execution_port_factory=lambda _account_hash: _AcceptThenRefuseExecutionPort(
            broker_order_id=None
        ),
        order_status_fetcher_factory=lambda _account_hash: None,
    )
    config = SchwabRebalanceConfig(
        translator=build_translator("en"),
        strategy_display_name="Synthetic",
        limit_buy_premium=1.0,
        sell_settle_delay_sec=0.0,
        strategy_profile="synthetic",
        dry_run_only=False,
        cash_only_execution=True,
        notify_no_trade_cycles=True,
    )

    from charles_schwab_platform.application.rebalance_service import (
        run_strategy_core as run_cycle,
    )

    result = run_cycle(runtime=runtime, config=config)

    assert result.execution["session_guard_rejected"] == "FUSE_SESSION_BLOCKED"
    assert len(sent) == 2
    assert sent[0] != sent[1]
    assert "missing order id" in sent[0].lower()
    assert "FUSE_SESSION_BLOCKED" not in sent[0]
    assert "FUSE_SESSION_BLOCKED" in sent[1]
    assert "missing order id" not in sent[1].lower()
    # The risk gate's own sender never reached an external transport.
    assert _no_external_alert_sends == []
    # Lifecycle telemetry stayed inside the redirected tmp root.
    assert lifecycle_writes
    assert all(path.is_relative_to(_isolated_lifecycle_history) for path in lifecycle_writes)


@pytest.mark.parametrize("reason", ["FUSE_SESSION_BLOCKED", "calendar_unresolved"])
def test_production_legacy_publisher_names_first_order_refusal_reason(
    monkeypatch, _isolated_lifecycle_history, _no_external_alert_sends, reason
):
    """A zero-submission refusal must say why, not render a plain heartbeat."""

    monkeypatch.setenv("SCHWAB_UNIFIED_NOTIFICATION_ENABLED", "false")
    monkeypatch.delenv("EXECUTION_REPORT_GCS_URI", raising=False)
    monkeypatch.setenv("DIGEST_OPAQUE_ACCOUNT_UID", "synthetic-account")
    monkeypatch.setenv("DIGEST_TARGET_ID", "synthetic-target")
    monkeypatch.setenv("GITHUB_RUN_ID", "synthetic-run")
    _capture_lifecycle_local_writes(monkeypatch)

    plan, portfolio, execution, allocation = _buy_plan()
    sent: list[str] = []
    runtime = SchwabRebalanceRuntime(
        fetch_reference_history=lambda: None,
        portfolio_port=CallablePortfolioPort(lambda: portfolio),
        market_data_port=CallableMarketDataPort(
            quote_loader=lambda symbol: QuoteSnapshot(
                symbol=symbol,
                as_of=_at("2026-11-30T10:00:00"),
                last_price=100.0,
                ask_price=100.0,
            )
        ),
        resolve_rebalance_plan=lambda **_kwargs: plan,
        notifications=CallableNotificationPort(
            lambda message: sent.append(message) or True
        ),
        execution_port_factory=lambda _account_hash: _RejectingExecutionPort(reason),
        order_status_fetcher_factory=lambda _account_hash: None,
    )
    config = SchwabRebalanceConfig(
        translator=build_translator("en"),
        strategy_display_name="Synthetic",
        limit_buy_premium=1.0,
        sell_settle_delay_sec=0.0,
        strategy_profile="synthetic",
        dry_run_only=False,
        cash_only_execution=True,
        notify_no_trade_cycles=True,
    )

    from charles_schwab_platform.application.rebalance_service import (
        run_strategy_core as run_cycle,
    )

    result = run_cycle(runtime=runtime, config=config)

    assert result.execution["session_guard_rejected"] == reason
    assert len(sent) == 1
    assert reason in sent[0]
    assert _no_external_alert_sends == []


def test_production_legacy_publisher_keeps_accepted_order_with_refusal(
    monkeypatch, _isolated_lifecycle_history, _no_external_alert_sends
):
    """A mixed cycle alert names the refusal and keeps the accepted order."""
    reason = "calendar_unresolved"

    monkeypatch.setenv("SCHWAB_UNIFIED_NOTIFICATION_ENABLED", "false")
    monkeypatch.delenv("EXECUTION_REPORT_GCS_URI", raising=False)
    monkeypatch.setenv("DIGEST_OPAQUE_ACCOUNT_UID", "synthetic-account")
    monkeypatch.setenv("DIGEST_TARGET_ID", "synthetic-target")
    monkeypatch.setenv("GITHUB_RUN_ID", "synthetic-run")
    _capture_lifecycle_local_writes(monkeypatch)

    plan, portfolio, execution, allocation = _buy_plan()
    port = _AcceptThenRefuseExecutionPort(refusal_reason=reason)
    sent: list[str] = []
    runtime = SchwabRebalanceRuntime(
        fetch_reference_history=lambda: None,
        portfolio_port=CallablePortfolioPort(lambda: portfolio),
        market_data_port=CallableMarketDataPort(
            quote_loader=lambda symbol: QuoteSnapshot(
                symbol=symbol,
                as_of=_at("2026-11-30T10:00:00"),
                last_price=100.0,
                ask_price=100.0,
            )
        ),
        resolve_rebalance_plan=lambda **_kwargs: plan,
        notifications=CallableNotificationPort(
            lambda message: sent.append(message) or True
        ),
        execution_port_factory=lambda _account_hash: port,
        order_status_fetcher_factory=lambda _account_hash: None,
    )
    config = SchwabRebalanceConfig(
        translator=build_translator("en"),
        strategy_display_name="Synthetic",
        limit_buy_premium=1.0,
        sell_settle_delay_sec=0.0,
        strategy_profile="synthetic",
        dry_run_only=False,
        cash_only_execution=True,
        notify_no_trade_cycles=True,
    )

    from charles_schwab_platform.application.rebalance_service import (
        run_strategy_core as run_cycle,
    )

    result = run_cycle(runtime=runtime, config=config)

    assert result.execution["session_guard_rejected"] == reason
    assert len(sent) == 1
    assert reason in sent[0]
    assert port.accepted and port.accepted[0].symbol in sent[0]
    assert "outside the regular session" not in sent[0].lower()
    assert _no_external_alert_sends == []
