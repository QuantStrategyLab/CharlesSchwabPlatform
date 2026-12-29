"""The Schwab session of the shared portfolio job, without network."""

import json
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace as Row

import pytest

job = pytest.importorskip("quant_platform_kit.portfolio_book.job")
from scripts import start_portfolio as start
from test_portfolio_broker import KEY, NOW, ClientDouble


@pytest.fixture
def rig(monkeypatch):
    ctx = Row(client=ClientDouble(), secrets=[], history=[], tokens=[],
              cfg=Row(login="example-token", history_secret="example-history",
                      adapter=dict(account_hash=KEY, max_pending_fee="0.1")))

    def secret(name):
        ctx.secrets.append(name)
        return json.dumps({"creation_timestamp": 1, "token": {}}) if name == "example-token" else "value of " + name

    def client(key, app_secret, read, write):
        ctx.tokens.append((key, app_secret, read()))
        assert write({"token": "new"}) is None
        return ctx.client

    def rows(symbol, first, last, key):
        ctx.history.append((symbol, last - first, key))
        return [dict(date=last.isoformat(), close=4, adjClose=2, volume=1)]

    monkeypatch.setattr(job, "secret", secret)
    monkeypatch.setattr(job, "now", lambda: NOW)
    monkeypatch.setattr(start, "client_from_access_functions", client)
    monkeypatch.setattr(start, "daily_rows", rows)
    return ctx


def test_session_reads_with_the_refreshed_login_and_cannot_write(rig):
    settings = start.adapter(rig.cfg)
    assert (settings.currency, settings.calendar, settings.timezone) == ("USD", "NYSE", "America/New_York")
    broker = start.connect(rig.cfg, settings, None)
    assert set(vars(broker.client)) == set(start.READS)
    assert broker.account().cash["USD"].total == 1000 and not rig.client.writes
    assert broker.capabilities.simulated_account is False
    (key, app_secret, token), = rig.tokens
    assert "api-key" in key and "app-secret" in app_secret and token["creation_timestamp"] == 1


def test_past_closes_are_raw(rig):
    broker = start.connect(rig.cfg, start.adapter(rig.cfg), None)
    assert start.closes(broker, NOW.date(), ["TEST"]) == {"TEST": 4}
    assert rig.history == [("TEST", timedelta(days=14), "value of example-history")]


def test_probe_uses_the_same_session(rig):
    report = {}
    start.check(rig.cfg, start.adapter(rig.cfg), ["TEST"], report)
    assert report["reads_equal"] is report["all_quotes_realtime"] is True and not rig.client.writes


def test_only_manual_main_can_deploy():
    workflow = Path(".github/workflows/deploy-portfolio.yml").read_text()
    assert workflow.split("on:\n", 1)[1].split("permissions:", 1)[0].startswith("  workflow_dispatch:\n")
    assert "    if: github.event_name == 'workflow_dispatch' && github.ref == 'refs/heads/main'\n" in workflow
    for item in ("environment: main-credentials", "options: [keep, shadow, probe]", "persist-credentials: false",
                 "uv run --no-sync python -m quant_platform_kit.portfolio_book.deploy"):
        assert item in workflow
