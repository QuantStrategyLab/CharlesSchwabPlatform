"""The Schwab account report on synthetic broker answers."""

from pathlib import Path
from types import SimpleNamespace as Row

import pytest

report = pytest.importorskip("quant_platform_kit.portfolio_book.report")
from scripts import report_account
from test_portfolio_broker import KEY, NOW, ClientDouble, holding, response, tx

CASH = [dict(instrument=dict(assetType="CURRENCY"), amount=5)]


@pytest.fixture
def client(monkeypatch):
    double = ClientDouble()
    double.asked = []

    def transactions(key, *, start_date, end_date, transaction_types):
        double.asked.append((start_date, end_date, len(transaction_types)))
        return response(double.transactions)

    double.get_account = lambda key, *, fields: Row(
        raise_for_status=lambda: None, json=ClientDouble.get_account(double, key, fields=fields).json)
    double.get_transactions = transactions
    monkeypatch.setattr(report_account, "session", lambda cfg: double)
    monkeypatch.setattr(report_account.job, "now", lambda: NOW)
    return double


def test_balances_holdings_and_movements(client):
    client.positions = [holding(3)]
    client.transactions = [tx(7, "ACH_RECEIPT", "5", transferItems=CASH)]
    reading = report_account.read(Row(account=KEY))
    source = dict(currency="USD", currency_source="owner_confirmed")
    assert reading.facts == dict(
        account_hash=KEY, broker_account_type=dict(value="CASH", source_tag="securitiesAccount.type"),
        broker_reported_balances=[dict(source, net_assets="1012", source_tag="liquidationValue")],
        cash=[dict(source, cash_balance="1000", source_tag="cashBalance")],
        broker_reported_positions=[dict(source, symbol="TEST", quantity="3", market_value="12")],
        broker_reported_positions_scope="stocks_only", broker_reported_positions_complete=True)
    flows = reading.movements()
    assert len(flows["windows"]) == 30 and [r["amount"] for w in flows["windows"] for r in w["records"]] == ["5"]
    assert flows["windows"][-1]["period_end"] == "2026-12-08T15:00:00.000Z" and not client.writes


@pytest.mark.parametrize("value,known", [(1000, True), (1012, False)])
def test_a_missing_list_is_empty_only_if_the_account_is_all_cash(client, value, known):
    account = client.get_account(KEY, fields=report_account.Client.Account.Fields.POSITIONS).json()
    del account["securitiesAccount"]["positions"]
    account["securitiesAccount"]["currentBalances"]["liquidationValue"] = value
    client.get_account = lambda key, *, fields: Row(raise_for_status=lambda: None, json=lambda: account)
    facts = report_account.read(Row(account=KEY)).facts
    assert facts.get("broker_reported_positions") == ([] if known else None)


def test_only_manual_main_can_deploy():
    workflow = Path(".github/workflows/deploy-account-report.yml").read_text()
    assert workflow.split("on:\n", 1)[1].split("permissions:", 1)[0].strip() == "workflow_dispatch:"
    for item in ("github.ref == 'refs/heads/main'", "environment: main-credentials", "MODE: report",
                 "SOURCE_COMMIT: ${{ github.sha }}", "persist-credentials: false"):
        assert item in workflow
