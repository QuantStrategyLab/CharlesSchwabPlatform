"""Send the balances of one Schwab account to the console. Run as python -m scripts.report_account."""

from datetime import timedelta, timezone

from quant_platform_kit.portfolio_book import job, report
from schwab.client import Client

from charles_schwab_platform.application.external_flow_snapshot import (
    collect_external_flow_snapshot, project_external_flow_snapshot,
)
from charles_schwab_platform.application.portfolio_broker import _number
from charles_schwab_platform.application.stock_inventory import project_stock_inventory
from scripts.start_portfolio import session

CURRENCY = "USD"  # Schwab reports no currency. Its accounts are in dollars.
DAYS = 30


def _row(name, field, balances):
    return {"currency": CURRENCY, name: format(_number(balances[field]), "f"),
            "source_tag": field, "currency_source": "owner_confirmed"}


def _movements(client, account, end):
    """Read whole UTC days, so that every run describes a day with the same window."""
    start = end.astimezone(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0) - timedelta(days=DAYS - 1)
    raw = collect_external_flow_snapshot(client, account_hash=account, period_start=start.isoformat(),
                                         period_end=end.isoformat(), currency=CURRENCY, enabled=True, daily=True)
    return project_external_flow_snapshot(
        raw["transactions"], expected_account_hash=account, observed_account_hash=raw["account_hash"],
        period_start=raw["period_start"], period_end=raw["period_end"], currency=CURRENCY, enabled=True, daily=True)


def read(cfg):
    client = session(cfg)
    started = job.now()
    response = client.get_account(cfg.account, fields=Client.Account.Fields.POSITIONS)
    response.raise_for_status()
    account = response.json()["securitiesAccount"]
    balances = account["currentBalances"]
    facts = dict(account_hash=cfg.account, broker_reported_balances=[_row("net_assets", "liquidationValue", balances)],
                 cash=[_row("cash_balance", "cashBalance", balances)],
                 broker_account_type={"value": account["type"], "source_tag": "securitiesAccount.type"})
    # Schwab leaves the list out when the account holds nothing. Its value is then its cash.
    if _number(balances["liquidationValue"]) == _number(balances["cashBalance"]):
        account.setdefault("positions", [])
    holdings = project_stock_inventory({"securitiesAccount": account}, currency=CURRENCY)
    if holdings is not None:
        facts.update(broker_reported_positions=holdings, broker_reported_positions_scope="stocks_only",
                     broker_reported_positions_complete=True)
    return report.Reading(facts, started, job.now(), lambda: _movements(client, cfg.account, started))


if __name__ == "__main__":
    report.main("schwab", read)
