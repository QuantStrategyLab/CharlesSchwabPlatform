"""Read-only Schwab evidence probe. Run with python -m scripts.probe_portfolio_broker."""

import json
import os
import re
from collections import Counter
from datetime import timedelta
from decimal import Decimal
from time import monotonic, time
from types import SimpleNamespace

import httpx
from schwab.client import Client
from quant_platform_kit.portfolio_book.journal import State
from quant_platform_kit.portfolio_book.reconciliation import FINAL, _check_orders, _read, balances

from charles_schwab_platform.application.portfolio_broker import (
    PortfolioBroker, Settings, _cash_fields, _configure, _time,
)
from scripts.schwab_native_identity import SECRET_ID, _access_token, _load_existing_token, _secret_project

TYPES = frozenset(Client.Transactions.TransactionType.__members__) | {"FEE", "TAX", "INTEREST", "DIVIDEND"}
READS = ("get_account", "get_orders_for_account", "get_transactions", "get_quotes")
FIELDS = ("cashBalance", "moneyMarketFund", "cashAvailableForTrading", "cashAvailableForWithdrawal",
          "unsettledCash", "marginBalance", "liquidationValue")
WORDS = set("ACH CASH JOURNAL WIRE TRANSFER RECEIPT DEPOSIT WITHDRAWAL DIVIDEND DIVIDENDS DIV QUALIFIED "
            "NON FOREIGN TAX WITHHELD WITHHOLDING INTEREST CREDIT DEBIT FEE FEES BUY SELL REINVESTMENT".split())


def _masked(tx, funds):
    symbols = {i.get("instrument", {}).get("symbol") for i in tx.get("transferItems", [])} | set(funds)
    name = tx["type"] if tx["type"] in TYPES else "OTHER"
    tokens = re.findall(r"[A-Z]+|\d+", (tx.get("description") or "").upper())
    return " ".join([name, *(t if t in WORDS - symbols else "#" * len(t) if t.isdigit() else "*" for t in tokens)])


def probe(client, key, settings, funds, opening, out, expected_remark=None):
    _configure(client)
    counts, durations, names, trades = Counter(), Counter(), set(), {}
    remarks = set()
    out.update(calls=counts, seconds=durations, cash_exact=False, opening_present=bool(opening))

    def observe(method):
        def read(*args, **kwargs):
            start = monotonic()
            counts[method] += 1
            try:
                response = getattr(client, method)(*args, **kwargs)
                if response.status_code == 200:
                    inspect(method, response.json())
                return response
            finally:
                durations[method] += round(monotonic() - start, 4)
        return read

    def inspect(method, rows):
        if method == "get_transactions":
            for tx in rows:
                names.add(_masked(tx, funds))
                if tx["type"] == "TRADE":
                    trades[str(tx.get("orderId"))] = _time(tx["time"]).astimezone(broker.zone).date()
                    out["order_id_present"] = out.get("order_id_present", True) and bool(tx.get("orderId"))
            out["names"] = sorted(names)
        elif method == "get_orders_for_account":
            remarks.update(r[k] for r in rows for k in ("tag", "remark") if r.get(k))
            out.update(remarks=len(remarks), remark_echoed=bool(expected_remark and expected_remark in remarks))
        elif method == "get_account":
            a = rows["securitiesAccount"]
            out.update(fields={k: k in a["currentBalances"] for k in FIELDS}, margin=a["type"] == "MARGIN")
            total, base, combined = _cash_fields(a)
            out.update(cash_fields_differ=total != combined, cash_matches_base=total == base)

    broker = PortfolioBroker(SimpleNamespace(**{k: observe(k) for k in READS}), key, settings)
    today = broker.now().astimezone(broker.zone).replace(hour=0, minute=0, second=0, microsecond=0)
    since = today - timedelta(days=10)
    state = State(since, {k: Decimal(v) for k, v in opening.items()}, {})
    out["all_quotes_realtime"] = bool(funds) and set(broker.quotes(funds)) == set(funds)
    try:
        first, second = _read(state, broker), _read(state, broker)
    except ValueError:
        # Still test the order/transaction link when settlement cannot be proven.
        first, second = (None, broker.orders(since), broker.fills(since), broker.movements(since)), None
    out["reads_equal"] = first is not None and first == second
    if not first:
        return
    account, orders, fills, movements = first
    records, executions, state.movements = ({r.id: r for r in h.rows} for h in (orders, fills, movements))
    _check_orders(state, records, executions, broker.capabilities)
    state.orders, state.fills = records, executions
    wider = broker.movements(since - timedelta(days=1))
    final = {r.id for r in records.values() if r.status in FINAL and r.filled}
    charged = {f.order_id for f in fills.rows if f.fee is not None}
    latest = {f.order_id: f.at.astimezone(broker.zone).date() for f in sorted(fills.rows, key=lambda f: f.at)}
    current = {k for k in final if latest[k] == today.date()}
    out.update(states=Counter(r.status for r in records.values()),
               final_executed=len(final), charges_present=bool(final) and final <= charged,
               same_day_fee=bool(current) and current <= charged, executed_today=len(current),
               fee_dates_match=bool(charged) and all(trades[k] == latest[k] for k in charged),
               movements=len(movements.rows), movement_ids_equal=wider.complete and
               state.movements == {r.id: r for r in wider.rows if r.at >= since})
    if account is None:
        raise ValueError
    expected, _ = balances(state)
    out["cash_exact"] = bool(opening and out["reads_equal"] and all(f.fee is not None for f in fills.rows)
                             and {k: v for k, v in expected.items() if v} == {k: v.total for k, v in account.cash.items() if v.total})


def main():
    out = {"completed": False}
    try:
        cfg = json.loads(os.environ["PORTFOLIO_SETTINGS"])
        key, funds, opening = cfg.pop("account_hash"), cfg.pop("funds"), cfg.pop("opening_cash", {})
        remark = cfg.pop("expected_remark", None)
        token, _ = _access_token(_load_existing_token(_secret_project(), SECRET_ID), now=time())
        if token and key:
            with httpx.Client(headers={"Authorization": "Bearer " + token}, follow_redirects=False) as session:
                probe(Client("probe", session), key, Settings(**cfg), funds, opening, out, remark)
                out["completed"] = True
    except Exception:
        pass
    print(json.dumps(out, sort_keys=True))


if __name__ == "__main__":
    main()
