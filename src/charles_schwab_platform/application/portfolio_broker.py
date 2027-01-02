"""Schwab evidence and single-attempt writes for one portfolio book."""

import logging
import re
from collections import Counter, defaultdict
from dataclasses import dataclass, replace
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal as D
from functools import lru_cache, wraps
from hashlib import sha256
from zoneinfo import ZoneInfo

from httpx import Response
from schwab.client import Client
from schwab.orders.common import Session
from schwab.orders.equities import equity_buy_limit, equity_sell_limit
from quant_platform_kit.portfolio_book.broker import (
    REGULAR, Account, Answer, Capabilities, Cash, Fill, History, Movement, Order, OrderRecord, Position, Quote,
)
from quant_platform_kit.portfolio_book.reconciliation import FINAL

ZERO = D(0)
SESSIONS = {"regular": Session.NORMAL, "pre_market": Session.AM, "post_market": Session.PM}
STATUS = {**dict.fromkeys((s.value for s in Client.Order.Status), "working"),
          "UNKNOWN": "unknown", "REJECTED": "rejected", "FILLED": "filled", "EXPIRED": "expired",
          "CANCELED": "cancelled", "REPLACED": "cancelled"}
TRANSFERS = {"ACH_RECEIPT", "ACH_DISBURSEMENT", "CASH_RECEIPT", "CASH_DISBURSEMENT",
             "WIRE_IN", "WIRE_OUT", "ELECTRONIC_FUND", "JOURNAL"}


@dataclass(frozen=True)
class Settings:
    currency: str = "USD"
    timezone: str = "America/New_York"
    calendar: str = "NYSE"
    source: str = "schwab"
    max_pending_fee: D = ZERO
    history_days: int = 30
    row_limit: int = 3000
    enabled_sessions: frozenset[str] | list[str] = REGULAR

    def __post_init__(self):
        if not frozenset(self.enabled_sessions) <= SESSIONS.keys():
            raise ValueError("unsupported_session")

def _read(fn):
    @wraps(fn)
    def safe(*args, **kwargs):
        try:
            return fn(*args, **kwargs)
        except Exception:
            pass
        raise ValueError("broker_read_failed")
    return safe

def _number(value):
    n = D(str(value))
    if not n.is_finite(): raise ValueError
    return n

def _time(value):
    at = datetime.fromisoformat(value)
    if at.tzinfo is None: raise ValueError
    return at


@lru_cache(maxsize=2)
def _previous(day, calendar):
    import pandas_market_calendars as calendars
    return calendars.get_calendar(calendar).valid_days(day - timedelta(days=30), day - timedelta(days=1))[-1].date()

def _configure(client):
    if isinstance(client, Client):
        client.session.follow_redirects = False
        client.logger = logging.Logger("portfolio", logging.CRITICAL)
        client._log_response = lambda *_: None  # The SDK otherwise reads even an error body.

def _request(method, *args, **kwargs):
    # HTTPX logs the account URL at INFO and httpcore traces response headers.
    loggers = [logging.getLogger(k) for k in ("httpx", "httpcore.http11", "httpcore.http2")]
    saved = [log.disabled for log in loggers]
    try:
        for log in loggers:
            log.disabled = True
        return method(*args, **kwargs)
    finally:
        for log, disabled in zip(loggers, saved, strict=True):
            log.disabled = disabled

def _get(method, *args, **kwargs):
    response = _request(method, *args, **kwargs)
    if response.status_code != 200: raise ValueError
    return response.json(parse_float=D) if isinstance(response, Response) else response.json()

def _positions(account):
    return (p for p in account.get("positions", []) if p["instrument"].get("type") != "SWEEP_VEHICLE")

def _cash_fields(account):
    b = account["currentBalances"]
    base = _number(b["cashBalance"])
    total = _number(b["liquidationValue"]) - sum(_number(p["marketValue"]) for p in _positions(account))
    return total, base, base + _number(b.get("moneyMarketFund", 0))

def _cash(account, reserved):
    # Withdrawal power on margin can include a loan. No settled-only margin field is proven.
    total, base, swept = _cash_fields(account)
    b = account["currentBalances"]
    if account["type"] != "CASH" or _number(b.get("marginBalance", 0)):
        raise ValueError
    # The account value moves with the prices. It tells whether a sweep is part of the cash balance or cash is missing.
    implied, total = total, min(base, swept, key=lambda cash: abs(total - cash))
    if abs(implied - total) * 100 > _number(b["liquidationValue"]):
        raise ValueError
    settled = min(total - max(ZERO, _number(b.get("unsettledCash", 0))), _number(b["cashAvailableForWithdrawal"]))
    frozen = max(reserved, total - _number(b["cashAvailableForTrading"]), ZERO)
    return Cash(total, max(ZERO, settled), frozen)

def _orders(rows):
    for row in rows:
        yield row
        yield from _orders(row.get("childOrderStrategies", []))

def _order(row, currency, sessions):
    legs = row.get("orderLegCollection", [])
    if len(legs) != 1 or legs[0]["instrument"]["assetType"] != "EQUITY":
        return
    leg, key = legs[0], str(row["orderId"])
    side = {"BUY": "buy", "SELL": "sell"}.get(leg["instruction"])
    if not side: return
    kind = row["orderType"]
    if kind == "LIMIT" and row.get("duration") == "DAY" and row.get("session") in sessions:
        kind = "limit"
    terms = Order(leg["instrument"]["symbol"], side, _number(leg["quantity"]),
                  _number(row["price"]) if row.get("price") is not None else None, kind)
    executions = (x for a in row.get("orderActivityCollection", []) if a.get("activityType", "EXECUTION") == "EXECUTION"
                  for x in a.get("executionLegs", []))
    trades, seen = [], Counter()
    for x in executions:
        at, price, q = _time(x["time"]), _number(x["price"]), _number(x["quantity"])
        stamp = f"{key}/{at.astimezone(timezone.utc)}/{price.normalize()}/{q.normalize()}"
        seen[stamp] += 1
        trades.append(Fill(sha256(f"{stamp}/{seen[stamp]}".encode()).hexdigest(), at, key, q, price, None))
    filled = sum((f.quantity for f in trades), ZERO)
    if filled != _number(row["filledQuantity"]):
        raise ValueError
    record = OrderRecord(key, _time(row["enteredTime"]), terms, currency, STATUS.get(row["status"], "unknown"), filled)
    return record, sorted(trades, key=lambda f: (f.at, f.id))

def _movement(tx, currency):
    name, amount = tx["type"], _number(tx["netAmount"])
    desc = (tx.get("description") or "").upper()
    items = tx.get("transferItems", [])
    symbols = {i.get("symbol") for item in items if (i := item.get("instrument", {})).get("assetType")
               in {"EQUITY", "COLLECTIVE_INVESTMENT"}}
    kind = name.lower() if name in {"TAX", "FEE", "INTEREST", "DIVIDEND"} else "other"
    if name in TRANSFERS and amount and not symbols:
        kind = "deposit" if amount > 0 else "withdrawal"
    elif name == "DIVIDEND_OR_INTEREST":
        labels = {"TAX": "tax", "WITHH": "tax", "INTEREST": "interest", "FEE": "fee", "DIV": "dividend"}
        kind = next((v for k, v in labels.items() if k in desc), "other")
    symbol = symbols.pop() if kind == "dividend" and len(symbols) == 1 else None
    return Movement(str(tx["activityId"]), _time(tx["time"]), currency, amount, kind, symbol)


class PortfolioBroker:
    def __init__(self, client, account_hash, settings=Settings(), *, now=lambda: datetime.now(timezone.utc), daily=None):
        self.client, self.key, self.cfg = client, account_hash, settings
        self.zone, self.now, self.daily = ZoneInfo(settings.timezone), now, daily
        self._sessions = {SESSIONS[name].value for name in REGULAR | frozenset(settings.enabled_sessions)}
        _configure(client)
        self.capabilities = Capabilities(False, "next_day", D(1), frozenset({"limit"}),
            frozenset({"deposit", "withdrawal", "dividend", "tax", "interest", "fee", "other"}),
            False, _number(settings.max_pending_fee), supported_sessions=frozenset(SESSIONS),
            session_opens={"pre_market": time(8), "post_market": time(16, 5)})

    def _page(self, transactions, left, right):
        if transactions:
            page = _get(self.client.get_transactions, self.key, start_date=left, end_date=right)
        else:
            page = _get(self.client.get_orders_for_account, self.key, from_entered_datetime=left,
                        to_entered_datetime=right, max_results=self.cfg.row_limit)
        if not isinstance(page, list): raise ValueError
        whole = len(page) < self.cfg.row_limit
        if transactions:
            return [(r["activityId"], r) for r in page], whole
        return [(r["orderId"], r) for r in _orders(page) if r.get("orderLegCollection")], whole

    def _history(self, since, transactions=False):
        end = self.now().astimezone(timezone.utc)
        floor = end - timedelta(days=60)
        since = since or floor
        start, step = max(since, floor).astimezone(timezone.utc), timedelta(days=self.cfg.history_days)
        if step <= timedelta(0) or not 0 < self.cfg.row_limit <= 3000:
            raise ValueError
        rows, complete = {}, since >= floor
        while start <= end:
            stop = min(start + step, end)
            page, whole = self._page(transactions, max(floor, start - timedelta(seconds=1)), stop + timedelta(seconds=1))
            complete &= whole
            for key, r in page:
                if not key or rows.setdefault(str(key), r) != r:
                    raise ValueError
            if stop == end: break
            start = stop
        field = "time" if transactions else "enteredTime"
        return [r for r in rows.values() if since <= _time(r[field]) <= end], complete

    @_read
    def account(self) -> Account:
        a = _get(self.client.get_account, self.key, fields=Client.Account.Fields.POSITIONS)["securitiesAccount"]
        rows, complete = self._history(None)
        if not complete: raise ValueError
        held, reserved, positions = Counter(), ZERO, {}
        for row in rows:
            if STATUS.get(row["status"]) in FINAL: continue
            legs = row["orderLegCollection"]
            for leg in legs:
                remaining = _number(row.get("remainingQuantity", leg["quantity"]) if len(legs) == 1 else leg["quantity"])
                if leg["instruction"] == "SELL" and leg["instrument"]["assetType"] == "EQUITY":
                    held[leg["instrument"]["symbol"]] += remaining
                elif leg["instruction"].startswith("BUY"):
                    priced = row.get("price") and leg["instrument"]["assetType"] == "EQUITY"
                    reserved += remaining * _number(row["price"]) if priced else _number(a["currentBalances"]["liquidationValue"])
        for p in _positions(a):
            i, long, short = p["instrument"], _number(p["longQuantity"]), _number(p["shortQuantity"])
            symbol = i["symbol"] if i["assetType"] == "EQUITY" else i["assetType"] + ":" + i["symbol"]
            if long:
                positions[symbol] = Position(long, max(ZERO, long - held[symbol]))
            if short:
                positions["SHORT:" + symbol] = Position(-short, ZERO)
        return Account({self.cfg.currency: _cash(a, reserved)}, positions)

    def _executions(self, since):
        rows, complete = self._history(since)
        return [pair for r in rows if (pair := _order(r, self.cfg.currency, self._sessions))], complete

    @_read
    def orders(self, since) -> History[OrderRecord]:
        pairs, complete = self._executions(since)
        closed = _previous(self.now().astimezone(self.zone).date(), self.cfg.calendar) if complete else None
        return History(tuple(order for order, _ in pairs), complete, closed)

    @_read
    def fills(self, since) -> History[Fill]:
        pairs, complete = self._executions(since)
        transactions, ok = self._history(since, True)
        fees, fills = defaultdict(D), []
        executed = {o.id for o, trades in pairs if trades and o.status in FINAL}
        for tx in transactions:
            key = str(tx.get("orderId"))
            if tx["type"] == "TRADE" and key in executed and tx.get("status", "VALID") == "VALID":
                fees[key] += sum(abs(_number(i.get("cost", i.get("amount"))))
                                 for i in tx["transferItems"] if i.get("feeType"))
        for order, trades in pairs:
            fee = fees.get(order.id)
            fills.extend(replace(f, fee=fee if f is trades[-1] or fee is None else ZERO) for f in trades)
        return History(tuple(fills), complete and ok)

    @_read
    def movements(self, since) -> History[Movement]:
        # The fills carry these trades, or did before they were folded. An order can be much older than its trade.
        orders, complete = self._history(None)
        represented = {pair[0].id for r in orders if (pair := _order(r, self.cfg.currency, self._sessions)) and pair[1]}
        rows, ok = self._history(since, True)
        # A pending or invalid row moves no money. It counts from the day on which it is valid.
        rows = [t for t in rows if t.get("status", "VALID") == "VALID"]
        return History(tuple(_movement(t, self.cfg.currency) for t in rows
                             if t["type"] != "TRADE" or str(t.get("orderId")) not in represented), complete and ok)

    @_read
    def quotes(self, symbols) -> dict[str, Quote]:
        rows, result = _get(self.client.get_quotes, symbols), {}
        for symbol in symbols:
            row = rows.get(symbol, {})
            if row.get("realtime") is True:
                q = row["quote"]
                result[symbol] = Quote(*(_number(q[k]) for k in ("bidPrice", "askPrice", "bidSize", "askSize")),
                                       datetime.fromtimestamp(q["quoteTime"] / 1000, self.zone),
                                       self.cfg.source, q["securityStatus"].upper() != "NORMAL")
        return result

    def _write(self, method, *args, cancel=None):
        try:
            response = _request(method, *args)
            code = response.status_code
            if code in (400, 401, 403, 422):
                return Answer("rejected")
            if cancel and code in (200, 204):
                return Answer("accepted", cancel)
            if cancel is None and code == 201:
                match = re.fullmatch(r"(?:https://[^/]+)?/trader/v1/accounts/([^/]+)/orders/([0-9]+)",
                                     response.headers["Location"])
                if match and match[1] == self.key:
                    return Answer("accepted", match[2])
        except Exception:
            pass
        return Answer("unknown")

    def submit(self, order: Order, tag: str, *, session: str = "regular") -> Answer:
        if session not in self.cfg.enabled_sessions:
            return Answer("rejected")
        if not (order.kind == "limit" and order.side in ("buy", "sell") and order.symbol and ":" not in order.symbol
                and isinstance(order.limit, D) and order.limit.is_finite() and order.limit > 0
                and isinstance(order.quantity, D) and order.quantity.is_finite() and order.quantity > 0
                and order.quantity == order.quantity.to_integral()):
            return Answer("rejected")
        build = equity_buy_limit if order.side == "buy" else equity_sell_limit
        spec = build(order.symbol, int(order.quantity), format(order.limit, "f")).set_session(SESSIONS[session]).build()
        return self._write(self.client.place_order, self.key, spec)

    def cancel(self, id: str) -> Answer:
        return self._write(self.client.cancel_order, id, self.key, cancel=id) if id else Answer("rejected")


@_read
def closes(broker: PortfolioBroker, day, symbols) -> dict[str, D]:
    """Use raw daily history supplied by the job. Schwab candles are split-adjusted."""
    result = {}
    for symbol in symbols:
        rows = {date.fromisoformat(r["date"][:10]): _number(r["close"]) for r in broker.daily(symbol, day)
                if _number(r["volume"]) > 0}
        result[symbol] = rows[max(d for d in rows if d <= day)]
        if result[symbol] <= 0: raise ValueError
    return result
