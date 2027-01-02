"""Offline Schwab evidence, transport and portfolio runner replay."""

import json
import logging
from collections import Counter
from dataclasses import replace
from datetime import datetime, timedelta
from decimal import Decimal as D
from pathlib import Path
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import httpx
import pytest
from schwab.client import Client

book = pytest.importorskip("quant_platform_kit.portfolio_book")
from quant_platform_kit.common.runtime_control_client import RuntimeControlDecision
from quant_platform_kit.portfolio_book.broker import Answer, Cash, Order, Position
from quant_platform_kit.portfolio_book.reconciliation import balances

from charles_schwab_platform.application.portfolio_broker import PortfolioBroker, Settings, closes
from scripts import probe_portfolio_broker as probe

NOW = datetime(2026, 12, 8, 10, tzinfo=ZoneInfo("America/New_York"))
START = NOW.replace(hour=0)
BUY = Order("TEST", "buy", D(3), D("4.0025"), "limit")
KEY = "synthetic"
LOCATION = "https://example.invalid/trader/v1/accounts/synthetic/orders/1"


def response(data):
    return SimpleNamespace(status_code=200, json=lambda: data)


def instrument(symbol="TEST", asset="EQUITY"):
    return dict(symbol=symbol, assetType=asset)


def holding(n, symbol="TEST", asset="EQUITY"):
    return dict(instrument=instrument(symbol, asset), longQuantity=max(0, n), shortQuantity=max(0, -n),
                marketValue=n * 4)


def tx(key, kind, amount, at=NOW, **kwargs):
    return dict(activityId=key, type=kind, status="VALID", netAmount=amount, time=at.isoformat(), **kwargs)


def trade(order=1, key=51, at=NOW):
    return tx(key, "TRADE", "-4.01", at, orderId=order, transferItems=[
        dict(instrument=instrument(), amount=1, cost=-4), dict(feeType="COMMISSION", cost="-0.007"),
        dict(feeType="SEC_FEE", amount="0.003")])


class ClientDouble:
    def __init__(self):
        self.now = NOW
        self.positions, self.orders, self.transactions = [], [], []
        self.cash, self.fields, self.kind = D(1000), {}, "CASH"
        self.calls, self.writes = Counter(), []

    def get_account(self, key, *, fields):
        assert key == KEY and fields == Client.Account.Fields.POSITIONS
        self.calls["account"] += 1
        b = dict(cashBalance=self.cash, cashAvailableForWithdrawal=self.cash, cashAvailableForTrading=self.cash,
                 liquidationValue=self.cash + sum(p["marketValue"] for p in self.positions))
        return response(dict(securitiesAccount=dict(type=self.kind, currentBalances=b | self.fields, positions=self.positions)))

    def get_orders_for_account(self, key, *, from_entered_datetime, to_entered_datetime, max_results):
        self.calls["orders"] += 1
        assert key == KEY and from_entered_datetime >= self.now - timedelta(days=60)
        return response([o for o in self.orders if from_entered_datetime <= datetime.fromisoformat(o["enteredTime"])
                         <= to_entered_datetime][:max_results])

    def get_transactions(self, key, *, start_date, end_date):
        self.calls["transactions"] += 1
        assert key == KEY
        return response([t for t in self.transactions if start_date <= datetime.fromisoformat(t["time"]) <= end_date])

    def get_quotes(self, symbols):
        self.calls["quotes"] += 1
        return response({s: dict(realtime=s != "LATE", quote=dict(
            bidPrice=4, askPrice="4.00", bidSize=300, askSize=200, securityStatus="Halted" if s == "HALT" else "Normal",
            quoteTime=int(self.now.timestamp() * 1000))) for s in symbols if s != "ABSENT"})

    def place_order(self, key, spec):
        assert key == KEY
        self.writes.append("submit")
        self.orders.append(dict(**spec, orderId=len(self.orders) + 1, status="WORKING", enteredTime=self.now.isoformat(),
                                filledQuantity=0, remainingQuantity=spec["orderLegCollection"][0]["quantity"],
                                orderActivityCollection=[]))
        return httpx.Response(201, headers={"Location": LOCATION[:-1] + str(len(self.orders))})

    def cancel_order(self, order_id, key):
        assert key == KEY
        self.writes.append("cancel")
        self.orders[int(order_id) - 1]["status"] = "CANCELED"
        return httpx.Response(200)

    def fill(self, n, price="4"):
        o = self.orders[-1]
        o["remainingQuantity"] -= n
        o["filledQuantity"] += n
        o["status"] = "WORKING" if o["remainingQuantity"] else "FILLED"
        o["orderActivityCollection"].append(dict(activityType="EXECUTION", activityId=100 + o["filledQuantity"],
            executionLegs=[dict(legId=1, time=self.now.isoformat(), price=price, quantity=n)]))


def adapter(ctx, **kwargs):
    return PortfolioBroker(ctx, KEY, Settings(source="feed", **kwargs), now=lambda: ctx.now,
                           daily=lambda s, d: [dict(date=d.isoformat(), close=4, volume=1)])


def test_account_sweep_settlement_sell_reservation_short_and_option():
    c = ClientDouble()
    b = adapter(c, currency="CAD")
    c.positions = [holding(D("5.5")), holding(-2, "ALT"), holding(1, "TEST", "OPTION")]
    c.fields = dict(cashBalance=900, moneyMarketFund=100, unsettledCash=150,
                    cashAvailableForWithdrawal=950, buyingPower=5000)
    b.submit(replace(BUY, side="sell"), "unused")
    c.fill(1)
    c.orders[0]["status"] = "PENDING_CANCEL"
    a = b.account()
    assert a.positions == {"TEST": Position(D("5.5"), D("3.5")), "SHORT:ALT": Position(-2, 0),
                           "OPTION:TEST": Position(1, 1)}
    assert a.cash == {"CAD": Cash(1000, 850, 0)}
    c.fields.update(cashBalance=1000, cashAvailableForWithdrawal=800, cashAvailableForTrading=995)
    assert b.account().cash["CAD"] == Cash(1000, 800, 5)
    b.cancel("1")
    assert b.account().positions["TEST"].sellable == D("5.5")
    c.fields["liquidationValue"] = 1000 + sum(p["marketValue"] for p in c.positions) + D("0.37")
    assert b.account().cash["CAD"].total == 1000


@pytest.mark.parametrize("kind,fields", [("MARGIN", dict(buyingPower=5000)), ("CASH", dict(marginBalance=-30)),
    ("CASH", dict(moneyMarketFund=25, cashBalance=600)), ("CASH", dict(cashAvailableForWithdrawal=None)),
    ("UNKNOWN", {}), ("CASH", dict(cashBalance="NaN"))])
def test_refuse_unproved_cash(kind, fields):
    c = ClientDouble()
    c.kind, c.fields = kind, fields
    with pytest.raises(ValueError, match="^broker_read_failed$") as err:
        adapter(c).account()
    assert err.value.__context__ is None


@pytest.mark.parametrize("status,expected", [
    ("PENDING_REPLACE", "working"), ("AWAITING_CONDITION", "working"), ("CANCELED", "cancelled"),
    ("REPLACED", "cancelled"), ("REJECTED", "rejected"), ("EXPIRED", "expired"), ("SURPRISE", "unknown")])
def test_orders_status_entered_time_and_overlap(status, expected):
    c = ClientDouble()
    b = adapter(c, history_days=2)
    assert b.submit(BUY, "private") == Answer("accepted", "1")
    o, = c.orders
    assert o["session"] == "NORMAL" and o["duration"] == "DAY" and o["price"] == "4.0025"
    assert o["orderLegCollection"] == [dict(instrument=instrument(), instruction="BUY", quantity=3)]
    assert "private" not in str(o)
    o.update(status=status, closeTime=(NOW + timedelta(seconds=1)).isoformat())
    c.now += timedelta(days=4)
    h = b.orders(NOW - timedelta(days=2))
    r, = h.rows
    assert h.complete and h.closed_through == c.now.date() - timedelta(days=1)
    assert (r.status, r.at, r.order, r.tag, c.calls["orders"]) == (expected, NOW, BUY, None, 3)
    assert not b.capabilities.echoes_tag and not b.capabilities.simulated_account


def test_partial_cancelled_executions_stable_after_reordering_and_late_fee():
    c = ClientDouble()
    b = adapter(c, max_pending_fee="0.5")
    assert b.capabilities.max_pending_fee == D("0.5") and b.capabilities.fee_at == "next_day"
    b.submit(BUY, "private")
    c.fill(1)
    first, = b.fills(START).rows
    assert first.fee is None
    c.now += timedelta(seconds=1)
    c.fill(1, "4.001")
    c.orders[0]["orderActivityCollection"].reverse()
    assert b.cancel("1") == Answer("accepted", "1")
    assert b.orders(START).rows[0].filled == 2
    assert [f.fee for f in b.fills(START).rows] == [None, None]
    c.transactions = [trade()]
    a, z = adapter(c).fills(START).rows
    assert (a.id, a.fee, z.at, z.price, z.fee) == (first.id, 0, c.now, D("4.001"), D("0.01"))
    assert z.id != a.id and not b.movements(START).rows
    c.orders[0]["filledQuantity"] += 1
    with pytest.raises(ValueError):
        b.orders(START)


def test_transfers_income_and_trades_outside_fills():
    c = ClientDouble()
    b = adapter(c)
    for _ in range(4):
        b.submit(BUY, "")
        c.fill(3)
    c.orders[0]["enteredTime"] = (START - timedelta(days=1)).isoformat()
    c.orders[1]["orderLegCollection"] *= 2
    c.orders[2]["orderLegCollection"][0]["instrument"]["assetType"] = "OPTION"
    c.orders[3].update(orderType="MARKET", price=None)
    c.transactions = [trade(i, key=i + 10) for i in range(1, 6)] + [
        tx(20, "ACH_RECEIPT", 5, START), tx(21, "WIRE_OUT", -2), tx(22, "JOURNAL", -3),
        tx(23, "DIVIDEND_OR_INTEREST", 3, description="CASH DIVIDEND", transferItems=[dict(instrument=instrument())]),
        tx(24, "DIVIDEND_OR_INTEREST", -1, description="FOREIGN TAX WITHHELD"),
        tx(25, "DIVIDEND_OR_INTEREST", "0.12", description="CREDIT INTEREST"),
        tx(26, "RECEIVE_AND_DELIVER", 0, transferItems=[dict(instrument=instrument(), amount=1)]),
        tx(27, "FEE", -1), tx(28, "CASH_DISBURSEMENT", -5)]
    r, = b.orders(START).rows
    assert r.id == "4" and r.status == "filled" and r.order.limit is None
    assert [f.order_id for f in b.fills(START).rows] == ["4"]
    moves = {m.id: m for m in b.movements(START).rows}
    assert set(moves) == set("12 13 15 20 21 22 23 24 25 26 27 28".split())
    assert [moves[str(n)].kind for n in range(20, 29)] == [
        "deposit", "withdrawal", "withdrawal", "dividend", "tax", "interest", "other", "fee", "withdrawal"]
    assert moves["23"].symbol == "TEST" and moves["25"].amount == D("0.12")
    assert moves["12"].amount == D("-4.01")


def test_history_limits_and_lookback():
    c = ClientDouble()
    b = adapter(c, row_limit=1)
    b.submit(BUY, "")
    assert not b.orders(START).complete and b.orders(START).closed_through is None
    with pytest.raises(ValueError):
        b.account()
    c.orders.clear()
    c.transactions = [tx(21, "WIRE_OUT", -2)]
    assert not b.movements(START).complete and not b.fills(START).complete
    assert not b.orders(NOW - timedelta(days=61)).complete


def test_a_pending_transfer_counts_once_it_is_valid():
    c = ClientDouble()
    c.transactions = [tx(21, "ACH_RECEIPT", 5, description="") | {"status": "PENDING"}]
    b = adapter(c)
    assert b.movements(START).complete and not b.movements(START).rows
    c.transactions[0]["status"] = "VALID"
    assert [m.amount for m in b.movements(START).rows] == [5]


def test_realtime_and_unadjusted_closes():
    b = adapter(ClientDouble())
    quotes = b.quotes(["ABSENT", "TEST", "LATE", "HALT"])
    assert set(quotes) == {"TEST", "HALT"} and quotes["HALT"].halted
    q = quotes["TEST"]
    assert (q.at, q.bid, q.ask, q.bid_size, q.ask_size, q.source, q.halted) == (NOW, 4, 4, 300, 200, "feed", False)
    b.daily = lambda s, d: [dict(date="2026-12-08", close=10, volume=0),
                           dict(date="2026-12-07", close="8.15", adjClose=4, volume=20),
                           dict(date="2026-12-09", close=4, volume=30)]
    assert closes(b, NOW.date(), ["TEST"]) == {"TEST": D("8.15")}
    with pytest.raises(ValueError):
        closes(b, NOW.date().replace(day=1), ["TEST"])


@pytest.mark.parametrize("changes", [dict(side="invalid"), dict(quantity=D("0.5")), dict(quantity=D(0)),
    dict(quantity=2.5), dict(limit=D("NaN")), dict(limit=None), dict(kind="market"), dict(symbol="SHORT:TEST")])
def test_no_invalid_writes(changes):
    c = ClientDouble()
    assert adapter(c).submit(replace(BUY, **changes), "") == Answer("rejected")
    assert not c.writes


@pytest.mark.parametrize("code,status", [(400, "rejected"), (403, "rejected"), (408, "unknown"), (429, "unknown"),
    (503, "unknown"), (401, "rejected"), (307, "unknown"), (None, "unknown"), (201, "unknown")])
def test_single_http_attempt_and_no_log(code, status, caplog):
    sent = []

    def send(request):
        sent.append(request.method)
        if code is None:
            raise httpx.ReadTimeout("private")
        return httpx.Response(code, headers={"Location": LOCATION} if code == 307 else {}, text="private")

    with httpx.Client(transport=httpx.MockTransport(send), follow_redirects=True) as session, caplog.at_level(logging.DEBUG):
        b = PortfolioBroker(Client("fake", session), KEY)
        assert b.submit(BUY, "unused") == b.cancel("1") == Answer(status)
    assert sent == ["POST", "DELETE"]
    assert all(x not in caplog.text for x in ("private", KEY, "TEST", "4.0025"))


def test_failed_http_body_is_never_used():
    c = ClientDouble()
    reads = []
    c.get_quotes = lambda *_: SimpleNamespace(status_code=503, json=lambda: reads.append("read"))
    with pytest.raises(ValueError, match="^broker_read_failed$") as exc:
        adapter(c).quotes(["TEST"])
    assert not reads and exc.value.__context__ is None


def test_real_runner_no_tag_one_share_flows_then_cancel(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(book.__file__).resolve().parents[3] / "tests"))
    market = pytest.importorskip("portfolio_book_market")
    market.offline(monkeypatch)
    job, c = market.Job(), ClientDouble()
    job.cfg = market.runner.Settings("live")
    ctrl = RuntimeControlDecision(True, True, True, "active", "live", "synthetic", True, job.limits.risk_tier, 1, "ok")
    monkeypatch.setattr(market.runner, "fetch_runtime_control_config", lambda **kwargs: ctrl)

    def run():
        b = adapter(c)
        return market.runner.run(job.j, b, job.limits, job.cfg, now=lambda: c.now,
            closes=lambda d: closes(b, d, job.limits.allowed_symbols), history_key="synthetic",
            read_stop=job.read_stop, read_halt=lambda: market.build_halt_marker(halted=False, reason="test", updated_at=c.now))

    assert run()["reason"] == "order_accepted"
    first, = c.orders
    assert first["remainingQuantity"] == 1
    assert c.calls == {"account": 4, "orders": 16, "transactions": 4, "quotes": 2}
    c.fill(1)
    symbol = first["orderLegCollection"][0]["instrument"]["symbol"]
    c.positions = [holding(1, symbol)]
    c.transactions = [trade(), tx(52, "ACH_RECEIPT", 5), tx(53, "DIVIDEND_OR_INTEREST", 1,
                      description="CASH DIVIDEND", transferItems=[dict(instrument=instrument(symbol))])]
    c.cash += D("1.99")
    c.now += timedelta(minutes=5)
    assert run()["reason"] == "order_accepted"
    assert job.j.head().tested and c.orders[1]["remainingQuantity"] > 1
    assert run()["reason"] == "working"
    c.now += timedelta(minutes=5)
    assert run()["reason"] == "cancel_accepted"
    assert c.writes == ["submit", "submit", "cancel"]
    c.now += timedelta(minutes=5)
    job.cfg = market.runner.Settings("shadow")
    assert run()["broker_reconciliation"] == "exact"
    head = job.j.head()
    assert head.orders["2"].status == "cancelled" and head.flows == {"USD": 5} and head.income == {"USD": 1}
    assert balances(head) == ({"USD": c.cash}, {symbol: 1})


def test_probe_only_reads_and_masks(monkeypatch, capsys):
    c = ClientDouble()
    adapter(c).submit(replace(BUY, quantity=D(1)), "")
    c.fill(1)
    c.orders[0]["tag"] = "private-tag"
    c.cash = D("7.99")
    c.transactions = [trade(), tx(52, "ACH_RECEIPT", 2, description="ACH private TEST 123")]
    c.writes.clear()
    monkeypatch.setattr(probe, "_load_existing_token", lambda *args: "fake")
    monkeypatch.setattr(probe, "_access_token", lambda *args, **kw: ("fake", "verified"))
    monkeypatch.setattr(probe, "Client", lambda *args: c)
    monkeypatch.setattr(probe, "PortfolioBroker", connect)

    for opening, exact in [({"USD": "10"}, True), ({"USD": "11"}, False), ({}, False)]:
        monkeypatch.setenv("PORTFOLIO_SETTINGS", json.dumps(dict(account_hash=KEY, funds=["TEST"], opening_cash=opening, expected_remark="private-tag")))
        probe.main()
        raw = capsys.readouterr().out
        assert all(t not in raw for t in ("TEST", "private", "PRIVATE", KEY, "7.99", "USD"))
        out = json.loads(raw)
        assert out["completed"] and out["cash_exact"] is exact
        assert "ACH_RECEIPT ACH * * ###" in out["names"] and out["remark_echoed"]
        assert out["reads_equal"] and out["movement_ids_equal"] and out["all_quotes_realtime"]
        assert out["same_day_fee"] and out["charges_present"] and not out["cash_fields_differ"]
        assert out["calls"]["get_account"] == 4 and not c.writes


def connect(client, key, settings):
    assert not hasattr(client, "place_order") and not hasattr(client, "cancel_order")
    return PortfolioBroker(client, key, settings, now=lambda: NOW)


def test_late_execution_does_not_renumber_same_time_or_identical_legs():
    c = ClientDouble()
    b = adapter(c)
    b.submit(BUY, "")
    c.fill(1, "4.002")
    prior, = b.fills(START).rows
    c.fill(1, "4")
    c.fill(1, "4")
    c.transactions = [trade() | {"transferItems": []}]
    before = b.fills(START)
    assert len({f.id for f in before.rows}) == 3 and replace(prior, fee=D(0)) in before.rows
    c.orders[0]["orderActivityCollection"].reverse()
    assert b.fills(START) == before


def test_sweep_vehicle_is_cash_and_movement_overlap_does_not_repeat_folded_trades():
    c = ClientDouble()
    b = adapter(c)
    c.positions = [holding(25, "SWEEP", "CASH_EQUIVALENT")]
    c.positions[0]["instrument"]["type"] = "SWEEP_VEHICLE"
    c.fields = dict(cashAvailableForTrading=1100, cashAvailableForWithdrawal=1100, moneyMarketFund=100)
    a = b.account()
    assert not a.positions and a.cash["USD"] == Cash(1100, 1100, 0)
    b.submit(BUY, "")
    c.fill(3)
    c.transactions = [trade()]
    c.now += timedelta(days=1)
    assert not b.fills(START + timedelta(days=1)).rows
    assert not b.movements(START).rows


@pytest.mark.parametrize("location", ["", LOCATION + "broken", LOCATION.replace(KEY, "other")])
def test_location_must_identify_this_account_and_one_order(location):
    c = ClientDouble()
    c.place_order = lambda *args: httpx.Response(201, headers={"Location": location})
    assert adapter(c).submit(BUY, "") == Answer("unknown")


def test_oauth_refresh_precedes_write_and_unauthorized_is_not_replayed():
    from authlib.integrations.httpx_client import OAuth2Client

    calls = []

    def send(request):
        if request.url.path == "/refresh":
            calls.append("refresh")
            return httpx.Response(200, json={"access_token": "synthetic", "expires_in": 3600})
        calls.append(request.method)
        return httpx.Response(401)

    with OAuth2Client("test", token={"access_token": "fake", "refresh_token": "fake", "expires_at": 1},
                      token_endpoint="https://example.invalid/refresh", transport=httpx.MockTransport(send)) as session:
        b = PortfolioBroker(Client("test", session), KEY)
        assert b.submit(BUY, "") == b.cancel("1") == Answer("rejected")
    assert calls == ["refresh", "POST", "DELETE"]


def test_probe_can_observe_fees_even_when_cash_is_unproved(monkeypatch):
    c = ClientDouble()
    c.kind = "MARGIN"
    adapter(c).submit(replace(BUY, quantity=D(1)), "")
    c.fill(1)
    c.now += timedelta(days=1)
    c.transactions = [trade(at=c.now)]
    monkeypatch.setattr(probe, "PortfolioBroker",
                        lambda client, key, settings: PortfolioBroker(client, key, settings, now=lambda: c.now))
    out = {}
    with pytest.raises(ValueError):
        probe.probe(c, KEY, Settings(), ["LATE"], {}, out)
    assert out["margin"] and out["charges_present"] and not out["same_day_fee"] and not out["fee_dates_match"]
    assert not out["cash_exact"] and not out["all_quotes_realtime"]


@pytest.mark.parametrize("session,code", [("regular", "NORMAL"), ("pre_market", "AM"), ("post_market", "PM")])
def test_session_terms_and_readback(session, code):
    from datetime import time

    c = ClientDouble()
    default = adapter(c)
    assert default.cfg.enabled_sessions == frozenset({"regular"})
    assert default.capabilities.supported_sessions == {"regular", "pre_market", "post_market"}
    assert default.capabilities.session_opens == {"pre_market": time(8), "post_market": time(16, 5)}
    b = adapter(c, enabled_sessions=[session])
    options = {} if session == "regular" else {"session": session}
    assert b.submit(BUY, "", **options) == Answer("accepted", "1")
    row, = c.orders
    assert (row["orderType"], row["session"], row["duration"]) == ("LIMIT", code, "DAY")
    assert b.orders(START).rows[0].order == BUY
    assert default.orders(START).rows[0].order.kind == ("limit" if session == "regular" else "LIMIT")
    row["duration"] = "GOOD_TILL_CANCEL"
    assert b.orders(START).rows[0].order.kind == "LIMIT"


def test_no_overnight_roll_or_unsupported_writes():
    c = ClientDouble()
    c.now = NOW.replace(hour=22)
    b = adapter(c, enabled_sessions=["pre_market", "post_market"])
    for session in ("overnight", "weekend", "unknown"):
        assert b.submit(BUY, "", session=session) == Answer("rejected")
    assert adapter(c).submit(BUY, "", session="pre_market") == Answer("rejected")
    assert not c.writes and not c.calls
    assert b.orders(START).closed_through == NOW.date() - timedelta(days=1)
    for name in ("overnight", "weekend", "unknown"):
        with pytest.raises(ValueError, match="unsupported_session"):
            adapter(c, enabled_sessions=["regular", name])


def test_evening_sale_uses_broker_settlement_across_midnight():
    c = ClientDouble()
    c.now = NOW.replace(hour=19)
    b = adapter(c, enabled_sessions=["post_market"])
    assert b.submit(replace(BUY, side="sell"), "", session="post_market") == Answer("accepted", "1")
    c.fill(3)
    c.fields["unsettledCash"] = 12
    assert b.account().cash["USD"].settled == c.cash - 12
    c.now += timedelta(hours=6)
    assert b.account().cash["USD"].settled == c.cash - 12
    c.fields["unsettledCash"] = 0
    assert b.account().cash["USD"].settled == c.cash
