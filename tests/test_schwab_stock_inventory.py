"""Synthetic current holdings from the read-only native account endpoint."""
from copy import deepcopy

import pytest

from charles_schwab_platform.application.stock_inventory import project_stock_inventory


def payload(positions=None):
    return {"securitiesAccount": {"positions": [] if positions is None else positions}}


def stock(**changes):
    return {"instrument": {"assetType": "EQUITY", "symbol": "OTHER"},
            "longQuantity": "2", "shortQuantity": "0", "marketValue": "53.21", **changes}


def test_unfiltered_stock_quantities_short_and_optional_amounts():
    raw = payload([stock(), stock(instrument={"assetType": "EQUITY", "symbol": "SHORT"},
                                 longQuantity="0", shortQuantity="3", marketValue="-75"),
                   stock(instrument={"assetType": "EQUITY", "symbol": "NOQUOTE"}, marketValue=None),
                   {"instrument": {"assetType": "OPTION", "symbol": "OPTION-EXAMPLE"}}])
    original = deepcopy(raw)
    rows = project_stock_inventory(raw, currency="USD")
    assert raw == original
    assert [r["symbol"] for r in rows] == ["NOQUOTE", "OTHER", "SHORT"]
    assert rows[0]["market_value"] is None
    assert rows[1]["quantity"] == "2" and rows[2]["quantity"] == "-3"
    assert all(r["currency"] == "USD" and r["currency_source"] == "owner_confirmed" for r in rows)
    assert all("avg_cost" not in r for r in rows)


def test_explicit_empty_stocks_is_known_empty_but_missing_is_unknown():
    assert project_stock_inventory(payload(), currency="USD") == []
    assert project_stock_inventory(payload([{"instrument": {"assetType": "OPTION"}}]), currency="USD") == []
    assert project_stock_inventory({"securitiesAccount": {}}, currency="USD") is None
    assert project_stock_inventory(payload(), currency=None) is None


@pytest.mark.parametrize("rows", [None, {}, [stock(longQuantity=True)],
    [stock(longQuantity="NaN")], [stock(shortQuantity="-1")],
    [stock(longQuantity="1.000000001")], [stock(), stock()],
    [{"instrument": {"symbol": "MISSING-TYPE"}}],
    [stock(instrument={"assetType": "EQUITY", "symbol": "bad"})],
    [stock(longQuantity="1e999999")], [stock(shortQuantity=None)],
    [{"instrument": {"assetType": [], "symbol": "BADTYPE"}}]])
def test_malformed_is_unknown_not_empty(rows):
    assert project_stock_inventory({"securitiesAccount": {"positions": rows}}, currency="USD") is None


@pytest.mark.parametrize("native,reason,present,count", [
    ({"securitiesAccount": {}}, "positions_field_missing", False, None),
    (payload([]), "available", True, 0),
    (payload([stock(shortQuantity=None)]), "stock_quantity_unusable", True, 1),
])
def test_native_shape_diagnostics_distinguish_missing_empty_and_malformed_without_values(native, reason, present, count):
    info = {}
    positions = project_stock_inventory(native, currency="USD", diagnostics=info)
    assert info["reason"] == reason and info["positions_field_present"] is present
    assert info["native_positions_count"] == count
    assert set(info) <= {"reason", "positions_field_present", "native_positions_count", "projected_stock_count"}
    assert (positions is not None) is (reason == "available")
