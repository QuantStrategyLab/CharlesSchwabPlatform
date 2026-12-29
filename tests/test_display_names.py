import importlib.util
import json
from pathlib import Path
from unittest.mock import patch


def load_resolver():
    root = Path(__file__).resolve().parents[1]
    path = root / "src/charles_schwab_platform/notifications/display_names.py"
    spec = importlib.util.spec_from_file_location("display_names_under_test", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.display_name


def test_display_mapping_and_unknown_names_do_not_rewrite_inputs():
    resolve = load_resolver()
    identity = {"platform": "example", "account_key": "example_account", "strategy_profile": "example_strategy"}
    original = dict(identity)
    assert resolve("accounts", "paper", platform="example") == "paper"
    assert resolve("lanes", "paper", "zh") == "模拟"
    assert resolve("accounts", "example_account", platform="other") == "example_account"
    assert resolve("strategies", "custom", fallback="Operator label") == "Operator label"
    assert resolve("strategies", "global_macro_etf_rotation", "en") == "Global ETF Rotation"
    assert identity == original


def test_display_overrides_and_bad_configuration_keep_alerts_renderable():
    resolve = load_resolver()
    override = {"strategies": {"example_strategy": {"zh": "Localized-202609", "en": "Example-202609"}}, "accounts": {"example": {"example_account": "custom live"}}}
    with patch.dict("os.environ", {"QSL_DISPLAY_NAMES_JSON": json.dumps(override)}):
        assert resolve("strategies", "example_strategy", "en") == "Example-202609"
        assert resolve("accounts", "example_account", platform="example") == "custom live"
    for raw in ("{", "[]", "null", '{"strategy_aliases":{"custom":[]},"strategies":[]}'):
        with patch.dict("os.environ", {"QSL_DISPLAY_NAMES_JSON": raw}):
            assert resolve("strategies", "custom", fallback="Urgent") == "Urgent"
