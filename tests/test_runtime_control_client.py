"""Unit tests for fail-closed Console runtime control-plane client."""

from __future__ import annotations

import json
import unittest
import urllib.error

from charles_schwab_platform.application.runtime_control_client import (
    CONTROL_ENDPOINT_ENV,
    CONTROL_TOKEN_ENV,
    EXPECTED_SCHEMA,
    fetch_runtime_control_config,
)

ENDPOINT = "https://console.example/api/internal/runtime-control-config"
TOKEN = "synthetic_runtime_control_client_token_0002"


class _FakeResp:
    def __init__(self, status: int, body: bytes):
        self.status = status
        self._body = body

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def read(self, _limit: int = -1) -> bytes:
        return self._body


class _FakeOpener:
    def __init__(self, *, status: int = 200, payload: dict | None = None, error: Exception | None = None):
        self.status = status
        self.payload = payload
        self.error = error

    def open(self, req, timeout=10.0):
        if self.error is not None:
            raise self.error
        body = json.dumps(self.payload).encode("utf-8") if self.payload is not None else b"bad"
        return _FakeResp(self.status, body)


class SchwabRuntimeControlClientTests(unittest.TestCase):
    def test_unconfigured_passthrough(self):
        res = fetch_runtime_control_config(platform="schwab", account="live", env={})
        self.assertFalse(res.configured)
        self.assertTrue(res.trading_enabled)

    def test_active_schd_dividend_enables_trading(self):
        opener = _FakeOpener(
            payload={
                "ok": True,
                "schema_version": EXPECTED_SCHEMA,
                "control": {
                    "found": True,
                    "observation_role": "active",
                    "execution_mode": "live",
                    "strategy_profile": "schd_dividend",
                    "trading_enabled": True,
                    "risk_tier": "GROWTH_COMPOUNDING",
                    "revision": 3,
                },
            }
        )
        res = fetch_runtime_control_config(
            platform="schwab",
            account="live",
            env={CONTROL_ENDPOINT_ENV: ENDPOINT, CONTROL_TOKEN_ENV: TOKEN},
            opener=opener,
        )
        self.assertTrue(res.trading_enabled)
        self.assertEqual(res.strategy_profile, "schd_dividend")

    def test_paused_and_errors_fail_closed(self):
        paused = fetch_runtime_control_config(
            platform="schwab",
            account="live",
            env={CONTROL_ENDPOINT_ENV: ENDPOINT, CONTROL_TOKEN_ENV: TOKEN},
            opener=_FakeOpener(
                payload={
                    "ok": True,
                    "schema_version": EXPECTED_SCHEMA,
                    "control": {
                        "found": True,
                        "observation_role": "paused",
                        "execution_mode": "paused",
                        "strategy_profile": "schd_dividend",
                        "trading_enabled": False,
                        "risk_tier": None,
                        "revision": 4,
                    },
                }
            ),
        )
        self.assertFalse(paused.trading_enabled)

        err = fetch_runtime_control_config(
            platform="schwab",
            account="live",
            env={CONTROL_ENDPOINT_ENV: ENDPOINT, CONTROL_TOKEN_ENV: TOKEN},
            opener=_FakeOpener(error=urllib.error.HTTPError(ENDPOINT, 503, "down", {}, None)),
        )
        self.assertFalse(err.trading_enabled)
        self.assertEqual(err.reason, "control_http_503")

        missing_tok = fetch_runtime_control_config(
            platform="schwab",
            account="live",
            env={CONTROL_ENDPOINT_ENV: ENDPOINT},
        )
        self.assertFalse(missing_tok.trading_enabled)
        self.assertEqual(missing_tok.reason, "missing_control_token")

        bad_scheme = fetch_runtime_control_config(
            platform="schwab",
            account="live",
            env={CONTROL_ENDPOINT_ENV: "http://evil.example/control", CONTROL_TOKEN_ENV: TOKEN},
        )
        self.assertFalse(bad_scheme.trading_enabled)
        self.assertEqual(bad_scheme.reason, "invalid_control_endpoint")

        not_found = fetch_runtime_control_config(
            platform="schwab",
            account="live",
            env={CONTROL_ENDPOINT_ENV: ENDPOINT, CONTROL_TOKEN_ENV: TOKEN},
            opener=_FakeOpener(
                payload={
                    "ok": True,
                    "schema_version": EXPECTED_SCHEMA,
                    "control": {"found": False, "observation_role": "paused", "execution_mode": "paused", "trading_enabled": False},
                }
            ),
        )
        self.assertFalse(not_found.trading_enabled)
        self.assertEqual(not_found.reason, "account_not_found_in_control_plane")

        paper_mode = fetch_runtime_control_config(
            platform="schwab",
            account="live",
            env={CONTROL_ENDPOINT_ENV: ENDPOINT, CONTROL_TOKEN_ENV: TOKEN},
            opener=_FakeOpener(
                payload={
                    "ok": True,
                    "schema_version": EXPECTED_SCHEMA,
                    "control": {
                        "found": True,
                        "observation_role": "active",
                        "execution_mode": "paper",
                        "strategy_profile": "schd_dividend",
                        "trading_enabled": True,
                    },
                }
            ),
        )
        self.assertFalse(paper_mode.trading_enabled)

        upper_snapshot = fetch_runtime_control_config(
            platform="schwab",
            account="live",
            env={CONTROL_ENDPOINT_ENV: ENDPOINT, CONTROL_TOKEN_ENV: TOKEN},
            opener=_FakeOpener(
                payload={
                    "ok": True,
                    "schema_version": EXPECTED_SCHEMA,
                    "control": {
                        "found": True,
                        "observation_role": "active",
                        "execution_mode": "live",
                        "strategy_profile": "SNAPSHOT_ONLY",
                        "trading_enabled": True,
                    },
                }
            ),
        )
        self.assertFalse(upper_snapshot.trading_enabled)

    def test_no_redirect_handler_refuses_redirects(self):
        import urllib.request
        from charles_schwab_platform.application.runtime_control_client import _NoRedirect

        handler = _NoRedirect()
        req = urllib.request.Request(ENDPOINT)
        with self.assertRaises(urllib.error.HTTPError) as ctx:
            handler.redirect_request(req, None, 302, "Found", {}, "https://evil.example/steal")
        self.assertEqual(ctx.exception.code, 302)


if __name__ == "__main__":
    unittest.main()
