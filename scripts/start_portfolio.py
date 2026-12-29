"""Schwab session of the portfolio job. Run as python -m scripts.start_portfolio ROLE."""

from datetime import timedelta
import json
from types import SimpleNamespace

from quant_platform_kit.portfolio_book import job
from quant_platform_kit.portfolio_book.signal_inputs import daily_rows
from schwab.auth import client_from_access_functions

from charles_schwab_platform.application.portfolio_broker import PortfolioBroker, Settings, _configure, closes
from scripts.probe_portfolio_broker import READS, probe
from scripts.schwab_native_identity import _RENEWAL_APP_SECRETS


def adapter(cfg):
    return Settings(**{k: v for k, v in cfg.adapter.items() if k != "account_hash"})


def session(cfg):
    """The token refresher keeps the login alive. A short access token made here stays in memory."""
    key, app_secret = (job.secret(name) for _, name in _RENEWAL_APP_SECRETS)
    client = client_from_access_functions(key, app_secret, lambda: json.loads(job.secret(cfg.login)),
                                          lambda token, *args, **kwargs: None)
    _configure(client)
    return SimpleNamespace(**{name: getattr(client, name) for name in READS})


def connect(cfg, settings, state):
    history = job.secret(cfg.history_secret)
    return PortfolioBroker(session(cfg), cfg.adapter["account_hash"], settings, now=job.now,
                           daily=lambda symbol, day: daily_rows(symbol, day - timedelta(days=14), day, history))


def check(cfg, settings, funds, report):
    probe(session(cfg), cfg.adapter["account_hash"], settings, funds, {}, report)


if __name__ == "__main__":
    job.main(job.Platform("schwab", adapter, connect, closes, check))
