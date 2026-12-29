# CharlesSchwabPlatform

This is the Charles Schwab broker adapter for one largely automated portfolio.
It reads account facts, checks execution requests, submits permitted orders
and records the results. Older strategy services still report daily balances
and positions for the digest. Their trading schedules are paused.

Live orders can lose money. This documentation is not investment advice.

## Architecture

The portfolio has three parts.

- **Core** uses frozen monthly fund allocation rules called V2 in code.
- **Intraday** takes a long or short Nasdaq 100 position through leveraged ETFs.
  It has a small fixed share and closes positions each evening.
- **Trend** holds one trend-following fund at a small fixed share.

Each part can be off, shadow (records only), paper (a broker practice account)
or live. Deterministic checks decide whether execution is allowed. AI review
is advisory. The Schwab dry run and paper command audit do not place orders.

`UsEquityStrategies` supplies strategy logic. `UsEquitySnapshotPipelines`
handles research, snapshots and shadow records. `QuantPlatformKit` provides
shared execution and reporting contracts. Cloud schedulers trigger trading.
Operators follow activity in the `QuantRuntimeSettings` web console and
on Telegram.

## Quick start

Use Python 3.12 and uv. Installation needs access to the two Git dependencies
pinned in `uv.lock`. Run these commands from the repository root.

```bash
uv sync --frozen --extra test
uv run --no-sync ruff check --exclude external .
uv run --no-sync python -m pytest -q tests
```

For an offline exercise with synthetic inputs, run
`uv run --no-sync schwab-d1-no-order-acceptance`.

## Configuration and service startup

The service reads its environment at import time. Use [.env.example](.env.example)
as a reference only. Supply a valid Schwab `RUNTIME_TARGET_JSON`, the selected
profile's inputs, `SCHWAB_API_KEY` and `SCHWAB_APP_SECRET` through protected
configuration. Broker access also needs the token secret selected by
`SCHWAB_TOKEN_SECRET_ID`.

For a local startup check, use an isolated environment with no shared
`QSL_` overrides. The shared target can override the selected profile while
the risk policy still comes from `RUNTIME_TARGET_JSON`.

```bash
export RUNTIME_TARGET_ENABLED=false SCHWAB_DRY_RUN_ONLY=true
uv run --no-sync gunicorn --bind 127.0.0.1:8080 --workers 1 --threads 1 \
  --timeout 300 charles_schwab_platform.main:app
```

Use `GET /healthz` or `GET /health` to check imports. The other routes can
read private data, write reports or send notifications.

| Request | Effect |
| --- | --- |
| `POST /run` or `POST /` | Run the configured cycle. Live orders are possible. |
| `GET` or `POST` on `/dry-run` or `/precheck` | Force a dry run. Broker reads are possible. |
| `POST /probe` | Read an account snapshot and record a report. |
| `POST /monitor-dispatch` | Dispatch due monitor checks. GET returns instructions. |
| `POST /paper-command-consumer` | Audit due paper commands in isolation. |
| `POST /reconcile` | Collect a read-only recovery candidate for a frozen target. |

## Execution limits

- Never bypass a pause, account binding, release check, loss limit or risk gate.
  Never infer permission from an HTTP success or an AI review.
- Keep Cloud Run concurrency and maximum instances at one. Preserve the
  durable execution claim across revisions. Never expire it or clear it
  without reconciling broker orders and reports.
- Keep credentials, account details and runtime records out of Git and
  public logs. A dry run can still contact the broker.
- Keep deployment, settings sync and traffic changes separately authorized.
  The [deployment workflow](.github/workflows/sync-cloud-run-env.yml) can
  create a revision without sending it traffic.
- Use the [runtime switch](docs/schwab-reconciliation-recovery.md) for
  authorized pauses and resumes. A service restart cannot resolve a claim.

## Repository layout

The Flask app and runtime live in [src/charles_schwab_platform](src/charles_schwab_platform/).
[Scripts](scripts/) handle reporting, deployment checks and operations.
See the [documentation index](docs/README.md) for recovery and reporting.

## Contributing and security

Read the [contribution guide](CONTRIBUTING.md) and [code of conduct](CODE_OF_CONDUCT.md).
Report vulnerabilities through the [security policy](SECURITY.md).

## License

See [LICENSE](LICENSE).
