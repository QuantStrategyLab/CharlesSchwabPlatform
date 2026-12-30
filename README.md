# CharlesSchwabPlatform

This repository connects the shared portfolio book and account reporting
jobs to Charles Schwab. It also prepares daily digest candidates from
stored reports.

## Architecture

| Command | Purpose |
| --- | --- |
| `python -m scripts.start_portfolio run` | Run the shared SHADOW portfolio book with the [Schwab broker adapter](src/charles_schwab_platform/application/portfolio_broker.py). |
| `python -m scripts.report_account` | Report balances, stock holdings and cash movements to the console. |
| `python -m scripts.publish_digest_before_read` | Project the completed day from archived reports and verify the stored candidate before the central read. |

## Configuration

The [portfolio job guide](docs/portfolio-job.md) covers deployment,
account binding and token renewal. The [digest guide](docs/unified-daily-notification.md)
covers archive inputs and publication deadlines. Each job supplies its
command when it starts the container.

Keep credentials, account identifiers and runtime records in protected
storage. The [environment example](.env.example) lists digest settings
with placeholders. Running a job can contact the broker or write private
data. Use the offline tests for local checks.

## Quick start

Use Python 3.12 and uv. Installation needs access to the two Git dependencies
pinned in `uv.lock`. Run these commands from the repository root.

```bash
uv sync --frozen --extra test
uv run --no-sync ruff check --exclude external .
uv run --no-sync python -m pytest -q tests
```

See the [documentation index](docs/README.md) for account facts and
shared dependency checks.

## Contributing and security

Read the [contribution guide](CONTRIBUTING.md) and [code of conduct](CODE_OF_CONDUCT.md).
Report vulnerabilities through the [security policy](SECURITY.md).

## License

See [LICENSE](LICENSE).
