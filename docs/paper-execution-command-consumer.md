# Paper command audit

`POST /paper-command-consumer` processes due commands for the New York
session date. It can read broker positions and quotes and persist audit
events. It constructs no order port and submits no orders.

## Isolation

Use a separate service with a paper target, a strategy release and a
nonempty account scope. The [route](../src/charles_schwab_platform/http_routes.py)
requires all of the following settings to be effective.

- `SCHWAB_PAPER_EXECUTION_COMMAND_CONSUMER_ENABLED=true`
- `RUNTIME_TARGET_ENABLED=false`
- `SCHWAB_DRY_RUN_ONLY=true`
- `SCHWAB_CASH_ONLY_EXECUTION=true`
- `execution_mode=paper` in `RUNTIME_TARGET_JSON`

Check shared `QSL_` overrides when verifying these values. The route uses
the QuantPlatformKit command consumer. The separate
`SCHWAB_PAPER_EXECUTION_ADMISSION_ENABLED` flag does not start this route.

Keep the command store separate from execution reports and claims.
QuantPlatformKit reads `SCHWAB_EXECUTION_COMMAND_CLOUD_URI` or
`SCHWAB_EXECUTION_COMMAND_DIR` for local storage. It handles release
checks, command binding, risk receipts and durable events.

## Reading the result

The [Schwab adapter](../src/charles_schwab_platform/application/paper_execution_command_consumer.py)
expects `schwab.paper-execution-intent.v1` with `target_mode=value`.
The keys in `targets` and the set of `strategy_symbols` must match the
managed symbols. Target values must be finite and nonnegative.

The adapter compares cash plus position values with total equity. It flags
unmanaged holdings, short positions and invalid quotes for proposed changes.
Inspect the command results in the execution report. HTTP 200 alone does
not establish that a proposal passed admission.
