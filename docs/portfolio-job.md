# Portfolio SHADOW job

The job runs the shared portfolio book on a Schwab account and sends no
orders. Settings, operation and access rights are described in the
[portfolio job of QuantPlatformKit](https://github.com/QuantStrategyLab/QuantPlatformKit/blob/main/docs/portfolio-job.md).
The kit pin must contain `portfolio_book.job`. This page has only what is
special here.

- Deploy with [Deploy portfolio SHADOW job](../.github/workflows/deploy-portfolio.yml)
  on `main`. The approval names the broker `schwab`.
- `login` is the name of the secret with the OAuth token.
  SchwabTokenAutoRefresher renews that login. The job makes its short access
  token in memory and never writes the secret. It also reads the two
  application secrets `charles-schwab-api-key` and
  `charles-schwab-app-secret`.
- Example for `adapter`: `{"account_hash": "<account hash>", "max_pending_fee": "0.10"}`.
  The hash is the one that Schwab returns for the account number.
  `max_pending_fee` is the largest charge expected for one fill.
- Only cash accounts are supported. A margin account is refused, because no
  field is proven to show its settled cash.
- Schwab adjusts its price history for splits. Past days are valued with the
  raw closes of the provider that also serves the signals.
- Orders older than 60 days are not in the API. Cancel an open manual order
  of that age before the start.

`adapter.enabled_sessions` defaults to `["regular"]`. The list can also include
`pre_market` (`AM` from 08:00 New York time) and `post_market` (`PM` from
16:05), both with `DAY` duration. The library offers no overnight session.
The job uses the broker's settled cash fields. All supported settings keep
the local date for closed history. Extended order rows, nighttime quotes
and the broker's date boundary at night are unverified. A real-account
probe must confirm them before enabling extended sessions in PAPER or LIVE.

## Daily account report

[Deploy account reports](../.github/workflows/deploy-account-report.yml) on
`main` installs one read-only job per entry of `PORTFOLIO_REPORTS`, runs it
and schedules it. The format is in the portfolio job page of the kit.

- `account` is the account hash exactly as the console knows it. `login` is
  the same secret as above and `adapter` stays empty.
- Amounts are in dollars, because Schwab names no currency.
- Holdings are left out when Schwab sends no list although the account is not
  all cash.
