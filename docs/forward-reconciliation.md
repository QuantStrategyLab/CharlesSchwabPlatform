# Reading daily account facts

The [account facts producer](../scripts/publish_account_facts_from_reports.py)
reads private reports. The scheduled path selects the latest scheduled report.
For a manual inventory check, the [account facts workflow](../.github/workflows/account-facts-sync.yml)
accepts `inspect_only=true` with `latest_report=true`. Leave `report_uri`
and `expected_runtime_revision` empty. This reads an existing report
without querying the broker or publishing facts.

For observations at or after `FORWARD_START`, the local projection adds
`forward_reconciliation`. The [qualification code](../src/charles_schwab_platform/application/forward_account_qualification.py)
marks the result `UNRECONCILED` and `complete=false`. A later observation
cannot establish an opening balance. The sync payload excludes this local
assessment and the private native position facts. Publishing projected
positions requires `SCHWAB_ACCOUNT_FACTS_INCLUDE_POSITIONS=true`.

- **Inventory.** Check the scope before interpreting a position count.
  An empty `stocks_only` inventory says nothing about other instruments.
  Missing observations cannot establish an empty account.
- **Cash.** The cash balance requires its own source and currency evidence.
  Buying power cannot substitute for cash. Settled and unsettled cash
  remain unknown.
- **Transactions.** A window receipt requires a matching account, USD,
  fewer than 3,000 rows and an explicit completeness declaration. The window
  must start on or after the cutoff, last at most two days and end by the
  observation time. Even then, pagination is `NOT_PROVEN`.
- **Time.** The reporting date uses New York time. The client collection
  interval must fit within the report and end at observation time.
  Broker source time remains unknown.

These facts grant no trading or recovery authority.
