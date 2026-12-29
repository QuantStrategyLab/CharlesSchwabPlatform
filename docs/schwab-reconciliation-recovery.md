# Reconciliation and recovery

## Restart or resume

A normal restart preserves the account baseline, approved configuration and
execution claims. For a manual pause, verify the cause and obtain account
holder authorization before resuming. Check the positions, cash, open orders
and obligations relevant to that pause. Leave unknown historical outcomes
unknown. Routine enablement does not require a new baseline or a replay of
the entire account history.

The console requests `inspect`, `disable` or `enable` through the
[Schwab runtime switch](../.github/workflows/pilot-metadata-readback.yml).
The [protected workflow](../.github/workflows/pilot-metadata-readback-protected.yml)
checks the request and runs the [switch script](../scripts/resume_schwab_single_state.py).
Live enablement requires approval. The switch checks the existing
`RUNTIME_TARGET_ENABLED` declaration before applying a change. Disabling
the target does not pause the scheduler. An effective enable can resume it.
Check the declared, effective and scheduler states in the receipt before
retrying an uncertain write.

## Uncertain execution

The live rebalance service claims an execution identity before submission.
The claim persists across restarts and revisions. A separate outcome record
does not replace it. If the response is lost, reconcile broker orders and
reports before resolving the claim. Never expire a claim or assume an
unconfirmed order failed. A pending cancellation can still receive fills.

## Frozen baseline

`POST /reconcile` requires `SCHWAB_BROKER_RECONCILIATION_ENABLED=true`,
a read-only collector and `live_continuity.state=RECONCILE_ONLY`. Leave a
`PAUSED` target in its own state. The endpoint cannot change continuity,
place orders or cancel them.

The [collector](../src/charles_schwab_platform/application/broker_reconciliation.py)
checks account identity, positions, cash, orders and the execution ledger.
Use the independently verified digests in
`SCHWAB_RECONCILIATION_EXPECTED_DIGESTS_JSON` for comparison. Keep source
records and expected values in protected storage.

An unavailable read or invalid receipt returns HTTP 503. HTTP 200 returns
a `schwab_reconciliation_candidate.v1` receipt, which can still have
`recovery_blockers`. Read those together with `coverage.comparison_status`.
A missing baseline yields `not_configured`. Incomplete coverage with a
baseline yields `not_compared`. Completed comparisons yield `matched` or
`mismatched`.

The order query covers 365 days. At 3,000 results the collector marks the
window incomplete. A shorter result cannot rule out orders outside the
window. Cumulative quantities cannot establish a fill stream, so
`recent_executions_complete` stays false.

The internal report can include a C4 shadow assessment. It has no submission
authority. Neither that assessment nor `permits_active_lkg` activates the
target. Recovery requires a separate authorized control decision.
