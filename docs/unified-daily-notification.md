# Daily reporting and notifications

The adapter records execution reports and produces inputs for
`QuantRuntimeSettings`, which assembles the daily digest. An account
observation, a projected run and a confirmed fill are different facts.
Missing coverage leaves activity unknown. A count of zero projected runs
does not establish that no orders traded.

## Report producers

- [Account facts sync](../.github/workflows/account-facts-sync.yml) reads
  archived reports for [balances and positions](forward-reconciliation.md).
  Its scheduled job requires `SCHWAB_EXTERNAL_FLOW_EXPORT_ENABLED=true`.
  The console receives the facts at `/api/account-facts/sync`.
- [Execution report heartbeat](../.github/workflows/execution-report-heartbeat.yml)
  checks recent reports and calls the completed-window producer. It also
  attempts to publish execution evidence after dependency installation
  and authentication succeed. Scheduled events have a separate account
  facts job. Daily projection also requires `RUNTIME_DAILY_SYNC_ENABLED=true`.
- [Manual daily sync](../.github/workflows/runtime-daily-sync.yml) prepares
  a report projection by default. Publication requires `publish=true`.
  Candidate export and artifact capture have separate inputs. Token
  renewal is a separate operation and requires its own authorization.

The daily projection checks source identity, serving revision and schedule
evidence. A prepared projection can have incomplete coverage. Keep reports,
candidate files and account bindings private.

## Digest candidates

[Digest Candidates Daily](../.github/workflows/digest-candidates-daily.yml)
runs its legacy producer only when `SCHWAB_UNIFIED_NOTIFICATION_ENABLED`
is off. Without `DIGEST_CANDIDATES_GCS_URI`, that workflow leaves the
candidate in runner storage. The heartbeat calls
[the completed-window producer](../scripts/emit_unified_digest_candidates.py)
separately. It reads the archive and reports projection failures without
printing raw provider errors.

The [archive publisher](../scripts/publish_digest_before_read.py) runs as
`python -m scripts.publish_digest_before_read` for one enabled target.
It requires `DIGEST_PUBLISH_ENABLED=true`,
`QSL_ROUTINE_NOTIFICATION_MODE=daily_digest`, protected target bindings
and archive and candidate locations. It accepts starts from 06:00 up to
06:40 exclusive in Shanghai time for the previous calendar day.
It must verify the stored rows against the expected identity and day
before 06:55. Investigate conflicts and uncertain writes. Never replace a
conflicting candidate to make the digest appear complete.

## Messages

Routine events can be deferred to the digest. Urgent conditions and
coverage warnings have separate delivery paths. The
[display name resolver](../src/charles_schwab_platform/notifications/display_names.py)
uses `QSL_DISPLAY_NAMES_JSON` overrides, bundled labels and then the caller's
fallback or technical key. Use these labels only for display. Preserve the
original target, account and strategy identifiers in checks and storage.
