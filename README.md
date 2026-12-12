# CharlesSchwabPlatform

CharlesSchwabPlatform is the execution runtime that actually talks to Charles Schwab's brokerage API for US equities, as part of QuantStrategyLab's larger multi-repository trading system. It takes runtime-enabled strategy profiles — the trading logic itself lives elsewhere, in `UsEquityStrategies` and `UsEquitySnapshotPipelines` — and handles the Schwab-specific plumbing: authentication, order placement, dry-run/live gating, notifications, and Cloud Run deployment. If you're working on Schwab connectivity, execution safety, or how this platform gets deployed and operated, this is the repository you want.

[Chinese README](README.zh-CN.md)

> Investing involves risk. This project does not provide investment advice and is for education, research, and engineering review only.

## Architecture role

- **Layer**: `runtime-platform`.
- **Responsibility**: Charles Schwab US equity execution runtime.
- **Owns**: Schwab connectivity, token/runtime integration, dry-run/live controls.
- **Consumes**: UsEquityStrategies, UsEquitySnapshotPipelines artifacts, QuantPlatformKit, QuantRuntimeSettings.
- **Must not**: own strategy research logic or store credentials in Git.

Live execution is fail-closed behind a durable atomic execution claim. Cloud Run must keep both request concurrency and maximum instances at `1`; the claim is the cross-revision guard that prevents duplicate broker submission if requests overlap. An unresolved claim never expires automatically and requires order/report reconciliation before manual recovery.

## Runtime boundary

- Loads only runtime-enabled strategy profiles exposed by the strategy packages.
- Handles broker/API connectivity, dry-run checks, notifications, and deployment settings.
- Must keep credentials in GitHub Secrets, cloud secret stores, or the broker-specific secret system, never in Git.
- Should start with dry-run or paper mode before any live order path is enabled.
- Account production-drift status is consumed only from the account risk snapshot (or the portfolio snapshot fallback); unbound research performance stores are not used by the Schwab execution gate.

Lifecycle summaries show the operator switch, continuity state and effective
standard-execution state separately. An enabled switch with `PAUSED` or
`RECONCILE_ONLY` does not permit ordinary execution. These are configuration
observations, not evidence that credentials, broker connectivity or orders work.

The execution heartbeat can write bounded JSON `status` and `reason` fields to
`RUNTIME_HEARTBEAT_ASSESSMENT_PATH`. Its lifecycle workflow uses that assessment
to distinguish disabled, not due, healthy, attention and unavailable states.
Missing or malformed assessments and unsuccessful processes cannot become a
passing heartbeat merely because of an exit code or a matching log message.

## Direct vs snapshot-backed profiles

Direct runtime profiles can usually run from market history or portfolio state. Snapshot-backed profiles need a current artifact bundle from the matching snapshot pipeline before this platform should execute them. The platform should not invent strategy eligibility; it should consume the status and artifacts published by the strategy and snapshot repositories.

## Deploy safely

1. Configure secrets and runtime variables outside Git.
2. Run the workflow or service in dry-run mode.
3. Review generated orders, logs, notifications, and reconciliation output.
4. Confirm rollback steps and artifact versions.
5. Enable scheduled or live execution only after the above checks are clear.

## Repository layout

- `tests/`: unit, contract, and regression tests.
- `.github/workflows/`: CI, scheduled jobs, release, or deployment workflows.
- `scripts/`: operator scripts and local helpers.
- `research/`: research configs and non-live candidate artifacts.

## Paper command consumer

The isolated, default-disabled Schwab paper command consumer is documented in
[`docs/paper-execution-command-consumer.md`](docs/paper-execution-command-consumer.md).

## Quick start

```bash
uv sync --frozen --extra test
uv run --no-sync ruff check --exclude external .
uv run --no-sync python scripts/check_qpk_pin_consistency.py
```

## Automatic cash-flow sync

**Schwab Account Facts Sync** runs daily at 21:17 UTC on `main` when
`SCHWAB_EXTERNAL_FLOW_EXPORT_ENABLED=true`. Set that flag and the owner-confirmed
`SCHWAB_NET_ASSETS_CURRENCY=USD` in both the runtime and repository variables.
The console must accept account facts and have `CONSOLE_EXTERNAL_FLOW_ENABLED=true`.

Keep the existing probe scheduler running during a trading pause. The publisher
reads archived reports after the 15:35 New York probe without invoking the
service. It publishes the latest probe observation with reported cash flows for
the current UTC date and the previous 29 dates. Each flow retains its UTC
transaction time and stable reference. If the upload exceeds 32,768 bytes or
256 flows, the publisher omits the oldest whole days and logs the omitted
counts. An oversized latest day stops publication. Cash-only electronic transfers use the signed amount.
Journals also require a transfer description. Ambiguous and in-kind entries are
excluded, so an empty report cannot establish complete coverage.

## Inspect inventory in an existing report

The existing account observation can include `account_risk_fact_readiness`
with schema `schwab.account_risk_fact_readiness.v1`. Its scope is
`SNAPSHOT_REPORT_ONLY`, admission is `NOT_EVALUATED`, and status is `NOT_READY`:
these describe this report, not the separate execution gate. The timestamp is
the snapshot observation time; broker freshness is `UNVERIFIED`. Settled cash
is `NOT_PROJECTED_IN_OBSERVATION`, full-account positions, fees, quantity
permissions and account domain and approved budget are `UNVERIFIED`, and the
order observation watermark is `MISSING`. This does not assert that another
broker API lacks these facts. Stock inventory completeness applies only to its
stated stock scope. A missing observation or receipt, including in a legacy
report, is `NOT_REPORTED` and cannot establish readiness.

Natural-cycle reports use bounded native stock inventory from the same snapshot
when the installed QPK reader supplies `broker_stock_inventory` metadata and the
account currency is explicitly declared USD. This adds no broker read; NAV and
inventory share `snapshot.as_of`. Adopt the matching QPK reader separately:
older readers retain the strategy-only projection, and missing native positions
remain unknown rather than proving an empty account.

The existing **Schwab Account Facts Sync** workflow accepts
`inspect_only=true` together with `latest_report=true`; leave the exact URI and
revision inputs empty. This manual, main-only, first-attempt inspection reuses
the original cloud identity, latest-report selector, source/identity/freshness
projection and serving-revision checks. An unqualified latest report stops with
a fixed reason; it never falls back to an older report.

The separate inspection step receives no sync token or sync URL. It reads no
broker token, imports no broker client, requests no broker data, publishes
nothing and sends no notification. Output contains only fixed inventory states,
field-presence flags, record counts, projection/payload-retention flags, the
inspection code SHA and a serving-revision hash. No report body, account,
security, position quantity, amount, URI or native identifier is emitted.
`inspected` means the existing report passed its source checks; it does not mean
positions were provided or prove an empty account. The default workflow mode
continues to publish under its existing contract.

## Useful docs

- No separate `docs/` directory yet; start with this README and the workflow files.

## Community and security

- See [CONTRIBUTING.md](CONTRIBUTING.md) for pull request scope, local verification, and documentation expectations.
- Follow [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md) for maintainer and contributor conduct.
- Report credential, automation, broker, exchange, or cloud-resource vulnerabilities through [SECURITY.md](SECURITY.md); do not open public issues for secrets or live-execution risk.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). AI assistants and maintainers follow [AGENTS.md](AGENTS.md).

## Read-only daily caller candidate

`scripts/publish_runtime_daily_from_reports.py` prepares a privacy-safe daily projection for only `charles-schwab-quant-service / soxl_soxx_trend_income / live`. The source identity comes independently from the unique existing runtime policy and `RUNTIME_TARGET_JSON.runtime_risk_limits.binding.account_hash`; every report admitted as projection input must match that hash exactly. The established account-facts binding ID is derived from the independent identity. Reports never establish their own expected account.

The producer has two distinct platform namespaces: the report envelope uses `platform=charles_schwab`, while the runtime resolver requires `runtime_target.platform_id=schwab`. A present nested platform ID must match that exact runtime namespace; arbitrary aliases and contradictory project/service/profile/scope fields remain rejected. `account_scope=live` is a target scope, not the account selector. The existing producer resolver supports a single native broker selector, the exact legacy `live` lookup sentinel, or no selector (serialized as an empty list). Only these JSON shapes are accepted; multiple, null, non-list, empty-string or padded selector values remain rejected.

The real caller still establishes its expected account solely from independent policy. The shared identity check first preserves the observation missing/hash missing/invalid/exact-mismatch outcomes, then requires any explicit native selector to equal that same expected hash exactly; a conflicting native selector stops the entire batch as `source_selector_mismatch`. Legacy auto-selection does not identify the account: its actual observation must still pass the independent exact check. No selector, report hash or alias can supply a missing binding, and no hash is normalized.

The pure projector's optional `expected_account_hash` is private context supplied by that caller, not authentication or a new identity authority. It is never inferred from report content or included in output. Without it, direct calls retain only the old selector-absent or `['live']` forms and reject newly supported native/explicit-empty forms. With context, the projector reuses the same identity check; invalid context or mismatches are rejected. A legacy unbound projection is not an identity attestation. Production resolver/composer/serializer regressions cover this contract; they do not establish which field failed in a previously observed real batch.

For reports that pass non-account qualification, the identity-skip gate distinguishes a missing observation (`source_observation_missing`), an absent hash key (`source_hash_missing`), and a present null/non-string/empty/blank/padded hash (`source_identity_invalid_shape`). Only a valid nonempty, unpadded string that differs exactly from the independent hash uses `source_identity_mismatch`. No hash is trimmed, case-normalized or recovered from an alias. Malformed non-object payload/summary/observation containers retain the existing bad-report/incomplete handling. Older generic mismatch results cannot establish which category occurred. Observation is optional in the producer, including supported skipped/error/legacy or failed observation-projection paths; absence alone does not prove the configured account is wrong.

The fixed schema/platform/scope/current-revision/URI/run-id/time/size qualification gate runs before report identity comparison. Reports already rejected by those gates remain excluded with read-error/incomplete evidence and cannot block other qualified reports solely because their identity is different or unavailable. The real caller now admits the documented producer platform/selector forms under independent identity context, intentionally correcting their previous rejection. Unrelated project/service/profile/scope/revision/URI/time/size gates remain strict. A qualified identity failure still stops the whole batch, in any order. An older business date is not an exemption: a report that passes the existing time and revision predicates still faces the exact account check.

The manual runner reads two bounded fields from the existing sealed projection: an allowlisted `daily_status` and integer `projected_run_count` (0–20), the length of that record's runs list. No second admission metadata is created. All-excluded evidence is explicitly `daily_status=read_incomplete`, `projected_run_count=0`, empty runs, read errors including `coverage_unconfirmed`, incomplete coverage and `fills.count=null`. `status=prepared` means preparation finished; zero projected runs is not zero trades, complete history or a healthy day. The summary cannot change the projection, its seal, source identity or publication behavior.

Only when that sealed projection has zero runs, the runner may append fixed `zero_run_*` diagnostics from the same already-read batch. `zero_run_entries` counts supplied decoded entries (0–20), not attempted objects or admitted reports; `zero_run_read_failed` and `zero_run_truncated` preserve the reader's booleans. Ten mutually exclusive first-failure counters have suffixes `uri_invalid`, `time_invalid`, `schema_invalid`, `scope_invalid`, `revision_mismatch`, `path_mismatch`, `time_order_invalid`, `size_invalid`, `unevaluable` and `provenance_passed`. They follow the original URI/time-parse/schema-and-scope/revision/path/time-order/size evaluation order and total exactly the entry count. Opaque or unexpected failures remain unevaluable. Objects rejected before decoding are absent from these counts; their lost detail cannot be recovered from the read-failure flag.

When the first failure is `scope_invalid`, 29 fixed `zero_run_scope_*` child counters identify the field stage from that same batch. Their suffixes are `outer_platform`, `project`, `runtime_map`, `target_service`, `target_profile`, `target_scope`, `required_profile`, `required_scope`, `selector_shape`, `nested_platform`, `detail_unevaluable`, plus `top_alias_` or `runtime_alias_` followed by exactly one of `service_name`, `service`, `cloud_run_service`, `strategy_profile`, `strategy`, `profile`, `account_scope`, `account_group`, `account_region`. These are fixed code-defined names, never report-derived keys or values. Target-match failures are refined using the existing matcher's extraction, without using its private free-form explanation.

The original `zero_run_scope_invalid` total is retained. Each scope-rejected entry contributes to exactly one child count; their sum must equal that total. Child counts are not added again to the primary entry total. They identify the first failing component or exact contradictory alias, not every failing condition. If detail cannot safely be classified, `detail_unevaluable` preserves uncertainty. Later zero counters do not prove later gates passed. For JSON-decoded report objects containing only built-in values, the original scope return codes/exceptions, all admission checks, independent identity, sealed projection, publication behavior and source-read count are unchanged. No new report, Cloud Run environment, secret or prefix read occurs. These diagnostics locate a failed field stage within a bounded sample; they cannot establish why its private value differs or justify changing the fixed target.

`zero_run_other_business_date` counts only that existing sealed projection's fixed business-date exclusions. A report passing non-account provenance can still be discarded for a malformed observation container, or, after exact identity admission, for an older business date. Thus `provenance_passed` is not an admission count, and zero runs is not evidence that every report failed provenance. Prior-day qualified identity failures still stop the whole batch. The diagnostic does not evaluate or normalize account identity. Invalid context, oversized batches, counters or seals omit diagnostics rather than fabricate zeros. No source reread, broader prefix scan, Cloud Run environment read, credential access, workflow change or publication is added. These counts neither verify the producer's bucket/prefix nor establish full archive coverage; existing `coverage_unconfirmed` and incomplete/null-fill semantics keep their existing rules. Only fixed booleans and bounded integers are output, without paths, hashes, account values, run IDs, dates, revisions or free-form errors.

After that exact mismatch has already stopped preparation, the manual runner may append four fixed integer diagnostics from only the same supplied first 20 in-memory entries: `mismatch_provenance_passed`, `mismatch_provenance_failed`, `mismatch_provenance_unknown`, and `mismatch_passed_ascii_case_only`. The first three count valid nonempty mismatching hashes whose original non-account scope/current-revision/URI/time/size checks pass, fail, or cannot be evaluated. Only the passing group can contribute to the fourth count: differing ASCII strings whose lowercase copies match. This is a syntactic diagnostic, not official broker identity equivalence, an admission rule or permission to normalize either hash or its binding digest. The native broker account hash, account-response digest and compound source-binding digest remain separate fields.

The original reason, skipped status, exit code 2, absent projection and no-publication outcome are preserved. No extra source request occurs. Missing diagnostic context or invalid counters adds no counters; it does not invent a zero result. Each count is bounded by 20 and the first three total at most 20. These counts say nothing about unread archives; truncation/read-error facts and incomplete coverage keep their existing semantics. Passing the existing time predicate does not assert a current-business-day report. No individual hash, length, fingerprint, account, URI, timestamp, revision value or exception detail is output.

Preparation and source reads are separate. The default command prepares an empty, incomplete projection without network access or publication. The callable bounded archive reader uses the existing report URI contract, at most 20 reports and bounded bytes. It never treats a latest report or a truncated listing as a full day. Prior-unresolved coverage/retention is not yet verified, so this first reader always reports incomplete coverage, even after listing exhaustion. The existing pure scheduler/calendar policy supplies only proven matured current-business-day due facts; all other states remain unevaluable.

Publication is a separate explicitly invoked function, using only `EXECUTION_EVIDENCE_SYNC_TOKEN`, the fixed HTTPS QRS daily endpoint and `X-QSL-Source-Binding-ID`. It disables redirects, attempts one request, and bounds and validates the stored ACK. There is no automatic retry or account-facts/dispatch token fallback. The command does not publish or invoke heartbeat/account-facts mains, and prints fixed reason codes only. Raw reports, hashes, source IDs, URIs, amounts, orders, credentials and exception text must stay private.

This source candidate does not activate any workflow. Before a separately approved cutover, verify the already-injected independent identity, receiver registry/header gate, exact report prefix and existing IAM, serving revision, effective scheduler facts, full-day/prior-unresolved coverage and intended endpoint/token references inside the existing cloud boundary. Real-data preparation, a stored ACK, authenticated account/date readback, production UI and a natural cycle remain separate acceptance steps. Synthetic tests do not establish live connectivity.

The ACK account key is the trusted receiver’s canonical UI alias, not an independently verified caller identity. Physical attribution relies on the caller’s exact independent hash check and the receiver’s per-POST comparison against its current protected binding. A valid response is only `stored_acknowledged` with `receiver_reported_account`; authenticated account/date readback is still required. An already available trusted expected UI key may be compared, but no duplicate alias variable or permission is introduced. The existing `RUNTIME_HEARTBEAT_PUBLICATION_GRACE_MINUTES` is honored; malformed values leave schedule unevaluable.

Preparation also seals a canonical body/source-identity digest. Before any transport is opened, publication rejects changes to that body or identity and rejects manually constructed results without preparation evidence. The verified byte snapshot is used for both the request and ACK expectations. This is an in-process guard against accidental mutation, not a security boundary against a caller that controls Python code; receiver validation still applies.

### Manual wiring, separate from real-data acceptance

`runtime-daily-sync.yml` is a separate main-only, manually dispatched workflow; merging its source cannot trigger cloud reads or a daily POST. Existing account-facts required inputs, its default behavior, and scheduled heartbeat jobs are unchanged. The new workflow defaults to preparation; only its explicit typed `publish` input adds one publication attempt. Preparation has no publication token. Both modes use the existing WIF identity and locked dependencies, with no new environment gate, credential, IAM grant, deployment or broker invocation.

The separate `verify_native_identity` input is also default-off and mutually exclusive with `publish` and `diagnose_source_access`. It reads the existing `schwab-oauth-token` Secret payload in memory through the existing cloud identity and makes one bounded, read-only request to Schwab's native account-number endpoint. It neither refreshes nor writes the token, and emits only a fixed result code. It does not require Secret Manager metadata Viewer; the earlier metadata diagnostic is optional and is not proof of payload access. Before `publish` reads daily reports or sends its single POST, it performs this same native identity check against the protected runtime target. A report cannot attest its own expected identity. If the token is `token_expired`, stop and use the existing approved Schwab token-owner process to rotate/re-authenticate it; do not refresh it in this workflow. For a classified load failure, use its fixed category to check the corresponding existing ADC, payload-access, Secret/version or service-availability condition through the protected cloud process. Do not print, download, or paste token contents. Rerun the identity check after the authorized repair; publication remains blocked until the check returns verified.

The separate default-off `check_token_load` input checks only whether the existing token can be read and has a valid, unexpired payload shape. It performs one bounded Secret Manager access with SDK retries disabled; it makes no Schwab request and reads no reports or publisher configuration. Its fixed load-failure reasons are `token_dependency_unavailable`, `token_adc_unavailable`, `token_permission_denied`, `token_not_found`, `token_version_unavailable`, `token_network_unavailable` and `token_load_failed`; classification uses exception types only. `token_permission_denied` reports the payload-read call's typed error; a metadata-only 403 does not establish that result. `token_expired` requires the existing approved token-owner process; this check never refreshes or changes the token. The check does not establish that the token is accepted by Schwab or that the configured native account matches.

An explicit run invokes `scripts/run_runtime_daily_from_reports.py`, which reads the fixed service's actual serving traffic and its existing scheduler candidates through a bounded read-only metadata adapter, then reuses the merged bounded report reader and caller. Only one stable 100-percent serving revision is admitted. A scheduler must be uniquely resolved, enabled, and target that same service's `/run` route; the route is compared, never invoked. Paused, ambiguous, mismatched or unavailable scheduler facts remain `unevaluable`; a declared cron or TTL is not actual-state evidence. The original caller CLI remains offline.

The first real preparation is a separate acceptance step inside the existing cloud boundary. Report prefixes, identity/hash, private metadata, raw reports and exception details must never enter shared output. The daily endpoint is local to the new publisher step; the legacy execution-evidence URL is not changed. Output is limited to fixed classifications. `prepared` or `stored_acknowledged` with `completeness=incomplete` is not a healthy-day or authenticated-readback claim. Coverage remains unconditionally false: proving current-day-as-of-cut enumeration, retained prior unresolved history, terminal evidence and actual due obligations is still required. There is no operator completeness override; listing exhaustion, an empty directory or fewer than 20 reports do not supply that proof.

Display/notification naming configuration: [display names](docs/display-names.md).

## License

See [LICENSE](LICENSE).
