# Offline governance contracts

The [engineering governance workflow](../../.github/workflows/engineering-governance.yml)
runs the native Gitleaks scan, commit message checks and offline evidence
tests in separate jobs. The scan uses the pinned PrGovernance action in
`scan` mode.

The offline job uses synthetic inputs to test the Gitleaks report reader,
AI review reader, aggregate evidence gate and native scan retention helper.
It checks revision binding, input limits and the handling of missing evidence.
The retention helper runs under test. The shared action runs the actual scan.

A local declaration cannot establish scan coverage or reviewer independence.
The evidence gate returns `BLOCKED` for consistent but unauthenticated evidence
and `FAIL` for contradictions or errors. A passing test job verifies these
decisions. It grants no approval to merge, deploy or trade.
