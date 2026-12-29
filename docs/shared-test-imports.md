# Shared dependency checks

[CI](../.github/workflows/ci.yml) checks the installed distributions with
`scripts/verify_frozen_shared_artifacts.py` before installing editable sources.
It checks out QuantPlatformKit and UsEquityStrategies at the revisions in
`uv.lock`.

A separate pytest invocation verifies the origins of the shared parsers.
It expects QuantPlatformKit from the locked installation and
UsEquityStrategies from its clean, pinned checkout. With both checkouts
under `external/` and the test dependencies installed, the CI commands are

```bash
uv pip install --no-deps -e external/QuantPlatformKit -e external/UsEquityStrategies
PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 PYTHONPATH=. \
  uv run --no-sync python -m pytest -q -p test_support.pytest_provenance \
  --shared-import-mode pinned-checkout \
  --qpk-source installed-lock --ues-source pinned-checkout \
  --ues-checkout external/UsEquityStrategies tests/test_shared_import_contract.py
```

The plugin checks loaded code against verified source and requires the
scoped test double to restore the original module. Only a complete passing
selection can emit `SHARED_IMPORT_PROVENANCE_COMPLETE`. The receipt covers
that selection. Ordinary pytest runs do not verify import provenance.

The [negative controls](../tests/test_import_provenance.py) use temporary
modules and Git repositories to exercise rejection paths.
