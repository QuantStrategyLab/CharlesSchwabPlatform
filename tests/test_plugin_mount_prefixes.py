"""Signal-path prefix checks for scripts/verify_cloud_run_strategy_plugin_mounts.py."""
from __future__ import annotations

import importlib.util
import os
import sys
import unittest
from pathlib import Path
from unittest import mock

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "verify_cloud_run_strategy_plugin_mounts.py"


def _load(env: dict[str, str]):
    with mock.patch.dict(os.environ, env, clear=False):
        for name in ("QSL_RUNTIME_BUCKET", "STRATEGY_PLUGIN_ALLOWED_SIGNAL_PREFIXES"):
            if name not in env:
                os.environ.pop(name, None)
        spec = importlib.util.spec_from_file_location("plugin_mounts_under_test", SCRIPT)
        module = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = module
        spec.loader.exec_module(module)
        return module, module._allowed_signal_prefixes()


PLUGIN = {"enabled": True, "plugin": "p", "strategy": "s", "signal_path": "gs://example-other/signal.json"}


class PluginMountPrefixTests(unittest.TestCase):
    def _check(self, module, prefixes, plugin=PLUGIN):
        module._check_signal_path(service="svc", env_name="ENV", plugin=plugin, allowed_prefixes=prefixes)

    def test_unset_runtime_bucket_never_yields_empty_prefix(self):
        module, prefixes = _load({})
        self.assertNotIn("", prefixes)
        with self.assertRaisesRegex(ValueError, "outside allowed prefixes"):
            self._check(module, prefixes)

    def test_empty_prefixes_reject(self):
        module, _ = _load({})
        with self.assertRaisesRegex(ValueError, "outside allowed prefixes"):
            self._check(module, ())

    def test_configured_runtime_bucket_is_allowed(self):
        module, prefixes = _load({"QSL_RUNTIME_BUCKET": "example-runtime"})
        self.assertIn("gs://example-runtime/", prefixes)
        plugin = dict(PLUGIN, signal_path="gs://example-runtime/signal.json")
        with mock.patch.object(module, "_run", return_value='{"schema_version": "1"}'):
            self._check(module, prefixes, plugin)
        with self.assertRaisesRegex(ValueError, "outside allowed prefixes"):
            self._check(module, prefixes)


if __name__ == "__main__":
    unittest.main()
