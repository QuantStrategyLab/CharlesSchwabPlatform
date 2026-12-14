from datetime import datetime, timezone
from unittest.mock import patch

import pytest

from scripts import account_facts_probe_window as window
from scripts import publish_account_facts_from_reports as publisher

SYNTHETIC_SYNC_URL = "https://console.example.invalid/api/account-facts/sync"


def test_probe_not_due_window_boundaries():
    utc = timezone.utc
    assert window.probe_not_due(datetime(2026, 12, 12, 21, 17, tzinfo=utc))      # Saturday
    assert window.probe_not_due(datetime(2026, 12, 14, 14, 34, tzinfo=utc))      # Mon 09:34 ET
    assert not window.probe_not_due(datetime(2026, 12, 14, 14, 35, tzinfo=utc))  # Mon 09:35 ET
    assert not window.probe_not_due(datetime(2026, 12, 11, 21, 17, tzinfo=utc))  # Friday evening


@pytest.mark.parametrize("scheduled,now,reason,code", [
    (True, (2026, 12, 13, 9, 8), "report_unavailable", 0),
    (True, (2026, 12, 12, 23, 20), "probe_report_stale", 0),
    (True, (2026, 12, 13, 9, 8), "observation_out_of_window", 0),
    (True, (2026, 12, 14, 14, 40), "report_unavailable", 2),   # Monday after the probe was due
    (True, (2026, 12, 16, 9, 8), "probe_report_stale", 2),     # Wednesday
    (True, (2026, 12, 13, 9, 8), "account_observation_missing", 2),  # unrelated reason never quiet
    (False, (2026, 12, 13, 9, 8), "report_unavailable", 2),    # manual runs keep failing
])
def test_finish_skipped_is_quiet_only_for_scheduled_runs_with_no_probe_due(scheduled, now, reason, code, capsys):
    assert window.finish_skipped(scheduled, datetime(*now, tzinfo=timezone.utc), f"skipped:{reason}", reason) == code
    out = capsys.readouterr().out.strip()
    assert out == (window.QUIET_MESSAGE if code == 0 else f"skipped:{reason}")


@pytest.mark.parametrize("now,expected_code,expected_out", [
    ((2026, 12, 13, 9, 8), 0, window.QUIET_MESSAGE),
    ((2026, 12, 14, 9, 32), 0, window.QUIET_MESSAGE),
    ((2026, 12, 14, 14, 40), 2, "skipped:report_unavailable"),
    ((2026, 12, 16, 9, 8), 2, "skipped:report_unavailable"),
])
def test_main_scheduled_run_without_reports(now, expected_code, expected_out, capsys):
    prefix = "gs://example-bucket/execution-reports/charles_schwab/soxl_soxx_trend_income/"
    env = {
        "GITHUB_ACTIONS": "true", "GITHUB_EVENT_NAME": "schedule",
        "SCHWAB_ACCOUNT_FACTS_SYNC_TOKEN": "synthetic-token", "QSL_CONSOLE_BASE_URL": "https://console.example.invalid",
        "ACCOUNT_FACTS_SYNC_URL": SYNTHETIC_SYNC_URL, "SCHWAB_ACCOUNT_FACTS_REPORT_PREFIX": prefix,
        "SCHWAB_ACCOUNT_FACTS_SERVICE_NAME": "synthetic-service", "SCHWAB_NET_ASSETS_CURRENCY": "USD",
        "SCHWAB_ACCOUNT_FACTS_TARGET_ID": "synthetic-target",
    }

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(*now, tzinfo=tz)

    with (patch.dict("os.environ", env, clear=True),
          patch.object(publisher, "datetime", Clock),
          patch.object(publisher, "approved_sync_url", return_value=SYNTHETIC_SYNC_URL),
          patch.object(publisher, "_current_serving_revision", return_value="service-00007-abc"),
          patch.object(publisher, "_recent_report_uris", return_value=[]),
          patch.object(publisher, "_publish_once") as publish):
        assert publisher.main(["--latest-scheduled-report"]) == expected_code
    publish.assert_not_called()
    assert capsys.readouterr().out.strip() == expected_out
