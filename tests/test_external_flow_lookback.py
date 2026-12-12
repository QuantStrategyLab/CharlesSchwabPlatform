from pathlib import Path

import pytest

from charles_schwab_platform.application.external_flow_snapshot import attach_external_flow_snapshot
from test_external_flow_snapshot import END, TX, project


def records(rows):
    result = project(rows, period_start="2026-09-01T00:00:00Z", daily=True)
    assert result["schema_version"] == "external_flow.v2"
    assert len(result["windows"]) == 30
    assert all(w["coverage"] == "incomplete" and "time_precision" not in w for w in result["windows"])
    return [r for w in result["windows"] for r in w["records"]]


@pytest.mark.parametrize("kind,amount,label,description", [
    ("ELECTRONIC_FUND", "200", "deposit", ""),
    ("ELECTRONIC_FUND", "-200", "withdrawal", ""),
    ("JOURNAL", "75", "transfer_in", "Funds transfer from bank"),
    ("JOURNAL", "-75", "transfer_out", "Funds transfer to another account"),
    ("JOURNAL", "10", "transfer_in", "ACH CREDIT"),
    ("JOURNAL", "-10", "transfer_out", "ACH DEBIT"),
    ("JOURNAL", "10", "transfer_in", "WIRE IN"),
    ("JOURNAL", "-10", "transfer_out", "WIRE OUT"),
    ("WIRE_IN", "10", "deposit", ""),
    ("WIRE_OUT", "-10", "withdrawal", ""),
])
def test_cash_only_transfers(kind, amount, label, description):
    row = TX | {"type": kind, "netAmount": amount, "description": description}
    record, = records([row, row])
    assert record["type"] == label
    assert record["amount"] == amount
    assert record["effective_at"] == "2026-09-30T10:21:00.000Z"
    assert record["source_ref"] == project([row])["windows"][0]["records"][0]["source_ref"]


@pytest.mark.parametrize("patch", [
    {"type": "RECEIVE_AND_DELIVER"}, {"type": "TRADE"}, {"description": "CASH JOURNAL"},
    {"description": "WIRE OUT"}, {"description": "WIRE IN", "netAmount": "-10"},
    {"description": "ACH CREDIT", "netAmount": "-10"}, {"description": "ACH DEBIT"},
    {"description": "WIRE FEES", "netAmount": "-10"}, {"description": "ACH CREDIT FEES"},
    {"description": "WIRE OUT FEE", "netAmount": "-10"}, {"description": "ACH"}, {"description": "WIRE"},
    {"description": "WIRE IN TRANSFER OUT"}, {"description": "JOURNAL"},
    {"description": "INTERNAL TRANSFER IN"}, {"description": "TRANSFER TO BANK"},
    {"type": "ELECTRONIC_FUND", "description": "ACH REVERSAL"},
    {"type": "ELECTRONIC_FUND", "transferItems": []},
    {"description": "TRANSFER FROM MARGIN"}, {"description": "SWEEP TRANSFER IN"},
    {"transferItems": [{"instrument": {"assetType": "EQUITY"}}]},
    {"status": "PENDING"}, {"netAmount": "0"}, {"netAmount": "NaN"}, {"activityId": None},
    {"fees": [{"amount": "1"}]}, {"time": "2026-09-01T15:00:00"},
    {"type": "ACH_DISBURSEMENT"},
])
def test_unverified_journals_and_other_nonflows_are_excluded(patch):
    assert records([TX | {"type": "JOURNAL", "description": "Transfer from bank"} | patch]) == []


def test_bounds_and_replay_conflicts():
    start = TX | {"time": "2026-08-31T20:00:00-04:00"}
    assert records([start])[0]["effective_at"] == "2026-09-01T00:00:00.000Z"
    assert records([TX | {"time": "2026-08-31T23:59:59Z"}, TX | {"time": "2026-09-30T22:21:00.001Z"}]) == []
    with pytest.raises(ValueError, match="conflict"):
        records([TX, start])
    with pytest.raises(ValueError, match="observation_mismatch"):
        attach_external_flow_snapshot({"observed_finished_at": END}, {
            "period_end": "2026-09-30T23:00:00Z", "daily": True,
        }, enabled=True)


def test_schedule_only_publishes_archived_reports():
    workflow = Path(".github/workflows/account-facts-sync.yml").read_text()
    assert 'cron: "17 21 * * *"' in workflow
    assert "vars.SCHWAB_EXTERNAL_FLOW_EXPORT_ENABLED == 'true'" in workflow
    for forbidden in ("/probe", "/run", "id_token", "print-identity-token", "run.invoker", "SCHWAB_PROBE_STARTED_AT"):
        assert forbidden not in workflow
    assert workflow.count("uses: google-github-actions/auth@") == 1  # Existing archive WIF only.
    assert 'if [[ "$GITHUB_EVENT_NAME" == "schedule" ]]; then' in workflow
    assert "python3 -m scripts.publish_account_facts_from_reports --latest-scheduled-report" in workflow
    assert "heartbeat" not in workflow and "trading_enabled" not in workflow


@pytest.mark.parametrize("per_day", [5, 10])
def test_lookback_keeps_newest_whole_days_under_receiver_limits(per_day, caplog):
    import json

    rows = [TX | {"activityId": f"{day}-{i}", "time": f"2026-09-{day:02d}T00:00:00Z"}
            for day in range(1, 31) for i in range(per_day)]
    flow = project(rows, period_start="2026-09-01T00:00:00Z", daily=True)
    windows = flow["windows"]
    assert 30000 < len(json.dumps(flow, separators=(",", ":")).encode()) <= 32768
    assert len(windows) * per_day <= 256
    assert all(len(w["records"]) == per_day for w in windows)
    assert windows[-1]["period_end"] == "2026-09-30T22:21:00.000Z"
    assert all(a["period_end"] == b["period_start"] for a, b in zip(windows, windows[1:]))
    omitted = 30 - len(windows)
    assert f"external_flow_lookback_trimmed omitted_days={omitted} omitted_records={omitted * per_day}" in caplog.text


def test_oversized_latest_day_fails_explicitly_without_partial_records():
    with pytest.raises(ValueError, match="external_flow_day_too_large"):
        records([TX | {"activityId": i} for i in range(160)])
