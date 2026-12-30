"""Archive and candidate IO failures stay bounded and do not retry writes."""
import pytest
from google.api_core.exceptions import DeadlineExceeded, Forbidden, PreconditionFailed

from charles_schwab_platform.notifications import unified
from test_heartbeat_archive_reader import candidate, emit
import test_publish_digest_before_read as prepub

client = prepub.client


@pytest.mark.parametrize("error", [Forbidden("synthetic-private"), TimeoutError("synthetic-private")])
def test_real_archive_errors_are_failures_with_fixed_diagnostics(client, monkeypatch, error):
    def fail(*args, **kwargs):
        raise error
    monkeypatch.setattr(client, "list_blobs", fail)
    with pytest.raises(ValueError, match="candidate_archive_read_failed"):
        emit()
    assert not any(blob.writes for blob in client.blobs.values())


@pytest.mark.parametrize("stage", ["candidate_read", "candidate_write"])
@pytest.mark.parametrize("error,code", [
    (Forbidden("synthetic-private"), "permission_denied"),
    (TimeoutError("synthetic-private"), "timeout_unknown"),
    (DeadlineExceeded("synthetic-private"), "timeout_unknown"),
    (PreconditionFailed("synthetic-private"), "generation_conflict"),
])
def test_real_candidate_io_has_stage_and_does_not_retry(client, monkeypatch, stage, error, code):
    blob = client.blob("gs://synthetic-candidates/digest/schwab/2026-11-01/synthetic-slot.json")
    calls = []
    def fail(*args, **kwargs):
        calls.append(kwargs)
        raise error
    monkeypatch.setattr(blob, "reload" if stage == "candidate_read" else "upload_from_string", fail)
    with pytest.raises(unified.CandidateStorageError) as caught:
        emit()
    assert caught.value.stage == stage and caught.value.category == code
    assert len(calls) == 1 and calls[0]["retry"] is None
    assert blob.writes == 0


def test_malformed_candidate_json_is_a_read_failure(client):
    client.blob("gs://synthetic-candidates/digest/schwab/2026-11-01/synthetic-slot.json").upload_from_string(
        '{"synthetic-private":', retry=None)
    with pytest.raises(unified.CandidateStorageError) as caught:
        emit()
    assert caught.value.stage == "candidate_read" and caught.value.category == "json_invalid"
    assert candidate(client).writes == 1


def test_real_invalid_history_has_merge_stage(client):
    client.blob("gs://synthetic-candidates/digest/schwab/2026-11-01/synthetic-slot.json").upload_from_string(
        '{"synthetic-private": true}', retry=None)
    with pytest.raises(ValueError, match="notification_candidate_history_unknown"):
        emit()
    assert candidate(client).writes == 1
