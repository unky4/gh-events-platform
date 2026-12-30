"""ingest_hour: every path through ADR-0002/0003, with a scripted fake HTTP client."""

import pytest

from gh_events.ingest import keys, policy
from gh_events.ingest.ingest import ingest_hour, read_record, write_record
from gh_events.ingest.models import ManifestRecord, Status
from gh_events.ingest.storage import AlreadyExistsError

from .conftest import FakeFetch, Reply, make_gz, utc

HOUR = utc(2024, 3, 14, 14)
URL = keys.source_url(HOUR)
LATER = utc(2025, 1, 1)  # long past the grace period


def run(storage, fetch, now=LATER, slept=None):
    slept = [] if slept is None else slept
    return ingest_hour(HOUR, now, storage, fetch=fetch, sleep=slept.append)


def test_happy_path_lands_file_and_records_done(storage):
    body = make_gz(7)
    record = run(storage, FakeFetch({URL: [Reply(body=body)]}))
    assert record.status is Status.DONE
    assert (record.bytes, record.line_count, record.attempts) == (len(body), 7, 1)
    assert storage.read_bytes(keys.raw_key(HOUR)) == body
    assert read_record(storage, HOUR) == record
    assert list(storage.list_keys("_tmp/")) == []  # no temp files left behind


def test_transient_errors_are_retried_with_backoff(storage):
    slept = []
    fetch = FakeFetch({URL: [Reply(503, error="HTTP 503"), Reply(None, error="timeout"), Reply(body=make_gz())]})
    record = run(storage, fetch, slept=slept)
    assert record.status is Status.DONE
    assert len(fetch.calls) == 3 and len(slept) == 2


def test_truncated_download_is_retried_not_landed(storage):
    good = make_gz(1000)
    fetch = FakeFetch({URL: [Reply(body=good[:100], length=len(good)), Reply(body=good)]})
    record = run(storage, fetch)
    assert record.status is Status.DONE and record.attempts == 2
    assert storage.read_bytes(keys.raw_key(HOUR)) == good


def test_gives_up_after_max_attempts_and_records_failed(storage):
    slept = []
    fetch = FakeFetch({URL: [Reply(None, error="timeout")]})
    record = run(storage, fetch, slept=slept)
    assert record.status is Status.FAILED
    assert record.attempts == policy.MAX_ATTEMPTS and len(slept) == policy.MAX_ATTEMPTS - 1
    assert record.last_error == "timeout"
    assert not storage.exists(keys.raw_key(HOUR))
    # next run: attempts accumulate across runs
    assert run(storage, fetch).attempts == 2 * policy.MAX_ATTEMPTS


def test_403_is_not_hammered(storage):
    fetch = FakeFetch({URL: [Reply(403, error="HTTP 403")]})
    assert run(storage, fetch).status is Status.FAILED
    assert len(fetch.calls) == 1


def test_404_inside_grace_period_is_not_yet_available(storage):
    fetch = FakeFetch()
    record = run(storage, fetch, now=utc(2024, 3, 14, 15, 2))
    assert record.status is Status.NOT_YET_AVAILABLE and len(fetch.calls) == 1


def test_404_after_grace_period_is_missing(storage):
    fetch = FakeFetch()
    record = run(storage, fetch)
    assert record.status is Status.MISSING and record.last_checked_at == LATER
    assert len(fetch.calls) == 1  # no retries on a definitive answer


@pytest.mark.local_only
def test_existing_file_without_record_is_repaired_without_download(storage):
    """Challenge 1: killed between landing the file and writing the record."""
    body = make_gz(4)
    storage.path(keys.raw_key(HOUR)).parent.mkdir(parents=True)
    storage.path(keys.raw_key(HOUR)).write_bytes(body)
    fetch = FakeFetch()
    record = run(storage, fetch)
    assert record.status is Status.DONE and record.line_count == 4
    assert fetch.calls == []


@pytest.mark.local_only
def test_existing_invalid_file_is_flagged_corrupt_and_kept(storage):
    broken = make_gz(1000)[:50]
    storage.path(keys.raw_key(HOUR)).parent.mkdir(parents=True)
    storage.path(keys.raw_key(HOUR)).write_bytes(broken)
    record = run(storage, FakeFetch())
    assert record.status is Status.CORRUPT
    assert storage.read_bytes(keys.raw_key(HOUR)) == broken  # never deleted


def test_stale_failed_record_is_corrected_by_the_file(storage):
    """Challenge 2: a run that failed wrote last, after another run landed the file."""
    run(storage, FakeFetch({URL: [Reply(body=make_gz())]}))
    write_record(storage, read_record(storage, HOUR).evolve(status=Status.FAILED))
    assert run(storage, FakeFetch()).status is Status.DONE


def test_losing_a_race_goes_to_repair(storage, monkeypatch):
    """Two runs download at once; the second hits write-once and repairs instead of overwriting."""
    body = make_gz(3)
    real_put = storage.put_once

    def other_run_wins(src, key):
        with storage.temp_file() as tmp:
            tmp.write_bytes(body)
            real_put(tmp, key)
        raise AlreadyExistsError(key)

    monkeypatch.setattr(storage, "put_once", other_run_wins)
    record = run(storage, FakeFetch({URL: [Reply(body=body)]}))
    assert record.status is Status.DONE and record.sha256


@pytest.mark.local_only
def test_lost_file_is_redownloaded_and_hash_compared(storage):
    """Challenge 3: record says done, file gone."""
    body = make_gz(5)
    done = run(storage, FakeFetch({URL: [Reply(body=body)]}))
    storage.path(keys.raw_key(HOUR)).unlink()
    write_record(storage, done.evolve(status=Status.LOST))
    restored = run(storage, FakeFetch({URL: [Reply(body=body)]}))
    assert restored.status is Status.DONE and restored.last_error is None  # same bytes: faithful restore


@pytest.mark.local_only
def test_lost_file_with_different_bytes_is_flagged(storage):
    done = run(storage, FakeFetch({URL: [Reply(body=make_gz(5))]}))
    storage.path(keys.raw_key(HOUR)).unlink()
    write_record(storage, done.evolve(status=Status.LOST))
    restored = run(storage, FakeFetch({URL: [Reply(body=make_gz(6))]}))
    assert restored.status is Status.DONE and "republished" in restored.last_error


def test_rerun_is_a_no_op_on_bytes(storage):
    body = make_gz()
    first = run(storage, FakeFetch({URL: [Reply(body=body)]}))
    fetch = FakeFetch()
    second = run(storage, fetch)
    assert fetch.calls == [] and second.sha256 == first.sha256 and second.ingested_at == first.ingested_at


def test_empty_source_file_is_missing_not_landed_and_not_retried(storage):
    """2016-01-28T01: GH Archive serves a 20-byte valid gzip with 0 lines (ADR-0005)."""
    import gzip

    slept = []
    fetch = FakeFetch({URL: [Reply(body=gzip.compress(b""))]})
    record = run(storage, fetch, slept=slept)
    assert record.status is Status.MISSING
    assert "empty" in record.last_error
    assert record.last_checked_at == LATER  # re-checked weekly like a 404
    assert len(fetch.calls) == 1 and slept == []  # complete + valid: retrying cannot help
    assert not storage.exists(keys.raw_key(HOUR))  # nothing landed in raw
    assert policy.is_due(record, LATER) is False
    assert policy.is_due(record, LATER + policy.MISSING_RECHECK) is True


def test_truncated_gzip_is_still_retried(storage):
    body = make_gz(50)
    fetch = FakeFetch({URL: [Reply(body=body[:-10], length=len(body) - 10), Reply(body=body)]})
    record = run(storage, fetch)
    assert record.status is Status.DONE and len(fetch.calls) == 2
