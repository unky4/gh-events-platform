"""CLI commands that change state: scrub → quarantine → restore (Break it #2)."""

import pytest

from gh_events.ingest import keys
from gh_events.ingest.cli import main
from gh_events.ingest.ingest import ingest_hour, read_record
from gh_events.ingest.models import Status

from .conftest import FakeFetch, Reply, make_gz, utc

HOUR = utc(2024, 3, 14, 3)
URL = keys.source_url(HOUR)
LATER = utc(2025, 1, 1)


@pytest.mark.local_only
def test_scrub_then_quarantine_then_restore(storage):
    body = make_gz(500)
    original = ingest_hour(HOUR, LATER, storage, fetch=FakeFetch({URL: [Reply(body=body)]}))
    raw = storage.path(keys.raw_key(HOUR))
    raw.write_bytes(body[: len(body) // 2])  # damage raw in place

    root = ["--root", str(storage.root)]
    span = ["--start", "2024-03-14T03", "--end", "2024-03-14T03"]
    assert main([*root, "scrub", *span]) == 1
    assert read_record(storage, HOUR).status is Status.CORRUPT

    assert main([*root, "quarantine", "--hour", "2024-03-14T03"]) == 0
    assert not raw.exists()
    assert len(list(storage.list_keys("quarantine/"))) == 1  # moved, not deleted
    assert read_record(storage, HOUR).status is Status.LOST

    restored = ingest_hour(HOUR, LATER, storage, fetch=FakeFetch({URL: [Reply(body=body)]}))
    assert restored.status is Status.DONE and restored.last_error is None
    assert restored.sha256 == original.sha256  # proven faithful restore


@pytest.mark.local_only
def test_quarantine_refuses_hours_that_are_not_corrupt(storage):
    ingest_hour(HOUR, LATER, storage, fetch=FakeFetch({URL: [Reply(body=make_gz())]}))
    assert main(["--root", str(storage.root), "quarantine", "--hour", "2024-03-14T03"]) == 1
    assert storage.exists(keys.raw_key(HOUR))
