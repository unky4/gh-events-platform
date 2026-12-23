"""Ingest one hour: the idempotent unit of work (ADR-0002, ADR-0003).

    ingest_hour(hour, now, storage)

1. If the raw file already exists: re-validate it and repair the manifest record. No download.
2. Otherwise download to a temp file, validate, write once to the final key, record ``done``.
   Transient failures are retried with backoff; 404s become ``not_yet_available`` or ``missing``.

The files are the source of truth; the manifest record is derived and can always be rebuilt.
Running this twice, or twice at the same time, ends in the same state.
"""

from __future__ import annotations

import logging
import random
import time
from collections.abc import Callable
from datetime import datetime
from pathlib import Path

from gh_events.ingest import keys, policy
from gh_events.ingest.http import FetchResult, fetch_to_file
from gh_events.ingest.models import ManifestRecord, Status
from gh_events.ingest.policy import Outcome
from gh_events.ingest.storage import AlreadyExistsError, Storage
from gh_events.ingest.validate import EmptySourceError, ValidationError, validate_stream

log = logging.getLogger(__name__)

Fetch = Callable[[str, Path], FetchResult]


def read_record(storage: Storage, hour: datetime) -> ManifestRecord | None:
    raw = storage.read_bytes(keys.manifest_key(hour))
    return ManifestRecord.from_json(raw) if raw is not None else None


def write_record(storage: Storage, record: ManifestRecord) -> ManifestRecord:
    storage.write_bytes(keys.manifest_key(record.hour), record.to_json())
    return record


def ingest_hour(
    hour: datetime,
    now: datetime,
    storage: Storage,
    fetch: Fetch = fetch_to_file,
    sleep: Callable[[float], None] = time.sleep,
    rng: random.Random | None = None,
) -> ManifestRecord:
    """Bring ``hour`` to its correct state and return the record written."""
    hour = keys.to_hour(hour)
    previous = read_record(storage, hour)
    base = previous or ManifestRecord(hour=hour, status=Status.FAILED)

    if storage.exists(keys.raw_key(hour)):
        return _repair(storage, base, previous, now)

    url = keys.source_url(hour)
    attempts = base.attempts
    last_error = None
    for attempt in range(1, policy.MAX_ATTEMPTS + 1):
        attempts += 1
        with storage.temp_file() as tmp:
            result = fetch(url, tmp)
            outcome = policy.classify(result, hour, now)
            last_error = result.error or (f"HTTP {result.status}" if result.status != 200 else None)

            if outcome is Outcome.DOWNLOADED:
                try:
                    with tmp.open("rb") as f:
                        facts = validate_stream(f, result.content_length)
                except EmptySourceError:
                    outcome = Outcome.MISSING  # the source has no events for this hour: like a 404 (ADR-0005)
                    last_error = "source served an empty file (valid gzip, 0 lines)"
                except ValidationError as e:
                    outcome = Outcome.RETRY  # a broken download is a transfer problem: retry
                    last_error = f"validation failed: {e}"
                else:
                    try:
                        storage.put_once(tmp, keys.raw_key(hour))
                    except AlreadyExistsError:
                        log.info("%s: another run landed it first; repairing record", url)
                        return _repair(storage, base.evolve(attempts=attempts), previous, now)
                    return write_record(storage, _done(base, previous, facts, attempts, now))

        if outcome in (Outcome.NOT_YET_AVAILABLE, Outcome.MISSING):
            status = Status(outcome.value)
            log.info("%s: %s → %s", url, last_error, status)
            return write_record(
                storage,
                base.evolve(status=status, attempts=attempts, last_error=last_error, last_checked_at=now),
            )
        if outcome is Outcome.GIVE_UP:
            break
        if attempt < policy.MAX_ATTEMPTS:  # Outcome.RETRY
            delay = policy.backoff_delay(attempt, result.retry_after, rng)
            log.warning("%s: attempt %d failed (%s); retrying in %.1fs", url, attempt, last_error, delay)
            sleep(delay)

    log.error("%s: failed after %d attempts this run: %s", url, attempt, last_error)
    return write_record(
        storage, base.evolve(status=Status.FAILED, attempts=attempts, last_error=last_error, last_checked_at=now)
    )


def _done(base, previous, facts, attempts, now) -> ManifestRecord:
    warning = None
    if previous is not None and previous.sha256 and previous.sha256 != facts.sha256:
        # a re-download after `lost` produced different bytes: the source changed the file
        warning = f"sha256 differs from previously recorded {previous.sha256}: source republished?"
        log.warning("%s: %s", base.hour.isoformat(), warning)
    return base.evolve(
        status=Status.DONE,
        attempts=attempts,
        last_error=warning,
        bytes=facts.bytes,
        line_count=facts.line_count,
        sha256=facts.sha256,
        ingested_at=now,
        last_checked_at=now,
    )


def _repair(storage: Storage, base: ManifestRecord, previous: ManifestRecord | None, now: datetime) -> ManifestRecord:
    """A raw file exists: never download, never overwrite, never delete. Re-validate and record."""
    key = keys.raw_key(base.hour)
    try:
        with storage.open_read(key) as f:
            facts = validate_stream(f)
    except ValidationError as e:
        log.error("%s: existing raw file is invalid (%s); kept, needs a human", key, e)
        return write_record(storage, base.evolve(status=Status.CORRUPT, last_error=str(e), last_checked_at=now))

    if previous is not None and previous.sha256 and previous.sha256 != facts.sha256:
        error = f"sha256 {facts.sha256} differs from recorded {previous.sha256}: raw file changed"
        log.error("%s: %s", key, error)
        return write_record(storage, base.evolve(status=Status.CORRUPT, last_error=error, last_checked_at=now))

    already_done = previous is not None and previous.status is Status.DONE
    return write_record(
        storage,
        base.evolve(
            status=Status.DONE,
            last_error=None,
            bytes=facts.bytes,
            line_count=facts.line_count,
            sha256=facts.sha256,
            ingested_at=previous.ingested_at if already_done and previous.ingested_at else now,
            last_checked_at=now,
        ),
    )
