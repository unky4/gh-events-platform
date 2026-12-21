"""Which hours should this run work on? (ADR-0003: one ingest_hour, two planners)

- Backfill: every due hour in [start, end].
- Live: every due hour from the environment's start up to the latest hour that should be published.

Both first sweep abandoned temp files, then reconcile the manifest with the raw zone (existence check).
"""

from __future__ import annotations

import logging
from collections.abc import Iterator
from datetime import datetime, timedelta

from gh_events.ingest import keys, policy
from gh_events.ingest.ingest import write_record
from gh_events.ingest.models import ManifestRecord, Status
from gh_events.ingest.storage import Storage

log = logging.getLogger(__name__)

HOUR = timedelta(hours=1)


def floor_hour(t: datetime) -> datetime:
    return t.replace(minute=0, second=0, microsecond=0)


def hours_between(start: datetime, end: datetime) -> Iterator[datetime]:
    """Every hour from ``start`` to ``end``, both included."""
    h, end = keys.to_hour(start), keys.to_hour(end)
    while h <= end:
        yield h
        h += HOUR


def latest_expected_hour(now: datetime) -> datetime:
    """The newest hour whose file should already be published (hour + PUBLISH_DELAY <= now)."""
    return keys.to_hour(floor_hour(now - policy.PUBLISH_DELAY))


def load_records(storage: Storage) -> dict[datetime, ManifestRecord]:
    records = {}
    for key in storage.list_keys(f"manifest/{keys.SOURCE_NAME}/"):
        raw = storage.read_bytes(key)
        if raw is not None:
            record = ManifestRecord.from_json(raw)
            records[record.hour] = record
    return records


def reconcile(storage: Storage, records: dict[datetime, ManifestRecord], now: datetime) -> list[datetime]:
    """Existence check: a ``done`` record whose file is gone becomes ``lost``. Returns those hours."""
    present = set(storage.list_keys(f"raw/{keys.SOURCE_NAME}/"))
    lost = []
    for hour, record in records.items():
        if record.status is Status.DONE and keys.raw_key(hour) not in present:
            log.error("%s: manifest says done but the raw file is gone → lost", hour.isoformat())
            records[hour] = write_record(
                storage, record.evolve(status=Status.LOST, last_error="raw file missing", last_checked_at=now)
            )
            lost.append(hour)
    return lost


def plan(hours: Iterator[datetime], records: dict[datetime, ManifestRecord], now: datetime) -> list[datetime]:
    return [h for h in hours if policy.is_due(records.get(h), now)]


def plan_backfill(storage: Storage, start: datetime, end: datetime, now: datetime) -> list[datetime]:
    swept = storage.sweep_stale_temp(policy.STALE_TEMP_AGE)
    if swept:
        log.info("removed %d abandoned temp file(s) from killed runs", swept)
    records = load_records(storage)
    reconcile(storage, records, now)
    return plan(hours_between(start, end), records, now)


def plan_live(storage: Storage, since: datetime, now: datetime) -> list[datetime]:
    return plan_backfill(storage, since, latest_expected_hour(now), now)
