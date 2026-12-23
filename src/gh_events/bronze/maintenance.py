"""Table maintenance: compaction, snapshot expiry, orphan-file cleanup (ADR-0007).

**Compaction is state-driven.** A day is compacted when it has several small files *and* it is settled:
every hour from D 00:00 to D+1 00:00 + ``LATENESS`` is in a final state (``done`` or ``missing``) in the
raw manifest. A missing hour is a known fact, so it can't block compaction. Fallback: a day older than
``FALLBACK_AGE`` is compacted anyway (an hour stuck in ``failed`` must not block it forever).

Compaction = delete the day and re-append its rows, in one commit. PyIceberg validates the commit: if
another writer added rows to that day meanwhile, the commit raises and we **abort**; the next pass re-reads
and redoes it. Never a blind retry of the write (that would be a lost update).

**Expiry:** snapshots older than 7 days. **Orphans:** data files no snapshot references, older than 3 days
(younger ones may belong to a write that hasn't committed yet). Metadata files are left alone.
"""

from __future__ import annotations

import logging
import os
from collections import defaultdict
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from urllib.parse import urlparse

import pyarrow as pa
from pyiceberg.exceptions import CommitFailedException, ValidationException
from pyiceberg.expressions import And, GreaterThanOrEqual, LessThan
from pyiceberg.table import Table

from gh_events.bronze.write import BATCH_BYTES
from gh_events.ingest.models import ManifestRecord, Status

log = logging.getLogger(__name__)

SMALL_FILE_BYTES = 64 * 1024 * 1024  # a file this small counts as "small" (target is ~512 MB)
LATENESS = timedelta(hours=2)  # ADR-0007: N, placeholder until measured
FALLBACK_AGE = timedelta(days=7)
SNAPSHOT_RETENTION = timedelta(days=7)
ORPHAN_MIN_AGE = timedelta(days=3)
FINAL = {Status.DONE, Status.MISSING}
HOUR = timedelta(hours=1)


def day_bounds(day: date) -> tuple[datetime, datetime]:
    start = datetime.combine(day, time(0), tzinfo=timezone.utc)
    return start, start + timedelta(days=1)


def _day_filter(day: date):
    start, end = day_bounds(day)
    return And(GreaterThanOrEqual("created_at", start.isoformat()), LessThan("created_at", end.isoformat()))


def small_file_days(events: Table, small: int = SMALL_FILE_BYTES) -> dict[date, int]:
    """Days (partitions) with at least two small data files → number of small files."""
    if events.current_snapshot() is None:
        return {}
    files = events.inspect.files().select(["content", "file_size_in_bytes", "partition"]).to_pylist()
    counts: dict[date, int] = defaultdict(int)
    for f in files:
        if f["content"] == 0 and f["file_size_in_bytes"] < small and f["partition"]["created_day"] is not None:
            counts[f["partition"]["created_day"]] += 1
    return {d: n for d, n in sorted(counts.items()) if n >= 2}


def is_settled(day: date, raw: dict[datetime, ManifestRecord], now: datetime,
               lateness: timedelta = LATENESS, fallback: timedelta = FALLBACK_AGE) -> bool:
    start, end = day_bounds(day)
    if now - end >= fallback:
        return True
    h = start
    while h <= end + lateness:
        r = raw.get(h)
        if r is None or r.status not in FINAL:
            return False
        h += HOUR
    return True


def compact_day(events: Table, day: date, batch_bytes: int = BATCH_BYTES) -> bool:
    """Rewrite one day's files in one commit. Returns False if aborted on a concurrent change."""
    row_filter = _day_filter(day)
    reader = events.scan(row_filter=row_filter).to_arrow_batch_reader()
    try:
        with events.transaction() as tx:
            tx.delete(row_filter)
            pending: list[pa.RecordBatch] = []
            size = 0
            for batch in reader:
                pending.append(batch)
                size += batch.nbytes
                if size >= batch_bytes:
                    tx.append(pa.Table.from_batches(pending))
                    pending, size = [], 0
            if pending:
                tx.append(pa.Table.from_batches(pending))
    except (CommitFailedException, ValidationException) as e:
        log.warning("compaction of %s aborted (concurrent change: %s); the next pass redoes it", day, e)
        events.refresh()
        return False
    return True


def compact(events: Table, raw: dict[datetime, ManifestRecord], now: datetime, dry_run: bool = False) -> list[date]:
    done = []
    for day, n in small_file_days(events).items():
        if not is_settled(day, raw, now):
            log.info("compaction: %s has %d small files but is not settled yet", day, n)
            continue
        log.info("compaction: %s (%d small files)%s", day, n, " [dry run]" if dry_run else "")
        if dry_run or compact_day(events, day):
            done.append(day)
    return done


def expire_snapshots(table: Table, now: datetime, retention: timedelta = SNAPSHOT_RETENTION) -> int:
    before = len(table.snapshots())
    table.maintenance.expire_snapshots().older_than(now - retention).commit()
    table.refresh()
    return before - len(table.snapshots())


def _local(path_or_uri: str) -> Path:
    parsed = urlparse(path_or_uri)
    return Path(parsed.path) if parsed.scheme in ("file", "") else Path(path_or_uri)


def remove_orphans(table: Table, now: datetime, min_age: timedelta = ORPHAN_MIN_AGE, dry_run: bool = False) -> list[Path]:
    """Delete data files no snapshot references and that are older than ``min_age``."""
    referenced = set()
    if table.current_snapshot() is not None:
        referenced = {str(_local(p)) for p in table.inspect.all_files().column("file_path").to_pylist()}
    data_dir = _local(table.location()) / "data"
    if not data_dir.exists():
        return []
    cutoff = (now - min_age).timestamp()
    orphans = []
    for p in sorted(data_dir.rglob("*.parquet")):
        if str(p) in referenced or p.stat().st_mtime > cutoff:
            continue
        orphans.append(p)
        if not dry_run:
            os.unlink(p)
    if orphans:
        log.info("%s %d orphan file(s) from %s", "would remove" if dry_run else "removed", len(orphans), table.name())
    return orphans
