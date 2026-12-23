"""Write raw hours into bronze: one commit per day, replace by ``_source_hour`` (ADR-0007, ADR-0008).

``build_day(hours)`` is the one function behind both callers: the backfill passes a day's 24 hours,
live passes the newest hour(s).

Inside one Iceberg transaction:
1. delete every row whose ``_source_hour`` is one of ``hours`` (makes re-runs idempotent; never a whole
   partition, which would delete rows other hours put there),
2. append the parsed hours in **size-batched** appends: PyIceberg needs a materialised Arrow table per
   append and Arrow is ~10x the Parquet size, so hours are gathered up to ``batch_bytes`` (~one 512 MB file),
3. commit once. A crash before the commit changes nothing visible; its files become orphans.

Quarantined lines go to their own table in a second commit. A crash between the two commits leaves the
ledger without the hour, so the next run rebuilds it: wasted work, never wrong data.
If one hour can't be parsed, the day is retried without it and the hour is reported as failed.
"""

from __future__ import annotations

import logging
import warnings
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

import pyarrow as pa
from pyiceberg.expressions import In
from pyiceberg.table import Table

from gh_events.bronze.ledger import LedgerRow
from gh_events.bronze.parse import ParsedHour, parse_raw_hour
from gh_events.bronze.schema import QUARANTINE_ARROW, WRITER_TARGET_BYTES
from gh_events.ingest.models import ManifestRecord

log = logging.getLogger(__name__)

# Arrow bytes per append: at most the writer's target, so one append = exactly one file. The batch is
# flushed *before* an hour would push it over (flushing after overshot by up to an hour, ~1 GB in 2024,
# and PyIceberg split the excess into a tiny extra file; measured 2026-12-23).
BATCH_BYTES = WRITER_TARGET_BYTES

RawPath = Callable[[datetime], Path]


class HourFailed(RuntimeError):
    def __init__(self, hour: datetime, cause: Exception):
        super().__init__(f"{hour.isoformat()}: {type(cause).__name__}: {cause}")
        self.hour = hour


@dataclass(frozen=True)
class HourFacts:
    """What we keep of a parsed hour after its rows were handed to the writer (rows are not kept: memory)."""

    hour: datetime
    sha256: str
    row_count: int
    quarantined: pa.Table
    rescued_count: int


@dataclass
class DayResult:
    written: list[LedgerRow] = field(default_factory=list)
    failed: dict[datetime, str] = field(default_factory=dict)


def _hours_filter(hours: list[datetime]):
    return In("_source_hour", [h.isoformat() for h in hours])


def _replace_hours(tx, hours: list[datetime]) -> None:
    """Delete the hours' existing rows. Usually there are none (first build): that's expected, not news."""
    with warnings.catch_warnings():
        warnings.filterwarnings("ignore", message="Delete operation did not match any records")
        tx.delete(_hours_filter(hours))


def _write_events(events: Table, hours: list[datetime], parse: Callable[[datetime], ParsedHour],
                  batch_bytes: int) -> list[HourFacts]:
    done: list[HourFacts] = []
    with events.transaction() as tx:
        _replace_hours(tx, hours)
        pending: list[pa.Table] = []
        pending_bytes = 0
        for hour in hours:
            try:
                parsed = parse(hour)
            except Exception as e:  # noqa: BLE001 - any parse problem fails only this hour
                raise HourFailed(hour, e) from e
            done.append(HourFacts(parsed.hour, parsed.sha256, parsed.rows.num_rows, parsed.quarantined,
                                  parsed.rescued_count))
            size = parsed.rows.nbytes
            if pending and pending_bytes + size > batch_bytes:
                tx.append(pa.concat_tables(pending))
                pending, pending_bytes = [], 0
            if parsed.rows.num_rows:
                pending.append(parsed.rows)
                pending_bytes += size
            del parsed
        if pending:
            tx.append(pa.concat_tables(pending))
    return done


def build_day(events: Table, quarantine: Table, raw: dict[datetime, ManifestRecord], hours: list[datetime],
              raw_path: RawPath, now: datetime, batch_bytes: int = BATCH_BYTES) -> DayResult:
    """Build ``hours`` (all from one day) into bronze as one commit. Returns ledger rows to record."""
    result = DayResult()
    todo = sorted(hours)

    def parse(hour: datetime) -> ParsedHour:
        r = raw[hour]
        return parse_raw_hour(raw_path(hour), hour, r.sha256, now, r.line_count)

    while todo:
        try:
            parsed = _write_events(events, todo, parse, batch_bytes)
            break
        except HourFailed as e:  # nothing was committed: retry the day without that hour
            log.error("bronze: %s; retrying the day without it", e)
            result.failed[e.hour] = str(e)
            todo = [h for h in todo if h != e.hour]
    else:
        return result

    snapshot = events.current_snapshot()
    quarantined = [p.quarantined for p in parsed if p.quarantined.num_rows]
    with quarantine.transaction() as tx:
        _replace_hours(tx, todo)
        if quarantined:
            tx.append(pa.concat_tables(quarantined).cast(QUARANTINE_ARROW))

    for p in parsed:
        if p.quarantined.num_rows:
            log.warning("bronze: %s: %d line(s) quarantined", p.hour.isoformat(), p.quarantined.num_rows)
        if p.rescued_count:
            log.warning("bronze: %s: %d row(s) with rescued (unknown) fields", p.hour.isoformat(), p.rescued_count)
        result.written.append(LedgerRow(
            hour=p.hour, sha256=p.sha256, row_count=p.row_count, quarantined_count=p.quarantined.num_rows,
            rescued_count=p.rescued_count, snapshot_id=snapshot.snapshot_id if snapshot else None, built_at=now,
        ))
    return result
