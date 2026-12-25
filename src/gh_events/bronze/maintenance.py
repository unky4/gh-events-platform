"""Table maintenance with Iceberg's built-in Spark procedures (ADR-0007, ADR-0009).

Only *which* days to compact is ours: a day is compacted when it has several small files **and** is settled:
every hour from D 00:00 to D+1 00:00 + ``LATENESS`` is ``done`` or ``missing`` in the raw manifest (a missing
hour is a known fact, so it can't block compaction). Fallback: a day older than ``FALLBACK_AGE`` is compacted
anyway, so an hour stuck in ``failed`` can't block it forever.

``rewrite_data_files`` validates its commit against concurrent writers; on a conflict we log and leave the
day for the next pass (never a blind retry).
"""

from __future__ import annotations

import logging
from datetime import date, datetime, time, timedelta, timezone

from pyspark.sql import SparkSession

from gh_events.bronze.schema import CATALOG, TARGET_FILE_BYTES, Bronze
from gh_events.ingest.models import ManifestRecord, Status

log = logging.getLogger(__name__)

SMALL_FILE_BYTES = 64 * 1024 * 1024
LATENESS = timedelta(hours=2)  # ADR-0007: N, placeholder until measured
FALLBACK_AGE = timedelta(days=7)
SNAPSHOT_RETENTION = timedelta(days=7)
ORPHAN_MIN_AGE = timedelta(days=3)
FINAL = {Status.DONE, Status.MISSING}
HOUR = timedelta(hours=1)


def day_bounds(day: date) -> tuple[datetime, datetime]:
    start = datetime.combine(day, time(0), tzinfo=timezone.utc)
    return start, start + timedelta(days=1)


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


def small_file_days(spark: SparkSession, bronze: Bronze, small: int = SMALL_FILE_BYTES) -> dict[date, int]:
    rows = spark.sql(f"""
        SELECT partition.created_at_day AS day, count(*) AS n FROM {bronze.events}.files
        WHERE content = 0 AND file_size_in_bytes < {small} GROUP BY 1 HAVING count(*) >= 2 ORDER BY 1
    """).collect()
    return {r["day"]: r["n"] for r in rows}


def _table_arg(table: str) -> str:
    return table.removeprefix(f"{CATALOG}.")


def compact_day(spark: SparkSession, bronze: Bronze, day: date) -> bool:
    start, end = day_bounds(day)
    where = f"created_at >= TIMESTAMP '{start:%Y-%m-%d %H:%M:%S}' AND created_at < TIMESTAMP '{end:%Y-%m-%d %H:%M:%S}'"
    try:
        r = spark.sql(f"""CALL {CATALOG}.system.rewrite_data_files(
            table => '{_table_arg(bronze.events)}', where => "{where}",
            options => map('target-file-size-bytes', '{TARGET_FILE_BYTES}', 'min-input-files', '2'))""").collect()[0]
    except Exception as e:  # noqa: BLE001 - a failed rewrite changes nothing; the next pass retries from fresh state
        log.warning("compaction of %s aborted (%s); the next pass redoes it", day, str(e).splitlines()[0])
        return False
    log.info("compacted %s: %d files → %d", day, r["rewritten_data_files_count"], r["added_data_files_count"])
    return True


def compact(spark: SparkSession, bronze: Bronze, raw: dict[datetime, ManifestRecord], now: datetime,
            dry_run: bool = False) -> list[date]:
    done = []
    for day, n in small_file_days(spark, bronze).items():
        if not is_settled(day, raw, now):
            log.info("compaction: %s has %d small files but is not settled yet", day, n)
            continue
        log.info("compaction: %s (%d small files)%s", day, n, " [dry run]" if dry_run else "")
        if dry_run or compact_day(spark, bronze, day):
            done.append(day)
    return done


def _ts(t: datetime) -> str:
    return f"TIMESTAMP '{t.astimezone(timezone.utc):%Y-%m-%d %H:%M:%S}'"


def expire_snapshots(spark: SparkSession, table: str, now: datetime, retention: timedelta = SNAPSHOT_RETENTION) -> int:
    """Any Iceberg table of this catalog (bronze and silver share it)."""
    r = spark.sql(f"CALL {CATALOG}.system.expire_snapshots(table => '{_table_arg(table)}', "
                  f"older_than => {_ts(now - retention)}, retain_last => 1)").collect()[0]
    return r["deleted_data_files_count"]


def remove_orphans(spark: SparkSession, table: str, now: datetime, min_age: timedelta = ORPHAN_MIN_AGE,
                   dry_run: bool = False) -> list[str]:
    """Files under the table's folder that no snapshot references (killed writes). ``min_age`` protects files a
    running write has written but not yet committed."""
    rows = spark.sql(f"CALL {CATALOG}.system.remove_orphan_files(table => '{_table_arg(table)}', "
                     f"older_than => {_ts(now - min_age)}, dry_run => {str(dry_run).lower()})").collect()
    return [r["orphan_file_location"] for r in rows]
