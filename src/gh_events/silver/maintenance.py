"""Silver table maintenance: the same Iceberg procedures as bronze (ADR-0007), on every silver table.

- **Snapshot expiry** (7 days, as bronze): every day rebuild is one commit per table, so a backfill makes
  thousands of snapshots, each pinning the data files it replaced.
- **Orphan files** (older than 3 days): files a killed run wrote but never committed (M3 Break it left some).
- **Compaction** only for ``audit`` and ``runs``: they are unpartitioned and get one small append per day built.
  The data tables need none: a day is always written whole, in one commit, so a day partition holds the files
  of a single write (the day partition itself can still be small in early years: accepted in ADR-0011).
- Old ``metadata.json`` files are removed at commit time (table properties, see ``bronze.schema``).
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta

from pyspark.sql import SparkSession

from gh_events.bronze import maintenance as shared
from gh_events.bronze.schema import CATALOG, TARGET_FILE_BYTES
from gh_events.silver.contract import Contract
from gh_events.silver.schema import Silver, all_tables, create_tables

log = logging.getLogger(__name__)

LOG_TABLES = ("audit", "runs")
MIN_SMALL_FILES = 10  # compact a log table once it has this many small files


def small_files(spark: SparkSession, table: str, small: int = shared.SMALL_FILE_BYTES) -> int:
    return spark.sql(
        f"SELECT count(*) AS n FROM {table}.files WHERE content = 0 AND file_size_in_bytes < {small}"
    ).first()["n"]


def compact_log_table(spark: SparkSession, table: str) -> bool:
    try:
        r = spark.sql(f"""CALL {CATALOG}.system.rewrite_data_files(table => '{table.removeprefix(f"{CATALOG}.")}',
            options => map('target-file-size-bytes', '{TARGET_FILE_BYTES}', 'min-input-files', '2'))""").first()
    except Exception as e:  # noqa: BLE001 - a failed rewrite changes nothing (e.g. a run appended meanwhile)
        log.warning("compaction of %s aborted (%s); the next pass redoes it", table, str(e).splitlines()[0])
        return False
    log.info("compacted %s: %d files → %d", table, r["rewritten_data_files_count"], r["added_data_files_count"])
    return True


def maintain(
    spark: SparkSession,
    silver: Silver,
    contract: Contract,
    now: datetime,
    dry_run: bool = False,
    retention: timedelta = shared.SNAPSHOT_RETENTION,
) -> dict:
    """One maintenance pass over every silver table. Safe to re-run; safe next to a running build (each procedure
    validates its commit, orphan removal only touches files older than any running write)."""
    create_tables(spark, silver, contract)
    report = {"compacted": [], "expired_files": 0, "orphans": 0}
    for name in LOG_TABLES:
        table = silver.table(name)
        n = small_files(spark, table)
        if n >= MIN_SMALL_FILES:
            log.info("compaction: %s has %d small files%s", table, n, " [dry run]" if dry_run else "")
            if dry_run or compact_log_table(spark, table):
                report["compacted"].append(name)
    for name in all_tables(contract):
        table = silver.table(name)
        if not dry_run:
            report["expired_files"] += shared.expire_snapshots(spark, table, now, retention)
        orphans = shared.remove_orphans(spark, table, now, dry_run=dry_run)
        report["orphans"] += len(orphans)
        if orphans:
            log.info("%s: %s %d orphan file(s)", table, "would remove" if dry_run else "removed", len(orphans))
    log.info(
        "silver maintenance: compacted %s, expired snapshots freed %d data file(s), %s %d orphan file(s)",
        report["compacted"] or "nothing",
        report["expired_files"],
        "would remove" if dry_run else "removed",
        report["orphans"],
    )
    return report
