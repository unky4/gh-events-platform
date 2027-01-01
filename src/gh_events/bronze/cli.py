"""Command line: ``gh-bronze build | rebuild | status | maintain`` (ADR-0009).

Examples:
    gh-bronze build                                     # every raw file not yet in bronze, then stop
    gh-bronze rebuild --start 2024-03-14T00 --end 2024-03-14T23   # re-process chosen hours from raw
    gh-bronze status                                    # what bronze holds vs the raw manifest
    gh-bronze maintain --dry-run                        # compaction, snapshot expiry, orphan cleanup

The storage root is the same as gh-ingest's: ``--root``, else ``$GH_EVENTS_ROOT``, else ``./data/lake``.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from datetime import UTC
from pathlib import Path

from gh_events.bronze import maintenance, write
from gh_events.bronze.schema import Bronze, create_tables
from gh_events.bronze.spark import build_session
from gh_events.ingest import planner
from gh_events.ingest.cli import DEFAULT_ROOT, parse_hour
from gh_events.ingest.models import Status
from gh_events.ingest.run import utc_now
from gh_events.ingest.storage import open_storage

# Spark's own default is /tmp, i.e. the OS disk. A day spills several GB, so default to the project's data/ folder
# (git-ignored, on the same fast disk as the code) instead.
DEFAULT_SPARK_TMP = "./data/spark-tmp"


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="gh-bronze", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("--root", default=os.environ.get("GH_EVENTS_ROOT", DEFAULT_ROOT), help="storage root directory")
    p.add_argument("--driver-memory", default="16g")
    p.add_argument(
        "--spark-tmp",
        default=os.environ.get("GH_BRONZE_SPARK_TMP", DEFAULT_SPARK_TMP),
        help="Spark scratch space for shuffle/spill, several GB per day; keep it off the OS disk, "
        f"on a fast local disk (env GH_BRONZE_SPARK_TMP; default {DEFAULT_SPARK_TMP})",
    )
    p.add_argument("-v", "--verbose", action="store_true")
    sub = p.add_subparsers(dest="command", required=True)
    b = sub.add_parser("build", help="process every raw file the checkpoint hasn't seen, then stop")
    b.add_argument("--max-files-per-batch", type=int, default=write.MAX_FILES_PER_BATCH)
    r = sub.add_parser("rebuild", help="re-process the raw files of an hour range (replaces those hours)")
    r.add_argument("--start", type=parse_hour, required=True)
    r.add_argument("--end", type=parse_hour, required=True)
    sub.add_parser("status", help="what bronze holds, compared with the raw manifest")
    m = sub.add_parser("maintain", help="compact settled days, expire old snapshots, remove orphan files")
    m.add_argument("--dry-run", action="store_true")
    return p


def cmd_status(spark, bronze: Bronze) -> int:
    create_tables(spark, bronze)
    raw = planner.load_records(open_storage(bronze.raw_root))
    done = {h: r.sha256 for h, r in raw.items() if r.status is Status.DONE}
    have = {
        r["h"].replace(tzinfo=UTC): (r["sha"], r["n"], r["rescued"])
        for r in spark.sql(f"""
        SELECT _source_hour AS h, first(_source_sha256) AS sha, count(*) AS n, count(_rescued) AS rescued
        FROM {bronze.events} GROUP BY 1""").collect()
    }
    quarantined = spark.sql(f"SELECT count(*) AS n FROM {bronze.quarantine}").collect()[0]["n"]
    files = spark.sql(f"SELECT count(*) AS n, sum(file_size_in_bytes) AS b FROM {bronze.events}.files").collect()[0]
    snapshots = spark.sql(f"SELECT count(*) AS n FROM {bronze.events}.snapshots").collect()[0]["n"]
    print(
        f"bronze hours: {len(have)}   rows: {sum(v[1] for v in have.values()):,}   quarantined lines: {quarantined:,}   "
        f"rows with rescued fields: {sum(v[2] for v in have.values()):,}"
    )
    if files["n"]:
        print(
            f"data files: {files['n']}   size: {files['b'] / 1e9:.1f} GB   avg file: {files['b'] / files['n'] / 1e6:.0f} MB   "
            f"snapshots: {snapshots}"
        )
    changed = sorted(h for h, sha in done.items() if h in have and have[h][0] != sha)
    gone = sorted(h for h in have if h not in done)
    print(
        f"raw done but not in bronze yet: {sum(1 for h in done if h not in have)}   "
        f"SHA differs (republished → rebuild): {len(changed)}   in bronze but raw not done: {len(gone)}"
    )
    for h in (changed + gone)[:20]:
        print(f"  {h:%Y-%m-%dT%H}: {'SHA differs from raw manifest' if h in changed else 'raw is not done'}")
    return 0


def cmd_maintain(spark, bronze: Bronze, dry_run: bool) -> int:
    create_tables(spark, bronze)
    now = utc_now()
    raw = planner.load_records(open_storage(bronze.raw_root))
    compacted = maintenance.compact(spark, bronze, raw, now, dry_run=dry_run)
    logging.info("compacted %d day(s)", len(compacted))
    for table in (bronze.events, bronze.quarantine):
        if not dry_run:
            logging.info(
                "%s: expired snapshots freed %d data file(s)", table, maintenance.expire_snapshots(spark, table, now)
            )
        orphans = maintenance.remove_orphans(spark, table, now, dry_run=dry_run)
        logging.info("%s: %s %d orphan file(s)", table, "would remove" if dry_run else "removed", len(orphans))
    return 0


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    logging.getLogger("py4j").setLevel(logging.WARNING)
    bronze = Bronze.from_root(args.root)
    spark = build_session(bronze.lakehouse, driver_memory=args.driver_memory, local_dir=Path(args.spark_tmp).resolve())
    try:
        if args.command == "build":
            write.build(spark, bronze, args.max_files_per_batch)
            return 0
        if args.command == "rebuild":
            result = write.rebuild(spark, bronze, list(planner.hours_between(args.start, args.end)))
            logging.info(
                "rebuilt %d hour(s): %d rows, %d quarantined", result["hours"], result["rows"], result["quarantined"]
            )
            return 0
        if args.command == "status":
            return cmd_status(spark, bronze)
        if args.command == "maintain":
            return cmd_maintain(spark, bronze, args.dry_run)
    except write.BatchFailed as e:
        logging.error("bronze batch failed, nothing committed for it: %s", e)
        return 1
    finally:
        spark.stop()
    return 2


if __name__ == "__main__":
    sys.exit(main())
