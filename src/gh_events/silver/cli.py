"""Command line: ``gh-silver build | status | maintain`` (ADR-0013).

Examples:
    gh-silver build                                         # every day whose bronze input changed, then stop
    gh-silver build --start 2024-03-13 --end 2024-03-16     # only stale days in that range
    gh-silver build --start 2024-03-14 --end 2024-03-14 --force   # rebuild a day even if it is up to date
    gh-silver status                                        # stale days, last runs, recent alerts
    gh-silver maintain --dry-run                            # snapshot expiry, orphan files, log-table compaction

Same storage root as gh-ingest and gh-bronze: ``--root``, else ``$GH_EVENTS_ROOT``, else ``./data/lake``.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from datetime import date
from pathlib import Path

from gh_events.bronze.cli import DEFAULT_SPARK_TMP
from gh_events.bronze.spark import build_session
from gh_events.ingest.cli import DEFAULT_ROOT
from gh_events.ingest.run import utc_now
from gh_events.silver import build as silver_build
from gh_events.silver import maintenance
from gh_events.silver.contract import load
from gh_events.silver.schema import Silver, create_tables


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="gh-silver", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("--root", default=os.environ.get("GH_EVENTS_ROOT", DEFAULT_ROOT), help="storage root directory")
    p.add_argument("--driver-memory", default="16g")
    p.add_argument(
        "--spark-tmp",
        default=os.environ.get("GH_BRONZE_SPARK_TMP", DEFAULT_SPARK_TMP),
        help="Spark scratch space; keep it off the OS disk",
    )
    p.add_argument("-v", "--verbose", action="store_true")
    sub = p.add_subparsers(dest="command", required=True)
    b = sub.add_parser("build", help="build stale days (bronze input changed or never built)")
    b.add_argument("--start", type=date.fromisoformat)
    b.add_argument("--end", type=date.fromisoformat)
    b.add_argument("--force", action="store_true", help="rebuild every day in range, stale or not")
    sub.add_parser("status", help="stale days, last runs, recent alerts")
    m = sub.add_parser("maintain", help="expire old snapshots, remove orphan files, compact the audit/run log tables")
    m.add_argument("--dry-run", action="store_true")
    return p


def cmd_status(spark, silver: Silver) -> int:
    stale = silver_build.plan(spark, silver)
    print(
        f"stale days (bronze changed or never built): {len(stale)}"
        + (f"   first: {stale[0]}   last: {stale[-1]}" if stale else "")
    )
    print("last runs:")
    for r in spark.sql(
        f"SELECT day, outcome, events_rows, finished_at, message FROM {silver.table('runs')} "
        "ORDER BY finished_at DESC LIMIT 10"
    ).collect():
        print(
            f"  {r.day}  {r.outcome:9s} {r.events_rows or 0:>12,} events  {r.finished_at:%Y-%m-%d %H:%M}  {r.message or ''}"
        )
    print("alerts in the latest run of each day (warn/error/blocking):")
    for r in spark.sql(f"""
        WITH latest AS (SELECT day, max_by(run_id, finished_at) AS run_id FROM {silver.table("runs")} GROUP BY day)
        SELECT a.day, a.severity, a.table_name, a.check_name, a.key, a.n, a.share FROM {silver.table("audit")} a
        JOIN latest USING (day, run_id) WHERE a.severity <> 'info' ORDER BY a.day DESC, a.severity LIMIT 30""").collect():
        share = f"{100 * r.share:.2f}%" if r.share is not None else ""
        print(f"  {r.day}  {r.severity:8s} {r.table_name}.{r.check_name} {r.key or ''}: {r.n:,} {share}")
    return 0


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    logging.getLogger("py4j").setLevel(logging.WARNING)
    silver = Silver.from_root(args.root)
    contract = load()
    spark = build_session(
        silver.lakehouse, driver_memory=args.driver_memory, app="gh-silver", local_dir=Path(args.spark_tmp).resolve()
    )
    try:
        create_tables(spark, silver, contract)
        if args.command == "build":
            silver_build.build(spark, silver, contract, args.start, args.end, args.force)
            return 0
        if args.command == "status":
            return cmd_status(spark, silver)
        if args.command == "maintain":
            maintenance.maintain(spark, silver, contract, utc_now(), dry_run=args.dry_run)
            return 0
    except silver_build.DayFailed as e:
        logging.error("silver day failed, nothing published for it: %s", e)
        return 1
    finally:
        spark.stop()
    return 2


if __name__ == "__main__":
    sys.exit(main())
