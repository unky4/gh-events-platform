"""Command line: ``gh-dq reconcile | report | volume`` (ADR-0022).

Examples:
    gh-dq volume --day 2025-10-14                      # volume verdicts from the manifest (no Spark)
    gh-dq reconcile --start 2018-08-01 --end 2018-08-07   # recount those days into dq.reconciliation_hourly
    gh-dq reconcile --full                             # every hour, plus the cross-day duplicate-id check
    gh-dq report                                       # status counts and the hours that aren't ok

Run outside Dagster, ``reconcile`` records the same table but requests no repairs: it prints the days to rebuild.
Same storage root as the other CLIs: ``--root``, else ``$GH_EVENTS_ROOT``, else ``./data/lake``.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from gh_events.bronze.cli import DEFAULT_SPARK_TMP
from gh_events.dq import reconciliation, volume
from gh_events.ingest.cli import DEFAULT_ROOT
from gh_events.ingest.ingest import read_record
from gh_events.ingest.storage import is_s3, join, open_storage


def hours_of_day(day: date) -> list[datetime]:
    start = datetime(day.year, day.month, day.day, tzinfo=UTC)
    return [start + i * timedelta(hours=1) for i in range(24)]


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="gh-dq", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--root", default=os.environ.get("GH_EVENTS_ROOT", DEFAULT_ROOT), help="storage root directory")
    p.add_argument("--driver-memory", default="16g")
    p.add_argument("--spark-tmp", default=os.environ.get("GH_BRONZE_SPARK_TMP", DEFAULT_SPARK_TMP))
    p.add_argument("-v", "--verbose", action="store_true")
    sub = p.add_subparsers(dest="command", required=True)
    r = sub.add_parser("reconcile", help="recount raw → bronze → silver per hour into dq.reconciliation_hourly")
    r.add_argument("--start", type=date.fromisoformat)
    r.add_argument("--end", type=date.fromisoformat)
    r.add_argument("--full", action="store_true", help="every hour, and the cross-day duplicate-id check")
    sub.add_parser("report", help="status counts and the hours that aren't ok")
    v = sub.add_parser("volume", help="volume verdicts for one day (manifest only, no Spark)")
    v.add_argument("--day", type=date.fromisoformat, required=True)
    return p


def cmd_volume(root: str, day: date) -> int:
    storage = open_storage(root)
    count_of = volume.manifest_counts(lambda h: read_record(storage, h))
    totals: dict = {}

    def total_of(d):
        if d not in totals:
            totals[d] = volume.day_total(d, count_of, hours_of_day)
        return totals[d]

    for h in hours_of_day(day):
        v = volume.hourly(h, count_of)
        print(f"  {h:%Y-%m-%dT%H}  {v.status:7s} {v.message}")
    for v in (volume.daily(day, total_of), volume.long_term(day, total_of)):
        print(f"  {v.check:17s} {v.status:7s} {v.message}")
    change = volume.long_term_change(
        volume.long_term(day, total_of), volume.long_term(day - timedelta(days=1), total_of)
    )
    if change:
        print(f"  long-term state {change} on {day} (this is when an alert fires)")
    return 0


def _days(start: date | None, end: date | None) -> list[date] | None:
    if start is None and end is None:
        return None
    start, end = start or end, end or start
    return [start + timedelta(days=i) for i in range((end - start).days + 1)]


def cmd_reconcile(spark, root: str, days: list[date] | None, full: bool) -> int:
    from gh_events.silver.schema import Silver

    silver = Silver.from_root(root)
    r = reconciliation.run(spark, silver, reconciliation.manifest_records(root, days), days)
    print(f"checked {r.checked:,} hour(s): " + ", ".join(f"{k} {v:,}" for k, v in sorted(r.statuses.items())))
    for p in r.problems[:30]:
        print(f"  {p}")
    if r.repair_days:
        print(
            f"rebuild once (outside Dagster): gh-bronze rebuild + gh-silver build --force for {', '.join(r.repair_days)}"
        )
    gold = f"local.{os.environ.get('GH_DBT_SCHEMA', 'gold')}.int_event_type_daily"
    stale = reconciliation.gold_stale_days(spark, silver, gold, days)
    if not reconciliation.table_exists(spark, gold):
        print(f"gold: no {gold} yet, nothing to compare")
    elif stale:
        print(f"gold built from an older silver day: {len(stale)} day(s), {stale[0]} … {stale[-1]}")
    else:
        print("gold: every day built from silver's current input")
    if full:
        n, sample = reconciliation.cross_day_duplicates(spark, silver)
        print(
            f"event ids on more than one silver day: {n:,}"
            + (f" (e.g. {', '.join(map(str, sample[:5]))})" if n else "")
        )
    return 1 if r.problems else 0


def cmd_report(spark) -> int:
    if not reconciliation.table_exists(spark, reconciliation.TABLE):
        print("no reconciliation yet: run gh-dq reconcile")
        return 1
    t = reconciliation.TABLE
    for row in spark.sql(
        f"SELECT status, count(*) AS n, min(hour) AS first, max(hour) AS last FROM {t} GROUP BY status ORDER BY n DESC"
    ).collect():
        print(f"  {row.status:24s} {row.n:>8,}   {row.first:%Y-%m-%dT%H} … {row.last:%Y-%m-%dT%H}")
    print("hours not settled (newest 30):")
    for row in spark.sql(
        f"SELECT hour, status, detail FROM {t} WHERE status NOT IN ('ok', 'missing_at_source') "
        "ORDER BY hour DESC LIMIT 30"
    ).collect():
        print(f"  {row.hour:%Y-%m-%dT%H}  {row.status:24s} {row.detail or ''}")
    return 0


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if not is_s3(args.root):
        args.root = str(Path(args.root).resolve())  # Iceberg locations must be absolute
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    logging.getLogger("py4j").setLevel(logging.WARNING)
    if args.command == "volume":
        return cmd_volume(args.root, args.day)
    from gh_events.bronze.spark import build_session

    spark = build_session(
        join(args.root, "lakehouse"),
        driver_memory=args.driver_memory,
        app="gh-dq",
        local_dir=Path(args.spark_tmp).resolve(),
    )
    try:
        if args.command == "reconcile":
            return cmd_reconcile(spark, args.root, None if args.full else _days(args.start, args.end), args.full)
        return cmd_report(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
