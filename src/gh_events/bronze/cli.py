"""Command line: ``gh-bronze build | status | maintain | rebuild-ledger``.

Examples:
    gh-bronze build                                   # every raw hour that bronze lacks or that changed
    gh-bronze build --start 2024-03-01T00 --end 2024-03-31T23
    gh-bronze status
    gh-bronze maintain --dry-run                      # compaction, snapshot expiry, orphan cleanup
    gh-bronze rebuild-ledger                          # recreate the ledger cache from the table

The storage root is the same as gh-ingest's: ``--root``, else ``$GH_EVENTS_ROOT``, else ``./data/lake``.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
import time

from gh_events.bronze import maintenance, reconcile
from gh_events.bronze.ledger import Ledger
from gh_events.bronze.table import events_table, open_catalog, quarantine_table
from gh_events.bronze.write import build_day
from gh_events.ingest import keys, planner
from gh_events.ingest.cli import DEFAULT_ROOT, parse_hour
from gh_events.ingest.run import utc_now
from gh_events.ingest.storage import LocalStorage


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="gh-bronze", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--root", default=os.environ.get("GH_EVENTS_ROOT", DEFAULT_ROOT), help="storage root directory")
    p.add_argument("-v", "--verbose", action="store_true")
    sub = p.add_subparsers(dest="command", required=True)
    b = sub.add_parser("build", help="build or rebuild every hour where raw and bronze differ")
    b.add_argument("--start", type=parse_hour)
    b.add_argument("--end", type=parse_hour)
    b.add_argument("--dry-run", action="store_true", help="only show the plan")
    sub.add_parser("status", help="what bronze holds, and what it lacks compared with raw")
    m = sub.add_parser("maintain", help="compact settled days, expire old snapshots, remove orphan files")
    m.add_argument("--dry-run", action="store_true")
    sub.add_parser("rebuild-ledger", help="recreate the ledger from the table (the table is the truth)")
    return p


def cmd_build(root, start, end, dry_run) -> int:
    storage = LocalStorage(root)
    catalog = open_catalog(root)
    events, quarantine = events_table(catalog), quarantine_table(catalog)
    ledger = Ledger(root)
    raw = planner.load_records(storage)
    plan = reconcile.plan(raw, ledger.all(), start, end)
    for hour, why in plan.flagged:
        logging.warning("flagged %s: %s", hour.isoformat(), why)
    days = plan.by_day()
    logging.info("plan: %d new hour(s), %d to rebuild, %d flagged, %d day commit(s)",
                 len(plan.build), len(plan.rebuild), len(plan.flagged), len(days))
    if dry_run:
        return 0
    failed = 0
    for i, (day, hours) in enumerate(days.items(), 1):
        t0 = time.monotonic()
        result = build_day(events, quarantine, raw, hours, lambda h: storage.path(keys.raw_key(h)), utc_now())
        ledger.record(result.written)
        failed += len(result.failed)
        rows = sum(r.row_count for r in result.written)
        logging.info("day %s: %d hour(s), %d rows, %d failed, %.0fs [%d/%d]",
                     day, len(result.written), rows, len(result.failed), time.monotonic() - t0, i, len(days))
    return 1 if failed else 0


def cmd_status(root) -> int:
    catalog = open_catalog(root)
    events = events_table(catalog)
    ledger = Ledger(root).all()
    plan = reconcile.plan(planner.load_records(LocalStorage(root)), ledger)
    print(f"bronze hours: {len(ledger)}   rows: {sum(r.row_count for r in ledger.values()):,}   "
          f"quarantined lines: {sum(r.quarantined_count for r in ledger.values()):,}   "
          f"rows with rescued fields: {sum(r.rescued_count for r in ledger.values()):,}")
    if events.current_snapshot() is not None:
        files = events.inspect.files().select(["file_size_in_bytes"]).column(0).to_pylist()
        size = sum(files)
        print(f"data files: {len(files)}   size: {size / 1e9:.1f} GB   "
              f"avg file: {size / max(len(files), 1) / 1e6:.0f} MB   snapshots: {len(events.snapshots())}")
    print(f"raw vs bronze: {len(plan.build)} to build, {len(plan.rebuild)} to rebuild, {len(plan.flagged)} flagged")
    for hour, why in plan.flagged[:20]:
        print(f"  flagged {hour:%Y-%m-%dT%H}: {why}")
    return 0


def cmd_maintain(root, dry_run) -> int:
    catalog = open_catalog(root)
    events, quarantine = events_table(catalog), quarantine_table(catalog)
    now = utc_now()
    raw = planner.load_records(LocalStorage(root))
    compacted = maintenance.compact(events, raw, now, dry_run=dry_run)
    logging.info("compacted %d day(s)", len(compacted))
    if not dry_run:
        for t in (events, quarantine):
            if t.current_snapshot() is not None:
                logging.info("%s: expired %d snapshot(s)", t.name(), maintenance.expire_snapshots(t, now))
    for t in (events, quarantine):
        maintenance.remove_orphans(t, now, dry_run=dry_run)
    return 0


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    logging.getLogger("pyiceberg").setLevel(logging.WARNING)
    if args.command == "build":
        return cmd_build(args.root, args.start, args.end, args.dry_run)
    if args.command == "status":
        return cmd_status(args.root)
    if args.command == "maintain":
        return cmd_maintain(args.root, args.dry_run)
    if args.command == "rebuild-ledger":
        catalog = open_catalog(args.root)
        n = Ledger(args.root).rebuild(events_table(catalog), quarantine_table(catalog), utc_now())
        print(f"ledger rebuilt from the table: {n} hour(s)")
        return 0
    return 2


if __name__ == "__main__":
    sys.exit(main())
