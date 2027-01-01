"""Command line: ``gh-ingest backfill | live | status | scrub``.

Examples:
    gh-ingest backfill --start 2024-03-14T00 --end 2024-03-14T23
    gh-ingest live --since 2026-12-01T00
    gh-ingest status
    gh-ingest scrub --start 2024-03-01T00 --end 2024-03-31T23
    gh-ingest quarantine --hour 2024-03-14T03

The storage root comes from ``--root``, else ``$GH_EVENTS_ROOT``, else ``./data/lake``.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from collections import Counter
from datetime import UTC, datetime

from gh_events.cloud_window import CloudWindow, OutsideCloudWindow
from gh_events.ingest import keys, planner
from gh_events.ingest.ingest import read_record, write_record
from gh_events.ingest.models import Status
from gh_events.ingest.run import CircuitOpenError, run_hours, utc_now
from gh_events.ingest.storage import Storage, is_s3, open_storage
from gh_events.ingest.validate import ValidationError, validate_stream

DEFAULT_ROOT = "data/lake"
DEFAULT_SINCE = "2015-01-01T00"  # ADR-0001: ingestion window starts 2015


def parse_hour(text: str) -> datetime:
    """``2024-03-14T05`` (or any ISO form) as a UTC hour. Naive input is taken as UTC."""
    t = datetime.fromisoformat(text if len(text) > 13 else text + ":00")
    if t.tzinfo is None:
        t = t.replace(tzinfo=UTC)
    return keys.to_hour(t)


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="gh-ingest", description="Ingest GH Archive hourly files into the raw zone.")
    p.add_argument("--root", default=os.environ.get("GH_EVENTS_ROOT", DEFAULT_ROOT), help="storage root directory")
    p.add_argument("-v", "--verbose", action="store_true")
    sub = p.add_subparsers(dest="command", required=True)

    b = sub.add_parser("backfill", help="ingest every due hour in a range (inclusive)")
    b.add_argument("--start", type=parse_hour, required=True)
    b.add_argument("--end", type=parse_hour, required=True)
    b.add_argument("--workers", type=int, default=2)

    lv = sub.add_parser("live", help="ingest every due hour up to the latest published one")
    lv.add_argument("--since", type=parse_hour, default=parse_hour(os.environ.get("GH_EVENTS_SINCE", DEFAULT_SINCE)))
    lv.add_argument("--workers", type=int, default=2)

    sub.add_parser("status", help="count hours per status; list missing/failed/corrupt/lost")

    s = sub.add_parser("scrub", help="re-hash done files in a range and compare with the manifest (integrity check)")
    s.add_argument("--start", type=parse_hour, required=True)
    s.add_argument("--end", type=parse_hour, required=True)

    q = sub.add_parser(
        "quarantine",
        help="move a corrupt hour's raw file to quarantine/ and mark it lost, so the next run restores it",
    )
    q.add_argument("--hour", type=parse_hour, required=True)
    return p


def cmd_quarantine(storage: Storage, hour: datetime) -> int:
    """The only sanctioned way a file leaves raw/: moved (never deleted) and recorded."""
    record = read_record(storage, hour)
    if record is None or record.status is not Status.CORRUPT:
        status = record.status if record else "no record"
        print(f"{hour:%Y-%m-%dT%H} is {status}, not corrupt: refusing to touch raw. Run scrub first.")
        return 1
    now = utc_now()
    dest = keys.quarantine_key(hour, now)
    storage.move_once(keys.raw_key(hour), dest)
    write_record(
        storage,
        record.evolve(
            status=Status.LOST, last_error=f"quarantined to {dest}: {record.last_error}", last_checked_at=now
        ),
    )
    verify = (
        "its sha256 will be compared with " + record.sha256[:12]
        if record.sha256
        else "no earlier sha256 to verify against"
    )
    print(f"moved to {dest}; marked lost. The next run re-downloads it ({verify}).")
    return 0


def cmd_status(storage: Storage) -> int:
    records = planner.load_records(storage)
    counts = Counter(str(r.status) for r in records.values())
    for status in Status:
        print(f"{status:>18}: {counts.get(str(status), 0)}")
    for r in sorted(records.values(), key=lambda r: r.hour):
        if r.status not in (Status.DONE, Status.NOT_YET_AVAILABLE):
            print(f"  {r.hour:%Y-%m-%dT%H}  {r.status:<8} attempts={r.attempts}  {r.last_error or ''}")
    return 0


def cmd_scrub(storage: Storage, start: datetime, end: datetime) -> int:
    records = planner.load_records(storage)
    bad = 0
    now = utc_now()
    for hour in planner.hours_between(start, end):
        r = records.get(hour)
        if r is None or r.status is not Status.DONE:
            continue
        key = keys.raw_key(hour)
        try:
            with storage.open_read(key) as f:
                facts = validate_stream(f)
            error = None if facts.sha256 == r.sha256 else f"sha256 {facts.sha256} != recorded {r.sha256}"
        except FileNotFoundError:
            error = "raw file missing"
        except ValidationError as e:
            error = str(e)
        if error:
            bad += 1
            status = Status.LOST if error == "raw file missing" else Status.CORRUPT
            print(f"{hour:%Y-%m-%dT%H}: {status}: {error}")
            write_record(storage, r.evolve(status=status, last_error=error, last_checked_at=now))
    print(f"scrub finished: {bad} problem(s)")
    return 1 if bad else 0


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    storage = open_storage(args.root)

    if args.command == "status":
        return cmd_status(storage)
    if args.command == "scrub":
        return cmd_scrub(storage, args.start, args.end)
    if args.command == "quarantine":
        return cmd_quarantine(storage, args.hour)

    now = utc_now()
    if is_s3(args.root):  # the cloud holds only the healthy months + the live window (ADR-0035)
        window = CloudWindow.from_env()
        if args.command == "backfill":
            try:
                window.check_backfill(args.start, args.end, now)
            except OutsideCloudWindow as e:
                logging.error("%s", e)
                return 2
        else:
            args.since = window.clamp_since(args.since, now)
    if args.command == "backfill":
        hours = planner.plan_backfill(storage, args.start, args.end, now)
    else:
        hours = planner.plan_live(storage, args.since, now)
    logging.info("%d hour(s) due", len(hours))
    try:
        summary = run_hours(hours, storage, workers=args.workers)
    except CircuitOpenError as e:
        logging.error("circuit breaker open, run stopped: %s", e)
        return 2
    except KeyboardInterrupt:
        logging.warning("interrupted; safe to re-run")
        return 130
    logging.info("summary: %s", dict(summary))
    return 1 if summary.get(str(Status.FAILED)) else 0


if __name__ == "__main__":
    sys.exit(main())
