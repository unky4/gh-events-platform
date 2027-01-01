#!/usr/bin/env python3
"""Profile GH Archive hourly files: sizes, event types, payload shapes, ids and timestamps.

Module 0 exploration tool. Standard library only, and it streams: a file is never fully
loaded into memory, and remote files are read straight from the network, never saved to disk.

Usage:
    # File sizes from HTTP HEAD requests (nothing downloaded), as CSV
    python scripts/profile_gharchive.py sizes 2024-06-10-15 2024-06-10-16
    python scripts/profile_gharchive.py sizes --sample 2015-01 2026-12 --day 15 --hours 3 15

    # Full profile of one or more hours (remote hour ids or local .json.gz paths)
    python scripts/profile_gharchive.py profile 2015-01-01-15 data/explore/2026-12-19-15.json.gz
    python scripts/profile_gharchive.py profile 2024-06-10-15 --json > profile.json
"""

from __future__ import annotations

import argparse
import collections
import csv
import gzip
import json
import re
import sys
import urllib.error
import urllib.request
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import IO

BASE_URL = "https://data.gharchive.org"
USER_AGENT = "data-profiler/0.1"  # generic; the server rejects Python's default user agent
HOUR_ID = re.compile(r"^(\d{4})-(\d{2})-(\d{2})-(\d{1,2})$")  # hour is NOT zero-padded upstream


# --------------------------------------------------------------------------- hour ids


def parse_hour_id(hour_id: str) -> datetime:
    """'2024-06-10-15' -> 2024-06-10 15:00 UTC. Accepts zero-padded hours too."""
    m = HOUR_ID.match(hour_id)
    if not m:
        raise ValueError(f"not an hour id (YYYY-MM-DD-H): {hour_id!r}")
    y, mo, d, h = map(int, m.groups())
    return datetime(y, mo, d, h, tzinfo=UTC)


def hour_id(ts: datetime) -> str:
    """2024-06-10 05:00 UTC -> '2024-06-10-5' (GH Archive's own, non-padded format)."""
    return f"{ts:%Y-%m-%d}-{ts.hour}"


def hour_url(hid: str) -> str:
    return f"{BASE_URL}/{hour_id(parse_hour_id(hid))}.json.gz"


def sample_hours(start_month: str, end_month: str, day: int, hours: list[int]) -> list[str]:
    """One or more fixed hours on a fixed day of every month between two YYYY-MM months."""
    y, m = map(int, start_month.split("-"))
    end_y, end_m = map(int, end_month.split("-"))
    out = []
    while (y, m) <= (end_y, end_m):
        out += [f"{y}-{m:02d}-{day:02d}-{h}" for h in hours]
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return out


# --------------------------------------------------------------------------- sizes


def head_size(hid: str) -> tuple[str, int, int | None]:
    """HEAD one hour: (hour id, HTTP status, Content-Length or None). Nothing is downloaded."""
    req = urllib.request.Request(hour_url(hid), method="HEAD", headers={"User-Agent": USER_AGENT})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            length = r.headers.get("Content-Length")
            return hid, r.status, int(length) if length else None
    except urllib.error.HTTPError as e:  # 404 = hour not available upstream: report it, don't hide it
        return hid, e.code, None


def cmd_sizes(args: argparse.Namespace) -> None:
    hids = list(args.hours)
    if args.sample:
        hids += sample_hours(args.sample[0], args.sample[1], args.day, args.sample_hours)
    if not hids:
        sys.exit("give hour ids and/or --sample START END")
    writer = csv.writer(sys.stdout)
    writer.writerow(["hour", "status", "bytes"])
    with ThreadPoolExecutor(args.workers) as pool:  # a few polite parallel requests
        for row in pool.map(head_size, hids):
            writer.writerow(row)


# --------------------------------------------------------------------------- profile


@dataclass
class Profile:
    """Everything measured for one hourly file."""

    source: str
    file_hour: str | None
    lines: int = 0
    parse_errors: int = 0  # counted and reported, never silently skipped
    first_errors: list[str] = field(default_factory=list)
    types: collections.Counter = field(default_factory=collections.Counter)
    distinct_ids: int = 0
    payload_keysets: dict[str, collections.Counter] = field(
        default_factory=lambda: collections.defaultdict(collections.Counter)
    )
    envelope_keysets: collections.Counter = field(default_factory=collections.Counter)
    bot_events: int = 0
    offset_minutes: collections.Counter = field(default_factory=collections.Counter)

    def to_dict(self, top: int) -> dict:
        return {
            "source": self.source,
            "file_hour": self.file_hour,
            "lines": self.lines,
            "parse_errors": self.parse_errors,
            "first_errors": self.first_errors,
            "events": sum(self.types.values()),
            "distinct_ids": self.distinct_ids,
            "bot_events": self.bot_events,
            "types": dict(self.types.most_common()),
            "envelope_keysets": {",".join(k): n for k, n in self.envelope_keysets.most_common(top)},
            "payload_keysets": {
                t: {",".join(k): n for k, n in c.most_common(top)} for t, c in sorted(self.payload_keysets.items())
            },
            "created_at_minus_file_hour_minutes": dict(sorted(self.offset_minutes.items())),
        }


def open_lines(source: str) -> Iterator[str]:
    """Yield decoded lines from a local .json.gz path or a remote hour id, streaming."""
    path = Path(source)
    if path.exists():
        fh: IO[str] = gzip.open(path, "rt", encoding="utf-8")
        with fh:
            yield from fh
        return
    req = urllib.request.Request(hour_url(source), headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(req, timeout=60) as resp, gzip.open(resp, "rt", encoding="utf-8") as fh:
        yield from fh


def file_hour_of(source: str) -> datetime | None:
    """Infer the file's hour from an hour id or a filename like 2024-06-10-15.json.gz."""
    name = Path(source).name.removesuffix(".json.gz")
    try:
        return parse_hour_id(name)
    except ValueError:
        return None


def profile_source(source: str) -> Profile:
    file_hour = file_hour_of(source)
    p = Profile(source=source, file_hour=hour_id(file_hour) if file_hour else None)
    # Exact COUNT DISTINCT needs memory proportional to distinct ids: ~84 B/id, so ~22 MB for a
    # busy 2024 hour but ~16 GB for a month. Fine per hour; for larger scopes use an engine
    # (DuckDB COUNT(DISTINCT), spills to disk) or an approximation (HyperLogLog).
    ids: set[str] = set()
    for line in open_lines(source):
        p.lines += 1
        if not line.strip():
            continue
        try:
            e = json.loads(line)
        except json.JSONDecodeError as err:
            p.parse_errors += 1
            if len(p.first_errors) < 3:
                p.first_errors.append(f"line {p.lines}: {err}")
            continue
        etype = e.get("type", "<missing>")
        p.types[etype] += 1
        ids.add(str(e.get("id")))
        p.envelope_keysets[tuple(sorted(e))] += 1
        payload = e.get("payload")
        if isinstance(payload, dict):
            p.payload_keysets[etype][tuple(sorted(payload))] += 1
        if str((e.get("actor") or {}).get("login", "")).endswith("[bot]"):
            p.bot_events += 1
        if file_hour and e.get("created_at"):
            created = datetime.fromisoformat(e["created_at"].replace("Z", "+00:00"))
            # minutes since the start of the file's hour; 0..59 means "inside the hour"
            p.offset_minutes[int((created - file_hour) / timedelta(minutes=1))] += 1
    p.distinct_ids = len(ids)
    return p


def print_report(p: Profile, top: int) -> None:
    events = sum(p.types.values())
    print(f"\n=== {p.source}  (file hour: {p.file_hour or 'unknown'})")
    print(
        f"lines={p.lines:,}  events={events:,}  parse_errors={p.parse_errors}  "
        f"distinct_ids={p.distinct_ids:,}  bot_events={p.bot_events:,} "
        f"({100 * p.bot_events / max(events, 1):.0f}%)"
    )
    for err in p.first_errors:
        print(f"  parse error: {err}")
    print("event types:")
    for t, n in p.types.most_common():
        print(f"  {t:32s} {n:>9,}")
    print("envelope key sets:")
    for k, n in p.envelope_keysets.most_common(top):
        print(f"  {n:>9,}  {', '.join(k)}")
    print("payload key sets (top per type):")
    for t, c in sorted(p.payload_keysets.items()):
        for k, n in c.most_common(top):
            print(f"  {t:32s} {n:>9,}  {', '.join(k)}")
    if p.offset_minutes:
        inside = sum(n for m, n in p.offset_minutes.items() if 0 <= m < 60)
        print(
            f"created_at minus file hour: min={min(p.offset_minutes)} min, "
            f"max={max(p.offset_minutes)} min, inside the hour={100 * inside / events:.2f}%"
        )


def cmd_profile(args: argparse.Namespace) -> None:
    profiles = [profile_source(s) for s in args.sources]
    if args.json:
        json.dump([p.to_dict(args.top) for p in profiles], sys.stdout, indent=2)
        print()
    else:
        for p in profiles:
            print_report(p, args.top)


# --------------------------------------------------------------------------- cli


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)

    s = sub.add_parser("sizes", help="file sizes via HTTP HEAD (CSV to stdout)")
    s.add_argument("hours", nargs="*", help="hour ids, e.g. 2024-06-10-15")
    s.add_argument("--sample", nargs=2, metavar=("START", "END"), help="months YYYY-MM to sample")
    s.add_argument("--day", type=int, default=15, help="day of month for --sample (default 15)")
    s.add_argument(
        "--hours",
        dest="sample_hours",
        type=int,
        nargs="+",
        default=[3, 15],
        help="UTC hours for --sample (default 3 15)",
    )
    s.add_argument("--workers", type=int, default=8)
    s.set_defaults(func=cmd_sizes)

    p = sub.add_parser("profile", help="stream and profile hourly files")
    p.add_argument("sources", nargs="+", help="hour ids (streamed from GH Archive) or local .json.gz paths")
    p.add_argument("--top", type=int, default=3, help="key sets shown per type (default 3)")
    p.add_argument("--json", action="store_true", help="machine-readable output")
    p.set_defaults(func=cmd_profile)

    args = parser.parse_args(argv)
    args.func(args)


if __name__ == "__main__":
    main()
