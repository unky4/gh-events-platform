"""Re-enable the cloud schedules after the kill switch (ADR-0038): the deliberate human step.

    python scripts/resume_schedules.py            # show each schedule's state, change nothing
    python scripts/resume_schedules.py --enable   # ENABLE both (look at why the kill switch fired first)

Terraform ignores the schedules' state, so neither a CI deploy nor a laptop apply turns them back on. This mirrors
the kill switch (infra/platform/lambda/guard.py): UpdateSchedule replaces the whole schedule, so everything read
from GetSchedule is sent back with only State changed. Uses your own AWS login (`aws login`), not the CI role.
"""

from __future__ import annotations

import argparse
import sys

import boto3

SCHEDULES = ("gh-events-raw-hourly", "gh-events-lake-daily")
UPDATE_KEYS = (
    "ScheduleExpression",
    "ScheduleExpressionTimezone",
    "Target",
    "FlexibleTimeWindow",
    "Description",
    "GroupName",
    "StartDate",
    "EndDate",
    "KmsKeyArn",
    "ActionAfterCompletion",
)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--enable", action="store_true", help="enable the schedules (default: only show their state)")
    p.add_argument("--region", default="eu-west-2")
    args = p.parse_args(argv)
    scheduler = boto3.client("scheduler", region_name=args.region)
    for name in SCHEDULES:
        s = scheduler.get_schedule(Name=name)
        if not args.enable or s["State"] == "ENABLED":
            print(f"{name}: {s['State']}")
            continue
        scheduler.update_schedule(Name=name, State="ENABLED", **{k: s[k] for k in UPDATE_KEYS if s.get(k) is not None})
        print(f"{name}: DISABLED -> ENABLED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
