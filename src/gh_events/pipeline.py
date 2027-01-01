"""Command line: ``gh-pipeline run``: raw → bronze → silver in one process, silver following bronze day by day.

    gh-pipeline run                       # bronze build; each silver day is built once its bronze input is complete
    gh-pipeline run --no-maintain         # skip the maintenance passes at the end

Steps: (1) build the silver days that are already complete and stale; (2) run the bronze build, and after every
bronze batch build the silver days that batch completed (``silver.follow``); (3) a final ``gh-silver build`` pass
for whatever is still stale (days whose input is never complete, e.g. the newest day, or a silver day that failed);
(4) bronze and silver maintenance. Every step is safe to re-run; a killed run is resumed by running it again.

A stand-in until the orchestrator (Module 5): the same steps, in order, without retries, schedules or alerts.
Same storage root as the other commands: ``--root``, else ``$GH_EVENTS_ROOT``, else ``./data/lake``.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
import time
from pathlib import Path

from gh_events.bronze import write
from gh_events.bronze.cli import DEFAULT_SPARK_TMP, cmd_maintain
from gh_events.bronze.schema import create_tables as create_bronze_tables
from gh_events.bronze.spark import build_session
from gh_events.ingest import planner
from gh_events.ingest.cli import DEFAULT_ROOT
from gh_events.ingest.run import utc_now
from gh_events.ingest.storage import open_storage
from gh_events.silver import build as silver_build
from gh_events.silver import maintenance as silver_maintenance
from gh_events.silver.contract import load
from gh_events.silver.follow import Follower
from gh_events.silver.schema import Silver
from gh_events.silver.schema import create_tables as create_silver_tables


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="gh-pipeline", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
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
    r = sub.add_parser("run", help="bronze build with silver following, final silver pass, maintenance")
    r.add_argument("--max-files-per-batch", type=int, default=write.MAX_FILES_PER_BATCH)
    r.add_argument("--no-maintain", action="store_true")
    return p


def run(spark, silver: Silver, max_files_per_batch: int, maintain: bool) -> int:
    t0 = time.monotonic()
    contract = load()
    raw = planner.load_records(open_storage(silver.bronze.raw_root))
    follower = Follower(spark, silver, contract, raw)
    # An empty lake (the first cloud run) has no tables yet, and the follower reads both layers first. Idempotent.
    create_bronze_tables(spark, silver.bronze)
    create_silver_tables(spark, silver, contract)
    follower.start()
    write.build(spark, silver.bronze, max_files_per_batch, on_batch=follower.on_batch)
    logging.info(
        "bronze done; silver built %d day(s) while following, %d failed; final silver pass",
        follower.built,
        follower.failed,
    )
    final = silver_build.build(spark, silver, contract)
    if maintain:
        cmd_maintain(spark, silver.bronze, dry_run=False)
        silver_maintenance.maintain(spark, silver, contract, utc_now())
    logging.info(
        "pipeline finished in %.1f h (%d day(s) in the final silver pass)", (time.monotonic() - t0) / 3600, len(final)
    )
    return 0


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    logging.getLogger("py4j").setLevel(logging.WARNING)
    silver = Silver.from_root(args.root)
    spark = build_session(
        silver.lakehouse, driver_memory=args.driver_memory, app="gh-pipeline", local_dir=Path(args.spark_tmp).resolve()
    )
    try:
        return run(spark, silver, args.max_files_per_batch, maintain=not args.no_maintain)
    except write.BatchFailed as e:
        logging.error("bronze batch failed, nothing committed for it (re-run to resume): %s", e)
        return 1
    except silver_build.DayFailed as e:
        logging.error("silver day failed in the final pass, nothing published for it: %s", e)
        return 1
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
