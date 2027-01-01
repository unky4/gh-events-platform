"""``gh-cloud-daily``: the ``lake-daily`` task (ADR-0031). One process, the existing steps in order:

1. ``gh-pipeline run``: bronze → silver for complete days, then maintenance (idempotent, resumes from its state).
2. Gold with dbt over the silver days that changed since gold's last commit, read from silver's Iceberg commit
   history (the ADR-0023 mechanism; it replaces Dagster's event log, ADR-0021, in the cloud). No change → dbt's own
   2-day lookback. Gold never built → a plain build. Gold's last commit older than the snapshot retention (the
   history is gone) → a full refresh.
3. DQ: per-hour reconciliation of those days plus every day not yet settled (ADR-0022).
4. Serving export, only if gold and DQ passed (block when our data is wrong): each serving table as Parquet under
   ``serving/<table>/run=<id>/``, then a one-object ``LATEST`` pointer, so a reader never sees half an export.
5. Retention (ADR-0033): bronze and silver days outside the cloud window are deleted.
6. Freshness: the newest raw hour older than 3 h fails the run loudly (the ingest has stopped).

Spark runs twice, around dbt: dbt starts its own Spark session, and two 6 GB drivers don't fit the task's 8 GB.
Every step is safe to re-run; the exit code is non-zero if anything failed, which fires the failure alert.
"""

from __future__ import annotations

import json
import logging
import os
import subprocess
import sys
import uuid
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

log = logging.getLogger("gh_events.cloud")

GOLD_NAMESPACE = os.environ.get("GH_DBT_SCHEMA", "gold")
# What the dashboard reads (Module 10 may change the list). Small tables: each run rewrites them whole.
SERVING_TABLES = (
    "mart_q1_ai_monthly",
    "mart_q2_issue_response_monthly",
    "mart_q3_repo_month",
    "fct_repo_daily_activity",
)
KEEP_SERVING_RUNS = 3
FRESHNESS_LIMIT = timedelta(hours=3)
DBT_DIR = Path(os.environ.get("GH_DBT_DIR", Path(__file__).resolve().parents[2] / "dbt"))


# --- pure decisions (unit-tested) -----------------------------------------------------------------------------


def plan_gold(gold_since: datetime | None, changed: set[date], now: datetime, history: timedelta) -> dict:
    """What dbt should do. ``history``: how far back silver's commit history reaches (snapshot retention)."""
    if gold_since is None:
        return {"mode": "build"}
    if now - gold_since > history - timedelta(hours=12):  # margin: expiry may have run since
        return {"mode": "full_refresh"}
    if changed:
        return {"mode": "range", "start": min(changed).isoformat(), "end": max(changed).isoformat()}
    return {"mode": "lookback"}


def dbt_args(plan: dict) -> list[str]:
    # Unit tests run in CI on the local target only: ephemeral inputs have no relation (ADR-0029).
    args = ["build", "--target", "cloud", "--exclude", "resource_type:unit_test"]
    if plan["mode"] == "range":
        args += ["--vars", json.dumps({"start_day": plan["start"], "end_day": plan["end"]})]
    elif plan["mode"] == "full_refresh":
        args.append("--full-refresh")
    return args


def stale_raw(newest_done_hour: datetime | None, now: datetime) -> str | None:
    """Hour H is published around H+1, so 'newest done hour older than 3 h' means the ingest has stopped."""
    if newest_done_hour is None:
        return "no raw hour has been ingested yet"
    age = now - (newest_done_hour + timedelta(hours=1))
    return f"newest raw hour {newest_done_hour:%Y-%m-%dT%H} is {age} old" if age > FRESHNESS_LIMIT else None


def old_serving_runs(keys: list[str], table: str, keep: int = KEEP_SERVING_RUNS) -> list[str]:
    """Keys of every export run of ``table`` except the newest ``keep`` (run ids sort by time)."""
    runs = sorted({k.split("/")[2] for k in keys if k.startswith(f"serving/{table}/run=")})
    old = set(runs[:-keep]) if len(runs) > keep else set()
    return [k for k in keys if k.startswith(f"serving/{table}/run=") and k.split("/")[2] in old]


# --- steps ----------------------------------------------------------------------------------------------------


def session(silver):
    from gh_events.bronze.spark import build_session

    return build_session(
        silver.lakehouse,
        master=os.environ.get("GH_SPARK_MASTER", "local[4]"),
        driver_memory=os.environ.get("GH_SPARK_DRIVER_MEMORY", "6g"),
        # Spark's default (200), as locally: 16 put a whole healthy day into a few tasks and ran
        # the 6 GB driver out of heap on the first cloud backfill.
        shuffle_partitions=int(os.environ["GH_SHUFFLE_PARTITIONS"])
        if os.environ.get("GH_SHUFFLE_PARTITIONS")
        else None,
        app="gh-cloud-daily",
        local_dir=Path(os.environ.get("GH_SPARK_TMP", "/tmp/spark")),
    )


def stop_spark(spark) -> None:
    """Stop Spark *and* its JVM. spark.stop() alone leaves the Java process (and its heap) alive, so dbt's own
    6 GB driver then shares the 8 GB task with it and the kernel kills one: the first full cloud run died so."""
    from pyspark import SparkContext

    spark.stop()
    gateway = SparkContext._gateway
    if gateway is None:
        return
    proc = getattr(gateway, "proc", None)
    gateway.shutdown()
    if proc is not None:
        proc.stdin.close()  # the gateway JVM exits on EOF from its parent
        proc.wait(timeout=120)
    SparkContext._gateway = None
    SparkContext._jvm = None


def gold_tables(spark) -> list[str]:
    try:
        return [r[1] for r in spark.sql(f"SHOW TABLES IN local.{GOLD_NAMESPACE}").collect() if not r[2]]
    except Exception:  # noqa: BLE001 - no namespace yet: gold never built
        return []


def gold_last_commit(spark) -> datetime | None:
    """The oldest of the gold tables' latest commits: a table that failed last time gets the changes it missed."""
    latest = []
    for t in gold_tables(spark):
        row = spark.sql(f"SELECT max(committed_at) AS c FROM local.{GOLD_NAMESPACE}.{t}.snapshots").first()
        if row and row["c"]:
            latest.append(row["c"].replace(tzinfo=UTC))
    return min(latest) if latest else None


def run_dbt(plan: dict) -> int:
    cmd = [
        str(Path(sys.executable).with_name("dbt")),
        *dbt_args(plan),
        "--project-dir",
        str(DBT_DIR),
        "--profiles-dir",
        str(DBT_DIR),
    ]
    log.info("gold: %s → %s", plan, " ".join(cmd[1:]))
    env = {**os.environ, "DO_NOT_TRACK": "1", "GH_SPARK_TMP": os.environ.get("GH_SPARK_TMP", "/tmp/spark")}
    return subprocess.run(cmd, env=env, check=False).returncode


def export_serving(spark, storage, root: str, run_id: str) -> list[str]:
    from gh_events.ingest.storage import join

    exported = []
    existing = set(gold_tables(spark))
    for t in SERVING_TABLES:
        if t not in existing:
            log.warning("serving: %s not built yet, skipped", t)
            continue
        spark.table(f"local.{GOLD_NAMESPACE}.{t}").coalesce(1).write.mode("overwrite").parquet(
            str(join(root, "serving", t, f"run={run_id}"))
        )
        storage.write_bytes(f"serving/{t}/LATEST", f"run={run_id}\n".encode())  # one PUT: the switch is atomic
        old = old_serving_runs(list(storage.list_keys(f"serving/{t}/")), t)
        if old:
            storage.delete_keys(old)
        exported.append(t)
    return exported


def apply_retention(spark, silver, contract, window, now: datetime) -> list[str]:
    from gh_events.dq.reconciliation import table_exists
    from gh_events.silver.schema import data_tables

    cutoff = window.retention_cutoff(now)
    keep_from, keep_to = window.healthy_start, window.healthy_end + timedelta(days=1)
    condition = (
        f"created_at < timestamp'{cutoff}' AND NOT (created_at >= timestamp'{keep_from}' "
        f"AND created_at < timestamp'{keep_to}')"
    )
    tables = [
        silver.bronze.events,
        *(silver.table(t) for t in data_tables(contract)),
        silver.table("events_quarantine"),
    ]
    touched = []
    for t in tables:
        if not table_exists(spark, t):
            continue
        # Whole day partitions match, so Iceberg drops files without rewriting any; snapshot expiry frees them later.
        if spark.table(t).where(condition).limit(1).count():
            spark.sql(f"DELETE FROM {t} WHERE {condition}")
            touched.append(t)
    return touched


def newest_done_hour(storage) -> datetime | None:
    from gh_events.ingest import planner
    from gh_events.ingest.models import Status

    done = [h for h, r in planner.load_records(storage).items() if r.status is Status.DONE]
    return max(done) if done else None


def daily(root: str, now: datetime) -> int:
    from gh_events import pipeline
    from gh_events.bronze import write
    from gh_events.bronze.maintenance import SNAPSHOT_RETENTION
    from gh_events.cloud_window import CloudWindow
    from gh_events.dq import reconciliation
    from gh_events.ingest.storage import open_storage
    from gh_events.silver.contract import load
    from gh_events.silver.schema import Silver

    window = CloudWindow.from_env()
    silver = Silver.from_root(root)
    storage = open_storage(root)
    problems: list[str] = []

    spark = session(silver)
    try:
        since = gold_last_commit(spark)
        if pipeline.run(spark, silver, write.MAX_FILES_PER_BATCH, maintain=True) != 0:
            problems.append("pipeline run failed")
        changed = reconciliation.changed_days_from_commits(spark, silver, since) if since else set()
        changed = {d for d in changed if window.allowed(d, now)}  # retention deletes are changes, not news
        unsettled = {d for d in reconciliation.unsettled_days(spark) if window.allowed(d, now)}
    finally:
        stop_spark(spark)

    plan = plan_gold(since, changed, now, SNAPSHOT_RETENTION)
    gold_ok = run_dbt(plan) == 0
    if not gold_ok:
        problems.append("dbt build failed")

    spark = session(silver)
    try:
        days = sorted(changed | unsettled)
        dq = reconciliation.run(spark, silver, reconciliation.manifest_records(root, days), days)
        problems += [f"DQ: {p}" for p in dq.problems[:20]]
        if gold_ok and not dq.problems:
            exported = export_serving(spark, storage, root, f"{now:%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:6]}")
            log.info("serving: exported %s", exported)
        else:
            log.error(
                "serving: not exported (gold ok=%s, DQ problems=%d): the dashboard keeps the last good export",
                gold_ok,
                len(dq.problems),
            )
        touched = apply_retention(spark, silver, load(), window, now)
        log.info(
            "retention: deleted days before %s (healthy months kept) from %s",
            window.retention_cutoff(now),
            touched or "nothing",
        )
    finally:
        stop_spark(spark)

    stale = stale_raw(newest_done_hour(storage), now)
    if stale:
        problems.append(f"freshness: {stale}")
    for p in problems:
        log.error("%s", p)
    log.info("lake-daily finished: %s", "OK" if not problems else f"{len(problems)} problem(s)")
    return 1 if problems else 0


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARNING)
    root = os.environ.get("GH_EVENTS_ROOT")
    if not root:
        log.error("GH_EVENTS_ROOT is not set")
        return 2
    return daily(root, datetime.now(UTC))


if __name__ == "__main__":
    sys.exit(main())
