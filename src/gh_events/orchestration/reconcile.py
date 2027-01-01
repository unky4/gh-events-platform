"""Mirror our own state into Dagster without running anything (ADR-0018: our state is the truth).

``adopt`` (``full=True``, run once per environment) and the hourly ``reconcile`` are the same job:

- raw: every hour the manifest calls terminal (done, missing) but Dagster hasn't recorded is reported as a
  runless materialisation; an hour Dagster recorded that is no longer terminal (lost, failed, corrupt: someone
  ran ``gh-ingest`` by hand) is recorded as an observation with its status, so the sensor requests it again.
- silver: every day whose latest run-log entry (``silver.runs``) is a publish newer than Dagster's record.
- bronze: days silver published (bronze must have held them); with ``full``, also every day whose done hours
  are all in bronze with the manifest's SHA-256 (a scan of bronze's narrow columns: minutes, so adopt only).

Reported in that order (raw, bronze, silver), so downstream records are never older than upstream ones.
Nothing here reads or writes data in the lake; it only tells Dagster what is already there.
"""

from collections import defaultdict
from datetime import UTC, date, datetime

import dagster as dg

from gh_events.ingest import planner
from gh_events.ingest.models import ManifestRecord, Status
from gh_events.orchestration.assets import (
    BRONZE,
    RAW,
    SILVER,
    SILVER_KEYS,
    TERMINAL,
    _metadata,
    hour_key,
    hour_of,
    hours_of_day,
)
from gh_events.orchestration.resources import Lake, SparkSession


def _report(instance: dg.DagsterInstance, key: dg.AssetKey, partitions: dict[str, dict]) -> None:
    for partition, metadata in sorted(partitions.items()):
        instance.report_runless_asset_event(
            dg.AssetMaterialization(
                asset_key=key, partition=partition, metadata={**metadata, "reported_by": "reconcile"}
            )
        )


def _observe_not_terminal(instance: dg.DagsterInstance, records: dict[str, ManifestRecord]) -> None:
    """An hour Dagster has as materialised whose file is gone (lost) or bad. Dagster's SQLite storage can't wipe one
    partition, so the change is recorded as an observation; the raw sensor reads it and asks for the hour again."""
    for partition, r in sorted(records.items()):
        if _latest_observed_status(instance, partition) != str(r.status):
            instance.report_runless_asset_event(
                dg.AssetObservation(
                    asset_key=RAW, partition=partition, metadata={**_metadata(r), "reported_by": "reconcile"}
                )
            )


def _latest_observed_status(instance: dg.DagsterInstance, partition: str) -> str | None:
    """The status in the newest raw_hour event (materialisation or observation) for this partition."""
    flt = dg.AssetRecordsFilter(asset_key=RAW, asset_partitions=[partition])
    found = [r for f in (instance.fetch_materializations, instance.fetch_observations) for r in f(flt, limit=1).records]
    if not found:
        return None
    newest = max(found, key=lambda r: r.storage_id).event_log_entry
    entry = newest.asset_materialization or newest.asset_observation
    status = entry.metadata.get("status")
    return status.value if status is not None else None


def raw_changes(records: dict[datetime, ManifestRecord], recorded: set[str], valid: set[str]) -> tuple[dict, list]:
    """(hours to report, hours no longer terminal) between the manifest and Dagster's record of ``raw_hour``."""
    terminal = {hour_key(h): r for h, r in records.items() if r.status in TERMINAL}
    report = {k: _metadata(r) for k, r in terminal.items() if k in valid and k not in recorded}
    wipe = sorted(k for k in recorded if k not in terminal)
    return report, wipe


def complete_bronze_days(records: dict[datetime, ManifestRecord], in_bronze: dict[datetime, str]) -> set[date]:
    """Days whose 24 hours are terminal and whose done hours are all in bronze with the manifest's SHA-256."""
    by_day = defaultdict(list)
    for h, r in records.items():
        by_day[h.date()].append((h, r))
    days = set()
    for day, items in by_day.items():
        recs = {h: r for h, r in items}
        if all(h in recs and recs[h].status in TERMINAL for h in hours_of_day(day)) and all(
            in_bronze.get(h) == r.sha256 for h, r in recs.items() if r.status is Status.DONE
        ):
            days.add(day)
    return days


def _latest_by_partition(instance: dg.DagsterInstance, key: dg.AssetKey) -> dict[str, float]:
    latest: dict[str, float] = {}
    cursor = None
    while True:
        page = instance.fetch_materializations(key, limit=1000, cursor=cursor, ascending=True)
        for rec in page.records:
            latest[rec.asset_materialization.partition] = rec.timestamp
        if not page.has_more:
            return latest
        cursor = page.cursor


def reconcile(
    instance: dg.DagsterInstance,
    lake: Lake,
    spark=None,
    full: bool = False,
    valid_hours: set[str] | None = None,
    valid_days: set[str] | None = None,
    log=None,
) -> dict:
    """Mirror the lake's state into Dagster. ``spark``: a session (None skips bronze and silver)."""
    say = log.info if log else (lambda *_: None)
    records = planner.load_records(lake.storage())
    recorded = instance.get_materialized_partitions(RAW)
    report, wipe = raw_changes(
        records, recorded, valid_hours if valid_hours is not None else {hour_key(h) for h in records}
    )
    _report(instance, RAW, report)
    _observe_not_terminal(instance, {k: records[hour_of(k)] for k in wipe if hour_of(k) in records})
    say(f"raw: {len(report)} hour(s) reported, {len(wipe)} no longer terminal: {', '.join(wipe[:10])}")
    result = {"raw_reported": len(report), "raw_not_terminal": len(wipe), "bronze_reported": 0, "silver_reported": 0}
    if spark is None:
        return result

    silver = lake.silver()
    runs = (
        spark.sql(f"""
        SELECT day, outcome, finished_at FROM (
            SELECT day, outcome, finished_at, row_number() OVER (PARTITION BY day ORDER BY finished_at DESC) AS n
            FROM {silver.table("runs")}) WHERE n = 1 AND outcome = 'published'""").collect()
        if spark.catalog.tableExists(silver.table("runs"))
        else []
    )
    published = {r["day"].isoformat(): r["finished_at"].replace(tzinfo=UTC).timestamp() for r in runs}
    keep = (lambda d: d in valid_days) if valid_days is not None else (lambda d: True)

    bronze_days = {d for d in published if keep(d)}
    if full and spark.catalog.tableExists(lake.bronze().events):
        in_bronze = {
            r["h"].replace(tzinfo=UTC): r["sha"]
            for r in spark.sql(
                f"SELECT _source_hour AS h, first(_source_sha256) AS sha FROM {lake.bronze().events} GROUP BY 1"
            ).collect()
        }
        bronze_days |= {d.isoformat() for d in complete_bronze_days(records, in_bronze) if keep(d.isoformat())}
    have_bronze = instance.get_materialized_partitions(BRONZE)
    new_bronze = {d: {} for d in bronze_days if d not in have_bronze}
    _report(instance, BRONZE, new_bronze)

    dagster_silver = _latest_by_partition(instance, SILVER)
    new_silver = {
        d: {"outcome": "published (outside Dagster)"}
        for d, finished in published.items()
        if keep(d) and dagster_silver.get(d, 0) < finished
    }
    for key in SILVER_KEYS:  # every table of the day; events (SILVER) last, as in the real publish
        if key != SILVER:
            _report(instance, key, {d: {} for d in new_silver})
    _report(instance, SILVER, new_silver)
    say(f"bronze: {len(new_bronze)} day(s) reported; silver: {len(new_silver)} day(s) reported")
    return {**result, "bronze_reported": len(new_bronze), "silver_reported": len(new_silver)}


class ReconcileConfig(dg.Config):
    full: bool = False  # adopt: also scan bronze for complete days (minutes on the full lake)


def build_reconcile_job(hourly: dg.PartitionsDefinition, daily: dg.PartitionsDefinition) -> dg.JobDefinition:
    @dg.op(pool="spark", description="Report what the lake already holds to Dagster (no data is read or written).")
    def reconcile_lake(
        context: dg.OpExecutionContext, config: ReconcileConfig, lake: Lake, spark: SparkSession
    ) -> None:
        valid_hours = set(hourly.get_partition_keys())
        valid_days = set(daily.get_partition_keys())
        reconcile(
            context.instance,
            lake,
            spark.get(),
            full=config.full,
            valid_hours=valid_hours,
            valid_days=valid_days,
            log=context.log,
        )

    @dg.job(
        description="Adopt (full=true) or reconcile the lake's existing state into Dagster.",
        tags={"dagster/max_runtime": 2 * 3600},
    )
    def reconcile_job():
        reconcile_lake()

    return reconcile_job
