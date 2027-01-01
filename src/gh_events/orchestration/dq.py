"""The per-hour reconciliation in Dagster (ADR-0022): asset, schedules and the repair sensor.

``dq_reconciliation``  recounts raw → bronze → silver and replaces those days' rows in ``dq.reconciliation_hourly``.
                       Nightly: the days that changed since its last run (raw/bronze/silver materialisations in
                       Dagster's event log, and any Iceberg commit to bronze/silver, even one made by hand) plus
                       every day not yet settled. Weekly, and on its first run: everything.
``dq_repairs``         reads the latest reconciliation's ``repair_days`` and asks for one rebuild of each day
                       (bronze, then silver with ``force``, since a deleted silver row leaves the input hash unchanged).
                       Gold follows by itself (ADR-0021). A mismatch that survives it is emailed, not retried.
"""

import json
import os
from datetime import UTC, date, datetime

import dagster as dg

from gh_events.bronze.schema import CATALOG
from gh_events.dq import reconciliation
from gh_events.orchestration import alerts
from gh_events.orchestration.assets import BRONZE, RAW, SILVER, hour_of
from gh_events.orchestration.resources import Lake, SparkSession
from gh_events.orchestration.settings import Settings

DQ = dg.AssetKey(["dq", "reconciliation_hourly"])
DQ_ATTEMPT_SECONDS = 2 * 3600


class DqConfig(dg.Config):
    full: bool = False  # recount every hour (weekly sweep); otherwise only changed and unsettled days
    days: list[str] = []  # explicit days (YYYY-MM-DD), e.g. after a manual fix; wins over full


def changed_days(instance: dg.DagsterInstance, since: float) -> set[date]:
    """Days with a raw/bronze/silver materialisation after ``since`` (a POSIX timestamp)."""
    days: set[date] = set()
    for key in (RAW, BRONZE, SILVER):
        cursor = None
        while True:
            page = instance.fetch_materializations(
                dg.AssetRecordsFilter(asset_key=key, after_timestamp=float(since)), limit=1000, cursor=cursor
            )
            for rec in page.records:
                p = rec.asset_materialization.partition
                if p:
                    days.add(hour_of(p).date() if key == RAW else date.fromisoformat(p))
            if not page.has_more:
                break
            cursor = page.cursor
    return days


def build_dq(settings: Settings, daily: dg.PartitionsDefinition, lakehouse_days: dg.JobDefinition):
    gold_table = f"{CATALOG}.{os.environ.get('GH_DBT_SCHEMA', 'gold')}.int_event_type_daily"

    @dg.asset(
        key=DQ,
        deps=[SILVER],
        pool="spark",
        group_name="dq",
        kinds={"spark", "iceberg"},
        description="One row per raw hour: raw lines → bronze rows + quarantine → silver rows + quarantine + "
        "dropped duplicates, with a status (ADR-0022).",
    )
    def dq_reconciliation(context: dg.AssetExecutionContext, config: DqConfig, lake: Lake, spark: SparkSession):
        session = spark.get()
        last = context.instance.get_latest_materialization_event(DQ)
        if config.days:
            days = sorted(date.fromisoformat(d) for d in config.days)
        elif config.full or last is None or not reconciliation.table_exists(session, reconciliation.TABLE):
            days = None
        else:
            since = datetime.fromtimestamp(last.timestamp, UTC)
            days = sorted(
                changed_days(context.instance, last.timestamp)  # raw hours landed, days built by Dagster
                | reconciliation.changed_days_from_commits(session, lake.silver(), since)  # any commit at all
                | set(reconciliation.unsettled_days(session))
            )
        valid = set(daily.get_partition_keys())
        if days is not None:
            days = [d for d in days if d.isoformat() in valid]
        context.log.info("reconciliation over " + ("every hour" if days is None else f"{len(days)} day(s)"))
        records = reconciliation.manifest_records(settings.root, days)
        silver = lake.silver()
        r = reconciliation.run(session, silver, records, days)
        extra = {}
        gold_stale = reconciliation.gold_stale_days(session, silver, gold_table, days)
        extra["gold_stale_days"] = len(gold_stale)
        if gold_stale:
            alerts.warn(
                settings.root,
                f"gold: {len(gold_stale)} day(s) built from an older silver day",
                f"first {gold_stale[0]}, last {gold_stale[-1]}. ADR-0021 should have rebuilt them; run "
                f"orchestrate.sh <env> gold {gold_stale[0]} {gold_stale[-1]}",
            )
        if days is None:  # weekly full sweep only: a whole-table shuffle
            n_dup, sample = reconciliation.cross_day_duplicates(session, silver)
            extra["cross_day_duplicate_ids"] = n_dup
            if n_dup:
                alerts.warn(
                    settings.root,
                    f"silver: {n_dup} event id(s) on more than one day",
                    "Copies with different created_at survive per-day dedup (ADR-0013). Sample: "
                    + ", ".join(map(str, sample)),
                )
        repair = [d for d in r.repair_days if d in valid]
        if r.problems:
            alerts.warn(
                settings.root,
                f"reconciliation: {len(r.problems)} hour(s) don't add up; rebuilding {len(repair)} day(s) once",
                "\n".join(r.problems[:50]),
            )
        if r.newly_untrusted:
            alerts.alert(
                settings.root,
                f"reconciliation: {len(r.newly_untrusted)} hour(s) still wrong after a rebuild",
                "These hours don't add up even after rebuilding their day from raw, so the cause is in our "
                "code or storage, not chance. Nothing retries them.\n\n"
                + "\n".join(p for p in r.problems if "untrusted" in p)[:5000]
                + "\n\nInspect: SELECT * FROM local.dq.reconciliation_hourly WHERE status <> 'ok'",
            )
        return dg.MaterializeResult(
            metadata={
                "scope": "full" if days is None else f"{len(days)} day(s)",
                "hours_checked": r.checked,
                **{f"hours_{k}": v for k, v in sorted(r.statuses.items())},
                "repair_days": json.dumps(repair),
                "untrusted_new": json.dumps(r.newly_untrusted),
                **extra,
            }
        )

    dq_job = dg.define_asset_job(
        "dq_job",
        selection=[dq_reconciliation],
        tags={"dagster/max_runtime": str(DQ_ATTEMPT_SECONDS)},
        description="Reconciliation: orchestrate.sh <env> dq [full]",
    )
    nightly = dg.ScheduleDefinition(
        job=dq_job,
        cron_schedule="15 3 * * *",
        execution_timezone="UTC",
        default_status=dg.DefaultScheduleStatus.RUNNING,
        name="dq_nightly",
        description="Changed and unsettled days (ADR-0022).",
    )
    weekly = dg.ScheduleDefinition(
        job=dq_job,
        cron_schedule="15 4 * * 0",
        execution_timezone="UTC",
        default_status=dg.DefaultScheduleStatus.RUNNING,
        name="dq_weekly_full",
        run_config={"ops": {"dq__reconciliation_hourly": {"config": {"full": True}}}},
        description="Full sweep of every hour (ADR-0022).",
    )

    @dg.asset_sensor(
        asset_key=DQ,
        job=lakehouse_days,
        default_status=dg.DefaultSensorStatus.RUNNING,
        description="One rebuild per day the reconciliation found wrong (ADR-0022).",
    )
    def dq_repairs(context: dg.SensorEvaluationContext, asset_event: dg.EventLogEntry):
        meta = asset_event.asset_materialization.metadata
        days = json.loads(meta["repair_days"].value) if "repair_days" in meta else []
        for d in days:
            yield dg.RunRequest(
                run_key=f"repair-{d}-{asset_event.timestamp}",
                partition_key=d,
                run_config={"ops": {"silver_day": {"config": {"force": True}}}},
                tags={"gh/repair": "reconciliation"},
            )
        if not days:
            yield dg.SkipReason("nothing to repair")

    return dq_reconciliation, dq_job, [nightly, weekly], dq_repairs
