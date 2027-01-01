"""Sensors (ADR-0019, ADR-0020): what starts raw ingestion, and what tells a human that something is wrong.

``raw_hours``      every 10 min: request the past hours that aren't terminal yet, oldest first, at most 48 per tick.
                   State-driven, not clock-driven: live runs, catch-up after the PC was off and re-checks of
                   missing hours are the same mechanism, and missed ticks are never "replayed".
``run_failures``   a run failed after its final retry → alert (log + email).
``freshness``      the newest raw hour / silver day / gold is older than its limit → alert once per incident.

Reading the whole raw manifest takes ~100 s on the HDD (105k files), too slow for a sensor. So Dagster's record of
materialised ``raw_hour`` partitions serves as an index of terminal hours, and the sensor reads only the manifest
records of candidate hours. Hours that became terminal outside Dagster are picked up by the reconcile job.
"""

import json
import os
from datetime import UTC, datetime, timedelta

import dagster as dg

from gh_events.ingest import policy
from gh_events.ingest.ingest import read_record
from gh_events.ingest.planner import latest_expected_hour
from gh_events.ingest.run import utc_now
from gh_events.ingest.storage import Storage
from gh_events.orchestration import alerts
from gh_events.orchestration.assets import RAW, SILVER, hour_key, hour_of
from gh_events.orchestration.resources import Lake
from gh_events.orchestration.settings import Settings

MAX_REQUESTS_PER_TICK = 48
MAX_RECORD_READS_PER_TICK = 2000  # bounds a tick at a few seconds even if many hours were never adopted
IN_FLIGHT = [
    dg.DagsterRunStatus.QUEUED,
    dg.DagsterRunStatus.NOT_STARTED,
    dg.DagsterRunStatus.STARTING,
    dg.DagsterRunStatus.STARTED,
]
WEBSERVER = os.environ.get("GH_DAGSTER_URL", "http://localhost:3000")


def _page_all(fetch, after: int | None) -> list:
    records = []
    while True:
        page = fetch(dg.AssetRecordsFilter(asset_key=RAW, after_storage_id=after), limit=1000, ascending=True)
        records += page.records
        if not page.has_more:
            return records
        after = page.records[-1].storage_id


def fold_recheck(instance: dg.DagsterInstance, after: int | None, recheck: set[str]) -> int | None:
    """Fold new raw_hour events, in order, into the set of hours to look at again although Dagster has them:
    materialised as missing at source (weekly re-check, ADR-0003), or observed as no longer terminal by the
    reconcile job (a lost file). A later materialisation as done takes the hour out again."""
    events = _page_all(instance.fetch_materializations, after) + _page_all(instance.fetch_observations, after)
    for rec in sorted(events, key=lambda r: r.storage_id):
        entry = rec.event_log_entry.asset_materialization or rec.event_log_entry.asset_observation
        status = entry.metadata.get("status")
        if status is not None and status.value != "done":
            recheck.add(entry.partition)
        else:
            recheck.discard(entry.partition)
        after = max(after or 0, rec.storage_id)
    return after


def plan_raw(
    instance: dg.DagsterInstance,
    storage: Storage,
    partition_keys: list[str],
    now: datetime,
    recheck: set[str],
    in_flight: set[str],
    limit: int = MAX_REQUESTS_PER_TICK,
) -> tuple[list[str], int]:
    """Partition keys to request: never-materialised hours first, then the re-check set; oldest first; only hours
    ``policy.is_due`` says to try (a missing hour weekly, a lost one now, a corrupt one never). Returns
    (keys, manifest records read)."""
    latest = hour_key(latest_expected_hour(now))
    done = instance.get_materialized_partitions(RAW)
    candidates = [k for k in partition_keys if k <= latest and k not in done]
    candidates += sorted(recheck)
    chosen, reads = [], 0
    for key in candidates:
        if len(chosen) >= limit or reads >= MAX_RECORD_READS_PER_TICK:
            break
        if key in in_flight or key in chosen:
            continue
        reads += 1
        if policy.is_due(read_record(storage, hour_of(key)), now):
            chosen.append(key)
    return chosen, reads


def build_sensors(settings: Settings, hourly: dg.PartitionsDefinition, raw_job, lake: Lake) -> list:
    @dg.sensor(
        job=raw_job,
        minimum_interval_seconds=600,
        default_status=dg.DefaultSensorStatus.RUNNING,
        description="Requests every past hour that isn't terminal yet (oldest first, 48 per tick).",
    )
    def raw_hours(context: dg.SensorEvaluationContext):
        state = json.loads(context.cursor) if context.cursor else {"after": None, "recheck": []}
        recheck = set(state["recheck"])
        after = fold_recheck(context.instance, state["after"], recheck)
        in_flight = {
            r.tags.get("dagster/partition")
            for r in context.instance.get_runs(filters=dg.RunsFilter(job_name=raw_job.name, statuses=IN_FLIGHT))
        }
        keys = hourly.get_partition_keys(current_time=utc_now())
        chosen, reads = plan_raw(context.instance, lake.storage(), keys, utc_now(), recheck, in_flight)
        context.update_cursor(json.dumps({"after": after, "recheck": sorted(recheck)}))
        if not chosen:
            return dg.SkipReason(f"no hour due ({reads} manifest record(s) read, {len(in_flight)} in flight)")
        return [dg.RunRequest(partition_key=k) for k in chosen]

    @dg.run_failure_sensor(
        default_status=dg.DefaultSensorStatus.RUNNING,
        description="Alert (log + email) when a run fails after its final retry.",
    )
    def run_failures(context: dg.RunFailureSensorContext):
        run = context.dagster_run
        partition = run.tags.get("dagster/partition", "-")
        errors = [
            e.event_specific_data.error.message.strip()
            for e in context.get_step_failure_events()
            if e.event_specific_data and e.event_specific_data.error
        ]
        body = "\n".join(
            [
                f"job: {run.job_name}   partition: {partition}",
                f"run: {WEBSERVER}/runs/{run.run_id}",
                "",
                *(errors or [context.failure_event.message or "no error message"]),
                "",
                "Retries are exhausted (or the error is permanent). After fixing the cause, re-run the partition from "
                "the UI; downstream days build by themselves once it is materialised.",
            ]
        )
        alerts.alert(settings.root, f"run failed: {run.job_name} {partition}", body)

    limits = {
        RAW: timedelta(hours=3),
        SILVER: timedelta(hours=36),
        dg.AssetKey("mart_q1_ai_monthly"): timedelta(hours=48),
    }

    @dg.sensor(
        minimum_interval_seconds=900,
        default_status=dg.DefaultSensorStatus.RUNNING,
        description="Alert once when an asset's newest materialisation is older than its limit.",
    )
    def freshness(context: dg.SensorEvaluationContext):
        if settings.end is not None:
            return dg.SkipReason("fixed history (GH_ORCH_END set): freshness doesn't apply")
        alerted = set(json.loads(context.cursor)) if context.cursor else set()
        now = datetime.now(UTC)
        stale_now = []
        for key, limit in limits.items():
            event = context.instance.get_latest_materialization_event(key)
            age = now - datetime.fromtimestamp(event.timestamp, UTC) if event else None
            name = key.to_user_string()
            if age is not None and age <= limit:
                alerted.discard(name)
                continue
            stale_now.append(name)
            if name in alerted:
                continue
            alerted.add(name)
            seen = f"{age.total_seconds() / 3600:.1f} h ago" if age else "never"
            alerts.alert(
                settings.root,
                f"stale: {name}",
                f"{name} was last materialised {seen} (limit {limit.total_seconds() / 3600:.0f} h).\n"
                "If the PC was off or the Dagster daemon wasn't running, this clears by itself once "
                "catch-up finishes. Otherwise look for a blocked day (a failed or corrupt hour).",
            )
        context.update_cursor(json.dumps(sorted(alerted)))
        return dg.SkipReason(f"stale: {', '.join(stale_now)}" if stale_now else "all fresh")

    return [raw_hours, run_failures, freshness]
