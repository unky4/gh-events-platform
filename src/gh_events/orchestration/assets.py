"""The asset graph (ADR-0019): hourly ``raw_hour`` → daily ``bronze_day`` → daily ``silver_day`` → gold (dbt).

Every asset reads its slice from ``context.partition_key`` only. ``now`` appears once, in ``raw_hour``, and only for
ADR-0003's grace rule (is a 404 "not yet" or "missing"?), which is about wall-clock time by definition.

Error classes (ADR-0020): ``Transient`` errors and anything unexpected are retried by ``RETRY``; ``permanent()``
failures are not retried and alert straight away; "not published yet" is not an error at all (nothing materialises).
"""

from datetime import UTC, date, datetime, timedelta

import dagster as dg

from gh_events.bronze import write
from gh_events.dq import volume
from gh_events.ingest import keys, policy
from gh_events.ingest.http import head_status
from gh_events.ingest.ingest import ingest_hour, read_record
from gh_events.ingest.models import ManifestRecord, Status
from gh_events.ingest.run import utc_now
from gh_events.orchestration import alerts
from gh_events.orchestration.resources import Lake, SparkSession, attempt_timeout
from gh_events.orchestration.settings import Settings
from gh_events.silver import build as silver_build
from gh_events.silver.contract import load as load_contract
from gh_events.silver.schema import create_tables as create_silver_tables
from gh_events.silver.schema import data_tables

HOUR = timedelta(hours=1)
TERMINAL = (Status.DONE, Status.MISSING)

# ADR-0020: 3 retries, exponential backoff 5 → 10 → 20 min (Dagster doubles the delay per attempt).
RETRY = dg.RetryPolicy(max_retries=3, delay=300, backoff=dg.Backoff.EXPONENTIAL)
# Per-attempt budgets (~3–5× normal). Run-level limits (jobs.py) add the retries and their waits on top.
DAY_ATTEMPT_SECONDS = 30 * 60

RAW, BRONZE = dg.AssetKey("raw_hour"), dg.AssetKey("bronze_day")
# One asset per silver table, all written by one step. ``events`` is published last (ADR-0013), so its record
# marks a finished day: it stands for "silver" in sensors and reconciliation.
SILVER_TABLES = list(data_tables(load_contract()))
SILVER_KEYS = [dg.AssetKey(["silver", t]) for t in SILVER_TABLES]
SILVER = dg.AssetKey(["silver", "events"])


class Transient(RuntimeError):
    """Worth retrying: the same attempt later may succeed (network, source outage, commit conflict)."""


def permanent(message: str) -> dg.Failure:
    """Not worth retrying (corrupt file, contract break): fail now so the alert goes out now."""
    return dg.Failure(description=message, allow_retries=False)


def hour_of(partition_key: str) -> datetime:
    return datetime.strptime(partition_key, "%Y-%m-%d-%H:%M").replace(tzinfo=UTC)


def hour_key(hour: datetime) -> str:
    return hour.astimezone(UTC).strftime("%Y-%m-%d-%H:%M")


def hours_of_day(day: date) -> list[datetime]:
    start = datetime(day.year, day.month, day.day, tzinfo=UTC)
    return [start + i * HOUR for i in range(24)]


def partitions(settings: Settings) -> tuple[dg.HourlyPartitionsDefinition, dg.DailyPartitionsDefinition]:
    end = settings.end + HOUR if settings.end else None  # end_date is exclusive
    hourly = dg.HourlyPartitionsDefinition(start_date=settings.start, end_date=end, timezone="UTC")
    day_end = datetime.combine((settings.end.date() + timedelta(days=1)), datetime.min.time()) if settings.end else None
    daily = dg.DailyPartitionsDefinition(start_date=settings.start.replace(hour=0), end_date=day_end, timezone="UTC")
    return hourly, daily


# Declarative automation (ADR-0019): build a day when (a) something upstream changed, or (b) it has never been built
# and all its inputs are there (once, when that becomes true: e.g. adopted raw hours whose day nobody built). Only
# when *every* upstream partition is materialised (for raw: terminal), nothing upstream is running, and the day
# isn't already running. A failed day is not re-requested on every tick (the failure alert goes out instead).
# Unlike Dagster's built-in `eager()`, not limited to the latest day: catch-up after the PC was off fills older days.
DAY_READY = (
    (
        dg.AutomationCondition.any_deps_updated().since_last_handled()
        | (dg.AutomationCondition.missing() & ~dg.AutomationCondition.any_deps_missing()).newly_true()
    )
    & ~dg.AutomationCondition.any_deps_missing()
    & ~dg.AutomationCondition.any_deps_in_progress()
    & ~dg.AutomationCondition.in_progress()
).with_label("day_ready")


def _metadata(r: ManifestRecord) -> dict:
    return {"status": str(r.status), "sha256": r.sha256 or "", "line_count": r.line_count or 0, "bytes": r.bytes or 0}


def _already_recorded(instance: dg.DagsterInstance, partition_key: str) -> bool:
    found = instance.fetch_materializations(
        dg.AssetRecordsFilter(asset_key=RAW, asset_partitions=[partition_key]), limit=1
    )
    return bool(found.records)


def confirm_gap(hour: datetime, probe=None) -> None:
    """ADR-0004 for a single hour: before recording "missing at source", check that a known-good hour still answers
    200. If it doesn't, the 404 is probably ours (URL format, network), and recording it would hide the bug."""
    url = keys.source_url(policy.CANARY_HOUR)
    status = (probe or head_status)(url)
    if status != 200:
        raise Transient(f"{hour:%Y-%m-%dT%H} answered 404 but canary {url} answered {status}: not recording a gap")


def _check(v: volume.Verdict, asset: dg.AssetKey) -> dg.AssetCheckResult:
    """A volume verdict as a non-blocking Dagster check (ADR-0022: volume only warns). Skipped counts as passed in
    Dagster's terms, but says so in its metadata: no baseline is not the same as normal."""
    meta = {"status": v.status, "message": v.message}
    if v.value is not None:
        meta["value"] = v.value
    if v.usual is not None:
        meta["usual"] = round(v.usual)
    return dg.AssetCheckResult(
        asset_key=asset,
        check_name=v.check,
        passed=v.status != "warn",
        severity=dg.AssetCheckSeverity.WARN,
        metadata=meta,
    )


def _skipped(check: str, asset: dg.AssetKey, why: str) -> dg.AssetCheckResult:
    return _check(volume.Verdict(check, "skipped", None, None, why), asset)


class SilverConfig(dg.Config):
    force: bool = False  # rebuild even if the bronze input hash is unchanged (a reconciliation repair, ADR-0022)


def build_assets(settings: Settings) -> list[dg.AssetsDefinition]:
    hourly, daily = partitions(settings)

    @dg.asset(
        partitions_def=hourly,
        pool="ingest",
        retry_policy=RETRY,
        output_required=False,
        group_name="raw",
        kinds={"python"},
        io_manager_key="no_storage",
        check_specs=[
            dg.AssetCheckSpec(
                "volume_hourly",
                asset=RAW,
                description="Below 10% or above 10× of the same hour-of-week's 4-week median: warn (ADR-0022)",
            )
        ],
        description="One GH Archive hour in the raw zone. Materialised = terminal: landed (status=done) or "
        "confirmed missing at source (status=missing). 'Not published yet' materialises nothing.",
    )
    def raw_hour(context: dg.AssetExecutionContext, lake: Lake):
        hour = hour_of(context.partition_key)
        storage = lake.storage()
        before = read_record(storage, hour)
        rec = ingest_hour(hour, utc_now(), storage)  # in-step retries with backoff (ADR-0003)
        if rec.status is Status.MISSING:
            confirm_gap(hour)
        if rec.status is Status.CORRUPT:
            raise permanent(
                f"{hour:%Y-%m-%dT%H}: raw file fails validation ({rec.last_error}). "
                f"Check it: gh-ingest scrub, then gh-ingest quarantine if it is really corrupt."
            )
        if rec.status in (Status.FAILED, Status.LOST):
            raise Transient(f"{hour:%Y-%m-%dT%H}: {rec.status} after in-step retries: {rec.last_error}")
        if rec.status is Status.NOT_YET_AVAILABLE:
            context.log.info(f"{hour:%Y-%m-%dT%H} not published yet; the sensor asks again on a later tick")
            yield _skipped("volume_hourly", RAW, "not published yet")
            return
        unchanged = before is not None and (before.status, before.sha256) == (rec.status, rec.sha256)
        if unchanged and _already_recorded(context.instance, context.partition_key):
            # e.g. the weekly re-check of a missing hour: still missing. A new materialisation would make
            # downstream days rebuild for nothing.
            context.log.info(f"{hour:%Y-%m-%dT%H} still {rec.status}; nothing changed")
            yield _skipped("volume_hourly", RAW, "unchanged since the last check")
            return
        yield dg.Output(None, metadata=_metadata(rec))
        v = volume.hourly(hour, volume.manifest_counts(lambda h: read_record(storage, h)))
        if v.status == "warn":
            alerts.warn(settings.root, f"volume: hour {hour:%Y-%m-%dT%H} unusual", v.message)
        yield _check(v, RAW)

    @dg.asset(
        partitions_def=daily,
        deps=[dg.AssetDep(raw_hour)],
        pool="spark",
        retry_policy=RETRY,
        automation_condition=DAY_READY,
        group_name="lakehouse",
        kinds={"spark", "iceberg"},
        check_specs=[
            dg.AssetCheckSpec(
                "volume_daily",
                asset=BRONZE,
                description="Day total below 50% or above 2× of the same weekday's 4-week median: warn (ADR-0022)",
            ),
            dg.AssetCheckSpec(
                "volume_long_term",
                asset=BRONZE,
                description="Day total below 50% of the median "
                "day around the same date a year earlier: warn, alert on entering/leaving",
            ),
        ],
        description="Bronze rows of the raw files of this day's 24 hours (each hour replaced whole, ADR-0009).",
    )
    def bronze_day(context: dg.AssetExecutionContext, lake: Lake, spark: SparkSession):
        day = date.fromisoformat(context.partition_key)
        storage = lake.storage()
        records = {h: read_record(storage, h) for h in hours_of_day(day)}
        waiting = [f"{h:%H}" for h, r in records.items() if r is None or r.status not in TERMINAL]
        if waiting:  # automation never starts this; a manual launch gets a clear answer
            raise permanent(f"{day}: hour(s) {', '.join(waiting)} are not terminal (landed or missing) yet")
        done = [h for h, r in records.items() if r.status is Status.DONE]
        result = {"hours": 0, "rows": 0, "quarantined": 0, "rescued": 0}
        if done:
            session = spark.get()
            try:
                with attempt_timeout(DAY_ATTEMPT_SECONDS, session.sparkContext.cancelAllJobs, f"bronze {day}"):
                    result = write.rebuild(session, lake.bronze(), done)
            except write.BatchFailed as e:
                if "main changed" in str(e):
                    raise Transient(str(e)) from e  # concurrent commit: the retry branches from the new main
                raise permanent(f"bronze {day}: {e}") from e
        yield dg.MaterializeResult(
            metadata={
                "hours_done": len(done),
                "hours_missing": 24 - len(done),
                "rows": result["rows"],
                "quarantined": result["quarantined"],
                "rescued": result["rescued"],
            }
        )
        if result["rescued"]:  # ADR-0008/0022: unknown keys kept in _rescued are source drift: warn
            alerts.warn(
                settings.root,
                f"bronze {day}: {result['rescued']} row(s) with unknown fields (_rescued)",
                "The source added keys bronze doesn't know. Nothing is lost (they are in _rescued); "
                "decide whether silver's contract should map them.",
            )
        yield from _day_volume(day, storage)

    def _day_volume(day: date, storage):
        count_of = volume.manifest_counts(lambda h: read_record(storage, h))
        totals: dict[date, int | None] = {}

        def total_of(d: date) -> int | None:
            if d not in totals:
                totals[d] = volume.day_total(d, count_of, hours_of_day)
            return totals[d]

        daily = volume.daily(day, total_of)
        if daily.status == "warn":
            alerts.warn(settings.root, f"volume: day {day} unusual", daily.message)
        long_term = volume.long_term(day, total_of)
        change = volume.long_term_change(long_term, volume.long_term(day - timedelta(days=1), total_of))
        if change:
            alerts.warn(
                settings.root, f"volume: {day} {change} the long-term low state (vs a year earlier)", long_term.message
            )
        yield _check(daily, BRONZE)
        yield _check(long_term, BRONZE)

    silver_dep = dg.AssetDep(
        bronze_day,
        partition_mapping=dg.TimeWindowPartitionMapping(
            start_offset=-1, end_offset=1, allow_nonexistent_upstream_partitions=True
        ),
    )

    @dg.multi_asset(
        name="silver_day",
        partitions_def=daily,
        pool="spark",
        retry_policy=RETRY,
        group_name="lakehouse",
        specs=[
            dg.AssetSpec(k, deps=[silver_dep], automation_condition=DAY_READY, kinds={"spark", "iceberg"})
            for k in SILVER_KEYS
        ],
        description="Silver tables for this day (ADR-0013). Reads bronze rows created on the day, which come from "
        "raw hours D-1 23 … D+1 00 (ADR-0008), hence bronze days D-1 … D+1. A day whose bronze input "
        "hash is unchanged is not rebuilt (outcome=unchanged).",
    )
    def silver_day(context: dg.AssetExecutionContext, config: SilverConfig, lake: Lake, spark: SparkSession):
        day = date.fromisoformat(context.partition_key)
        session, silver, contract = spark.get(), lake.silver(), load_contract()
        create_silver_tables(session, silver, contract)
        if not config.force and not silver_build.plan(session, silver, day, day):
            metadata = {"outcome": "unchanged"}
        else:
            try:
                with attempt_timeout(DAY_ATTEMPT_SECONDS, session.sparkContext.cancelAllJobs, f"silver {day}"):
                    r = silver_build.run_day(session, silver, contract, day)
            except silver_build.DayFailed as e:
                raise permanent(f"silver {day}: {e}") from e  # an invariant failed: a rerun gives the same answer
            metadata = {k: (str(v) if isinstance(v, date) else v) for k, v in r.items()}
        for key in SILVER_KEYS:
            yield dg.MaterializeResult(asset_key=key, metadata=metadata if key == SILVER else {})

    return [raw_hour, bronze_day, silver_day]
