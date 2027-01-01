"""Build silver one bronze day at a time (ADR-0013).

``plan``     the days whose bronze input changed since silver last built them: every silver row carries
             ``_bronze_input_hash`` (the day's sorted set of source hours and raw SHA-256s), compared with the
             same hash computed over bronze now. ``events`` is published last, so its hash alone tells whether the
             last build of a day finished: a crash midway leaves ``events`` on the old hash and the day stale.
``run_day``  read the bronze day, dedup, map, audit; if an invariant fails, nothing is published; otherwise each
             table's day is replaced in one Iceberg commit (overwrite by the day's filter: whole day partitions,
             so even an empty result removes the old rows), ``events`` last. Audit findings and a run-log row are
             appended either way.

Same input, same rows: the survivor of duplicates is fixed by (source hour, raw line), and no row carries a
processing time. Re-running a day replaces it with identical content.
"""

from __future__ import annotations

import logging
import uuid
from dataclasses import asdict
from datetime import UTC, date, datetime

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from gh_events.silver import audit, transform
from gh_events.silver.contract import Contract
from gh_events.silver.schema import Silver, create_tables

log = logging.getLogger(__name__)


class DayFailed(RuntimeError):
    """The day was not published (blocking audit finding or unusable bronze input)."""


def _in_range(df: DataFrame, start: date | None, end: date | None) -> DataFrame:
    if start:
        df = df.where(F.col("created_at") >= F.lit(transform.day_bounds(start)[0]))
    if end:
        df = df.where(F.col("created_at") < F.lit(transform.day_bounds(end)[1]))
    return df


def bronze_hashes(
    spark: SparkSession, silver: Silver, start: date | None = None, end: date | None = None
) -> dict[date, str]:
    df = _in_range(spark.table(silver.bronze.events), start, end)
    return {
        r["d"]: r["h"]
        for r in df.groupBy(F.to_date("created_at").alias("d")).agg(transform.input_hash_expr().alias("h")).collect()
    }


def silver_hashes(
    spark: SparkSession, silver: Silver, start: date | None = None, end: date | None = None
) -> dict[date, str]:
    return {
        r["d"]: r["h"]
        for r in _in_range(spark.table(silver.table("events")), start, end)
        .groupBy(F.to_date("created_at").alias("d"))
        .agg(F.min("_bronze_input_hash").alias("h"))
        .collect()
    }


def plan(spark: SparkSession, silver: Silver, start: date | None = None, end: date | None = None) -> list[date]:
    built = silver_hashes(spark, silver, start, end)
    return sorted(d for d, h in bronze_hashes(spark, silver, start, end).items() if built.get(d) != h)


def _now() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)


def _persist(df: DataFrame, keep: list[DataFrame]) -> DataFrame:
    df = df.persist(StorageLevel.DISK_ONLY)  # on spark.local.dir (SSD), not the heap (M2 Break it, exp. 3)
    keep.append(df)
    return df


def run_day(spark: SparkSession, silver: Silver, contract: Contract, day: date) -> dict:
    run_id, started = uuid.uuid4().hex, _now()
    create_tables(spark, silver, contract)
    keep: list[DataFrame] = []
    findings: list[audit.Finding] = []
    outcome, message, bronze_rows, events_rows, input_hash = "blocked", "", 0, 0, None
    try:
        # Not cached: the checks below read only narrow columns (cheap with column pruning); the payload is read
        # once, by the survivors, which are cached.
        bronze_day = spark.table(silver.bronze.events).where(transform.in_day(day))
        r = bronze_day.agg(
            F.count("*").alias("n"), F.count("_source_line").alias("lines"), transform.input_hash_expr().alias("h")
        ).first()
        bronze_rows, input_hash = r["n"], r["h"]
        if bronze_rows == 0:
            outcome, message = "skipped", "no bronze rows for this day"
            return {"day": day, "outcome": outcome}
        if r["lines"] != bronze_rows:
            message = (
                f"{bronze_rows - r['lines']} bronze rows have no _source_line (built before ADR-0010); "
                f"rebuild bronze for this day first, or the duplicate survivor isn't deterministic"
            )
            raise DayFailed(message)

        keyed = transform.keyed(bronze_day.withColumn("_bronze_input_hash", F.lit(input_hash)))
        losers = transform.losing_copies(keyed).collect()  # narrow columns only: cheap
        ok = _persist(keyed.where(F.col("event_id").isNotNull()), keep)  # the one full read of the day
        survivors = transform.survivors(ok, losers)
        quarantined = _persist(transform.quarantined(keyed), keep)
        dup = transform.duplicate_stats(ok, losers)

        frames: dict[str, DataFrame] = {"events": _persist(transform.events(survivors), keep)}
        for t in contract.types.values():
            table, children = transform.map_type(survivors, t)
            frames[t.table] = _persist(table, keep)
            for name, df in children.items():
                frames[name] = _persist(df, keep)
        paths = _persist(transform.payload_paths(survivors, day), keep)
        events_rows = frames["events"].count()
        n_quarantined = quarantined.count()

        findings = audit.invariants(bronze_rows, n_quarantined, dup["duplicates_dropped"], frames, contract)
        if findings:
            message = "; ".join(f"{f.table_name}.{f.check_name}: {f.key or ''} ({f.n})" for f in findings)
            raise DayFailed(f"{day}: invariant failed, nothing published: {message}")
        findings = audit.drift(
            spark, silver.table("audit"), silver.table("payload_paths"), day, frames, dup, paths, contract
        )

        cond = transform.in_day(day)
        order = [n for n in frames if n != "events"] + ["events"]  # events last: its hash marks a finished day
        for name in order:
            frames[name].drop("_drift").writeTo(silver.table(name)).overwrite(cond)
        quarantined.writeTo(silver.table("events_quarantine")).overwrite(cond)
        paths.writeTo(silver.table("payload_paths")).overwrite(F.col("day") == F.lit(day))
        outcome = "published"
        loud = [f for f in findings if f.severity in ("warn", "error")]
        for f in loud:
            log.warning(
                "silver %s: %s %s.%s %s: %d rows (%.1f%%)",
                day,
                f.severity,
                f.table_name,
                f.check_name,
                f.key or "",
                f.n,
                100 * (f.share or 0),
            )
        log.info(
            "silver %s: published %d events (%d duplicates dropped, %d quarantined), %d drift alert(s)",
            day,
            events_rows,
            dup["duplicates_dropped"],
            n_quarantined,
            len(loud),
        )
        return {"day": day, "outcome": outcome, "events": events_rows, "alerts": len(loud), **dup}
    except DayFailed as e:
        message = message or str(e)
        raise
    finally:
        _record(spark, silver, run_id, day, started, input_hash, outcome, bronze_rows, events_rows, message, findings)
        for df in keep:
            df.unpersist(blocking=True)


def _record(spark, silver, run_id, day, started, input_hash, outcome, bronze_rows, events_rows, message, findings):
    if findings:
        rows = [(run_id, day, *asdict(f).values()) for f in findings]
        spark.createDataFrame(
            rows,
            "run_id string, day date, table_name string, check_name string, key string, "
            "n bigint, share double, severity string",
        ).coalesce(1).writeTo(silver.table("audit")).append()  # a handful of rows: one file, not one per core
    spark.createDataFrame(
        [(run_id, day, started, _now(), input_hash, outcome, bronze_rows, events_rows, message[:2000])],
        "run_id string, day date, started_at timestamp, finished_at timestamp, input_hash string, "
        "outcome string, bronze_rows bigint, events_rows bigint, message string",
    ).coalesce(1).writeTo(silver.table("runs")).append()


def build(
    spark: SparkSession,
    silver: Silver,
    contract: Contract,
    start: date | None = None,
    end: date | None = None,
    force: bool = False,
) -> list[dict]:
    """Build every stale day in [start, end] (all of bronze by default); ``force`` rebuilds every day in range."""
    create_tables(spark, silver, contract)
    days = sorted(bronze_hashes(spark, silver, start, end)) if force else plan(spark, silver, start, end)
    log.info("silver: %d day(s) to build", len(days))
    return [run_day(spark, silver, contract, d) for d in days]
