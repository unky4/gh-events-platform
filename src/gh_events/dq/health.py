"""Pipeline health for the dashboard (ADR-0040): the hourly volume verdicts, kept, and the ``health_hourly`` table.

- ``dq.volume_hourly``: the hourly volume rule (ADR-0022, ``volume.py``) for every hour the cloud holds. Until now it
  ran only in local Dagster, so the cloud never checked volume. The verdicts are a pure function of the manifests'
  line counts, which never change once an hour is done, so each run recomputes them all and replaces the table:
  idempotent, and small (~3,600 rows).
- ``health_hourly``: one row per source hour. The manifest (status, lines, landing time), the reconciliation status
  (``dq.reconciliation_hourly``), the volume verdict, and whether the hour is inside the trusted window.
  It is exported even when the DQ gate blocks the Q1–Q3 export: it describes the pipeline, and it stays true when the
  data is bad.

The row building is plain Python and unit-tested; Spark only writes and joins.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable
from datetime import UTC, date, datetime, timedelta

from gh_events.dq import volume
from gh_events.ingest.models import ManifestRecord, Status

log = logging.getLogger(__name__)

HOUR = timedelta(hours=1)
PENDING = timedelta(hours=3)  # as cloud.FRESHNESS_LIMIT: an unrecorded hour younger than this isn't late yet
VOLUME_TABLE = "local.dq.volume_hourly"  # CATALOG = "local" (bronze.schema)
VOLUME_COLUMNS = """
    hour TIMESTAMP COMMENT 'raw file hour (UTC)', status STRING COMMENT 'ok | warn | skipped',
    value BIGINT COMMENT 'the hour''s line count', usual DOUBLE COMMENT 'median of the same hour-of-week, 4 weeks back',
    message STRING, checked_at TIMESTAMP
"""
VOLUME_SCHEMA = "hour timestamp, status string, value bigint, usual double, message string, checked_at timestamp"
HEALTH_SCHEMA = (
    "hour timestamp, day date, raw_status string, raw_lines bigint, raw_bytes bigint, landed_at timestamp, "
    "lag_minutes double, volume_status string, volume_usual double, trusted boolean, in_live_window boolean"
)


def cloud_hours(healthy_start: date, healthy_end: date, live_start: date, now: datetime) -> list[datetime]:
    """Every hour the cloud holds: the healthy months, then the live window up to the last hour that has ended.
    ``live_start``: the later of the live window's start and the ingest's first hour (``GH_EVENTS_SINCE``), so hours
    the live ingest was never meant to fetch don't show as gaps."""
    last = now.astimezone(UTC).replace(minute=0, second=0, microsecond=0) - HOUR
    hours = []

    def span(first: date, stop: datetime) -> Iterable[datetime]:
        h = datetime(first.year, first.month, first.day, tzinfo=UTC)
        while h <= stop:
            yield h
            h += HOUR

    healthy_stop = datetime(healthy_end.year, healthy_end.month, healthy_end.day, 23, tzinfo=UTC)
    hours += list(span(healthy_start, min(healthy_stop, last)))
    hours += [h for h in span(live_start, last) if h > healthy_stop]
    return hours


def volume_rows(hours: list[datetime], records: dict[datetime, ManifestRecord], now: datetime) -> list[tuple]:
    count_of = volume.manifest_counts(records.get)
    stamp = now.astimezone(UTC).replace(tzinfo=None)
    rows = []
    for h in hours:
        v = volume.hourly(h, count_of)
        rows.append((h.replace(tzinfo=None), v.status, v.value, v.usual, v.message, stamp))
    return rows


def health_rows(
    hours: list[datetime],
    records: dict[datetime, ManifestRecord],
    verdicts: dict[datetime, tuple[str, float | None]],
    trusted_end: date,
    live_start: date,
    now: datetime,
) -> list[tuple]:
    """The manifest side of ``health_hourly``; the reconciliation status is joined on in Spark.

    ``raw_status`` is the manifest status; with no manifest record, ``pending`` while the hour may still be
    unpublished (GH Archive publishes H at ~H+1:05; the freshness check allows 3 h) and ``absent`` after that.
    ``lag_minutes`` is how long after the hour ended the file landed: meaningful for live hours; backfilled hours
    landed much later.
    """
    rows = []
    for h in hours:
        r = records.get(h)
        landed = r.ingested_at if r is not None and r.status is Status.DONE else None
        lag = (landed - (h + HOUR)).total_seconds() / 60 if landed is not None else None
        status, usual = verdicts.get(h, ("skipped", None))
        rows.append(
            (
                h.replace(tzinfo=None),
                h.date(),
                str(r.status) if r is not None else ("pending" if h + HOUR + PENDING >= now else "absent"),
                r.line_count if r is not None else None,
                r.bytes if r is not None else None,
                landed.astimezone(UTC).replace(tzinfo=None) if landed is not None else None,
                lag,
                status,
                usual,
                h.date() <= trusted_end,
                h.date() >= live_start,
            )
        )
    return rows


# --- Spark ----------------------------------------------------------------------------------------------------------


def write_volume(spark, rows: list[tuple], table: str = VOLUME_TABLE) -> None:
    from gh_events.bronze.schema import TABLE_PROPERTIES

    props = ", ".join(f"'{k}' = '{v}'" for k, v in TABLE_PROPERTIES.items())
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {table.rsplit('.', 1)[0]}")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({VOLUME_COLUMNS}) USING iceberg TBLPROPERTIES ({props})")
    from pyspark.sql import functions as F

    spark.createDataFrame(rows, VOLUME_SCHEMA).coalesce(1).writeTo(table).overwrite(F.lit(True))
    warned = sum(1 for r in rows if r[1] == "warn")
    log.info("volume: %d hour(s) checked, %d warn", len(rows), warned)


def health_hourly(spark, rows: list[tuple], reconciliation_table: str):
    """``health_rows`` joined with the reconciliation status (null where an hour hasn't been reconciled)."""
    from gh_events.dq.reconciliation import table_exists

    df = spark.createDataFrame(rows, HEALTH_SCHEMA)
    if not table_exists(spark, reconciliation_table):
        from pyspark.sql import functions as F

        return df.withColumn("recon_status", F.lit(None).cast("string")).withColumn(
            "dropped_duplicates", F.lit(None).cast("bigint")
        )
    recon = spark.table(reconciliation_table).selectExpr(
        "hour", "status AS recon_status", "dropped AS dropped_duplicates"
    )
    return df.join(recon, "hour", "left")
