"""Per-hour reconciliation raw → bronze → silver (ADR-0022), kept as the table ``dq.reconciliation_hourly``.

The write-time checks (bronze: rows per file = manifest line count; silver: rows add up to bronze's) only see the
moment of writing. This recount reads the *published* tables, so it also catches what happens later: a deleted
file, a maintenance bug, a raw hour re-downloaded but not rebuilt, a quarantined raw hour whose rows stayed.

Per hour (the raw file's hour, ``_source_hour`` in both layers):

    R1  raw_lines = bronze_rows + bronze_quarantined, with bronze's SHA-256 = the manifest's
    R2  dropped = bronze_rows − silver_rows − silver_quarantined ≥ 0, with silver's SHA-256 = the manifest's
        and per silver day (rows by ``created_at``, as silver builds them):
        bronze − silver − silver quarantine = that day's ``duplicates_dropped`` in silver's audit

Statuses: ``ok``; ``missing_at_source``; ``pending`` (raw not landed yet, nothing built: normal);
``stale`` (a layer is behind its input, e.g. bronze built from an older raw file: the normal build fixes it);
``mismatch`` (counts don't add up: one rebuild of the day is requested); ``untrusted_after_rebuild`` (still a
mismatch after that rebuild: a bug, so a human is emailed and nothing retries).

Spark does the counting (narrow columns, grouped); the classification is plain Python and unit-tested.
"""

from __future__ import annotations

import logging
import uuid
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta

from pyspark.sql import Column, SparkSession
from pyspark.sql import functions as F

from gh_events.bronze.schema import CATALOG, TABLE_PROPERTIES
from gh_events.ingest import planner
from gh_events.ingest.ingest import read_record
from gh_events.ingest.models import ManifestRecord, Status
from gh_events.ingest.storage import open_storage
from gh_events.silver.schema import Silver

log = logging.getLogger(__name__)

NAMESPACE = "dq"
TABLE = f"{CATALOG}.{NAMESPACE}.reconciliation_hourly"
COLUMNS = """
    hour TIMESTAMP COMMENT 'raw file hour (UTC)', day DATE,
    raw_status STRING COMMENT 'manifest status, or absent', raw_sha256 STRING, raw_lines BIGINT,
    bronze_rows BIGINT, bronze_quarantined BIGINT, bronze_sha256 STRING,
    silver_rows BIGINT, silver_quarantined BIGINT, silver_sha256 STRING,
    dropped BIGINT COMMENT 'bronze − silver − silver quarantine: copies removed by dedup',
    status STRING COMMENT 'ok | missing_at_source | pending | stale | mismatch | untrusted_after_rebuild',
    detail STRING, rebuild_attempts INT, checked_at TIMESTAMP
"""
SCHEMA = (
    "hour timestamp, day date, raw_status string, raw_sha256 string, raw_lines bigint, bronze_rows bigint, "
    "bronze_quarantined bigint, bronze_sha256 string, silver_rows bigint, silver_quarantined bigint, "
    "silver_sha256 string, dropped bigint, status string, detail string, rebuild_attempts int, "
    "checked_at timestamp"
)
MULTIPLE = "<multiple>"  # more than one SHA-256 for one hour in a layer: never legitimate
HOUR = timedelta(hours=1)


@dataclass(frozen=True)
class HourCounts:
    hour: datetime
    raw_status: str = "absent"
    raw_sha256: str | None = None
    raw_lines: int | None = None
    bronze_rows: int = 0
    bronze_quarantined: int = 0
    bronze_sha256: str | None = None
    silver_rows: int = 0
    silver_quarantined: int = 0
    silver_sha256: str | None = None

    @property
    def dropped(self) -> int:
        return self.bronze_rows - self.silver_rows - self.silver_quarantined


@dataclass(frozen=True)
class DayFacts:
    """Silver's view of one day: was it published, and do bronze, silver and the audit agree on its totals?"""

    published: bool = False
    bronze_rows: int = 0  # rows created that day (silver's input)
    silver_rows: int = 0
    silver_quarantined: int = 0
    duplicates_dropped: int | None = None  # from the latest published run's audit

    def equation_error(self) -> str | None:
        if not self.published or self.duplicates_dropped is None:
            return None
        diff = self.bronze_rows - self.silver_rows - self.silver_quarantined
        if diff != self.duplicates_dropped:
            return (
                f"day: bronze {self.bronze_rows} − silver {self.silver_rows} − quarantine "
                f"{self.silver_quarantined} = {diff} ≠ duplicates dropped {self.duplicates_dropped}"
            )
        return None


@dataclass(frozen=True)
class Previous:
    status: str
    rebuild_attempts: int


@dataclass(frozen=True)
class Verdict:
    status: str
    detail: str = ""
    rebuild_attempts: int = 0
    repair: bool = False  # request one rebuild of this hour's day
    newly_untrusted: bool = False  # email now


def check_hour(c: HourCounts, day: DayFacts) -> tuple[str, str]:
    """(status, detail) from the counts alone, before the day equation and the repair history."""
    built = c.bronze_rows + c.bronze_quarantined
    if c.raw_status == str(Status.MISSING):
        if built or c.silver_rows:
            return "stale", "raw hour is missing at source but bronze/silver still hold rows"
        return "missing_at_source", ""
    if c.raw_status != str(Status.DONE):
        if built or c.silver_rows:
            return "stale", f"raw hour is {c.raw_status} but bronze/silver still hold rows (ADR-0008)"
        return "pending", ""
    if MULTIPLE in (c.bronze_sha256, c.silver_sha256):
        return "mismatch", "more than one raw SHA-256 in one hour"
    if c.bronze_sha256 is None:
        return "stale", "bronze not built for this hour"
    if c.bronze_sha256 != c.raw_sha256:
        return "stale", "bronze built from an older raw file"
    if c.raw_lines != built:
        return "mismatch", f"R1: raw {c.raw_lines} ≠ bronze {c.bronze_rows} + quarantine {c.bronze_quarantined}"
    if c.bronze_rows and c.silver_sha256 is None and not c.silver_quarantined:
        if day.published:
            return (
                "mismatch",
                f"R2: silver has no rows for this hour but its day is published ({c.bronze_rows} in bronze)",
            )
        return "stale", "silver not built for this day yet"
    if c.silver_sha256 is not None and c.silver_sha256 != c.raw_sha256:
        return "stale", "silver built from an older bronze hour"
    if c.dropped < 0:
        return "mismatch", f"R2: silver {c.silver_rows} + quarantine {c.silver_quarantined} > bronze {c.bronze_rows}"
    return "ok", ""


def with_history(status: str, detail: str, prev: Previous | None) -> Verdict:
    """Mismatch → one rebuild; a mismatch that survives it → untrusted, email once, no retry loop."""
    if status != "mismatch":
        return Verdict(status, detail)
    tried = prev.rebuild_attempts if prev and prev.status in ("mismatch", "untrusted_after_rebuild") else 0
    if tried >= 1:
        return Verdict(
            "untrusted_after_rebuild", detail, tried, newly_untrusted=prev.status != "untrusted_after_rebuild"
        )
    return Verdict("mismatch", detail, tried + 1, repair=True)


def classify(
    hours: list[HourCounts], days: dict[date, DayFacts], previous: dict[datetime, Previous]
) -> dict[datetime, Verdict]:
    first = {c.hour: check_hour(c, days.get(c.hour.date(), DayFacts())) for c in hours}
    by_hour = {c.hour: c for c in hours}
    # The day equation only means something when no hour of the day is stale: a stale hour (bronze rebuilt, silver
    # not yet) changes bronze's total legitimately. Pending hours hold no rows, so they don't disturb it.
    by_day: dict[date, list[datetime]] = defaultdict(list)
    for h in first:
        by_day[h.date()].append(h)
    for d, hs in by_day.items():
        if all(first[h][0] in ("ok", "missing_at_source", "pending") for h in hs):
            error = days.get(d, DayFacts()).equation_error()
            if error:
                # Point at the hours that can hold the gap: rows missing from silver show as dropped > 0 in their
                # hour (Break it: one fat-fingered hour flagged all 24). If none does, flag the whole day.
                suspects = [h for h in hs if first[h][0] == "ok" and by_hour[h].dropped > 0] or [
                    h for h in hs if first[h][0] == "ok"
                ]
                for h in suspects:
                    first[h] = ("mismatch", f"R2 {error}")
    return {h: with_history(s, detail, previous.get(h)) for h, (s, detail) in first.items()}


def table_exists(spark: SparkSession, name: str) -> bool:
    """``spark.catalog.tableExists`` that also works on a V0 JDBC catalog: there, a *missing* table falls through to
    a view lookup that V0 can't do and raises (the prod catalog is V0 until gold's V1 upgrade)."""
    try:
        return spark.catalog.tableExists(name)
    except Exception:  # noqa: BLE001 - UnsupportedOperationException from the view lookup
        try:
            spark.table(name).schema  # noqa: B018 - resolving the schema is the existence check
            return True
        except Exception:  # noqa: BLE001
            return False


# --- Spark side: counting -----------------------------------------------------------------------------------------


def _ranges(days: list[date]) -> list[tuple[date, date]]:
    out: list[list[date]] = []
    for d in sorted(set(days)):
        if out and d - out[-1][1] == timedelta(days=1):
            out[-1][1] = d
        else:
            out.append([d, d])
    return [(a, b) for a, b in out]


def _ts(d: date) -> Column:
    return F.lit(datetime(d.year, d.month, d.day)).cast("timestamp")


def _scope(days: list[date] | None, hour_col: str, partition_col: str | None) -> Column:
    """Rows of the given days (by source hour). The partition column filter (±1 day) lets Iceberg prune."""
    if days is None:
        return F.lit(True)
    cond = F.lit(False)
    for a, b in _ranges(days):
        c = (F.col(hour_col) >= _ts(a)) & (F.col(hour_col) < _ts(b + timedelta(days=1)))
        if partition_col:
            c = (
                c
                & (F.col(partition_col) >= _ts(a - timedelta(days=1)))
                & (F.col(partition_col) < _ts(b + timedelta(days=2)))
            )
        cond = cond | c
    return cond


def _day_scope(days: list[date] | None, col: str) -> Column:
    if days is None:
        return F.lit(True)
    cond = F.lit(False)
    for a, b in _ranges(days):
        cond = cond | ((F.col(col) >= _ts(a)) & (F.col(col) < _ts(b + timedelta(days=1))))
    return cond


def _sha(col: str) -> Column:
    return F.when(F.min(col) == F.max(col), F.min(col)).when(F.min(col).isNotNull(), F.lit(MULTIPLE))


def _utc(t: datetime) -> datetime:
    return t.replace(tzinfo=UTC) if t.tzinfo is None else t


def _per_hour(spark: SparkSession, table: str, scope: Column) -> dict[datetime, tuple[int, str | None]]:
    if not table_exists(spark, table):
        return {}
    rows = (
        spark.table(table)
        .where(scope)
        .groupBy("_source_hour")
        .agg(F.count("*").alias("n"), _sha("_source_sha256").alias("sha"))
        .collect()
    )
    return {_utc(r["_source_hour"]): (r["n"], r["sha"]) for r in rows}


def _per_day(spark: SparkSession, table: str, scope: Column) -> dict[date, int]:
    if not table_exists(spark, table):
        return {}
    rows = (
        spark.table(table)
        .where(scope)
        .groupBy(F.to_date("created_at").alias("d"))
        .agg(F.count("*").alias("n"))
        .collect()
    )
    return {r["d"]: r["n"] for r in rows}


def _combine_sha(a: str | None, b: str | None) -> str | None:
    if a is None or b is None or a == b:
        return a or b
    return MULTIPLE


def count(
    spark: SparkSession, silver: Silver, records: dict[datetime, ManifestRecord], days: list[date] | None
) -> tuple[list[HourCounts], dict[date, DayFacts]]:
    """Counts per hour (all hours of ``days``, or every hour the manifest or bronze knows when ``days`` is None)."""
    bronze = silver.bronze
    hour_scope = _scope(days, "_source_hour", "created_at")
    b = _per_hour(spark, bronze.events, hour_scope)
    bq = _per_hour(spark, bronze.quarantine, _scope(days, "_source_hour", None))
    s = _per_hour(spark, silver.table("events"), hour_scope)
    sq = _per_hour(spark, silver.table("events_quarantine"), hour_scope)

    if days is None:
        hours = set(records) | set(b) | set(bq) | set(s) | set(sq)
    else:
        hours = {datetime(d.year, d.month, d.day, tzinfo=UTC) + i * HOUR for d in days for i in range(24)}
    counts = []
    for h in sorted(hours):
        r = records.get(h)
        counts.append(
            HourCounts(
                hour=h,
                raw_status=str(r.status) if r else "absent",
                raw_sha256=r.sha256 if r else None,
                raw_lines=r.line_count if r else None,
                bronze_rows=b.get(h, (0, None))[0],
                bronze_quarantined=bq.get(h, (0, None))[0],
                bronze_sha256=_combine_sha(b.get(h, (0, None))[1], bq.get(h, (0, None))[1]),
                silver_rows=s.get(h, (0, None))[0],
                silver_quarantined=sq.get(h, (0, None))[0],
                silver_sha256=_combine_sha(s.get(h, (0, None))[1], sq.get(h, (0, None))[1]),
            )
        )

    day_scope = _day_scope(days, "created_at")
    bd = _per_day(spark, bronze.events, day_scope)
    sd = _per_day(spark, silver.table("events"), day_scope)
    sqd = _per_day(spark, silver.table("events_quarantine"), day_scope)
    facts: dict[date, DayFacts] = {}
    if table_exists(spark, silver.table("runs")):
        runs, audit = silver.table("runs"), silver.table("audit")
        latest = spark.sql(f"""
            SELECT l.day, l.outcome, a.n AS dups FROM (
                SELECT day, max_by(run_id, finished_at) AS run_id, max_by(outcome, finished_at) AS outcome
                FROM {runs} GROUP BY day) l
            LEFT JOIN {audit} a ON a.run_id = l.run_id AND a.day = l.day AND a.check_name = 'duplicates_dropped'
                                   AND a.table_name = 'events'""").collect()
        wanted = set(days) if days is not None else None
        for r in latest:
            if wanted is None or r["day"] in wanted:
                facts[r["day"]] = DayFacts(
                    published=r["outcome"] == "published",
                    bronze_rows=bd.get(r["day"], 0),
                    silver_rows=sd.get(r["day"], 0),
                    silver_quarantined=sqd.get(r["day"], 0),
                    duplicates_dropped=r["dups"],
                )
    return counts, facts


@dataclass
class Result:
    checked: int = 0
    statuses: Counter = field(default_factory=Counter)
    repair_days: list[str] = field(default_factory=list)
    newly_untrusted: list[str] = field(default_factory=list)
    problems: list[str] = field(default_factory=list)  # 'hour status: detail' for mismatch / untrusted


def create_table(spark: SparkSession, table: str = TABLE) -> None:
    props = ", ".join(f"'{k}' = '{v}'" for k, v in TABLE_PROPERTIES.items())
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {table.rsplit('.', 1)[0]}")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({COLUMNS}) USING iceberg TBLPROPERTIES ({props})")


def load_previous(spark: SparkSession, days: list[date] | None, table: str = TABLE) -> dict[datetime, Previous]:
    rows = spark.table(table).where(_day_scope(days, "hour")).select("hour", "status", "rebuild_attempts").collect()
    return {_utc(r["hour"]): Previous(r["status"], r["rebuild_attempts"] or 0) for r in rows}


def unsettled_days(spark: SparkSession, table: str = TABLE) -> list[date]:
    """Days with an hour that isn't settled yet (pending, stale, mismatch, untrusted): re-checked every night."""
    if not table_exists(spark, table):
        return []
    return [
        r["day"]
        for r in spark.table(table)
        .where(~F.col("status").isin("ok", "missing_at_source"))
        .select("day")
        .distinct()
        .collect()
    ]


def manifest_records(root, days: list[date] | None) -> dict[datetime, ManifestRecord]:
    storage = open_storage(root)
    if days is None:
        return planner.load_records(storage)
    records = {}
    for d in days:
        for i in range(24):
            h = datetime(d.year, d.month, d.day, tzinfo=UTC) + i * HOUR
            r = read_record(storage, h)
            if r is not None:
                records[h] = r
    return records


def run(
    spark: SparkSession,
    silver: Silver,
    records: dict[datetime, ManifestRecord],
    days: list[date] | None,
    now: datetime | None = None,
    table: str = TABLE,
) -> Result:
    """Recount ``days`` (None: everything), classify, and replace those days' rows in the table."""
    create_table(spark, table)
    if days is not None and not days:
        return Result()  # nothing changed: no empty commit
    counts, facts = count(spark, silver, records, days)
    verdicts = classify(counts, facts, load_previous(spark, days, table))
    stamp = (now or datetime.now(UTC)).replace(tzinfo=None)
    rows = []
    result = Result(checked=len(counts))
    for c in counts:
        v = verdicts[c.hour]
        result.statuses[v.status] += 1
        if v.repair:
            result.repair_days.append(c.hour.date().isoformat())
        if v.newly_untrusted:
            result.newly_untrusted.append(f"{c.hour:%Y-%m-%dT%H}")
        if v.status in ("mismatch", "untrusted_after_rebuild"):
            result.problems.append(f"{c.hour:%Y-%m-%dT%H} {v.status}: {v.detail}")
        rows.append(
            (
                c.hour.replace(tzinfo=None),
                c.hour.date(),
                c.raw_status,
                c.raw_sha256,
                c.raw_lines,
                c.bronze_rows,
                c.bronze_quarantined,
                c.bronze_sha256,
                c.silver_rows,
                c.silver_quarantined,
                c.silver_sha256,
                c.dropped,
                v.status,
                v.detail,
                v.rebuild_attempts,
                stamp,
            )
        )
    result.repair_days = sorted(set(result.repair_days))
    df = spark.createDataFrame(rows, SCHEMA).coalesce(1)
    if days is None:
        df.writeTo(table).overwrite(F.lit(True))  # the whole table
    else:
        # One atomic commit that replaces these hours' rows wherever they sit. (An overwrite-by-filter can only drop
        # whole files, and a full sweep writes every day into one file: Break it, Module 6.) Every checked day
        # has all 24 of its hours in ``df``, so nothing needs deleting.
        view = f"dq_new_{uuid.uuid4().hex[:8]}"
        df.createOrReplaceTempView(view)
        spark.sql(
            f"MERGE INTO {table} t USING {view} n ON t.hour = n.hour "
            "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
        )
        spark.catalog.dropTempView(view)
    log.info("reconciliation: %d hour(s) checked: %s", result.checked, dict(result.statuses))
    for p in result.problems[:20]:
        log.warning("reconciliation: %s", p)
    return result


# --- Day-level checks beyond the hourly table -----------------------------------------------------------------------


def gold_stale_days(spark: SparkSession, silver: Silver, gold_table: str, days: list[date] | None) -> list[date]:
    """Days whose silver input hash differs from the one gold was built from (ADR-0017/0021's safety net).

    ``int_event_type_daily`` stores silver's ``_bronze_input_hash`` per day. A day silver rebuilt after gold last
    read it, or a day gold never built, shows here. ADR-0021 makes this rare under Dagster; this audits it."""
    if not table_exists(spark, gold_table) or not table_exists(spark, silver.table("events")):
        return []
    scope = _day_scope(days, "created_at")
    s = {
        r["d"]: r["h"]
        for r in spark.table(silver.table("events"))
        .where(scope)
        .groupBy(F.to_date("created_at").alias("d"))
        .agg(F.min("_bronze_input_hash").alias("h"))
        .collect()
    }
    gscope = F.lit(True) if days is None else F.col("day").isin(*days)
    g = {
        r["day"]: r["h"]
        for r in spark.table(gold_table)
        .where(gscope)
        .groupBy("day")
        .agg(F.max("bronze_input_hash").alias("h"))
        .collect()
    }
    return sorted(d for d, h in s.items() if g.get(d) != h)


def cross_day_duplicates(spark: SparkSession, silver: Silver, limit: int = 20) -> tuple[int, list[int]]:
    """Event ids that appear on more than one day in ``silver.events`` (ADR-0013: copies with different
    ``created_at`` survive dedup, which is per day). Source drift: warn. A whole-table shuffle on one column, so
    it runs in the weekly full sweep only."""
    dup = spark.table(silver.table("events")).groupBy("event_id").agg(F.count("*").alias("n")).where(F.col("n") > 1)
    n = dup.count()
    return n, [r["event_id"] for r in dup.limit(limit).collect()] if n else []


def changed_days_from_commits(spark: SparkSession, silver: Silver, since: datetime) -> set[date]:
    """Days touched by any Iceberg commit after ``since`` to bronze or silver ``events`` (or silver's quarantine),
    whoever made it: a pipeline run, a maintenance job, or a fat-fingered ``DELETE`` (Break it, Module 6: a manual
    delete leaves no trace in Dagster's event log, so the nightly run missed it).

    Reads metadata only: the manifest entries (added = 1, deleted = 2) written by the newer snapshots carry each data
    file's partition, ``day(created_at)``. Snapshots expire after 7 days (maintenance), so this stays small.
    Not covered: bronze's quarantine table is unpartitioned (it changes with bronze ``events`` in the same batch;
    a manual edit to it alone waits for the weekly full sweep)."""
    stamp = _utc(since).astimezone(UTC).replace(tzinfo=None)
    days: set[date] = set()
    for table in (silver.bronze.events, silver.table("events"), silver.table("events_quarantine")):
        if not table_exists(spark, table):
            continue
        rows = spark.sql(f"""
            SELECT DISTINCT e.data_file.partition.created_at_day AS d
            FROM {table}.all_entries e JOIN {table}.snapshots s ON e.snapshot_id = s.snapshot_id
            WHERE s.committed_at > timestamp'{stamp:%Y-%m-%d %H:%M:%S.%f}'""").collect()
        days |= {r["d"] for r in rows if r["d"] is not None}
    return days
