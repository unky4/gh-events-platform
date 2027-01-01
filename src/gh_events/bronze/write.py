"""Raw files → bronze tables (ADR-0009).

``build``   Structured Streaming, ``trigger(availableNow=True)``: each run processes only raw files the
            checkpoint hasn't seen, then stops. A batch job with streaming bookkeeping.
``rebuild`` the same batch logic for chosen hours (republished or repaired raw files).

``process_batch`` is the one function behind both. For a batch of raw lines it:
1. parses every line into a bronze row or a quarantined line (``parse.py``),
2. joins each hour's SHA-256 and line count from the raw manifest; an hour without a ``done`` record fails the batch,
3. checks that the number of lines read per hour equals the manifest's line count; a mismatch fails the batch
   (raw was validated when it landed, so a mismatch means raw changed underneath us: a human must look),
   and numbers every line (``_source_line``, ADR-0010, see ``_check_contiguous``),
4. replaces those hours in both tables with Write-Audit-Publish on an Iceberg branch (``_replace_hours``):
   delete the hours and append the new rows on a branch, then fast-forward ``main`` in one atomic switch.
   A batch retried after a crash rewrites the same hours instead of duplicating them.

Why not simpler: Iceberg's ``writeTo().overwrite(filter)`` only drops *whole files*, and a day file holds rows from
several source hours (stray events from the next day's 00 file), so Iceberg refuses it. A single ``MERGE`` works but
joins millions of new rows on 24 hour keys: a skewed join (out of memory, then ~460 s for a re-run of one day).

A crash between the two tables leaves quarantine one step behind; the retried batch (the checkpoint was not
advanced) rewrites both.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from datetime import UTC, datetime

from pyspark import StorageLevel
from pyspark.errors import StreamingQueryException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from gh_events.bronze.parse import parse_lines
from gh_events.bronze.schema import CATALOG, Bronze, create_tables
from gh_events.ingest import keys
from gh_events.ingest.ingest import read_record
from gh_events.ingest.models import Status
from gh_events.ingest.storage import open_storage

log = logging.getLogger(__name__)

MAX_FILES_PER_BATCH = 24  # ~one day of raw files per commit
MAX_FILE_AGE = "36500d"  # Spark's default (7 d, relative to the newest file) would silently skip restored old files


class BatchFailed(RuntimeError):
    """The batch can't be written safely; nothing was committed for it."""


def _manifest_facts(spark: SparkSession, bronze: Bronze, hours: list[datetime]) -> DataFrame:
    storage = open_storage(bronze.raw_root)
    rows = []
    for hour in hours:
        r = read_record(storage, hour.replace(tzinfo=UTC))
        if r is None or r.status is not Status.DONE:
            raise BatchFailed(
                f"{hour:%Y-%m-%dT%H}: raw file present but manifest says "
                f"{r.status if r else 'nothing'}; re-run once ingestion has recorded it"
            )
        rows.append((hour, r.sha256, r.line_count))
    return spark.createDataFrame(rows, "_source_hour timestamp, _source_sha256 string, expected_lines bigint")


EVENT_COLS = (
    "id",
    "type",
    "created_at",
    "public",
    "actor",
    "repo",
    "org",
    "payload",
    "_rescued",
    "_source_hour",
    "_source_line",
    "_source_sha256",
    "_ingested_at",
)
QUARANTINE_COLS = ("line", "reason", "_source_hour", "_source_line", "_source_sha256", "_ingested_at")


def _check_contiguous(counts: dict) -> None:
    """``_source_line`` = read position − the file's first position + 1 is right only if each file's lines sit
    contiguously in one task (a gzip file is never split; Spark may pack several small files into one task, one
    after another). Then positions span exactly ``lines`` values. Anything else fails loudly, never writes
    wrong line numbers."""
    for hour, c in counts.items():
        if c["last_pos"] - c["first_pos"] + 1 != c["lines"]:
            raise BatchFailed(
                f"{hour:%Y-%m-%dT%H}: its lines were not read contiguously, so line numbers "
                f"can't be derived (ADR-0010); this needs a code fix, not a re-run"
            )


# ADR-0022: more than this share of an hour's lines quarantined (and at least QUARANTINE_MIN of them) means our
# parser is wrong, not the source: block the batch instead of publishing a mostly-quarantined hour. Measured before
# setting it: 0 quarantined lines in every batch of 2015-01 → 2018-08.
QUARANTINE_MAX_SHARE = 0.001
QUARANTINE_MIN = 10


def _check_quarantine_share(counts: dict) -> None:
    bad = [
        (h, c["quarantined"], c["lines"])
        for h, c in sorted(counts.items())
        if c["quarantined"] >= QUARANTINE_MIN and c["quarantined"] > QUARANTINE_MAX_SHARE * c["lines"]
    ]
    if bad:
        detail = ", ".join(f"{h:%Y-%m-%dT%H} {q}/{n}" for h, q, n in bad)
        raise BatchFailed(
            f"too many quarantined lines ({detail}; limit {QUARANTINE_MAX_SHARE:.1%}): probably a "
            f"parsing bug; nothing published. Check a few of the raw lines against bronze/parse.py"
        )


WRITE_BRANCH = "bronze_write"


def _ts(h: datetime) -> str:
    return f"TIMESTAMP '{h:%Y-%m-%d %H:%M:%S}'"


def _replace_hours(new_rows: DataFrame, table: str, hours: list[datetime]) -> None:
    """Delete every row of ``hours`` in ``table`` and insert ``new_rows``, published as one atomic switch.

    Write-Audit-Publish with an Iceberg branch: both steps go to a branch, then ``main`` is fast-forwarded to it.
    Readers of ``main`` see the old hours or the new ones, never a gap. If ``main`` moved meanwhile (e.g.
    compaction committed), the fast-forward fails and the batch is retried later: abort on conflict, as ADR-0007.
    """
    session = new_rows.sparkSession  # inside foreachBatch this is the batch's own session
    ident = table.removeprefix(f"{CATALOG}.")
    if session.sql(f"SELECT count(*) AS n FROM {table}.snapshots").collect()[0]["n"] == 0:
        new_rows.writeTo(table).append()  # brand-new table: nothing to replace, a plain append is atomic
        return
    branch = f"{table}.branch_{WRITE_BRANCH}"
    session.sql(f"ALTER TABLE {table} DROP BRANCH IF EXISTS {WRITE_BRANCH}")  # leftover of a crashed run
    session.sql(f"ALTER TABLE {table} CREATE BRANCH {WRITE_BRANCH}")
    session.sql(f"DELETE FROM {branch} WHERE _source_hour IN ({', '.join(_ts(h) for h in hours)})")
    new_rows.writeTo(branch).append()
    try:
        session.sql(f"CALL {CATALOG}.system.fast_forward(table => '{ident}', branch => 'main', to => '{WRITE_BRANCH}')")
    except Exception as e:
        if "is not an ancestor" not in str(e):
            raise
        # Another commit (e.g. compaction) landed on main after the branch was made. Nothing was published;
        # the branch is dropped by the next run, which branches from the new main (Break it, exp. 4).
        raise BatchFailed(
            f"{table}: main changed while this batch was writing (a concurrent commit such as "
            f"compaction); nothing was published, re-run the same command"
        ) from None
    session.sql(f"ALTER TABLE {table} DROP BRANCH {WRITE_BRANCH}")


def _hour_counts(parsed: DataFrame) -> dict:
    """Per source hour: lines, quarantined, rescued, read-position range. The first action on the batch, so an
    unreadable raw file (truncated or damaged gzip at rest) fails here: say so instead of Spark's generic error."""
    try:
        return {
            r["_source_hour"]: r
            for r in parsed.groupBy("_source_hour")
            .agg(
                F.count("*").alias("lines"),
                F.count("reason").alias("quarantined"),
                F.count(F.when(F.col("reason").isNull(), F.col("_rescued"))).alias("rescued"),
                F.min("_read_pos").alias("first_pos"),
                F.max("_read_pos").alias("last_pos"),
            )
            .collect()
        }
    except Exception as e:  # noqa: BLE001 - re-raised as BatchFailed or unchanged
        text = str(e)
        if "FAILED_READ_FILE" in text or "EOFException" in text or "ZipException" in text:
            path = text.split("reading file ", 1)[-1].split(" ", 1)[0].rstrip(".") if "reading file " in text else "?"
            raise BatchFailed(
                f"unreadable raw file {path} (truncated or damaged on disk); nothing published. "
                f"Run `gh-ingest scrub` on that hour, then `gh-ingest quarantine` to re-download it"
            ) from None
        raise


def process_batch(spark: SparkSession, bronze: Bronze, lines: DataFrame, batch_id: int | str | None = None) -> dict:
    """Write one batch of raw lines (columns ``value``, ``_source_file``). Returns per-batch counts."""
    # Cached on local disk (spark.local.dir), not in the JVM heap: a day's parse is several GB, and
    # in memory it competed with the write tasks and ran the driver out of heap (Break it, exp. 3).
    parsed = parse_lines(lines).persist(StorageLevel.DISK_ONLY)
    try:
        counts = _hour_counts(parsed)
        if not counts:
            return {"hours": 0, "rows": 0, "quarantined": 0, "rescued": 0, "source_hours": []}
        hours = sorted(counts)
        facts = _manifest_facts(spark, bronze, hours)
        for f in facts.collect():
            got = counts[f["_source_hour"]]["lines"]
            if got != f["expected_lines"]:
                raise BatchFailed(
                    f"{f['_source_hour']:%Y-%m-%dT%H}: read {got} lines, raw manifest says "
                    f"{f['expected_lines']}; run `gh-ingest scrub` on that hour"
                )
        _check_contiguous(counts)
        _check_quarantine_share(counts)
        first_pos = spark.createDataFrame(
            [(h, counts[h]["first_pos"]) for h in hours], "_source_hour timestamp, _first_pos bigint"
        )

        now = F.lit(datetime.now(UTC).replace(tzinfo=None)).cast("timestamp")
        enriched = (
            parsed.join(F.broadcast(facts.drop("expected_lines")), "_source_hour")
            .join(F.broadcast(first_pos), "_source_hour")
            .withColumn("_source_line", F.col("_read_pos") - F.col("_first_pos") + 1)
        )
        _replace_hours(
            enriched.where(F.col("reason").isNull()).select(*EVENT_COLS[:-1], now.alias("_ingested_at")),
            bronze.events,
            hours,
        )
        _replace_hours(
            enriched.where(F.col("reason").isNotNull()).select(*QUARANTINE_COLS[:-1], now.alias("_ingested_at")),
            bronze.quarantine,
            hours,
        )

        total_q = sum(c["quarantined"] for c in counts.values())
        for hour in hours:
            c = counts[hour]
            if c["quarantined"]:
                log.warning("bronze: %s: %d line(s) quarantined", f"{hour:%Y-%m-%dT%H}", c["quarantined"])
            if c["rescued"]:
                log.warning("bronze: %s: %d row(s) with rescued (unknown) fields", f"{hour:%Y-%m-%dT%H}", c["rescued"])
        result = {
            "hours": len(hours),
            "rows": sum(c["lines"] for c in counts.values()) - total_q,
            "quarantined": total_q,
            "rescued": sum(c["rescued"] for c in counts.values()),
            "source_hours": hours,
        }
        log.info(
            "batch %s: %d hour(s) %s → %s, %d rows, %d quarantined",
            batch_id,
            result["hours"],
            f"{hours[0]:%Y-%m-%dT%H}",
            f"{hours[-1]:%Y-%m-%dT%H}",
            result["rows"],
            total_q,
        )
        return result
    finally:
        parsed.unpersist(blocking=True)


def _with_source(df: DataFrame) -> DataFrame:
    return df.select("value", F.col("_metadata.file_path").alias("_source_file"))


def build(
    spark: SparkSession,
    bronze: Bronze,
    max_files_per_batch: int = MAX_FILES_PER_BATCH,
    on_batch: Callable[[list[datetime]], None] | None = None,
) -> None:
    """Process every raw file the checkpoint hasn't seen yet, then stop.

    ``on_batch(hours)`` runs after each batch is published, with the source hours it replaced (used to build silver
    days as soon as bronze has them). It runs before the checkpoint advances: if the process dies inside it, the
    batch is re-processed on restart, which replaces the same hours (idempotent).
    """

    def run(df, batch_id):
        result = process_batch(spark, bronze, df, batch_id)
        if on_batch and result["source_hours"]:
            on_batch(result["source_hours"])

    create_tables(spark, bronze)
    stream = (
        spark.readStream.format("text")
        .option("maxFilesPerTrigger", max_files_per_batch)
        .option("maxFileAge", MAX_FILE_AGE)
        .load(bronze.raw_glob)
    )
    query = (
        _with_source(stream)
        .writeStream.foreachBatch(run)
        .option("checkpointLocation", str(bronze.checkpoint))
        .trigger(availableNow=True)
        .start()
    )
    try:
        query.awaitTermination()
    except StreamingQueryException as e:  # an error inside foreachBatch arrives wrapped; the batch was not committed
        cause = str(e)
        reason = (
            cause.split("BatchFailed: ", 1)[-1].splitlines()[0] if "BatchFailed" in cause else cause.splitlines()[0]
        )
        raise BatchFailed(reason) from e


def rebuild(spark: SparkSession, bronze: Bronze, hours: list[datetime]) -> dict:
    """Re-process chosen hours from raw (e.g. a republished file the checkpoint won't pick up again).

    One batch per day of raw files, like ``build``: spill and memory stay bounded by a day, and each day is
    published on its own. A failure stops the rebuild; days already published stay (re-running is safe).
    """
    create_tables(spark, bronze)
    storage = open_storage(bronze.raw_root)
    by_day: dict = {}
    for h in hours:
        if storage.exists(keys.raw_key(h)):
            by_day.setdefault(h.date(), []).append(str(storage.path(keys.raw_key(h))))
    total = {"hours": 0, "rows": 0, "quarantined": 0, "rescued": 0}
    for i, (day, paths) in enumerate(sorted(by_day.items()), 1):
        r = process_batch(
            spark,
            bronze,
            _with_source(spark.read.format("text").load(paths)),
            batch_id=f"rebuild {day} [{i}/{len(by_day)}]",
        )
        for k in total:
            total[k] += r[k]
    return total
