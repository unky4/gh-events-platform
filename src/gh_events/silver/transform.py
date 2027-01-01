"""One bronze day → the silver DataFrames of that day (ADR-0011, ADR-0012, ADR-0013). Nothing is written here.

1. dedup: one row per ``event_id``; the surviving copy is the first by (source hour, raw line), so every
   re-run keeps the same copy. Ids that aren't integers go to quarantine. Duplicates and conflicting copies
   (same id, different content) are counted. Duplicates are rare (~1 in 1.5M), so ``losing_copies`` finds the
   copies to drop from three narrow columns (Parquet reads only those), and ``survivors`` filters those few
   positions out with a broadcast anti-join. A window over every row shuffled whole payloads: 89 s of 333 s on
   a real day; a second full read for the statistics cost another 44 s.
2. ``events``: the typed envelope for every event, any type.
3. ``map_type``: per in-scope type, parse the payload once with a schema covering all its versions, decide the
   version from the payload's shape (key presence, first matching rule), extract the contract's fields.
   A row matching no version, or whose extracted values don't have the contract's JSON types, is kept with
   ``_mapping_version = 'unknown'`` and NULL payload columns; the transient ``_drift`` column says why.
4. ``payload_paths``: the payload keys seen per type (two levels), for the 30-day baseline (ADR-0012), on a
   deterministic 1-in-``PATH_SAMPLE`` sample of event ids: the baseline is informational, and a key the source
   rolls out appears in thousands of rows a day (full parse: 50 s per day, sample: a tenth of that).
"""

from __future__ import annotations

from datetime import date, datetime, time, timedelta

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from gh_events.silver.contract import Child, EventType

UNKNOWN = "unknown"
PATH_SAMPLE = 10
_CORRUPT = "_corrupt"
LINEAGE_COLS = ("_source_hour", "_source_line", "_source_sha256", "_bronze_input_hash")
SHARED_COLS = ("event_id", "created_at", "repo_id", "actor_id")


def day_bounds(day: date) -> tuple[datetime, datetime]:
    start = datetime.combine(day, time())
    return start, start + timedelta(days=1)


def in_day(day: date, col: str = "created_at") -> Column:
    start, end = day_bounds(day)
    return (F.col(col) >= F.lit(start)) & (F.col(col) < F.lit(end))


def input_hash_expr() -> Column:
    """Aggregate: a hash of the sorted set of (source hour, raw SHA-256) behind some bronze rows.
    The same expression plans stale days over all of bronze and stamps a day's rows, so the two always agree."""
    item = F.concat(F.date_format("_source_hour", "yyyy-MM-dd'T'HH"), F.lit(":"), F.col("_source_sha256"))
    return F.sha2(F.concat_ws("\n", F.array_sort(F.collect_set(item))), 256)


def keyed(bronze_day: DataFrame) -> DataFrame:
    return bronze_day.withColumn("event_id", F.expr("try_cast(id AS BIGINT)"))


def quarantined(keyed_day: DataFrame) -> DataFrame:
    """Rows whose id isn't an integer: they can't be deduplicated or joined, so they wait here with file and line."""
    return keyed_day.where(F.col("event_id").isNull()).select(
        "id", "created_at", F.lit("uncastable event_id").alias("reason"), *LINEAGE_COLS
    )


def losing_copies(keyed_day: DataFrame) -> DataFrame:
    """(event_id, source hour, raw line) of every copy that is *not* the first by (hour, line). Small: collect it."""
    narrow = keyed_day.where(F.col("event_id").isNotNull()).select("event_id", "_source_hour", "_source_line")
    dup_ids = narrow.groupBy("event_id").agg(F.count("*").alias("n")).where(F.col("n") > 1).select("event_id")
    first_copy = Window.partitionBy("event_id").orderBy("_source_hour", "_source_line")
    return (
        narrow.join(dup_ids, "event_id", "left_semi")
        .withColumn("_copy", F.row_number().over(first_copy))
        .where(F.col("_copy") > 1)
        .drop("_copy")
    )


_LOSERS_SCHEMA = "event_id bigint, _source_hour timestamp, _source_line bigint"


def survivors(ok: DataFrame, losers: list) -> DataFrame:
    """``ok`` (keyable rows) minus the losing copies: one row per event_id."""
    if not losers:
        return ok
    drop = F.broadcast(ok.sparkSession.createDataFrame(losers, _LOSERS_SCHEMA).drop("event_id"))
    return ok.join(drop, ["_source_hour", "_source_line"], "left_anti")


def duplicate_stats(ok: DataFrame, losers: list) -> dict:
    """Copies dropped, and ids whose copies differ in content (then "keep the first" is no longer harmless)."""
    if not losers:
        return {"duplicates_dropped": 0, "conflicting_ids": 0}
    content = F.sha2(
        F.to_json(F.struct("type", "created_at", "public", "actor", "repo", "org", "payload", "_rescued")), 256
    )
    ids = sorted({r["event_id"] for r in losers})
    conflicting = (
        ok.where(F.col("event_id").isin(ids))
        .groupBy("event_id")
        .agg(F.count_distinct(content).alias("versions"))
        .where(F.col("versions") > 1)
        .count()
    )
    return {"duplicates_dropped": len(losers), "conflicting_ids": conflicting}


def events(survivors: DataFrame) -> DataFrame:
    return survivors.select(
        "event_id",
        F.col("type").alias("event_type"),
        "created_at",
        F.col("actor.id").alias("actor_id"),
        F.col("actor.login").alias("actor_login"),
        F.col("repo.id").alias("repo_id"),
        F.col("repo.name").alias("repo_name"),
        F.col("org.id").alias("org_id"),
        F.col("org.login").alias("org_login"),
        F.col("public").alias("is_public"),
        *LINEAGE_COLS,
    )


# --- per-type mapping ------------------------------------------------------------------------------------


def _has(path: str) -> Column:
    """The payload has this key (dotted path), whatever its value."""
    parent, _, leaf = path.rpartition(".")
    obj = F.col("payload") if not parent else F.get_json_object("payload", f"$.{parent}")
    return F.coalesce(F.array_contains(F.json_object_keys(obj), leaf), F.lit(False))


def _version(t: EventType) -> Column:
    expr = None
    for v in t.versions:
        cond = F.lit(True)
        for p in v.require:
            cond = cond & _has(p)
        for p in v.forbid:
            cond = cond & ~_has(p)
        expr = F.when(cond, v.name) if expr is None else expr.when(cond, v.name)
    return expr.otherwise(UNKNOWN)


def _get(root: Column, path: str) -> Column:
    for part in path.split("."):
        root = root[part]
    return root


def _value(raw: Column, typ: str) -> Column:
    if typ == "timestamp":
        return F.try_to_timestamp(raw)
    if typ == "present":
        return raw.isNotNull()
    return raw


def _timestamp_failed(raw: Column) -> Column:
    return raw.isNotNull() & F.try_to_timestamp(raw).isNull()


# Columns computed in code: the 2026 PR shape has a separate `merged` action and no merged_at (ADR-0012).
def _derive_pull_request(cols: dict[str, Column]) -> dict[str, Column]:
    merged_action = cols["action"] == "merged"
    payload_merged_at = cols["merged_at"]
    cols["merged_at"] = F.coalesce(payload_merged_at, F.when(merged_action, F.col("created_at")))
    cols["is_merged"] = F.coalesce(cols["is_merged"], F.when(merged_action, F.lit(True)))
    cols["merged_at_source"] = F.when(payload_merged_at.isNotNull(), "payload").when(merged_action, "event_time")
    return cols


DERIVED = {"pull_request_events": _derive_pull_request}


def map_type(survivors: DataFrame, t: EventType) -> tuple[DataFrame, dict[str, DataFrame]]:
    """→ (the type's table with a transient ``_drift`` column, {child table: DataFrame})."""
    schema = T.StructType(t.payload_schema().fields + [T.StructField(_CORRUPT, T.StringType())])
    p = F.col("_p")
    rows = (
        survivors.where(F.col("type") == t.name)
        .withColumn("_p", F.from_json("payload", schema, {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": _CORRUPT}))
        .withColumn("_shape", _version(t))
    )
    mismatch = p[_CORRUPT].isNotNull()
    for f in t.fields:
        if f.type == "timestamp":
            mismatch = mismatch | _timestamp_failed(_get(p, f.path))
    rows = rows.withColumn(
        "_drift", F.when(F.col("_shape") == UNKNOWN, "unknown_shape").when(mismatch, "type_mismatch")
    ).withColumn("_mapping_version", F.when(F.col("_drift").isNull(), F.col("_shape")).otherwise(UNKNOWN))
    mapped = F.col("_mapping_version") != UNKNOWN

    cols = {f.name: _value(_get(p, f.path), f.type) for f in t.fields}
    if t.table in DERIVED:
        cols = DERIVED[t.table](cols)
    shared = [
        F.col("event_id"),
        F.col("created_at"),
        F.col("repo.id").alias("repo_id"),
        F.col("actor.id").alias("actor_id"),
    ]
    table = rows.select(
        *shared, *(F.when(mapped, c).alias(n) for n, c in cols.items()), "_mapping_version", *LINEAGE_COLS, "_drift"
    )
    children = {c.table: _child(rows.where(mapped), p, c, shared) for c in t.children}
    return table, children


def _child(rows: DataFrame, p: Column, c: Child, shared: list[Column]) -> DataFrame:
    exploded = rows.select(
        *shared, "_mapping_version", *LINEAGE_COLS, F.posexplode(_get(p, c.array)).alias("_pos", "_item")
    )
    item = F.col("_item")
    return exploded.select(
        *SHARED_COLS,
        (F.col("_pos") + 1).cast("int").alias("commit_position"),
        *(_value(_get(item, f.path), f.type).alias(f.name) for f in c.fields),
        "_mapping_version",
        *LINEAGE_COLS,
    )


# --- baseline profile ------------------------------------------------------------------------------------


def payload_paths(survivors: DataFrame, day: date) -> DataFrame:
    """Payload keys per type, two levels deep ("pull_request", "pull_request.title"), with row counts in the sample."""
    sample = survivors.where(F.col("event_id") % PATH_SAMPLE == 0)
    entries = sample.select("type", F.explode(F.map_entries(F.from_json("payload", "map<string,string>"))).alias("e"))
    top = entries.select("type", F.col("e.key").alias("path"))
    nested = entries.select(
        "type", F.explode(F.json_object_keys("e.value")).alias("sub"), F.col("e.key").alias("k")
    ).select("type", F.concat_ws(".", "k", "sub").alias("path"))
    return (
        top.unionByName(nested)
        .groupBy("type", "path")
        .agg(F.count("*").alias("n"))
        .select(F.lit(day).alias("day"), F.col("type").alias("event_type"), "path", "n")
    )
