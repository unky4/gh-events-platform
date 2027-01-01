"""Raw lines → bronze rows or quarantined lines, as Spark DataFrames (ADR-0008, ADR-0009).

Input: a DataFrame of raw lines with ``value`` (the line) and ``_source_file`` (its path), straight from the scan.
Output: one DataFrame with every line, carrying either the typed columns or a quarantine ``reason``, plus
``_read_pos``: a read-order position from which ``write.py`` derives each line's number (ADR-0010).

Quarantine reasons, first match wins: empty line, invalid JSON (or not a JSON object), missing id/type/created_at,
uncastable created_at, uncastable value (a present value that doesn't fit its column type; a JSON null is fine).
Unknown keys (top level, or inside actor/repo/org) go to ``_rescued`` as JSON, never silently dropped.

Cost: the common path tokenizes each line twice (top-level keys, envelope); actor/repo/org are read as raw text
and parsed from those small strings. The rescue map, which re-serializes values, is built only for rows that
really have unknown keys. (A first version built it for every row: ~190 s instead of ~40 s per 2024 day.)
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from gh_events.bronze.schema import KNOWN_SUB, KNOWN_TOP

_HOUR_RE = r"date=(\d{4}-\d{2}-\d{2})/hour=(\d{2})/"
_CORRUPT = "_corrupt"
_OPTS = {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": _CORRUPT}

# Top level: actor/repo/org/payload as raw JSON text (a StringType field keeps a nested object as its JSON text)
_TOP = T.StructType(
    [
        T.StructField("id", T.StringType()),
        T.StructField("type", T.StringType()),
        T.StructField("created_at", T.StringType()),
        T.StructField("public", T.BooleanType()),
        *(T.StructField(obj, T.StringType()) for obj in KNOWN_SUB),
        T.StructField("payload", T.StringType()),
        T.StructField(_CORRUPT, T.StringType()),
    ]
)
_SUB = {
    obj: T.StructType(
        [
            *(T.StructField(k, T.LongType() if k == "id" else T.StringType()) for k in keys),
            T.StructField(_CORRUPT, T.StringType()),
        ]
    )
    for obj, keys in KNOWN_SUB.items()
}


def source_hour(path: Column) -> Column:
    """``.../date=2024-03-14/hour=05/...`` → 2024-03-14 05:00 UTC (the session time zone is UTC)."""
    return F.to_timestamp(
        F.concat(F.regexp_extract(path, _HOUR_RE, 1), F.lit(" "), F.regexp_extract(path, _HOUR_RE, 2), F.lit(":00:00"))
    )


def _unknown_values(json_text: Column, unknown_keys: Column) -> Column:
    """{key: value-as-text} of the unknown keys; evaluated only where there are some (see the CASE in _rescued)."""
    return F.map_filter(F.from_json(json_text, "map<string,string>"), lambda k, v: F.array_contains(unknown_keys, k))


def _rescued(value: Column, top_keys: Column, sub_text: dict[str, Column]) -> Column:
    parts = {}
    unknown = F.array_except(top_keys, F.array(*map(F.lit, KNOWN_TOP)))
    parts["top"] = F.when(F.size(unknown) > 0, _unknown_values(value, unknown))
    for obj, keys in KNOWN_SUB.items():
        sub_unknown = F.array_except(F.json_object_keys(sub_text[obj]), F.array(*map(F.lit, keys)))
        parts[obj] = F.when(F.size(sub_unknown) > 0, _unknown_values(sub_text[obj], sub_unknown))
    packed = F.to_json(F.struct(*(m.alias(name) for name, m in parts.items())))
    return F.when(packed == "{}", None).otherwise(packed)  # to_json drops NULL fields; nothing unknown → NULL


def parse_lines(lines: DataFrame) -> DataFrame:
    top, keys = F.col("top"), F.col("top_keys")
    sub_text = {obj: top[obj] for obj in KNOWN_SUB}
    sub = {obj: F.from_json(top[obj], _SUB[obj], _OPTS) for obj in KNOWN_SUB}
    created_at = F.try_to_timestamp(top["created_at"])  # Spark 4 is ANSI: to_timestamp would raise on bad input
    uncastable = top[_CORRUPT].isNotNull()
    for obj in KNOWN_SUB:
        uncastable = uncastable | sub[obj][_CORRUPT].isNotNull()
    reason = (
        F.when(F.col("value") == "", "empty line")
        .when(keys.isNull(), "invalid JSON")  # json_object_keys is NULL for invalid JSON and for non-objects
        .when(top["id"].isNull(), "missing id")
        .when(top["type"].isNull(), "missing type")
        .when(top["created_at"].isNull(), "missing created_at")
        .when(created_at.isNull(), "uncastable created_at")
        .when(uncastable, "uncastable value")
    )
    structs = {
        obj: F.when(sub_text[obj].isNotNull(), F.struct(*(sub[obj][k].alias(k) for k in KNOWN_SUB[obj])))
        for obj in KNOWN_SUB
    }
    return (
        lines
        # Must be the first step after the scan: inside one task the id rises by exactly 1 per row, in read order,
        # and a gzip file is never split across tasks. See write.process_batch for how it becomes a line number.
        .withColumn("_read_pos", F.monotonically_increasing_id())
        .withColumn("top_keys", F.json_object_keys("value"))
        .withColumn("top", F.from_json("value", _TOP, _OPTS))
        .withColumn("_source_hour", source_hour(F.col("_source_file")))
        .select(
            F.when(reason.isNotNull(), F.col("value")).alias("line"),  # raw text kept only where quarantine needs it
            reason.alias("reason"),
            top["id"].alias("id"),
            top["type"].alias("type"),
            created_at.alias("created_at"),
            top["public"].alias("public"),
            *(structs[obj].alias(obj) for obj in KNOWN_SUB),
            top["payload"].alias("payload"),
            F.when(reason.isNull(), _rescued(F.col("value"), keys, sub_text)).alias("_rescued"),
            "_source_hour",
            "_read_pos",
        )
    )
