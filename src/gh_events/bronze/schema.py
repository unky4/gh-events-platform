"""The bronze table's shape: columns, partitioning and table properties (ADR-0006, ADR-0007, ADR-0008).

Field ids are fixed here once: Iceberg tracks columns by id, so renames and additions later are safe.
"""

from __future__ import annotations

from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import DayTransform
from pyiceberg.types import BooleanType, LongType, NestedField, StringType, StructType, TimestamptzType

NAMESPACE = "bronze"
EVENTS = f"{NAMESPACE}.events"
QUARANTINE = f"{NAMESPACE}.events_quarantine"

# What the envelope looks like, 2015–2024 (profiled 2026-12-23). Anything else goes to `_rescued`.
KNOWN_TOP = ("id", "type", "actor", "repo", "org", "payload", "public", "created_at")
KNOWN_SUB = {
    "actor": ("id", "login", "display_login", "gravatar_id", "url", "avatar_url"),  # display_login: 2016+
    "repo": ("id", "name", "url"),
    "org": ("id", "login", "gravatar_id", "url", "avatar_url"),
}

TARGET_FILE_BYTES = 512 * 1024 * 1024  # ADR-0007: ~512 MB of Parquet on disk
# PyIceberg 0.12 measures write.target-file-size-bytes in *in-memory Arrow* bytes, not Parquet bytes
# (a documented proxy, apache/iceberg-python#2998). Bronze rows are ~10x larger in Arrow than in Parquet
# (measured: one 2024 hour, 980 MB vs 96 MB), so the property is set 10x higher to get ~512 MB files.
# Only our code writes this table; revisit when PyIceberg measures on-disk bytes.
ARROW_TO_PARQUET = 10
WRITER_TARGET_BYTES = TARGET_FILE_BYTES * ARROW_TO_PARQUET
SNAPSHOT_MAX_AGE_MS = 7 * 24 * 3600 * 1000  # ADR-0007: 7 days of time travel

TABLE_PROPERTIES = {
    "write.target-file-size-bytes": str(WRITER_TARGET_BYTES),
    "write.parquet.compression-codec": "zstd",
    "history.expire.max-snapshot-age-ms": str(SNAPSHOT_MAX_AGE_MS),
}


def _f(field_id: int, name: str, type_, doc: str | None = None) -> NestedField:
    return NestedField(field_id, name, type_, required=False, doc=doc)


def _struct(first_id: int, obj: str) -> StructType:
    fields = []
    for i, key in enumerate(KNOWN_SUB[obj]):
        fields.append(_f(first_id + i, key, LongType() if key == "id" else StringType()))
    return StructType(*fields)


EVENTS_SCHEMA = Schema(
    _f(1, "id", StringType(), "as the source sends it (a string of digits); cast in silver"),
    _f(2, "type", StringType()),
    _f(3, "created_at", TimestamptzType(), "event time, UTC; partition source"),
    _f(4, "public", BooleanType()),
    _f(5, "actor", _struct(100, "actor")),
    _f(6, "repo", _struct(110, "repo")),
    _f(7, "org", _struct(120, "org"), "NULL when the event has no org"),
    _f(8, "payload", StringType(), "JSON text, parsed per event type in silver"),
    _f(9, "_rescued", StringType(), "JSON of keys not in this schema (top level or inside actor/repo/org); NULL if none"),
    _f(10, "_source_hour", TimestamptzType(), "raw file hour this row came from; unit of re-runs"),
    _f(11, "_source_sha256", StringType(), "SHA-256 of that raw file (raw manifest)"),
    _f(12, "_ingested_at", TimestamptzType(), "when bronze wrote the row"),
)

EVENTS_PARTITION_SPEC = PartitionSpec(
    PartitionField(source_id=3, field_id=1000, transform=DayTransform(), name="created_day")
)

QUARANTINE_SCHEMA = Schema(
    _f(1, "line", StringType(), "the raw line, unchanged"),
    _f(2, "reason", StringType()),
    _f(3, "_source_hour", TimestamptzType()),
    _f(4, "_source_sha256", StringType()),
    _f(5, "_ingested_at", TimestamptzType()),
)

EVENTS_ARROW = EVENTS_SCHEMA.as_arrow()
QUARANTINE_ARROW = QUARANTINE_SCHEMA.as_arrow()
