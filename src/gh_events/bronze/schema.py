"""The bronze tables' shape and where everything lives (ADR-0006, ADR-0007, ADR-0008, ADR-0009)."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from gh_events.ingest.storage import is_s3, join

CATALOG = "local"  # Spark catalog name; also the catalog name stored in the SQLite catalog file

# What the envelope looks like, 2015–2024 (profiled 2026-12-23). Anything else goes to `_rescued`.
KNOWN_TOP = ("id", "type", "actor", "repo", "org", "payload", "public", "created_at")
KNOWN_SUB = {
    "actor": ("id", "login", "display_login", "gravatar_id", "url", "avatar_url"),  # display_login: 2016+
    "repo": ("id", "name", "url"),
    "org": ("id", "login", "gravatar_id", "url", "avatar_url"),
}

TARGET_FILE_BYTES = 512 * 1024 * 1024  # ADR-0007 (Iceberg's Java writer measures real on-disk bytes)
ADVISORY_PARTITION_BYTES = 3 * TARGET_FILE_BYTES  # measured: shuffle bytes ≈ 3× zstd Parquet (2024 day)
SNAPSHOT_MAX_AGE_MS = 7 * 24 * 3600 * 1000  # ADR-0007: 7 days of time travel

TABLE_PROPERTIES = {
    "format-version": "2",
    "write.target-file-size-bytes": str(TARGET_FILE_BYTES),
    "write.parquet.compression-codec": "zstd",
    "write.distribution-mode": "hash",  # cluster rows by partition before writing: fewer, bigger files
    # Spark sizes write tasks by shuffle bytes, which are bigger than the zstd Parquet they become (calibrated on a 2024 day)
    "write.spark.advisory-partition-size-bytes": str(ADVISORY_PARTITION_BYTES),
    "history.expire.max-snapshot-age-ms": str(SNAPSHOT_MAX_AGE_MS),
    # Every commit writes a new metadata.json listing all retained snapshots (~1.6 kB each). Kept forever by default,
    # a full backfill (thousands of commits within the 7-day window) would leave tens of GB of old metadata files.
    # Time travel reads the snapshots in the *current* file, so old files are only needed for a short history.
    "write.metadata.delete-after-commit.enabled": "true",
    "write.metadata.previous-versions-max": "100",
}


def _sub_ddl(obj: str) -> str:
    return "STRUCT<" + ", ".join(f"{k}: {'BIGINT' if k == 'id' else 'STRING'}" for k in KNOWN_SUB[obj]) + ">"


EVENTS_COLUMNS = f"""
    id STRING COMMENT 'as the source sends it (a string of digits); cast in silver',
    type STRING,
    created_at TIMESTAMP COMMENT 'event time, UTC; partition source',
    public BOOLEAN,
    actor {_sub_ddl("actor")},
    repo {_sub_ddl("repo")},
    org {_sub_ddl("org")} COMMENT 'NULL when the event has no org',
    payload STRING COMMENT 'JSON text, parsed per event type in silver',
    _rescued STRING COMMENT 'JSON of keys not in this schema (top level or inside actor/repo/org); NULL if none',
    _source_hour TIMESTAMP COMMENT 'raw file hour this row came from; unit of re-runs',
    _source_line BIGINT COMMENT '1-based line in the decompressed raw file (ADR-0010)',
    _source_sha256 STRING COMMENT 'SHA-256 of that raw file (raw manifest)',
    _ingested_at TIMESTAMP COMMENT 'when bronze wrote the row'
"""

QUARANTINE_COLUMNS = """
    line STRING COMMENT 'the raw line, unchanged',
    reason STRING,
    _source_hour TIMESTAMP,
    _source_line BIGINT COMMENT '1-based line in the decompressed raw file (ADR-0010)',
    _source_sha256 STRING,
    _ingested_at TIMESTAMP
"""


@dataclass(frozen=True)
class Bronze:
    """Names and paths for one bronze environment. The CLI derives it from ``--root``; tests make their own."""

    raw_root: str | Path  # storage root holding raw/ and manifest/ (gh-ingest's --root); a path or s3://bucket
    lakehouse: str | Path  # catalog.db (local only), warehouse/, checkpoints/
    namespace: str = "bronze"

    @property
    def events(self) -> str:
        return f"{CATALOG}.{self.namespace}.events"

    @property
    def quarantine(self) -> str:
        return f"{CATALOG}.{self.namespace}.events_quarantine"

    @property
    def checkpoint(self) -> str | Path:
        # In the cloud it must live in S3: the container's disk dies with the task, and a lost checkpoint
        # would make the next run re-read every raw file.
        return join(self.lakehouse, "checkpoints", self.namespace, "events")

    @property
    def raw_glob(self) -> str:
        return str(join(self.raw_root, "raw", "gharchive", "date=*", "hour=*", "*.json.gz"))

    @classmethod
    def from_root(cls, root: str | Path) -> Bronze:
        root = str(root).rstrip("/") if is_s3(root) else Path(root)
        return cls(raw_root=root, lakehouse=join(root, "lakehouse"))


def create_tables(spark, bronze: Bronze) -> None:
    props = ", ".join(f"'{k}' = '{v}'" for k, v in TABLE_PROPERTIES.items())
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.{bronze.namespace}")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {bronze.events} ({EVENTS_COLUMNS}) USING iceberg
                  PARTITIONED BY (days(created_at)) TBLPROPERTIES ({props})""")
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {bronze.quarantine} ({QUARANTINE_COLUMNS}) USING iceberg TBLPROPERTIES ({props})"
    )
    for table in (bronze.events, bronze.quarantine):  # existing tables get property changes too (idempotent)
        spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ({props})")
        # ADR-0010 added _source_line: tables made before it get the column (metadata only; old rows read NULL
        # until their hours are rebuilt)
        if "_source_line" not in spark.table(table).columns:
            spark.sql(
                f"ALTER TABLE {table} ADD COLUMN _source_line BIGINT "
                f"COMMENT '1-based line in the decompressed raw file (ADR-0010)' AFTER _source_hour"
            )
