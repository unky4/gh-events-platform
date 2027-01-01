"""Silver tables: names and columns, derived from the contract (ADR-0011, ADR-0012, ADR-0013).

Every data table is partitioned by ``day(created_at)`` and carries only deterministic lineage, so rebuilding a
day from the same bronze input gives identical rows. Run times live in ``runs``, never in data rows.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from gh_events.bronze.schema import CATALOG, TABLE_PROPERTIES, Bronze
from gh_events.silver.contract import SQL_TYPE, Contract, EventType

LINEAGE = """
    _source_hour TIMESTAMP COMMENT 'bronze/raw file hour of the surviving copy',
    _source_line BIGINT COMMENT 'raw line of the surviving copy (ADR-0010)',
    _source_sha256 STRING COMMENT 'SHA-256 of that raw file',
    _bronze_input_hash STRING COMMENT 'hash of the day''s (source hour, sha) set silver was built from (ADR-0013)'
"""

EVENTS = f"""
    event_id BIGINT, event_type STRING, created_at TIMESTAMP COMMENT 'event time, UTC; partition source',
    actor_id BIGINT, actor_login STRING COMMENT 'login at event time',
    repo_id BIGINT, repo_name STRING COMMENT 'name at event time',
    org_id BIGINT, org_login STRING, is_public BOOLEAN,
    {LINEAGE}
"""

# Per-type tables copy these so date filters prune partitions without a join (ADR-0011)
SHARED = "event_id BIGINT, created_at TIMESTAMP, repo_id BIGINT, actor_id BIGINT"

# Columns computed in code rather than read from one path (transform.DERIVED)
DERIVED_COLUMNS = {"pull_request_events": "merged_at_source STRING COMMENT 'payload | event_time (2026 merged action)'"}

QUARANTINE = """
    id STRING COMMENT 'the bronze id that could not be made a BIGINT', created_at TIMESTAMP, reason STRING,
    _source_hour TIMESTAMP, _source_line BIGINT, _source_sha256 STRING, _bronze_input_hash STRING
"""

AUDIT = """
    run_id STRING, day DATE, table_name STRING, check_name STRING, key STRING, n BIGINT, share DOUBLE,
    severity STRING COMMENT 'blocking | error | warn | info'
"""

RUNS = """
    run_id STRING, day DATE, started_at TIMESTAMP, finished_at TIMESTAMP, input_hash STRING,
    outcome STRING COMMENT 'published | blocked | skipped', bronze_rows BIGINT, events_rows BIGINT, message STRING
"""

PAYLOAD_PATHS = "day DATE, event_type STRING, path STRING, n BIGINT"


def type_columns(t: EventType) -> str:
    cols = [SHARED] + [f"{f.name} {SQL_TYPE[f.type]}" for f in t.fields]
    if t.table in DERIVED_COLUMNS:
        cols.append(DERIVED_COLUMNS[t.table])
    cols += ["_mapping_version STRING COMMENT 'contract version the payload matched, or unknown'", LINEAGE]
    return ", ".join(cols)


def child_columns(child) -> str:
    cols = [SHARED, "commit_position INT COMMENT '1-based position in the payload list'"]
    cols += [f"{f.name} {SQL_TYPE[f.type]}" for f in child.fields]
    cols += ["_mapping_version STRING", LINEAGE]
    return ", ".join(cols)


@dataclass(frozen=True)
class Silver:
    lakehouse: str | Path
    bronze: Bronze
    namespace: str = "silver"

    def table(self, name: str) -> str:
        return f"{CATALOG}.{self.namespace}.{name}"

    @classmethod
    def from_root(cls, root: str | Path) -> Silver:
        bronze = Bronze.from_root(root)
        return cls(lakehouse=bronze.lakehouse, bronze=bronze)


def data_tables(contract: Contract) -> dict[str, str]:
    """{table name: column DDL} for every partitioned data table, ``events`` included."""
    tables = {"events": EVENTS}
    for t in contract.types.values():
        tables[t.table] = type_columns(t)
        for c in t.children:
            tables[c.table] = child_columns(c)
    return tables


def create_tables(spark, silver: Silver, contract: Contract) -> None:
    props = ", ".join(f"'{k}' = '{v}'" for k, v in TABLE_PROPERTIES.items())
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.{silver.namespace}")
    for name, cols in data_tables(contract).items():
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {silver.table(name)} ({cols}) USING iceberg "
            f"PARTITIONED BY (days(created_at)) TBLPROPERTIES ({props})"
        )
        _add_missing_columns(spark, silver.table(name), cols)
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {silver.table('events_quarantine')} ({QUARANTINE}) USING iceberg "
        f"PARTITIONED BY (days(created_at)) TBLPROPERTIES ({props})"
    )
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {silver.table('payload_paths')} ({PAYLOAD_PATHS}) USING iceberg "
        f"PARTITIONED BY (day) TBLPROPERTIES ({props})"
    )
    for name, cols in (("audit", AUDIT), ("runs", RUNS)):
        spark.sql(f"CREATE TABLE IF NOT EXISTS {silver.table(name)} ({cols}) USING iceberg TBLPROPERTIES ({props})")
    for name in all_tables(contract):  # existing tables get property changes too (idempotent)
        spark.sql(f"ALTER TABLE {silver.table(name)} SET TBLPROPERTIES ({props})")


def all_tables(contract: Contract) -> list[str]:
    """Every silver table name: data tables, quarantine, path baseline, audit and run log."""
    return [*data_tables(contract), "events_quarantine", "payload_paths", "audit", "runs"]


def _add_missing_columns(spark, table: str, ddl: str) -> None:
    """A field added to the contract becomes a new column (Iceberg schema evolution, metadata only).
    Old days read NULL until rebuilt."""
    have = set(spark.table(table).columns)
    for col in _column_defs(ddl):
        if col.split()[0] not in have:
            spark.sql(f"ALTER TABLE {table} ADD COLUMN {col}")


def _column_defs(ddl: str) -> list[str]:
    """Split a column DDL on top-level commas (comments may contain commas inside quotes)."""
    out, cur, quoted = [], [], False
    for ch in ddl:
        if ch == "'":
            quoted = not quoted
        if ch == "," and not quoted:
            out.append("".join(cur).strip())
            cur = []
        else:
            cur.append(ch)
    out.append("".join(cur).strip())
    return [c for c in out if c]
