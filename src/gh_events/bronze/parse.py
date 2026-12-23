"""One raw hour → bronze rows + quarantined lines (ADR-0008).

DuckDB does the work (C++ JSON parsing, gzip streaming); Python only assembles the SQL.
Each line is parsed a fixed, small number of times: once to validate, once into a struct of the
envelope (``json_transform``), once for its key list. ``j->'x'`` on the full line would re-parse it
for every field, which measured 18 s per 2024 hour.

Rules:
- Every line ends up in exactly one place: a bronze row or a quarantine row with a reason.
  The total is checked against the raw manifest's line count; a mismatch fails the hour (nothing is written).
- Keys that the typed schema doesn't know go to ``_rescued`` (JSON), never silently dropped.
- A row is quarantined if it is not valid JSON, lacks ``id``/``type``/``created_at``, or has a value
  present that cannot be cast to its column type. Missing or null optional values (e.g. ``org``) are just NULL.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import duckdb
import pyarrow as pa

from gh_events.bronze.schema import EVENTS_ARROW, KNOWN_SUB, KNOWN_TOP, QUARANTINE_ARROW

LINE_DELIMITER = chr(1)  # never appears raw in valid JSON (control characters must be escaped)
MAX_LINE_BYTES = 256 * 1024 * 1024
_HEX = re.compile(r"^[0-9a-f]+$")


class LineCountMismatch(RuntimeError):
    """Bronze saw a different number of lines than the raw manifest recorded."""


@dataclass(frozen=True)
class ParsedHour:
    hour: datetime
    sha256: str
    rows: pa.Table  # EVENTS_ARROW
    quarantined: pa.Table  # QUARANTINE_ARROW
    rescued_count: int

    @property
    def line_count(self) -> int:
        return self.rows.num_rows + self.quarantined.num_rows


def _sql_list(values) -> str:
    return "[" + ", ".join(f"'{v}'" for v in values) + "]"


# one parse of the full line into the envelope; nested objects stay small JSON values
_ENVELOPE = (
    '{"id": "VARCHAR", "type": "VARCHAR", "created_at": "VARCHAR", "public": "JSON",'
    ' "actor": "JSON", "repo": "JSON", "org": "JSON", "payload": "JSON"}'
)


def _unknown(keys_sql: str, known) -> str:
    return f"list_filter({keys_sql}, lambda k: NOT list_contains({_sql_list(known)}, k))"


def _obj_keys(obj: str) -> str:
    return f"CASE WHEN json_type({obj}) = 'OBJECT' THEN json_keys({obj}) ELSE []::VARCHAR[] END"


def _pairs(src: str, keys_sql: str) -> str:
    """JSON ``"key":value`` fragments for each key, values taken from ``src`` unchanged."""
    return f"list_transform({keys_sql}, lambda k: to_json(k)::VARCHAR || ':' || ({src}->k)::VARCHAR)"


def _rescued_sql() -> str:
    top = _unknown("top_keys", KNOWN_TOP)
    parts = [f"CASE WHEN len({top}) > 0 THEN {_pairs('line::JSON', top)} ELSE []::VARCHAR[] END"]
    for obj in KNOWN_SUB:
        unk = _unknown(_obj_keys(obj), KNOWN_SUB[obj])
        inner = f"'{{' || array_to_string({_pairs(obj, unk)}, ',') || '}}'"
        parts.append(f"CASE WHEN len({unk}) > 0 THEN ['\"{obj}\":' || {inner}] ELSE []::VARCHAR[] END")
    every = "list_concat(" + ", ".join(parts) + ")"
    return f"CASE WHEN len({every}) = 0 THEN NULL ELSE '{{' || array_to_string({every}, ',') || '}}' END"


def _struct_sql(obj: str) -> str:
    fields = []
    for key in KNOWN_SUB[obj]:
        value = f"{obj}->>'{key}'"
        fields.append(f"'{key}': " + (f"TRY_CAST({value} AS BIGINT)" if key == "id" else value))
    return f"CASE WHEN json_type({obj}) = 'OBJECT' THEN {{{', '.join(fields)}}} ELSE NULL END"


_CREATED_AT = "TRY_CAST(created_at AS TIMESTAMPTZ)"
_PUBLIC = "TRY_CAST(public::VARCHAR AS BOOLEAN)"


def _id_uncastable(obj: str) -> str:
    v = f"({obj}->'id')"
    return (f"json_type({obj}) = 'OBJECT' AND {v} IS NOT NULL AND json_type({v}) <> 'NULL' "
            f"AND TRY_CAST({obj}->>'id' AS BIGINT) IS NULL")


_REASON = " ".join([
    "CASE",
    "WHEN id IS NULL THEN 'missing id'",
    "WHEN type IS NULL THEN 'missing type'",
    "WHEN created_at IS NULL THEN 'missing created_at'",
    f"WHEN {_CREATED_AT} IS NULL THEN 'uncastable created_at'",
    f"WHEN public IS NOT NULL AND json_type(public) <> 'NULL' AND {_PUBLIC} IS NULL THEN 'uncastable public'",
    *(f"WHEN {_id_uncastable(o)} THEN 'uncastable {o}.id'" for o in KNOWN_SUB),
    "ELSE NULL END",
])


def _lit(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def parse_raw_hour(path: Path, hour: datetime, sha256: str, ingested_at: datetime,
                   expected_lines: int | None) -> ParsedHour:
    """Parse one raw ``.json.gz`` file. Raises ``LineCountMismatch`` if lines are unaccounted for."""
    if not _HEX.match(sha256):
        raise ValueError(f"not a hex checksum: {sha256!r}")
    lineage = (f"TIMESTAMPTZ {_lit(hour.isoformat())} AS _source_hour, {_lit(sha256)} AS _source_sha256, "
               f"TIMESTAMPTZ {_lit(ingested_at.isoformat())} AS _ingested_at")
    con = duckdb.connect()
    try:
        con.execute("SET TimeZone = 'UTC'")
        con.execute("SET enable_progress_bar = false")
        con.execute(f"""
            CREATE TEMP TABLE lines AS
            SELECT line, CASE WHEN line IS NULL THEN 'empty line' WHEN NOT json_valid(line) THEN 'invalid JSON' END AS reason
            FROM read_csv({_lit(str(path))}, columns={{'line': 'VARCHAR'}}, header=false, auto_detect=false,
                delim='{LINE_DELIMITER}', quote='', escape='', max_line_size={MAX_LINE_BYTES}, compression='gzip')
        """)
        con.execute(f"""
            CREATE TEMP TABLE shaped AS
            SELECT line, e.*, json_keys(line) AS top_keys
            FROM (SELECT line, json_transform(line, '{_ENVELOPE}') AS e FROM lines WHERE reason IS NULL)
        """)
        con.execute(f"CREATE TEMP TABLE judged AS SELECT *, {_REASON} AS reason FROM shaped")
        rows = con.sql(f"""
            SELECT id, type, {_CREATED_AT} AS created_at, {_PUBLIC} AS public,
                   {_struct_sql('actor')} AS actor, {_struct_sql('repo')} AS repo, {_struct_sql('org')} AS org,
                   payload::VARCHAR AS payload, {_rescued_sql()} AS _rescued, {lineage}
            FROM judged WHERE reason IS NULL
        """).to_arrow_table()
        quarantined = con.sql(f"""
            SELECT line, reason, {lineage} FROM judged WHERE reason IS NOT NULL
            UNION ALL
            SELECT line, reason, {lineage} FROM lines WHERE reason IS NOT NULL
        """).to_arrow_table()
        total = con.sql("SELECT count(*) FROM lines").fetchall()[0][0]
    finally:
        con.close()

    rows = rows.cast(EVENTS_ARROW)
    quarantined = quarantined.cast(QUARANTINE_ARROW)
    if rows.num_rows + quarantined.num_rows != total:
        raise LineCountMismatch(f"{hour.isoformat()}: {total} lines but {rows.num_rows} rows + {quarantined.num_rows} quarantined")
    if expected_lines is not None and total != expected_lines:
        raise LineCountMismatch(f"{hour.isoformat()}: read {total} lines, raw manifest says {expected_lines}")
    rescued = rows.num_rows - rows.column("_rescued").null_count
    return ParsedHour(hour=hour, sha256=sha256, rows=rows, quarantined=quarantined, rescued_count=rescued)
