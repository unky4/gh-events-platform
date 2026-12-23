"""The bronze ledger: one row per source hour that bronze holds (ADR-0008).

A **cache**, not the truth: the ``_source_sha256`` column in the table is the truth, and
``rebuild`` recreates the ledger from it. If they ever disagree, the ledger is rebuilt, never the table.
It lives in its own SQLite file next to the catalog.
"""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import duckdb
from pyiceberg.table import Table

from gh_events.bronze.table import lakehouse_dir

_DDL = """
CREATE TABLE IF NOT EXISTS bronze_hours (
    hour TEXT PRIMARY KEY,        -- ISO UTC, e.g. 2024-03-14T05:00:00+00:00
    sha256 TEXT NOT NULL,         -- raw file checksum the hour was built from
    row_count INTEGER NOT NULL,
    quarantined_count INTEGER NOT NULL,
    rescued_count INTEGER NOT NULL,
    snapshot_id INTEGER,          -- NULL after a rebuild from the table
    built_at TEXT NOT NULL
)
"""


@dataclass(frozen=True)
class LedgerRow:
    hour: datetime
    sha256: str
    row_count: int
    quarantined_count: int
    rescued_count: int
    snapshot_id: int | None
    built_at: datetime


class Ledger:
    def __init__(self, root: str | Path):
        path = lakehouse_dir(root) / "bronze_ledger.db"
        path.parent.mkdir(parents=True, exist_ok=True)
        self.con = sqlite3.connect(path)
        self.con.execute(_DDL)

    def all(self) -> dict[datetime, LedgerRow]:
        out = {}
        for row in self.con.execute("SELECT * FROM bronze_hours"):
            r = LedgerRow(datetime.fromisoformat(row[0]), row[1], row[2], row[3], row[4], row[5],
                          datetime.fromisoformat(row[6]))
            out[r.hour] = r
        return out

    def record(self, rows: list[LedgerRow]) -> None:
        with self.con:
            self.con.executemany(
                "INSERT OR REPLACE INTO bronze_hours VALUES (?, ?, ?, ?, ?, ?, ?)",
                [(r.hour.isoformat(), r.sha256, r.row_count, r.quarantined_count, r.rescued_count,
                  r.snapshot_id, r.built_at.isoformat()) for r in rows],
            )

    def rebuild(self, events: Table, quarantine: Table, now: datetime) -> int:
        """Recreate the ledger from the tables themselves. Returns the number of hours found."""
        con = duckdb.connect()
        con.execute("SET TimeZone = 'UTC'")
        con.execute("INSTALL iceberg; LOAD iceberg")
        found: dict[tuple[str, str], list[int]] = {}

        def count(table: Table, column: str, slot: int, extra: str = "0") -> None:
            if table.current_snapshot() is None:
                return
            for hour, sha, n, rescued in con.sql(f"""
                SELECT _source_hour, _source_sha256, count(*), {extra}
                FROM iceberg_scan('{table.metadata_location}') GROUP BY ALL
            """).fetchall():
                entry = found.setdefault((hour.isoformat(), sha), [0, 0, 0])
                entry[slot] += n
                if slot == 0:
                    entry[2] += rescued

        count(events, "_source_hour", 0, "count(_rescued)")
        count(quarantine, "_source_hour", 1)
        con.close()
        rows = [LedgerRow(datetime.fromisoformat(h), sha, c[0], c[1], c[2], None, now) for (h, sha), c in found.items()]
        with self.con:
            self.con.execute("DELETE FROM bronze_hours")
        self.record(rows)
        return len(rows)
