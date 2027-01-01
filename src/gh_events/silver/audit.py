"""Checks on one silver day before it is published (ADR-0012, tiered audit).

* **Invariants** (``blocking``): true whenever *our code* is right. Any failure stops the publish.
  Rows add up to bronze's; ids are unique per table; each per-type table has exactly the ``events`` rows of its
  type, every one with a parent in ``events``.
* **Drift** (``warn`` / ``error`` by the share affected): the *source* changed. Published, marked, alerted.
  Unknown event types and actions, rows in ``unknown`` (shape or type mismatch), conflicting duplicate copies,
  null-rate jumps on extracted fields.
* **Info**: counts worth keeping (versions, duplicates dropped, null shares) and payload keys that appeared or
  vanished against the 30-day baseline.

The checks run on the DataFrames about to be written (the transform's output), so they test our logic; Iceberg's
commit guarantees that what is written is what was checked.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from gh_events.silver.contract import Contract

BASELINE_DAYS = 30
NULL_JUMP = 0.2  # an extracted field's null share rising by more than this vs its 30-day mean is drift
LOUD_SHARE = 0.05  # drift affecting at least this share of a type's rows is an error, below it a warning


@dataclass(frozen=True)
class Finding:
    table_name: str
    check_name: str
    key: str | None
    n: int
    share: float | None
    severity: str  # blocking | error | warn | info


def _drift_severity(share: float) -> str:
    return "error" if share >= LOUD_SHARE else "warn"


def invariants(
    bronze_rows: int, quarantined: int, dropped: int, frames: dict[str, DataFrame], contract: Contract
) -> list[Finding]:
    out: list[Finding] = []
    events = frames["events"]
    by_type = {r["event_type"]: r["n"] for r in events.groupBy("event_type").agg(F.count("*").alias("n")).collect()}
    n_events = sum(by_type.values())
    if n_events + dropped + quarantined != bronze_rows:
        out.append(
            Finding(
                "events",
                "rows_add_up",
                f"events {n_events} + duplicates {dropped} + quarantined {quarantined} != bronze {bronze_rows}",
                n_events,
                None,
                "blocking",
            )
        )
    keys = {"events": ["event_id"]}
    for t in contract.types.values():
        keys[t.table] = ["event_id"]
        for c in t.children:
            keys[c.table] = ["event_id", "commit_position"]
    for table, cols in keys.items():
        r = frames[table].agg(F.count("*").alias("n"), F.count_distinct(*cols).alias("d")).first()
        if r["n"] != r["d"]:
            out.append(Finding(table, "unique_key", ",".join(cols), r["n"] - r["d"], None, "blocking"))
    for t in contract.types.values():
        n = frames[t.table].count()
        if n != by_type.get(t.name, 0):
            out.append(Finding(t.table, "rows_match_events", t.name, n, None, "blocking"))
        orphans = frames[t.table].join(events, "event_id", "left_anti").count()
        if orphans:
            out.append(Finding(t.table, "parent_in_events", None, orphans, None, "blocking"))
    return out


def drift(
    spark,
    audit_table: str,
    paths_table: str,
    day: date,
    frames: dict[str, DataFrame],
    dup: dict,
    today_paths: DataFrame,
    contract: Contract,
) -> list[Finding]:
    out: list[Finding] = []
    events = frames["events"]
    total = events.count()
    for r in (
        events.where(~F.col("event_type").isin(*contract.known_event_types))
        .groupBy("event_type")
        .agg(F.count("*").alias("n"))
        .collect()
    ):
        out.append(Finding("events", "unknown_event_type", r["event_type"], r["n"], r["n"] / total, "warn"))
    out.append(Finding("events", "duplicates_dropped", None, dup["duplicates_dropped"], None, "info"))
    if dup["conflicting_ids"]:
        out.append(Finding("events", "conflicting_copies", None, dup["conflicting_ids"], None, "warn"))

    baseline = {
        (r["table_name"], r["key"]): r["mean"]
        for r in spark.sql(f"""
        SELECT table_name, key, avg(share) AS mean FROM {audit_table}
        WHERE check_name = 'null_share' AND day >= DATE '{day - timedelta(days=BASELINE_DAYS)}' AND day < DATE '{day}'
        GROUP BY 1, 2""").collect()
    }

    for t in contract.types.values():
        df = frames[t.table]
        groups = df.groupBy("_mapping_version", "_drift").agg(F.count("*").alias("n")).collect()
        n_type = sum(g["n"] for g in groups)
        if not n_type:
            continue
        for g in groups:
            if g["_drift"]:
                share = g["n"] / n_type
                out.append(Finding(t.table, g["_drift"], None, g["n"], share, _drift_severity(share)))
            else:
                out.append(Finding(t.table, "mapping_version", g["_mapping_version"], g["n"], g["n"] / n_type, "info"))
        mapped = df.where(F.col("_mapping_version") != "unknown")
        if t.actions is not None:
            for r in (
                mapped.where(~F.col("action").isin(*t.actions)).groupBy("action").agg(F.count("*").alias("n")).collect()
            ):
                share = r["n"] / n_type
                out.append(Finding(t.table, "unknown_action", str(r["action"]), r["n"], share, _drift_severity(share)))
        n_mapped = mapped.count()
        if n_mapped:
            nulls = mapped.agg(*(F.count(F.when(F.col(f.name).isNull(), 1)).alias(f.name) for f in t.fields)).first()
            for f in t.fields:
                share = nulls[f.name] / n_mapped
                mean = baseline.get((t.table, f.name))
                jumped = mean is not None and share - mean > NULL_JUMP
                out.append(Finding(t.table, "null_share", f.name, nulls[f.name], share, "warn" if jumped else "info"))
                if jumped:
                    out.append(Finding(t.table, "null_rate_jump", f.name, nulls[f.name], share - mean, "warn"))

    seen = {
        (r["event_type"], r["path"])
        for r in spark.sql(f"""
        SELECT DISTINCT event_type, path FROM {paths_table}
        WHERE day >= DATE '{day - timedelta(days=BASELINE_DAYS)}' AND day < DATE '{day}'""").collect()
    }
    if seen:  # no baseline yet (first days built): nothing to compare with
        today = {(r["event_type"], r["path"]): r["n"] for r in today_paths.collect()}
        for (typ, path), n in sorted(today.items()):
            if (typ, path) not in seen and typ in {t for t, _ in seen}:
                out.append(Finding("payload_paths", "new_path", f"{typ}.{path}", n, None, "info"))
        for typ, path in sorted(seen):
            if (typ, path) not in today and typ in {t for t, _ in today}:
                out.append(Finding("payload_paths", "vanished_path", f"{typ}.{path}", 0, None, "info"))
    return out
