# 0013. Silver dedup and re-runs: dedup on event_id, replace whole days

- **Status:** Accepted
- **Date:** 2026-12-24
- **Module:** 3

## Context

Facts (4 bronze days of March 2024, 21,006,896 rows):
- **The source repeats events**: 14 extra rows, all exact copies inside the same hourly file (one event 3×).
  About 1 in 1.5 million. Module 0's five quiet sample hours were too few to see it.
- **No lateness**: 0 rows fall outside their file's hour; offsets 0–3,599 s. GH Archive files events by event
  time, so an event never shows up in a later file. Source-side loss is coverage, not lateness.
- Bronze and silver are both partitioned by `day(created_at)` (ADR-0007, ADR-0011). Copies of one event share
  `created_at`, so **all copies land in the same bronze day**, whichever file they came from.
- Bronze rebuilds change `_ingested_at`; the Done-when requires "reprocessing any day produces identical
  silver output".
- Iceberg branches are per table, and our JDBC catalog has no multi-table transactions.

## Options considered

### Dedup key
- **`event_id`** (business key): matches silver's grain, one row per real event.
- **Hash of the full row**: copies from different files differ in lineage; a copy with one changed field
  survives as a "different" event. Wrong grain while an id exists.

### Unit of re-run
- **A. Day replace**: read bronze day D, rebuild and replace day D in every silver table.
- **B. Hour replace** by `_source_hour`: cheapest live run; dedup must cross runs (anti-join against silver).
- **C. MERGE on `event_id`**: general; costly (skewed join, seen in M2) and cannot remove rows whose bronze
  source disappeared.

### Processing timestamps
- **Pure rows + run log**: identical output means every column; run times live elsewhere.
- **`_processed_at` column**: handy for debugging; every comparison must exclude it forever.

## Decision

- **Dedup key `event_id`**, survivor chosen deterministically:
  `row_number() OVER (PARTITION BY event_id ORDER BY _source_hour, _source_line) = 1` (ADR-0010).
- Per day the run records **duplicates dropped** and **conflicting copies** (same id, different content) in
  the audit table (ADR-0012). Conflicts > 0 is a drift alert: "keep the first" is no longer harmless.
- **Unit of work: one bronze day.** A run reads the whole bronze day, so dedup is complete by construction.
- **Day replace.** Each silver table gets day D written to a WAP branch (delete day D, append the new rows),
  audited, then fast-forwarded to `main`. Tables are published in a fixed order, `events` last.
- **Staleness by reconciliation**, as raw→bronze: every silver row carries `_bronze_input_hash`, a hash of the
  day's sorted `(_source_hour, _source_sha256)` set (deterministic, so rows stay pure). A day is rebuilt
  when any table's hash for that day differs from bronze's current set, or is missing.
- **Pure rows.** No processing timestamps in silver. An append-only **run log** (day, run id, start/end, input
  hash, row counts, outcome) records each run. Truth is the tables; the log is derived.

### Challenge scenarios (and what happens)
- **Crash between two tables' publishes** (e.g. `push_events` published, `events` not): tables disagree for
  day D until the next run. `events` (published last) still has the old hash, so the day is stale and the
  re-run republishes all tables. Readers may briefly see a mixed day. Accepted risk, see below.
- **Crash after publishing, before the run-log row**: tables are correct, the next run sees matching hashes and
  does nothing (or one redundant rebuild). Never wrong data.
- **A bronze hour is replaced with fewer rows**: input hash changes → day rebuilt → the extra silver rows go
  away. (A MERGE would have kept them.)
- **Same day run three times**: identical rows, identical checksums.
- **Bronze maintenance compacts day D during a silver run**: silver reads a snapshot, so its input is stable;
  bronze compaction changes no `(hour, sha)`, so no rebuild is triggered.

## Consequences

- What becomes easier: one simple correct pattern; dedup, re-runs and source corrections all converge by
  re-running a day; a checksum over the whole day verifies determinism.
- What becomes harder: the live hourly run rebuilds the whole current day, so its cost grows during the day.
- Risks we accept (and how we'd notice them going wrong):
  - **No cross-table atomicity**: a crash mid-publish leaves one day briefly inconsistent across tables. Caught
    by the hash check (self-heals on the next run) and by the "per-type rows have a parent in `events`"
    invariant. Would need a catalog with multi-table commits (Iceberg REST `/transactions/commit`) to remove.
  - Conflicting copies with different `created_at` could fall into different days and both survive; they would
    show up as duplicate ids across days in a whole-table uniqueness test (Module 6).
- When we would revisit this:
  - A 2024-scale replay makes the late-day hourly run too slow for its cadence → hour-level replace.
  - Module 7's managed catalog supports multi-table commits → publish all tables atomically.

## How I'd explain this in an interview

The source really does repeat events, so silver dedups on the event id and always keeps the same copy, ordered
by raw file and line, so re-runs are byte-identical. Because the files are grouped by event time and partitioned
by event day, every copy of an event sits in one day, so the unit of work is a day that we rebuild and replace.
Each row carries a hash of the bronze inputs it was built from, so stale or half-published days are found and
rebuilt automatically instead of trusted from a watermark.

## Implementation notes (Build, 2026-12-24)

- **Publish without a branch.** A silver day is a whole `day(created_at)` partition in every table, so
  `writeTo(table).overwrite(<day filter>)` replaces it in one atomic Iceberg commit, even when the new result is
  empty (old rows can't linger). Bronze needed WAP branches only because it replaces *hours* inside day files.
  Same guarantees as the branch design above: atomic per table, `events` last, no cross-table atomicity.
- **Audit before the write.** The tiered audit (ADR-0012) runs on the DataFrames about to be written; if an
  invariant fails, nothing is written. The audit tests our logic; Iceberg's commit guarantees that what is
  written is what was checked.
- Bronze rows without `_source_line` (built before ADR-0010) make the day fail with a clear message: the
  duplicate survivor wouldn't be deterministic.

## Implementation notes (full build, 2026-12-25)

- **Silver follows bronze day by day** (`silver/follow.py`, run by `gh-pipeline run`). A silver day D is built as
  soon as bronze holds every *done* raw hour from D-1 23 to D+1 00 (the hours that can hold D's events). Hours the
  source never published don't hold a day back; if one appears later, the day's input hash changes and `plan`
  rebuilds it. One process, one Spark session: bronze and silver take turns instead of competing for the same
  disk and the SQLite catalog. A silver failure is logged and never stops bronze; a final `gh-silver build` pass
  rebuilds whatever is still stale.
- **Maintenance** (`gh-silver maintain`): snapshot expiry (7 days) and orphan removal (older than 3 days) on every
  silver table, as bronze (ADR-0007); compaction only for the unpartitioned `audit` and `runs` tables. Data tables
  need none: each day partition is written whole, in one commit.
- **Old metadata files** are deleted at commit (`write.metadata.delete-after-commit.enabled`, last 100 kept, for
  bronze too). Every commit rewrites a metadata.json listing all retained snapshots (~1.6 kB each); thousands of
  backfill commits inside the 7-day window would otherwise leave tens of GB of old metadata files.
