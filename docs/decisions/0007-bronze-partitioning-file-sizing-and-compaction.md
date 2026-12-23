# 0007. Bronze partitioning, file sizing and table maintenance

- **Status:** Accepted; implementation notes superseded by [0009](0009-bronze-on-pyspark.md)
- **Date:** 2026-12-23
- **Module:** 2

## Context

ADR-0006 stores bronze as an Iceberg table of Parquet files. This ADR decides how that table is split
into partitions and files, and how it is kept healthy over time.

Facts (measured in Modules 0–2):
- Volume changes a lot over time. One hour as Parquet: **~7 MB in 2015, ~96 MB in 2024, ~1–3 MB in late 2026**.
  One day: ~170 MB (2015), ~2.3 GB (2024), ~50 MB (late 2026).
- Almost every query filters on event time (`created_at`): Q1–Q3 are monthly; profiling and source-health
  checks are hourly or daily.
- **Small files are expensive.** The same 304k events as 1 file vs 10,000 files: a light query went from
  3 ms to 839 ms and storage doubled (96 → 197 MB), on a local SSD. In the cloud each file is also an HTTP request.
- **Too few chunks is also slow**: one 96 MB file scanned slower than 10–100 files (idle cores).
- In Module 0, 100% of events in 6 sampled files fell inside their file's hour. Not proof that it never happens.
- Live writes one hour at a time (ADR-0001 hourly freshness). The backfill can write any amount at once.
- Writers can overlap (ADR-0003): live, backfill re-runs, compaction.

## Options considered

### Partitioning
- **By hour**: matches the live write unit, but 8,760 partitions a year and unavoidable 2–7 MB files in low years.
- **By day of `created_at`** (Iceberg hidden partitioning `day(created_at)`): healthy files in most years,
  one-day queries read one partition, queries on `created_at` prune automatically.
- **By day of the source file hour**: each job writes exactly one partition, but pruning only works when
  event time and file time agree.
- **By month**: one-day queries read a whole month (30×), and re-runs or compaction rewrite a month.
- **By day + `type`**: ~15× more, smaller files. **By repo/actor**: tens of thousands of files per hour, ruled out.

### File size: 128 MB / 256 MB / 512 MB (Iceberg default) / 1 GB

### Backfill write unit: per hour (24 commits a day, then compaction of everything) or per day (one commit)

### Compaction trigger: time-driven ("every day at 07:00") or state-driven (look at the table and the manifest)

### Snapshot retention: ~5 days (Iceberg default), 7 days (Delta default), a month

## Decision

**Partitioning: `day(created_at)`, event time.** Hourly partitions make 2–7 MB files in low-volume years;
monthly partitions make a one-day query read 30× too much and make re-runs rewrite a month. Queries filter
on `created_at`, so event-time partitions are the natural choice. Events outside their file's hour are rare;
they are handled by replacing by `_source_hour` (ADR-0008) and by a lateness window in the settled-day rule.
Partition evolution is the escape hatch if volumes change a lot (e.g. `month` for a low-volume tail).

**File size: 512 MB target** (Iceberg's default). I have no measurement that argues for a different value:
a 2024 day becomes ~5 files with many row groups each, enough for all cores. To be checked during Build.

**Write unit: the backfill writes whole days in one commit; live writes single hours.** One function
("write these hours of day D as one commit") with two callers. Whole-day writes give right-sized files
immediately and avoid rewriting ~4 TB a second time; 62 GB RAM is enough if hours are processed one at a time.

**Compaction: state-driven.** A day is compacted when it is **settled** and has small files.
- **Settled** = every hour from D 00:00 to D+1 00:00 **+ N hours** (lateness window) is in a final state:
  `done` or `missing`. A missing hour is a known fact, not something to wait for. **N = 2 h for now, to be
  confirmed by measuring** how far `created_at` falls outside the file's hour.
- **Fallback:** compact anyway once a day is older than 7 days, so an hour stuck in `failed` cannot block it.
- If a late or republished hour lands afterwards, the day becomes eligible again and the next pass fixes it.
- **Concurrency:** compaction **replaces exact files** (the ones it read) with conflict validation. Any conflict
  it cannot validate → **abort**; the next pass re-reads and redoes the work. Never blindly retry the write.
- **No sort order** in bronze. Data written hour by hour is already clustered by time; sorting for specific
  questions (e.g. by `repo_id` for Q2) belongs in silver/gold.

**Retention: snapshots 7 days; orphan files removed when older than 3 days** (so files of writes still in
progress are never deleted); **expire snapshots explicitly after any planned full rebuild**.

## Consequences

- What becomes easier:
  - "All events on 2024-03-05" reads one partition; other days are skipped without opening their files.
  - History lands right-sized with no compaction; only live data needs it.
  - Compaction is idempotent and self-healing, like ingestion.
- What becomes harder:
  - Live creates 24 small files a day until its day is compacted.
  - One day's job can write a stray row into the previous day's partition (an event created at 23:59:58 in
    the next hour's file). Correct thanks to replace-by-`_source_hour`, but it creates tiny files.
  - Three maintenance jobs to run and test: compaction, snapshot expiry, orphan cleanup.
- Risks we accept (and how we'd notice them going wrong):
  - Late-2026 days are ~50 MB even after compaction: below the ideal size. Accepted; revisit with partition evolution.
  - A full bronze rebuild temporarily doubles bronze on disk (raw 4.8 TB + two bronze copies ≈ 12 TB > ~10 TB free).
    Mitigated by explicit expiry; noticed as a failing write or low disk.
  - N = 2 h is a placeholder. Too small → wasted re-compactions; too large → compaction waits longer.
- When we would revisit this:
  - Lateness measurement shows events often far outside their file's hour → reconsider file-time partitioning.
  - Live volume recovers or collapses further → partition evolution.

## Implementation notes (added 2026-12-23, Build; the decision is unchanged)

- PyIceberg 0.12 cannot stream into a partitioned table: each append needs a fully materialised Arrow table,
  and Arrow takes **~10× the Parquet size** (one 2024 hour: 96 MB Parquet → 980 MB Arrow). A whole 2024 day
  would need ~24 GB. So a day's single commit is fed by **size-batched appends**: hours are gathered until
  ~512 MB of Parquet-equivalent (~5 GB Arrow; ~5 hours in 2024, a whole day in 2015), appended, and the
  transaction commits once at the end. Memory stays bounded; files stay right-sized.
- PyIceberg validates concurrent commits natively: on conflict it re-applies an overwrite only if no data
  matching its filter was added meanwhile, otherwise it raises `ValidationException` (tested). This is the
  "replace exact files, abort otherwise" rule above. Compaction and orphan-file removal are not built in;
  we implement them (compaction = overwrite of a settled day in one commit).
- PyIceberg 0.12 measures `write.target-file-size-bytes` in in-memory Arrow bytes, not Parquet bytes
  (documented, apache/iceberg-python#2998). With the measured ~10× ratio, the property is set to ~5 GB so
  files land at ~512 MB on disk. Only our code writes bronze; revisit when PyIceberg measures on-disk bytes.
- First real day (2024-03-14, 24 hours, 6.2M rows): 273 s, files ~460–530 MB, **peak memory 17 GB**
  (PyIceberg copies a batch while splitting it by partition, ~3× the batch). Appends are sized at 90% of the
  writer target so each append makes exactly one file. Lowering the batch is the knob if memory gets tight
  (smaller files in exchange).

## How I'd explain this in an interview

Bronze is partitioned by event day, because queries filter on event time and daily partitions give healthy
file sizes across a 10× range of volumes, while hourly ones give 2–7 MB files in low years. History is written
a day per commit, so it's born at the right size; live data is written hourly and compacted once its day is
settled, which I define from the ingestion manifest, so a missing hour can never block compaction. Compaction
replaces exactly the files it read and aborts on any conflict it can't validate, so it can't lose a concurrent write.
