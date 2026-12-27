# 0009. Bronze is written with PySpark; new raw files are found with streaming checkpoints

- **Status:** Accepted
- **Date:** 2026-12-23
- **Module:** 2 (Build)
- **Supersedes:**
  - ADR-0006: the **writer** (PyIceberg) and the catalog *implementation* (PyIceberg `SqlCatalog`). Parquet, Iceberg,
    "SQLite catalog file locally, managed serverless catalog in the cloud" all stand.
  - ADR-0007: the **implementation notes** (size-batched PyIceberg appends, the ×10 Arrow workaround, hand-written
    compaction and orphan removal). Partitioning, file size, settled-day rule, retention all stand.
  - ADR-0008: the **ledger as the planner** of what to build. Schema, rescue column, quarantine, lineage,
    replace-by-`_source_hour` and the SHA comparison (now as a report) all stand.

## Context

The first Build used PyIceberg (writes) and DuckDB (parsing). It works and met the module's "done when", but
Build exposed gaps that we filled with our own code:
- PyIceberg can't stream into a partitioned table → size-batched appends; **peak memory 17 GB** for a 2024 day.
- It measures file size in in-memory Arrow bytes → a ×10 workaround to get ~512 MB files.
- No compaction and no orphan-file removal → ~150 lines of our own maintenance code.
- "Which raw hours are new or changed?" → our own ledger and reconciliation.

These are standard problems. Iceberg's most complete implementation is the Java one, and Spark is its main
engine. Spark is also among the most requested skills for data engineering roles, and it had not been
considered as an option before (only mentioned in passing).

**Feasibility check (2026-12-23, throwaway environment, PySpark 4.1.4 + iceberg-spark-runtime-4.1_2.13 1.11.0,
local mode on 12 cores, Java 21):**
- Spark reads the tables PyIceberg wrote **through the same SQLite catalog file** (Iceberg's JDBC catalog), so
  Spark, PyIceberg and DuckDB all see the same tables. Session startup ~6 s.
- One real 2024 day (4.9M events): **~133 s including startup vs ~260 s**; memory capped by configuration (spills to disk).
- Files at write time: 16 files of 66–173 MB (Spark's shuffle sizing). `rewrite_data_files` compacted them to
  **4 files of 387–519 MB in 46 s**. `remove_orphan_files` (older than 3 days) and `expire_snapshots` work.
- **Structured Streaming with `trigger(availableNow=True)`** processed 2 raw files, then nothing on a re-run, then only
  the newly landed file: exactly-once via the checkpoint plus Iceberg's batch-id commits.
- Iceberg 1.11 ships Spark runtimes up to Spark 4.1 (PySpark 4.3 exists but has no matching runtime yet).

## Options considered

### Engine for bronze writes
- **A. Keep PyIceberg + DuckDB as built**, use Spark from Module 3 on. No rewrite; the workarounds stay.
- **B. PySpark writes bronze** (parse, write, maintenance); DuckDB stays for ad-hoc reads.
- **C. PySpark for every layer**, including dbt-spark later. Commits Modules 3–4 now.

### Finding new raw files
- **Ledger + reconciliation** (as built): our own code; also catches republished files via SHA-256.
- **Structured Streaming checkpoints**: the standard pattern (Databricks Auto Loader is the managed version).
  Tracks files by path, so a file republished under the same path is not picked up again.
- **Orchestrator partitions** (Module 5): Dagster-style per-partition tracking.

### New fields in the envelope (schema drift)
- **Automatic additive evolution**: common default at bronze (e.g. Databricks Auto Loader adds new columns
  and rescues type mismatches). In open-source PySpark it needs schema inference on every run (an extra parse
  of each hour, and `payload` would be inferred as a struct) or our own key detection plus `ALTER TABLE`.
- **Rescue column + alert** (ADR-0008): unknown keys kept as JSON; a human promotes a field to a typed column.

## Decision

**Option B: bronze is written with PySpark 4.1 + Apache Iceberg 1.11 (local mode).** ~~It is faster,~~ (corrected at
Build: not faster on this machine, see *Build results*) Its memory is bounded by configuration, and it replaces our workarounds and maintenance code with Iceberg's standard features.
Spark is part of the project as a tool chosen for a measured reason, not only for the CV.

- **Catalog:** Iceberg's JDBC catalog on the **same SQLite file** (`<root>/lakehouse/catalog.db`), so DuckDB and
  PyIceberg can still read every table. Versions are pinned (PySpark 4.1.x, Iceberg runtime 1.11.0, sqlite-jdbc).
- **Finding new files: Structured Streaming, `trigger(availableNow=True)`, checkpoint under `<root>/lakehouse/checkpoints/`.**
  Each run processes only raw files it hasn't seen, then stops: a batch job with streaming bookkeeping.
  Inside `foreachBatch`: parse, split rows from quarantined lines, check line counts against the raw manifest,
  join `_source_sha256` from the manifest, write both tables. The writes **replace by `_source_hour`**, so a batch
  that is retried after a crash rewrites the same hours instead of duplicating them.
- **A line-count mismatch fails the batch** (the stream stops and alerts): raw was validated when it landed,
  so a mismatch means raw changed underneath us, which needs a human (and `gh-ingest scrub`).
- **Republished or repaired hours:** an explicit `gh-bronze rebuild --start --end` (replace by `_source_hour`).
  `gh-bronze status` compares `_source_sha256` in the table with the raw manifest and lists hours that differ,
  as a report. The ledger is no longer needed.
- **Schema drift: rescue column + alert (ADR-0008 stands).** The industry default at bronze is often automatic
  additive evolution plus a rescue column, but in open-source PySpark it costs a schema-inference pass per hour.
  Only our stable envelope is typed, and payload drift is already absorbed by the JSON string, so a rescue
  column with a per-hour count is simpler and cheaper.
- **Maintenance:** `rewrite_data_files` (target 512 MB) for settled days, chosen by our settled-day rule (ADR-0007);
  `expire_snapshots` (7 days); `remove_orphan_files` (older than 3 days).
- **File size at write:** try Iceberg's advisory-partition-size setting to get close to 512 MB at write time; if it
  doesn't, history gets one compaction pass per day, which costs ~46 s per 2024 day.
- **Tests:** offline as before, on one shared local Spark session with tiny fixtures.

## Consequences

- What becomes easier:
  - About half the bronze code goes away (batching, workarounds, maintenance, ledger, planner).
  - ~~One 2024 day in ~2 minutes instead of ~4.5~~ (see *Build results*); memory doesn't grow with data size.
  - The same engine and table format work on a cluster or a managed Spark service without code changes.
- What becomes harder:
  - A JVM, two pinned jars and Spark configuration to manage; error messages are longer.
  - ~6 s startup per run and slower tests.
  - The streaming checkpoint is a new piece of state: if it's deleted, the next run reprocesses everything
    (safe, because writes replace by `_source_hour`, but slow).
- Risks we accept (and how we'd notice them going wrong):
  - A file republished under the same path is not reprocessed automatically. Rare (raw is write-once);
    visible in `gh-bronze status` as a SHA mismatch.
  - The file source lists the whole raw directory on every run (~100k files). Fine at this size; noticed as
    slow run starts.
  - Iceberg 1.11 supports Spark up to 4.1, so we can't follow PySpark's newest releases immediately.
- When we would revisit this:
  - Module 4: dbt on Spark vs dbt on DuckDB.
  - Module 5: the orchestrator's partition tracking could replace the checkpoint.
  - Module 7: running Spark every hour on a managed service may not fit $10/month for ~4 MB of live data
    → possibly Spark for backfill and maintenance, something lighter for live.

## How I'd explain this in an interview

I first built bronze with PyIceberg and DuckDB and measured its limits: no streaming writes into partitioned
tables, file sizes measured in memory instead of on disk, and no compaction or orphan cleanup. Those are exactly
what Spark plus Iceberg's Java implementation provide, so I moved the bronze writer to PySpark: memory became
bounded and files come out at the target size. It wasn't faster: on my machine both engines are bound by the disk.
New raw files are picked up with Structured Streaming in `availableNow` mode, so each run processes only unseen
files and stops, and the writes replace by source hour with write-audit-publish on a branch, so retries can't
duplicate data.

## Build results (added 2026-12-23, Build; the decision is unchanged)

**Speed: the feasibility number was misleading.** The 133 s test job had no rescue column, line-count check or
manifest join. The real pipeline, measured on fresh 2024 days while the raw backfill was competing for the CPU
(load average ~13 on 12 cores):

| day | rows | wall time (incl. ~6 s startup) | files |
|---|---|---|---|
| 2024-03-13 (Wed) | 5.9M | 277 s | 27, 445, 495, 534, 537 MB |
| 2024-03-16 (Sat) | 3.9M | 179 s | 199–334 MB (advisory size 2×, before calibration) |
| 2024-03-15 re-run | 4.9M | 273 s | 348, 514, 514, 534 MB |

Where a day's time goes: ~80 s parsing (gzip files can't be split: 24 tasks on 12 cores, in two waves),
~130 s writing ~2 GB through the FUSE-mounted HDD (~15 MB/s), the rest shuffle and commit. **Both engines are
bound by this disk, so speed is not a reason for Spark here.** The reasons that held: memory bounded by
configuration (PyIceberg peaked at 17 GB), files at the target size without workarounds, built-in maintenance,
an atomic publish (below), streaming bookkeeping. Row counts match the PyIceberg build exactly.

**How hours are replaced: Write-Audit-Publish on an Iceberg branch.** Two simpler ways failed:
- `writeTo().overwrite(_source_hour IN …)` is refused: Iceberg's overwrite-by-filter only drops *whole files*, and a
  day file holds rows of several source hours (stray events from the next day's 00 file).
- One `MERGE` (delete the hours, insert the new rows) works, but joins millions of new rows on 24 hour keys:
  a skewed join. It ran out of memory, then took ~460 s for a re-run of one day.

So each table write creates a branch from `main`, deletes the hours there (a no-op for new hours), appends the new
rows, and **fast-forwards `main` to the branch: one atomic switch**. If `main` moved meanwhile (e.g. compaction
committed), the fast-forward fails and the batch is retried by the next run: abort on conflict, as in ADR-0007.

**Other things learned:**
- **Write file size:** `write.spark.advisory-partition-size-bytes` = 3 × 512 MB. Spark sizes write tasks in shuffle bytes,
  which are ~3× the zstd Parquet they become. Result: files of ~350–540 MB plus an occasional small remainder,
  which compaction handles.
- **Catalog cache off** (`cache-enabled=false`): `foreachBatch` writes through a cloned session, and the main session's
  cached table went stale (it read 0 rows). Other engines share the catalog file, so no cache is correct anyway.
- **Time zone pinned to UTC** for Python and the JVM, not only the Spark session: PySpark converts timestamps to Python
  using the *process* time zone.
- **Spark's Python workers must use the driver's interpreter** (`PYSPARK_PYTHON`), else venv 3.12 vs system 3.13.
- **Parsing:** keys via `json_object_keys` (also the validity check); actor/repo/org read as text and parsed from those
  small strings; the rescue map is built only for rows with unknown keys.
- **Retention of `maxFileAge`:** Spark's file source ignores files older than 7 days *relative to the newest file*
  by default; set to 100 years, or a restored old raw file would be skipped silently.
- Hadoop's local file system writes a `.crc` file beside every data file (~1%). Switching to the raw local file
  system breaks Iceberg's metadata reads, so they stay; object stores don't create them.

**Added after Break it (2026-12-24):**
- **One batch per day in `rebuild`**, and Spark's scratch directory (`spark.local.dir`) defaults to `./data/spark-tmp` on
  the SSD, never `/tmp` on the OS disk: a 4-day rebuild in one batch filled the OS disk.
- **The batch's parsed data is cached on local disk** (`DISK_ONLY`) and released synchronously. Cached in the heap and
  released asynchronously, a day's parse (~8.5 GiB) overlapped with the next day and ran a 31-day rebuild out of memory
  on day 10. After the change the heap is ~0.1 GiB between days, at the same speed.
- **A concurrent commit on `main`** (e.g. compaction) makes the fast-forward fail with "main is not an ancestor"; nothing
  is published and a re-run succeeds (tested). It surfaces as `BatchFailed` with that advice. It fails even when the two
  commits touch different days; acceptable while maintenance and ingestion rarely overlap. Revisit if they do: retry the
  batch automatically, or schedule maintenance between runs.

## Note (2026-12-27, Module 5)

Under the orchestrator, new raw files are no longer discovered with the streaming checkpoint: each `bronze_day`
partition processes its own 24 hours explicitly (`write.rebuild`), because the orchestrator's partitions already say
which files are new (ADR-0019). `gh-bronze build` keeps the checkpoint path for manual runs.

