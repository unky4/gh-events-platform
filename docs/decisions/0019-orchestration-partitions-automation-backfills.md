# 0019. Orchestration graph: hourly raw, daily bronze/silver, dependency-driven automation, backfills

- **Status:** Accepted
- **Date:** 2026-12-27
- **Module:** 5

## Context

- Granularities: raw is **hourly** (~54.8k files, one per hour since 2015). Bronze and silver are **daily**
  (replace day D: ADR-0007, ADR-0013). Gold is incremental with a 2-day lookback anchored on data (ADR-0017).
- Files are grouped by event time, and we measured **0 late events in 21M** (Module 3). So day D needs exactly
  hours D 00:00–23:00, with no spill into D+1.
- Not every hour lands: **257 hours are missing at source** (ADR-0005) and one was quarantined. A rule like
  "all 24 hours landed" would block those days forever.
- GH Archive publishes hour H at ~H+1:05. Before the grace period ends, a 404 means "not yet", not "failed" (ADR-0003).
- The PC is not always on (ADR-0001, clarified): after a gap of hours or days, the pipeline must catch up from
  state, not replay every missed clock tick.
- One machine: each Spark job takes a 16 GB driver, the HDD writes at ~15 MB/s (ntfs-3g), and the Iceberg
  catalog is SQLite (single writer). Two Spark jobs at once slow each other down and fight over catalog commits.
- Freshness target (requirements.md): hour H queryable by ~H+1:15, for the source-health panel of the **cloud live pipeline**.

## Options considered

### When does a daily partition build?
- **A. On a clock with a safety offset** ("daily at 06:00"). Silently wrong when hour 23 is late.
- **B. Dependency-driven:** day D builds when all 24 of its hours are in a terminal state. Correct by construction.
- **C. Clock + lookback:** rebuild the last N days on every run. Self-healing but repeats work. Right for
  aggregates, wasteful for exact-input daily tables.

### What starts raw ingestion?
- **D. An hourly schedule** for partition H−1. Simple, but after the PC was off the missed ticks must be replayed
  (a catch-up storm), or they are skipped and the hours are lost from the plan.
- **E. A state-driven sensor:** every few minutes, ask the manifest which past hours aren't terminal and request
  them. Live runs and catch-up are the same mechanism.

### Gold's shape in the orchestrator
- **F. One partition per day** for every dbt model. Fights the lookback design and runs dbt 4,000 times in a backfill.
- **G. Unpartitioned dbt assets** that run after silver changes. The lookback (ADR-0017) decides what to reprocess.

## Decision

**B for bronze/silver, C (via the existing lookback) for gold, E for raw, G for dbt.**

- **`raw_hour`: hourly partitions** from 2015-01-01T00. Its materialisation means the hour is **terminal**:
  - landed (`status=done`), or confirmed missing at source (`status=missing`);
  - with metadata: status, line count, bytes, sha256;
  - "not yet available" materialises nothing (neither failed nor done);
  - a missing hour that appears later (weekly re-check, ADR-0003) re-materialises as `done`, which marks its day stale.
- **`bronze_day`, `silver_day`: daily partitions.** Each depends on its 24 `raw_hour` partitions (Dagster's
  time-window partition mapping) and builds **only when all 24 are terminal**. Silver depends on bronze for the same day.
- **Gold: the dbt models as unpartitioned assets** (`dagster-dbt`). They run once after one or more silver days
  change. The 2-day lookback, anchored on data, covers routine days.
- **Triggers:**
  - The **raw sensor** runs every ~10 min. It requests every hour past H+1:05 that isn't terminal in the
    manifest, at most 48 per tick, oldest first.
  - **Bronze/silver/gold** use Dagster's declarative automation: materialise when an upstream partition changed
    and all upstream partitions are materialised.
  - There are no clock schedules for data, so the PC being off is just a longer gap.
- **Partition key only:** every asset reads its slice from `context.partition_key`. `now()` is allowed only for
  metadata (`_ingested_at`, run times) and retention policies.
- **Concurrency:**
  - pool `spark` = 1: bronze, silver and dbt never overlap (SQLite catalog, memory, one HDD);
  - pool `ingest` = 4: downloads are network-bound and polite to the source;
  - never two runs of the same partition at once.
- **Backfill procedure** (documented in the README):
  1. Launch a partition-range backfill of `silver_day` (which pulls in `bronze_day`) from the UI or CLI.
  2. It runs at **lower priority** than live runs and queues behind the `spark` pool.
  3. Then run gold once over the range: `dbt build --vars '{start_day: …, end_day: …}'`, or `--full-refresh` for
     a rebuild. Never one dbt run per day.
- **Freshness target:** the H+1:15 target belongs to the cloud live pipeline (ADR-0001). Locally, the hourly
  signal is `raw_hour`'s metadata (line count per hour), which is available minutes after landing. Daily tables
  are fresh once the day completes. Final health-panel design: Module 6/7.

### Challenge scenarios (and what happens)
- **Hour 23 of day D lands at 02:10 the next day.** `silver_day[D]` waits. It builds at 02:10 + a few minutes, from 24 hours, never from 23.
- **2020-06-10 has 10 hours missing at source.** Those hours are terminal (`missing`), so the day builds from 14
  hours, and the gap stays visible in the metadata.
- **Hour 07 fails permanently** (corrupt file). Day D never sees 24 terminal hours, so bronze, silver and the
  newest gold don't build. ADR-0020 sends the alert. After a fix (re-download or quarantine → re-download), hour
  07 becomes terminal, and the day and gold build automatically.
- **The PC is off for 3 days.** On wake the sensor finds ~72 non-terminal hours and requests them 48 per tick, oldest
  first. Days build as they complete. Gold runs after the silver days change.
- **2017 is backfilled while live runs continue.** The `spark` pool and priority keep live days first, so the backfill
  just takes longer. A live run and a backfill never build the same day at once. If one somehow did, Iceberg's
  optimistic concurrency rejects one commit (`BatchFailed`, M2), and it retries.
- **A backfill task computes `today() - 1`.** It would rebuild yesterday 365 times and report success. Forbidden
  by the partition-key rule and checked in code review (M4 audit: all current `now()` uses are metadata or retention).

## Consequences

- What becomes easier: daily tables can't be built from partial input. Live runs, catch-up and backfills share
  one mechanism. Missing-at-source hours don't block anything.
- What becomes harder: ~55k raw partitions in the UI (fine for Dagster, but listing them is slower). Two kinds of
  "done" (landed vs missing) that every downstream reader must respect.
- Risks we accept (and how we'd notice them going wrong):
  - **A permanently failing hour blocks its day indefinitely.** That's intended, since a partial day is worse.
    Surfaced by the failure alert and the freshness check (ADR-0020).
  - **Serialising all Spark work** (pool = 1) makes big backfills slow. Accepted: the disk is the bottleneck anyway (M2).
  - **Gold changes older than the lookback** still need an explicit backfill (ADR-0017), now launched from Dagster.
- When we would revisit this: a multi-writer catalog in the cloud (Spark pool > 1), late data appearing at the
  source (the mapping would need D+1 hours), or hourly freshness required in silver.

## How I'd explain this in an interview

Raw files are hourly partitions and the tables are daily partitions, joined by a partition mapping. A day builds
only when all 24 of its hours are terminal, meaning landed or confirmed missing at source, so a late file can never
produce a silently partial day. Ingestion is driven by a sensor that reads the manifest rather than by clock ticks, so
live runs, catch-up after downtime and backfills are one mechanism. Every task works only on the partition key it's
given, never on "now". That's what makes backfills correct.

## Implementation notes (Build, 2026-12-27)

- **Silver depends on bronze D-1…D+1, not directly on 24 raw hours.** A silver day reads bronze rows *created* on
  D, which come from raw hours D-1 23 … D+1 00 (ADR-0008). So `bronze_day[D]` = the raw files of D's 24 hours
  (`write.rebuild`, one batch), and `silver_day[D]` maps to bronze days D-1…D+1 (a day before the start, or after
  the newest partition, doesn't block). The rule "never build from partial input" is unchanged.
- **Bronze under Dagster uses explicit hours, not ADR-0009's streaming checkpoint.** The partition already says
  which files to read. `gh-bronze build` (checkpoint) still works for manual use.
- **Silver is one step producing 7 assets** (`silver/events`, `silver/push_events`, …), so each dbt source maps to
  its own table asset. `silver/events` (published last, ADR-0013) stands for "silver" in sensors and reconcile.
- **Automation condition:** "upstream changed" *or* "never built and all inputs present" (fires once), and all
  upstream materialised, nothing upstream running. The second clause catches adopted raw hours whose day was never
  built, and seeds / `dim_date` in gold, which have no silver input. Without it, they were never selected.
- **Pool `ingest` = 2, not 4:** ADR-0003 limits downloads to 2 connections (and the User-Agent says so).
- **Backfill jobs:** `lakehouse_days` (bronze + silver, daily partitions, priority −1) and `gold_job` (dbt with a
  `start_day`/`end_day` range), wrapped by `orchestrate.sh <env> backfill|gold FROM TO`.
- **dbt unit tests are excluded from orchestrated runs** (they run in CI, ADR-0017): on a fresh lakehouse dbt runs
  them before the model's first build and they fail ("relation doesn't exist").
- **Found in the dev run:** Spark's console progress bar was printed into dbt's stdout in front of dbt's JSON event
  lines, so dagster-dbt silently dropped 7 of 12 model materialisations although dbt succeeded. Fixed with
  `spark.ui.showConsoleProgress: false` in `dbt/profiles.yml`.
