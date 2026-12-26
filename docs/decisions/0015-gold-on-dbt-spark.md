# 0015. Gold is built with dbt on Spark (dbt-spark, session mode), into the same Iceberg catalog

- **Status:** Accepted
- **Date:** 2026-12-26
- **Module:** 4

## Context

- Gold turns silver into facts, dimensions and the marts for Q1–Q3 (`docs/requirements.md`). Gold logic is
  mostly SQL: joins, windows, aggregates, and it changes with the questions.
- Silver is Iceberg tables in a JDBC catalog on a SQLite file, written by PySpark (ADR-0009, ADR-0014). It will
  hold every event of 2015 → Feb 2026 (billions of rows). Gold tables are small by comparison: aggregates,
  one row per issue or PR, dimensions.
- dbt is the standard tool for SQL transformations: models as `SELECT` files, `ref()` builds the dependency
  graph, materialisations (view / table / incremental), tests and docs in YAML. dbt computes nothing itself;
  an *adapter* sends SQL to an engine.
- Versions checked 2026-12-26: dbt-core 1.12.8, dbt-duckdb 1.12.0, dbt-spark 1.11.1. dbt Labs now ships
  **dbt v2** (the Fusion engine) as the default for new installs, but its Spark adapter is a public preview that
  supports Apache Spark 3.0 only, through Thrift/Livy (no session mode). dbt v1 remains fully supported.
- Constraint from ADR-0001: no always-on servers.

## Options considered

### Option A — dbt-duckdb
- How it works: DuckDB reads silver with `iceberg_scan()` on each table's current metadata file (DuckDB can't
  use our SQLite catalog, so a lookup in `catalog.db` finds the file). Gold is written to a DuckDB file or
  Parquet, not Iceberg (DuckDB writes Iceberg only through a REST catalog).
- Pros: runs in seconds; the most common local dbt setup.
- Cons: a second engine and a home-made metadata lookup, which can break on upgrades; gold lives outside the
  lakehouse (no snapshots, no time travel, no shared catalog); dev/prod SQL dialect drift.

### Option B — dbt-spark, session mode
- How it works: dbt starts a local Spark session in-process with the same Iceberg settings as the pipeline and
  writes gold as Iceberg tables in the same catalog.
- Pros: one engine and one catalog for every layer, the same reason as ADR-0014; gold gets Iceberg's atomic
  commits, snapshots and time travel; incremental strategies `insert_overwrite` and `merge` run natively on
  Iceberg.
- Cons: ~10 s of JVM start-up per `dbt` invocation; the docs call session mode suitable for development rather
  than production; the adapter trails dbt-core by a minor version.

### Option C — dbt-spark through a Spark Thrift server
- How it works: a long-running Spark SQL server that dbt connects to.
- Cons: an always-on server, which ADR-0001 rules out.

### Option D — SQLMesh instead of dbt
- Sound tool (built-in virtual environments, column-level lineage), but dbt appears far more often in job ads.

## Decision

**Option B: dbt-core 1.12 (v1) with dbt-spark 1.11 in session mode**, building gold as Iceberg tables in the
existing catalog, namespace `gold`. The dbt project lives in `dbt/` in this repository. When the platform moves
to the cloud (Module 7), the adapter changes to that cloud's engine; the models stay.

### Feasibility check (2026-12-26, on a copy of the real catalog)
A throwaway project read silver `events` for 2024-03-14/15 (11.2M rows) and built: a view, an
`insert_overwrite` model partitioned by day, a `merge` model on `repo_id`, and `unique` + `not_null` tests.
All passed. A second run replaced only 2024-03-15 and left 03-14 untouched (dynamic partition overwrite works);
the merge produced 1,510,410 rows with unique keys. ~10 s start-up, ~9 s per model.

**Finding: views need the catalog's schema version V1.** Our catalog was created at V0, which stores only
tables. Setting `jdbc.schema-version=V1` adds a nullable `iceberg_type` column to `iceberg_tables` (on the copy;
existing rows stay NULL and are still read as tables: silver was read correctly after the change).

### Challenge scenarios (and what happens)
- **dbt commits while the pipeline commits a silver day.** Both write the SQLite catalog. Iceberg's
  compare-and-swap keeps the tables correct; at worst one side's commit fails on a lock and is retried or the
  run fails cleanly. Mitigation: run dbt between pipeline batches; in Module 5 the orchestrator serialises them.
- **A silver day is republished mid-dbt-run.** Spark reads one snapshot per table per query, so a model sees
  either the old or the new day, never half. The next run picks up the new day (ADR-0017 covers how).
- **The catalog upgrade to V1 goes wrong.** It's one `ALTER TABLE … ADD COLUMN` (metadata-only in SQLite).
  Take a copy of `catalog.db` first; the copy is the rollback.

## Consequences

- What becomes easier: one engine, one catalog, one set of Spark settings; gold is time-travellable; dbt
  tests, docs and lineage graph come for free.
- What becomes harder: every dbt command pays JVM start-up; models are written in the Spark SQL dialect, which needs small fixes when the adapter changes.
- Risks we accept (and how we'd notice them going wrong):
  - Session mode is a development setup. Acceptable locally; the cloud path uses a production adapter.
  - Catalog lock contention with the running pipeline: a failed dbt run, never a corrupt table.
  - dbt v1 may lose ecosystem momentum as v2 spreads. v2's Spark support is the thing to watch.
- Housekeeping: dbt's anonymous usage tracking is switched off in the project (`send_anonymous_usage_stats: false`).
- When we would revisit this:
  - Module 7: pick the cloud engine's adapter (and dbt v1 vs v2 for it).
  - If start-up time ever matters at hourly cadence (it doesn't at ~10 s per run).

## How I'd explain this in an interview

Gold is a dbt project. dbt runs on Spark, the same engine and Iceberg catalog that already build bronze and silver,
so there's one engine to operate and gold gets the same atomic commits and time travel. We considered DuckDB,
which is faster to start, but it would have meant a second engine, a workaround to read our catalog, and gold
outside the lakehouse. In the cloud only the adapter changes; the models carry over.

## Implementation notes (Build, 2026-12-26)

- `dbt/gold.sh dev|prod|dev-refresh` wraps dbt: it sets the lakehouse path, puts Spark scratch on the SSD, and turns tracking off.
  **dev** is a consistent copy of the real catalog (`sqlite3 .backup`) in `data/dev-lakehouse/`: it reads the real silver
  files and writes gold to the SSD, so development never touches the production catalog. Its catalog is at V1 (views).
- **prod not built yet:** the real catalog still needs the V0 → V1 upgrade (backup first), and silver is only complete
  once the full pipeline run finishes. Until then dbt would also compete with the pipeline for the SQLite catalog.
- Timing with the pipeline running alongside (57 nodes: 25 models, 1 seed, 3 unit tests, 28 data tests): 4 days of
  2024 (21M events) ≈ 3.6 min; 90 days of 2015 (~55M events) ≈ 7.7 min; JVM start ≈ 10 s.
