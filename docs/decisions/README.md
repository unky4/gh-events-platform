# Architecture Decision Records

Each significant design decision gets a short record: context, options, decision,
consequences. Copy `0000-template.md` to `NNNN-short-title.md`.

A decision is never edited after it's accepted. To change it, write a new ADR that
supersedes it, and mark the old one `Superseded by NNNN`.

## Index

| # | Title | Status | Module |
|---|---|---|---|
| [0001](0001-scope.md) | Scope: history window, event types, freshness and where the platform runs | Accepted | 0 |
| [0002](0002-raw-zone-layout-and-write-protocol.md) | Raw zone: key layout and write protocol | Accepted (empty-file rule refined by 0005) | 1 |
| [0003](0003-ingestion-state-retries-and-planning.md) | Ingestion state, retries and run planning | Accepted (breaker rule superseded by 0004) | 1 |
| [0004](0004-circuit-breaker-canary-probe.md) | Circuit breaker: confirm source gaps with a canary probe | Accepted | 1→2 |
| [0005](0005-empty-source-hours-are-missing.md) | Empty source files are treated as missing hours | Accepted | 1→2 |
| [0006](0006-bronze-file-format-table-format-and-catalog.md) | Bronze storage: Parquet, Apache Iceberg, SQLite catalog locally | Accepted (writer superseded by 0009) | 2 |
| [0007](0007-bronze-partitioning-file-sizing-and-compaction.md) | Bronze partitioning, file sizing and table maintenance | Accepted (impl. notes superseded by 0009) | 2 |
| [0008](0008-bronze-schema-and-raw-to-bronze-reconciliation.md) | Bronze schema, schema drift and raw→bronze reconciliation | Accepted (ledger superseded by 0009; amended by 0010) | 2 |
| [0009](0009-bronze-on-pyspark.md) | Bronze is written with PySpark; new raw files found with streaming checkpoints | Accepted (file discovery under Dagster: 0019) | 2 |
| [0010](0010-bronze-source-line-number.md) | Bronze records the raw line number of every row | Accepted | 3 |
| [0011](0011-silver-schema.md) | Silver schema: a common events table plus per-type tables | Accepted | 3 |
| [0012](0012-silver-schema-drift-policy.md) | Silver schema-drift policy: versioned mappings, contract + baseline, tiered audit | Accepted | 3 |
| [0013](0013-silver-dedup-and-day-replace.md) | Silver dedup and re-runs: dedup on event_id, replace whole days | Accepted | 3 |
| [0014](0014-silver-on-pyspark.md) | Silver is built with PySpark | Accepted | 3 |
| [0015](0015-gold-on-dbt-spark.md) | Gold is built with dbt on Spark (session mode), into the same Iceberg catalog | Accepted | 4 |
| [0016](0016-gold-model-grain-and-dimensions.md) | Gold model: grain of every table, SCD2 dimensions, metric definitions for Q1–Q3 | Accepted | 4 |
| [0017](0017-gold-incremental-strategy-and-tests.md) | Gold incremental strategy (2-day lookback + explicit backfills) and dbt tests | Accepted (change detection under Dagster: 0021) | 4 |
| [0018](0018-orchestration-with-dagster.md) | Orchestration with Dagster (OSS, native, local); our own state stays the source of truth | Accepted | 5 |
| [0019](0019-orchestration-partitions-automation-backfills.md) | Orchestration graph: hourly raw, daily bronze/silver, dependency-driven automation, backfills | Accepted | 5 |
| [0020](0020-orchestration-failure-and-alert-policy.md) | Failure policy: classify, retry transient errors, time out hangs, alert by email | Accepted | 5 |
| [0021](0021-gold-reprocesses-changed-silver-days.md) | Gold reprocesses the silver days that changed (orchestrator-driven range) | Accepted | 5 |
| [0022](0022-data-quality-strategy.md) | Data quality: block when our data is wrong, warn when the source is unusual; nightly per-hour reconciliation | Accepted | 6 |
| [0023](0023-dq-hourly-spike-and-commit-history.md) | DQ after Break it: hourly upper limit (10×); nightly days from Iceberg commit history | Accepted | 6 |
