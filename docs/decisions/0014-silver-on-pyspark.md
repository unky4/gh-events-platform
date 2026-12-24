# 0014. Silver is built with PySpark

- **Status:** Accepted
- **Date:** 2026-12-24
- **Module:** 3

## Context

Per day, silver reads one bronze day (~5–6M rows, ~2 GB Parquet in March 2024), parses `payload` for five types,
applies versioned mappings, explodes commits, dedups, audits and publishes seven Iceberg tables via WAP branches.
One day fits in memory on the build machine (62 GB RAM, 12 cores), so **size does not force a distributed
engine**. Bronze already runs on PySpark 4.1 + Iceberg 1.11 with a JDBC catalog on SQLite (ADR-0009), including
WAP publishing and the disk/memory fixes from Module 2.

## Options considered

### Option A: PySpark (same as bronze)
- Pros: proven against our catalog (writes, WAP, maintenance); one engine to run and debug; common in job ads.
- Cons: oversized for 2 GB/day: JVM startup, memory tuning, surprising defaults (all met in Module 2).
  In the cloud, serverless Spark adds about a minute of startup per job.

### Option B: DuckDB
- Pros: the natural fit for the size; fast; mappings read well as SQL.
- Cons: writes Iceberg only through a REST catalog on object storage (measured in M2), so it cannot publish to
  our local SQLite catalog without changing ADR-0006.

### Option C: Polars + PyIceberg
- Pros: fast, pure Python.
- Cons: writes through PyIceberg, whose limits (no compaction, awkward partitioned writes) moved bronze away from it.

### Option D: dbt
- Pros: Module 4's tool; SQL with tests.
- Cons: bronze→silver here is procedural (shape detection, unknown buckets, audit, multi-table WAP publish).
  The usual split is Spark/Python for bronze→silver and dbt for silver→gold.

## Decision

**PySpark for silver**, sharing bronze's Spark session setup, catalog configuration and operational fixes.
Chosen for one engine across layers and for its weight in the job market, with the size mismatch acknowledged.

## Consequences

- What becomes easier: one set of failure modes and configuration; WAP and Iceberg procedures reused.
- What becomes harder: per-run overhead and tuning that a single-node engine would not need.
- Risks we accept (and how we'd notice them going wrong): slow small runs. Measured as run time per day in the
  run log.
- When we would revisit this: in Module 7, if the cloud live path's per-run startup or cost is a problem, a
  DuckDB job writing through the managed REST catalog becomes the candidate for the live path. Iceberg keeps
  the tables engine-neutral, so this is a contained change.

## How I'd explain this in an interview

I used PySpark for bronze and silver: one engine across layers means one set of failure modes to operate. At
2 GB a day it is oversized, and I know where (JVM startup and memory tuning); a single-node engine like DuckDB
would be faster per run. Because the tables are Iceberg, swapping the engine for one layer is a contained
change, and I noted when I would do it.
