# 0018. Orchestration with Dagster (OSS, native, local); our own state stays the source of truth

- **Status:** Accepted
- **Date:** 2026-12-27
- **Module:** 5

## Context

- Today the pipeline is a set of CLIs (`gh-ingest`, `gh-bronze`, `gh-silver`, `gh-pipeline`, dbt). They have
  **no scheduling, no step-level retries, no alerting, no single view of what is built**, and no one-command
  backfill across all layers. dbt is not in the chain.
- Every step is already idempotent and works on an explicit time slice (hour, day, or a lookback window
  anchored on data, not on the clock). The steps are **asset-shaped**: "replace day D of silver" is a partition of a table.
- State already exists in the data: the raw manifest (ADR-0003), Iceberg snapshots, and the silver run log with
  `_bronze_input_hash` per day (ADR-0013).
- **A full prod build is running outside any orchestrator** (`gh-pipeline run`, about 4–5 more days at the end of
  December 2026). Re-running it so a tool "knows" about it is not acceptable.
- Constraint (ADR-0001, clarified 2026-12-27): the **PC is not a 24/7 machine**. The orchestrator runs while the
  PC is on and catches up afterwards. An always-on cloud service is acceptable within $10/month.
- Tool facts (checked 2026-12-26, third-party sources for prices):
  - **Dagster 1.13**: asset-first, with mature time partitions and partition mappings. `dagster-dbt` turns
    every dbt model into an asset.
  - **Airflow 3.4**: task-first. Partitioned assets were added in 3.2 (Apr 2026) and extended in 3.3 (Jul 2026).
    It dominates job ads.
  - Managed hosting costs more than the budget: Dagster+ Solo is $10/month + $0.04 per credit, about $70/month
    for our volume. MWAA starts at about $350/month. Self-hosted open source is free.

## Options considered

### Tool
- **A. Dagster (asset-based).** Hourly → daily mapping, runless asset events (to adopt existing state) and
  partition backfills are long-standing features. Light locally (one process, SQLite storage). Cons: fewer job
  ads. Some sources report a Prefect/Dagster Labs deal (unconfirmed), which adds some uncertainty for the open-source project.
- **B. Airflow 3 (task-based, assets on top).** Biggest CV signal. AWS has a pay-per-task MWAA Serverless.
  Cons: the partitioned-asset features we would depend on are ~8 months old. Heavier locally (scheduler, API
  server, DAG processor, Postgres). Running one task without the scheduler is a debugging path, not a production one.
- **C. Prefect.** No partition model: the hourly → daily logic would be hand-built. Ruled out.

### Where the truth lives
- **D. The orchestrator's database replaces our state.** One place to look. But correctness then depends on a
  tool's database, switching tools loses it, and it forces the 5-day re-run.
- **E. Our state stays the truth, and the orchestrator sits on top.** The orchestrator triggers, retries, alerts and
  keeps run history. It *mirrors* the data state. Cons: the two views can drift apart, so a reconciliation step is needed.

### Runtime
- **F. Docker Compose** (web UI, daemon and Postgres as containers). Same image as a future cloud job. But Spark,
  Java and the FUSE-mounted HDD would have to work inside containers (volumes, memory limits) for no local gain.
- **G. Native** (`dagster dev` in the project's virtualenv). Uses the environment that already works.

## Decision

**A + E + G: Dagster OSS, run natively, with our own state as the source of truth.**

- **Dagster OSS 1.13.x + `dagster-dbt`**, versions pinned at build. No Dagster+.
- **Runtime:** `dagster dev` (web UI + daemon) while the PC is on, optionally as a user service started at login.
  Instance storage (run history, event log) is SQLite under `data/dagster_home/` on the SSD, never on the OS disk.
  Docker comes in Module 7/8, when the cloud needs an image.
- **Thin wrappers:** assets call the existing bronze and silver functions and the dbt project. No pipeline logic
  moves into orchestration code, and the CLIs keep working without Dagster.
- **Source of truth:** the raw manifest, Iceberg tables and silver run log. Dagster's database holds **run history
  only**. Losing it costs history, never correctness.
- **Adopting existing state (no re-run):**
  - A one-off `adopt` job reads the manifest (done or missing hours) and the silver run log (published days). It
    records **runless materialisations** for those raw hours, bronze days and silver days, without executing them.
  - A reconciliation sensor (hourly) does the same for anything built outside Dagster, e.g. a manual `gh-silver` run.
  - Silver already compares `_bronze_input_hash` per day. A triggered run for an unchanged day is a cheap no-op.
- **Cloud (decided in Module 7):** the same assets run either as short-lived jobs started by the cloud's
  scheduler (`dagster asset materialize --partition …`, no daemon, cents per month, little UI history) or on a
  small always-on VM if that fits the budget.

### Challenge scenarios (and what happens)
- **Dagster's SQLite database is deleted.** Re-run `adopt`: every built partition shows as materialised again. Run
  history and logs before the loss are gone. Data is untouched.
- **Someone rebuilds 2019-03-14 with `gh-silver` by hand.** Within an hour, the reconciliation sensor records the
  new materialisation, and downstream assets see that silver changed.
- **The orchestrator is started while `gh-pipeline` is still running on prod.** Both would write to the
  single-writer SQLite catalog. So the build and tests use the **dev catalog only**. Prod is adopted after the run
  ends and after the V0→V1 catalog upgrade (backup first, with the learner's OK).
- **We later move to Airflow.** The steps are plain functions and CLIs, and the state is in the data. Only the thin
  wrapper layer is rewritten. Nothing is rebuilt.

## Consequences

- What becomes easier: one UI for which hour or day is built, failed or stale in every layer. Lineage from raw
  hour to mart. Backfills, retries and alerts in one place.
- What becomes harder: two views of state to keep in step (adopt + reconciliation). One more dependency to upgrade.
- Risks we accept (and how we'd notice them going wrong):
  - **The views drift** (a partition marked built that isn't, or the reverse). Noticed when the reconciliation
    sensor records a change. A Module 6 check can compare the two.
  - **Less Airflow on the CV.** Mitigated: the README maps the graph to Airflow terms (partitioned assets,
    timetables, pools), and the concepts transfer.
  - **Dagster project risk** (ownership, licence or pricing changes). Low cost to leave, because of the thin wrappers.
- When we would revisit this: if the cloud runtime in Module 7 favours Airflow (e.g. MWAA Serverless is the only
  cheap option), or if Dagster OSS stops being maintained.

## How I'd explain this in an interview

I chose Dagster because my pipeline is naturally asset-shaped: hourly raw files feeding daily tables, and Dagster
models exactly that, with partition mappings and partition backfills. The orchestrator wraps my existing idempotent
steps and doesn't own correctness. The real state lives in the data (a manifest, Iceberg snapshots, a run log), so
I could adopt five years of already-built partitions without recomputing anything. If its database were lost, I'd
lose history, not data.

## Implementation notes (Build, 2026-12-27)

- Package `src/gh_events/orchestration/`; launcher `orchestration/orchestrate.sh dev|prod [adopt|backfill|gold]`;
  instance config `orchestration/dagster.yaml` (copied into `data/dagster_home/<env>/`). Dagster 1.13.35,
  dagster-dbt 0.29.35 (protobuf held < 7 for dbt-core, so grpcio-health-checking < 1.76).
- **Reconcile is a scheduled job, not a sensor:** reading the whole manifest takes ~100 s on the HDD (105k files),
  longer than a sensor may run. It runs hourly at :30; `adopt` is the same job with a full bronze scan.
- **Dagster's SQLite storage can't wipe a single partition.** An hour that stops being terminal (e.g. a lost file)
  is recorded as an *observation* with its status; the raw sensor reads observations and requests the hour again.
- **Catalog V1:** the orchestrator's Spark sessions use the JDBC catalog's V1 schema (needed by dbt's views). A new
  catalog is created as V1; the existing prod catalog is migrated by its first orchestrated run, so prod waits for
  a backup and the learner's OK (carry-over from Module 4).
- Verified on a dev lake (`data/dev-orch`, 2015-01-01…03): adopt recorded 48 hours, the sensor downloaded day 3 live,
  automation built bronze 1–3, silver 1–3 and all 26 dbt nodes; a CLI backfill of two days ran through the queue.
