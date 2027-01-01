# 0025. Cloud compute: scheduled Container Apps jobs; Dagster stays the local orchestrator

- **Status:** Superseded by [0031](0031-cloud-compute-fargate-scheduled-tasks.md) (Azure sign-up failed; moved to AWS)
- **Date:** 2026-12-29
- **Module:** 7
- **Amends:** ADR-0018 for the cloud environment only (locally, Dagster remains the orchestrator).

## Context

- The cloud runs two kinds of work:
  - **hourly raw ingest:** download one file, verify it, upload it. About a minute, light Python.
  - **the daily lake chain:** bronze → silver → gold (dbt) → DQ. Spark in local mode, minutes on 2–4 vCPU for
    today's small live days. A one-off backfill of the healthy month is ~31 such runs.
- **Azure Container Apps jobs** (Consumption plan) start a container on a cron schedule and bill per second while
  running. The free grant is **180,000 vCPU-s + 360,000 GiB-s per month**; beyond it, $0.000034/vCPU-s and
  $0.000004/GiB-s (UK South, 2026-12-28).
  - Estimate: raw ~22k vCPU-s/month; daily chain at 4 vCPU / 8 GiB × ~15 min ≈ 108k vCPU-s/month. **Inside the grant.**
- **Dagster needs an always-on daemon and a run-storage database** (Postgres, MySQL or SQLite, not Azure SQL).
- ADR-0018: our own state (raw manifest, silver run log, Iceberg commit history) is the source of truth; the
  orchestrator only adds scheduling, retries and alerts. Every step is idempotent and catches up from that state.
- requirements.md: hour H queryable by ~H+1:15 (raw and the source-health panel); lake tables are daily (ADR-0019).

## Options considered

### Option A — Dagster on a small always-on VM, launching Spark work into Container Apps jobs
- Pros: the same orchestrator, UI, sensors and alerts as locally.
- Cons: VM ~$6–8 + disk ~$1.5 (+ ~$3.6 for a public IP), so **most of the budget**. A 24/7 machine for work that runs
  minutes per hour is a cost anti-pattern (amber). Patching and UI access are on us.

### Option B — Scheduled Container Apps jobs, no cloud orchestrator
- Pros: ~$0–2/month, nothing always on, nothing to patch. State-driven catch-up means the scheduler can be dumb.
- Cons: two ways of running the same code (Dagster locally, cron in the cloud). Cloud alerting has to be rebuilt
  with Azure Monitor. Gold's changed-day range can't come from Dagster's event log.

### Option C — Dagster+ managed, or Dagster started per run with external storage
- Cons: a paid plan, or Postgres (~$13+/month), or a SQLite file copied to and from blob storage (fragile). Rejected.

## Decision

**B.** One container image, two Container Apps jobs on cron schedules:

- **`raw-hourly`** (`7 * * * *`, 0.5 vCPU / 1 GiB, **timeout 15 min**, no retries): runs the existing state-driven
  ingest for the cloud window. It plans every hour that isn't terminal, so a missed run is caught up by the next one.
- **`lake-daily`** (`30 2 * * *`, 4 vCPU / 8 GiB, **timeout 90 min**, no retries): one entrypoint chaining the
  existing steps:
  1. `gh-pipeline run` (bronze → silver, complete days only)
  2. gold with dbt over the silver days that changed since gold's last commit
  3. DQ checks
  4. export of the serving files

  Gold's range comes from **silver's Iceberg commit history** since gold's last commit (the ADR-0023 mechanism),
  replacing Dagster's event log (ADR-0021). It falls back to the 2-day lookback.
- **No overlapping runs, by construction:** each job's timeout is shorter than its interval (15 min < 1 h,
  90 min < 24 h). Container Apps doesn't stop a scheduled job from starting while the previous run is still going.
- **Alerts:** an Azure Monitor alert on failed job executions, and a freshness check inside `lake-daily` (newest raw
  hour older than 3 h → fail loudly). Both email through one action group (ADR-0027).
- **Images:** GitHub Container Registry, a public image with no secrets in it (Azure Container Registry Basic is ~$5/month).
- **Locally nothing changes:** Dagster orchestrates history, backfills and lineage (ADR-0018…0021).

## Consequences

- **What becomes easier:** ~$0 compute, nothing always on, one image. A dead run is fixed by the next run.
- **What becomes harder:** the cloud has no lineage UI or asset view; we see executions and logs in the Azure
  portal. Gold's change detection now has a second implementation (commit history), which needs its own test.
- **Risks we accept (and how we'd notice them going wrong):**
  - *Hour 23 is late at 02:30:* that day isn't complete, so bronze skips it and tomorrow's run builds it. The
    freshness check alerts only if raw itself is stale.
  - *`lake-daily` hits its timeout during the month backfill:* the run is killed; every step is idempotent, so the
    next run resumes. The backfill is run as a manual execution with a longer timeout.
  - *Spark fits in 8 GiB only for small days:* a healthy 2026 day (~2–3 GB compressed raw) may need tuning
    (shuffle partitions, batch size). Found in the backfill, before the live schedule matters.
- **When we would revisit this:** if the cloud gets more than two jobs or real fan-out (an orchestrator then earns
  its cost); if the budget allows ~$10 more.

## How I'd explain this in an interview

"The cloud pipeline is two scheduled serverless container jobs: an hourly one for ingest and a daily one for the lake.
Every step is idempotent and catches up from its own state, so the scheduler can be dumb and a missed run is fixed by
the next one. I kept Dagster for local backfills and lineage instead of paying for an always-on orchestrator."
