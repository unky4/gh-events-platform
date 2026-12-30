# 0001. Scope: history window, event types, freshness and where the platform runs

- **Status:** Accepted; the cloud's "one healthy month" is superseded by [0035](0035-cloud-healthy-window-jan-feb.md) (January and February 2026)
- **Date:** 2026-12-20
- **Module:** 0

## Context

The platform answers three questions (see [requirements](../requirements.md)): visible AI-agent
activity (Q1), issue response time (Q2), and whether they are associated (Q3). Profiling GH Archive
samples from 2015–2026 gave these constraints:

- **Volume:** ~9 MB/hour compressed in 2015, rising to ~98 MB/hour in 2024 (peak). The full
  2015–2026 history is **≈ 4.8 TB compressed** (≈ 30 TB uncompressed). A busy hour is >1 GB of JSON.
- **Schema:** the event envelope is identical from 2015 to 2026. Payloads drift:
  - PushEvent lost `commits` (Oct 2025).
  - PullRequestEvent shrank from 48 fields to 5 (2026).
  - `author_association` disappeared from issues (2026).
  - Pre-2015 data uses an older schema.
- **Source degradation, in stages, cause unconfirmed:**
  - mid-2025: total volume about −40%
  - **Mar–Aug 2026:** non-push types fall ~99% while pushes stay normal
  - **Oct 2026 →:** pushes gone, ~3–9k events/hour instead of >150k
- **Publishing:** one file per hour, published at ~H+1:05 UTC.
- **Resources:** cloud ≤ $10/month (GCS Standard ~$0.02/GB-month, BigQuery ~$6.25/TiB scanned;
  third-party 2026 prices, verify before use). ~10 TB local HDD. No always-on local machine (see clarification below).

## Options considered

### History start

- **A — 2015 (Events-API era):** one schema family, still with drift to handle. Covers all three questions.
- **B — 2011:** a few more years, but needs a mapping layer from the older schema. Little value for Q1–Q3.

### Freshness

- **A — Daily batch:** enough for the monthly metrics. Simplest. Breakage is noticed a day late.
- **B — Hourly micro-batch:** one run per source file. Breakage is noticed within an hour. Freshness can be demonstrated. 24× more runs to monitor.
- **C — Streaming:** no real stream exists (the source is hourly files). Needs always-on infrastructure. Over budget.

### Where data lives

- **A — Local raw history; cloud holds only the live feed and serving tables.** Cheapest, but nothing proves the cloud side handles real volume.
- **B — As A, plus one healthy month of raw in the cloud (~50 GB ≈ $1/month).** Proves real volume in the cloud within budget.
- **C — Everything in the cloud.** The AI era alone is ≈ 2 TB ≈ $40/month. Over budget.

## Decision

- **History:** ingest from 2015 onwards. The pre-2015 schema was different, and schema evolution is already included
  (2015–2026) in the project.
- **Two windows:** ingestion window is 2015 → live, trusted analysis window is 2015 → ~Feb 2026, decided per hour by data quality checks. Metrics are not published as normal numbers outside it.
- **Event types:** land **all** types in raw. Dropping types at download would be silent data loss. All types are used at envelope level; payloads are parsed
  in detail only for Push, PullRequest, Create, Issues and IssueComment events.
- **Freshness:** **hourly**, running live in the cloud on the real feed. Missed hours are caught up automatically.
- **Where it runs (option B):**
  - **Local:** raw history and the historical backfill.
  - **Cloud:** the live hourly pipeline, one healthy month of raw (Jan or Feb 2026) and small serving tables.
  - One codebase. Only configuration differs (environment parity).
- **Budget:** ≤ $10/month cloud, hard ceiling. A budget alert plus hard query caps, set up before first use.

## Consequences

- **What becomes easier:**
  - Full history at zero monthly cost.
  - Each run maps to exactly one source file, which makes tracking and retries simple.
  - Breakage is detected within an hour.
- **What becomes harder:**
  - Two environments to keep identical; this needs automated deployment (Module 8).
  - Historical results must be moved from local to the cloud for the dashboard, and that step must also be safe to re-run.
  - 720 runs/month to monitor instead of 30.
- **Risks we accept:**
  - The local machine is a single point of failure for raw history. GH Archive remains the
    re-downloadable source, so it can be rebuilt (~12 h of download).
  - The trusted-window end date is an estimate from 1 hour/month samples. It is confirmed by full-day profiling and per-hour data quality checks.
  - Prices are third-party estimates until checked against the official rate cards.
- **When we would revisit this:**
  - The source recovers, or its degradation is explained.
  - The budget changes.
  - A new question needs pre-2015 data or other event types in detail.

## How I'd explain this in an interview
Using sampling I measured the amount of data which was about 5TB, that would cost about \$1000 in a year in cloud
storage. To keep costs down, raw history is kept locally and only one month of raw data is stored on cloud, plus
the live hourly pipeline. The cloud side is aimed to be under \$10 a month. Profiling showed significant source degradation 
in stages during 2026. So I separated the ingestion and trusted analysis windows enforced by data quality checks.
Metrics are monthly, meaning that daily updates would have been enough, but I chose hourly because it matches the
source's one-file-per-hour layout and catches breakage within an hour.

## Clarification (2026-12-27, Module 5)

"No always-on server" means **the learner's PC is not made into a 24/7 machine**. It never meant "no always-on cloud
service". An always-on cloud component (e.g. an orchestrator's scheduler) is acceptable **if it fits the $10/month
budget**. No decision in this ADR changes. ADR-0003, -0006 and -0015 cite this constraint. Their choices still hold for
the local side (nothing there assumes the PC stays on). Their cloud-side reasoning is revisited in Module 7 with
this reading.

