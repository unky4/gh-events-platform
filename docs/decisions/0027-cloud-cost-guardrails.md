# 0027. Cloud cost guardrails: fast per-resource caps, a budget kill switch below the ceiling

- **Status:** Superseded by [0033](0033-cloud-cost-guardrails-aws.md) (Azure sign-up failed; moved to AWS)
- **Date:** 2026-12-29
- **Module:** 7

## Context

- requirements.md: **never above \$10/month**, enforced by hard caps, not only alerts. Guardrails are in place
  **before** any data is loaded (global rule).
- **Azure pay-as-you-go has no spending limit.** Spending limits exist only on credit-based subscriptions. A budget
  only alerts; billing continues. A budget can trigger an action group that runs automation, but **cost data reaches
  Cost Management with a lag of hours, up to about a day**, so a budget alone can't stop a fast runaway in time.
- Prices: UK South, Azure Retail Prices API, 2026-12-28.

**Expected bill (normal operation):**

| Item | Estimate |
|---|---|
| Storage: ~50 GB raw on cool (\$0.011) + ~80 GB lake on hot (\$0.019) | ~\$2.10 |
| Storage operations (hot writes \$0.077 per 10k) | ~\$0.10–0.50 |
| Container Apps jobs (inside the free grant, ADR-0025) | \$0–1 |
| Catalog database (free offer, ADR-0024) | \$0 |
| Log Analytics (first 5 GB/month free, then \$2.88/GB) | \$0 |
| **Total** | **~\$2–4/month** |

**Accidents and their cost if nobody notices:**

| Accident | Cost |
|---|---|
| A Spark job hangs at 4 vCPU / 8 GiB | ~\$14.50/day |
| Something keeps the catalog database awake | 0.5 vCore × \$0.652/h ≈ \$7.80/day |
| The cloud ingest window is set wrong and pulls 2015–2026 (4.8 TB) | ~\$50–100/month in storage |
| Verbose logs flood Log Analytics | \$2.88/GB |

## Options considered

- **A. Budget alerts only:** the standard minimum, but they notify and don't stop anything. Fails the requirement.
- **B. A budget kill switch only:** stops everything, but a day late; a \$14/day runaway passes \$10 first.
- **C. Fast per-resource caps for every runaway above a few \$/day + a budget kill switch as the backstop.**

## Decision

**C**, in three layers:

0. **Design:** nothing always on, no public IPs, no container registry fee (GitHub Container Registry), the catalog
   touched only daily (ADR-0024).
1. **Fast per-resource caps (minutes):**
   - **Job timeouts, no retries:** `raw-hourly` 15 min, `lake-daily` 90 min (ADR-0025).
   - **Catalog database:** free offer in "continue with charges" mode. An Azure Monitor metric alert on
     `free_amount_remaining` (warn at 10,000 vCore-s) triggers automation. At a set overage (~30,000 billed vCore-s
     ≈ \$5) it switches the database to "pause when the free amount runs out".
   - **Cloud window guard in code:** the cloud configuration refuses any ingest range outside the agreed window
     (one healthy month + live).
   - **Log Analytics daily ingestion cap** (0.15 GB/day). A real hard cap: logging stops, billing doesn't grow.
2. **Subscription backstop (hours to a day):** a **\$10 budget** emails at 50%, 80%, 100% and on the forecasted
   100%. At **\$6 actual** (below the ceiling because of the lag) the action group runs the kill switch: it disables
   every job's schedule and sets the database to pause. Restart is manual, after a look.
3. **Lifecycle:** raw moves to the cool tier **30 days** after creation (cool has a 30-day minimum, so moving it sooner
   gains nothing). Soft-deleted versions are purged after 14 days (ADR-0026).

All of this is Terraform, applied before the first byte of data. `docs/costs.md` records the actual monthly bill
and its breakdown, and the trip points are tuned after the first real week.

## Consequences

- **What becomes easier:** every known failure mode costing more than a few dollars a day has its own fast guard;
  the expected bill is ~\$3.
- **What becomes harder:** more moving parts (alert rules, action group, automation, custom role). The kill switch
  must itself be tested (Break it).
- **Risks we accept:**
  - The cap turns cost into **downtime**, and only after up to ~\$6–10 has been spent. It is not a \$0 cap.
  - An unknown runaway is caught only by the lagging backstop. Spending between \$6 and the moment of the trigger
    could go past \$10 if something burns faster than ~\$4/day and has no fast guard.
  - Metric alerts and automation have small costs (cents). Email alerts are free.
- **When we would revisit this:** after `docs/costs.md` shows the first month; if a new resource type is added (it
  needs its own fast guard); if Azure adds a real spending cap for pay-as-you-go.

## How I'd explain this in an interview

The normal bill is about \$3. Azure pay-as-you-go has no spending cap, so I built one: every failure mode that
could burn more than a few dollars a day has a fast guard, like job timeouts, a log ingestion cap and a metric alert on
the free database, and a budget kill switch at \$6 is the backstop, set below \$10 because cost data lags by up to a day.
