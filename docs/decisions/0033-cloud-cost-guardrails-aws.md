# 0033. Cloud cost guardrails on AWS: free plan now, fast per-resource caps, a budget kill switch below the ceiling

- **Status:** Accepted; the healthy-month retention is superseded by [0035](0035-cloud-healthy-window.md) (December 2025 to February 2026)
- **Date:** 2026-12-29
- **Module:** 7
- **Supersedes:** [0027](0027-cloud-cost-guardrails.md). Same structure (fast caps + a lagging backstop); the AWS mapping,
  new prices, and the free plan.

## Context

- requirements.md: **never above \$10/month**, enforced by hard caps, not only alerts. Guardrails are in place
  **before** any data is loaded.
- **Free plan (until ~end of June 2027 or until the \$100 credits run out):** AWS cannot charge the account. When
  credits or time run out, resources stop, and data is kept for 90 days. So today the real out-of-pocket cap is
  **\$0**, guaranteed by AWS.
- **Paid plan (later, if we upgrade):** AWS offers a per-project **spend limit** that pauses the project's resources
  when reached, but **its minimum is \$20**. That's above our ceiling, so it can only be an extra backstop.
- **AWS Budgets** alert on actual and forecast cost. Like Azure's, **cost data lags by hours, up to about a day**.
  A budget can notify an SNS topic, which can run a Lambda.
- **CloudWatch Logs has no daily ingestion cap** (unlike Azure's Log Analytics). Ingestion costs \$0.5985/GB
  beyond the always-free 5 GB.
- **Prices:** London, AWS price list, 2026-12-29 (see ADR-0030 and 0031).

**Expected bill (steady state, with the retention below):**

| Item | Estimate |
|---|---|
| Storage: ~60 days of lake on Standard (~72 GB × \$0.024) + raw on Glacier Instant Retrieval after 30 days (+27 GB/month × \$0.005) | ~\$2–3, growing ~\$0.14/month |
| S3 requests (Iceberg writes, Spark reads) | ~\$0.50–1.50 (to measure) |
| `raw-hourly` on Fargate + public IP | ~\$0.35 |
| `lake-daily` on Fargate Spot + public IP | ~\$1 (on-demand: ~\$3.40) |
| Glue catalog, EventBridge Scheduler, Lambda, CloudWatch Logs (< 5 GB), SNS email, Budgets | \$0 |
| CloudWatch alarms (2–3 × \$0.10) | ~\$0.30 |
| **Total** | **~\$4–6/month** (~\$6.50–8.50 if Spot is unavailable) |

**Accidents and their cost if nobody notices:**

| Accident | Cost |
|---|---|
| `lake-daily` hangs at 4 vCPU / 8 GB (on-demand) | ~\$5.40/day |
| A NAT gateway appears (copied from a tutorial) | ~\$1.10/day + data |
| The cloud ingest window is wrong and pulls 2015–2026 (4.8 TB) | ~\$115/month in storage + requests |
| Verbose logs flood CloudWatch | \$0.60/GB |
| Lake grows with no retention (+36 GB/month) | +\$0.86/month every month; over the ceiling within ~6 months |

## Options considered

Same as ADR-0027: (A) budget alerts only (fails the requirement), (B) budget kill switch only (a day late),
(C) fast per-resource caps + a budget kill switch as the backstop.

## Decision

**C**, in four layers:

0. **Design:**
   - nothing always on;
   - no NAT gateway;
   - no interface endpoints (only the free S3 gateway endpoint);
   - no container registry fee (GHCR);
   - the catalog touched only daily;
   - the daily job on Spot.
1. **Fast per-resource caps (minutes):**
   - **Timeouts:** the in-container wrapper (`raw-hourly` 15 min, `lake-daily` 90 min) and the **sweeper Lambda**
     every 15 min, which stops any task running longer than its limit (ADR-0031).
   - **Cloud window guard in code:** the cloud configuration refuses any ingest range outside the agreed window.
   - **Log flood:** CloudWatch log groups with 14-day retention. A **CloudWatch alarm on `IncomingBytes`**
     (> 150 MB/day) triggers the kill switch.
   - **Retention, so storage can't creep:**
     - bronze and silver keep a rolling **60 days** in the cloud (old days deleted, snapshots expired), **plus the
       healthy month** (ADR-0001; about +36 GB, ~\$0.90/month), configured as `GH_CLOUD_HEALTHY_MONTH` (now `GH_CLOUD_HEALTHY_MONTHS`, December 2025 to February 2026, ADR-0035);
     - the same window bounds the ingest: a cloud backfill outside it is refused, and the live `--since` is clamped;
     - gold keeps everything (small aggregates);
     - raw keeps everything, on Glacier Instant Retrieval.
     - History lives locally (ADR-0001).
2. **Account backstop (hours to a day):**
   - A **\$10 monthly cost budget**, measured **before credits**, so it tracks what the bill *would* be, on the
     free plan too.
   - It emails at 50%, 80%, 100% actual and at 100% forecast.
   - At **\$7 actual** an SNS topic runs the **kill-switch Lambda**: it disables both schedules and stops running
     tasks. Restart is manual, after a look.
   - The trip point is \$7, not 0027's \$6: the normal bill is now ~\$4–6, so \$6 could trip in a normal month,
     and every fast runaway above has its own guard.
3. **Lifecycle:**
   - raw → Glacier Instant Retrieval after **30 days**;
   - noncurrent object versions expire after **14 days** (ADR-0032);
   - **incomplete multipart uploads aborted after 1 day** (a classic hidden S3 cost: failed large uploads leave
     invisible, billed parts).
4. **When we upgrade to the Paid plan:** also set the project's spend limit at its minimum (\$20) as a last-resort
   pause. Our own \$10 layers stay the primary cap.

All of this is Terraform. The budget and the SNS topic go in the **bootstrap** stack, so they exist before any
other resource (ADR-0034). `docs/costs.md` records the actual monthly cost before credits and its breakdown, and
the trip points are tuned after the first real week.

## Consequences

- **What becomes easier:** today nothing can cost real money. The design is already right for the day we upgrade.
- **What becomes harder:** more moving parts (budget, SNS, two Lambdas, an alarm, a retention step in the daily job).
  The kill switch and the sweeper must be tested (Break it).
- **Risks we accept:**
  - After the upgrade, the cap turns cost into **downtime**, and only after up to ~\$7–10 has been spent.
  - An unknown runaway with no fast guard could pass \$10 before the lagging budget fires (same as 0027).
  - Deleting cloud lake days older than 60 days means old detail queries run locally, not in the cloud.
- **When we would revisit this:**
  - after `docs/costs.md` shows the first month;
  - before the free plan ends (decide whether to upgrade);
  - if a new resource type is added, since it needs its own fast guard;
  - if AWS lowers the spend-limit minimum to \$10 or below.

## How I'd explain this in an interview

"The normal bill is about \$5 a month, and the account is on AWS's free plan, so today it physically can't charge
me. I still built the cap as if it could. Every failure mode that burns more than a few dollars a day has a fast
guard: task timeouts with a sweeper, a log-volume alarm, a guard on the ingest window and storage retention. A
budget kill switch at \$7, measured before credits, is the backstop, set below \$10 because cost data lags by up to a day."
