# 0035. The cloud keeps January and February 2026 (not one healthy month), so Q2/Q3 can be answered there

- **Status:** Accepted
- **Date:** 2026-12-30
- **Module:** 7
- **Supersedes (in part):** [0001](0001-scope.md) ("one healthy month of raw in the cloud") and the healthy-month
  retention in [0033](0033-cloud-cost-guardrails-aws.md). Everything else in both stays.

## Context

- The first full cloud run of `gh-cloud-daily` (2026-12-30) built gold with all 46 dbt nodes passing, but
  **`mart_q2_issue_response_monthly` and `mart_q3_repo_month` came out empty**.
- That is ADR-0016 working as designed:
  - right-censoring: a month is published only when all its issues have had `response_censor_days` (30) to get
    a reply;
  - replies count only up to `trusted_end` (2026-02-28).
- With only January in the cloud, January's issues never get those 30 days (there is no February), and December is
  after `trusted_end` (the degraded source). So the cloud could answer Q1 and daily activity, but not Q2/Q3.
- Measured sizes for one healthy month:
  - raw ~0.9 GB/day, so ~25 GB, on Glacier Instant Retrieval after 30 days (~\$0.13/month);
  - bronze + silver ~1.2 GB/day, so ~34 GB on S3 Standard (~\$0.80/month);
  - backfill: one raw ingest (~30 min of small tasks) and ~3.5 h of the 4 vCPU / 8 GB task (~\$1, one-off).

## Options considered

### Option A — keep January and February 2026 (the trusted range)
- How it works: `GH_CLOUD_HEALTHY_MONTHS` = `2026-01..2026-02`. The ingest guard allows it, and retention keeps
  both months.
- Pros:
  - all four questions are answered in the cloud;
  - the cloud window matches `trusted_end` in docs/requirements.md;
  - the cost is small and fixed: it doesn't grow with time.
- Cons: about +\$0.95/month and a ~\$1 backfill. ADR-0001's "one healthy month" changes.

### Option B — leave it: the cloud serves Q1 and activity; Q2/Q3 come from the local platform
- Pros: no cost.
- Cons: the cloud dashboard shows half the project's questions, which is weaker as a demo.

### Option C — shorten the censor window in the cloud
- Cons: it biases the response-time medians (late replies are cut off), which is the flaw ADR-0016 exists to
  prevent. Rejected.

## Decision

Option A: the cloud keeps **January and February 2026** plus the rolling 60 live days. This is configured as
`GH_CLOUD_HEALTHY_MONTHS` (`YYYY-MM` or `YYYY-MM..YYYY-MM`, default `2026-01..2026-02`).

## Consequences

- **What becomes easier:** the cloud gold layer is a complete copy of the trusted analysis (Q1–Q3 and daily
  activity), and the serving export has non-empty tables for all four questions.
- **What becomes harder:** nothing in the code. The window became a range of months, not one month.
- **Risks we accept:**
  - The steady storage bill goes from ~\$1.5 to ~\$2.5/month, still far below the \$7 kill switch and the \$10
    budget (ADR-0033).
  - We would notice drift through the budget emails at 50% and 80%.
- **When we would revisit this:**
  - if the free plan ends and the paid bill matters more than the demo;
  - if `trusted_end` moves.

## How I'd explain this in an interview

"My response-time metric only publishes a month once every issue has had 30 days to get a reply. Otherwise late
replies would be cut off and the medians would look too good. The cloud first kept only January, so January could
never be published there. Keeping February too costs about a dollar a month and makes the cloud answer every
question, and I chose that over loosening the statistic."
