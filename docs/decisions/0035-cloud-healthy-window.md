# 0035. The cloud keeps December 2025 to February 2026 (not one healthy month), so Q2/Q3 can be answered there

- **Status:** Accepted (2026-12-30); **corrected 2026-12-31** (see "Correction": December 2025 added)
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
- With only January in the cloud, January's issues never get those 30 days (there is no February), and December
  2026 is after `trusted_end` (the degraded source). So the cloud could answer Q1 and daily activity, but not Q2/Q3.
- Measured sizes for one healthy month:
  - raw ~0.9 GB/day, so ~25 GB, on Glacier Instant Retrieval after 30 days (~\$0.13/month);
  - bronze + silver ~1.2 GB/day, so ~34 GB on S3 Standard (~\$0.80/month);
  - backfill: one raw ingest (~30 min of small tasks) and ~3.5–4 h of the 4 vCPU / 8 GB task (~\$1, one-off).

## Options considered

### Option A — keep January and February 2026 (the trusted range): chosen first, then corrected
- How it works: `GH_CLOUD_HEALTHY_MONTHS` = `2026-01..2026-02`. The ingest guard allows it, and retention keeps
  both months.
- Expected: Q2/Q3 publish January. **Wrong:** see "Correction".
- Cons: about +\$0.95/month and a ~\$1 backfill. ADR-0001's "one healthy month" changes.

### Option D — December 2025 to February 2026 (added by the correction)
- How it works: `GH_CLOUD_HEALTHY_MONTHS` = `2025-12..2026-02`.
- Pros:
  - Q2/Q3 publish December 2025;
  - Q1 shows a three-month trend;
  - nothing already loaded is deleted.
- Cons:
  - one more month: about +\$0.95/month and a ~\$1 backfill;
  - Q3 has a single month, so the adopter vs non-adopter comparison is a snapshot, not a trend.

### Option E — December 2025 and January 2026 only
- Pros: Q2/Q3 still get December, and the cost is the same as one extra month.
- Cons: it throws away the February bronze/silver just built, and Q1 loses a month.

### Option B — the cloud serves Q1 and activity; Q2/Q3 come from the local platform
- Pros: no cost.
- Cons: the cloud dashboard shows half the project's questions, which is weaker as a demo.

### Option C — shorten the censor window in the cloud
- Cons: it biases the response-time medians (late replies are cut off), which is the flaw ADR-0016 exists to
  prevent. Rejected.

## Decision

Option D: the cloud keeps **December 2025 to February 2026** plus the rolling 60 live days. This is configured as
`GH_CLOUD_HEALTHY_MONTHS` (`YYYY-MM` or `YYYY-MM..YYYY-MM`, default `2025-12..2026-02`).

## Correction (2026-12-31)

- With January and February loaded, Q2/Q3 were **still empty**.
- Month M publishes only if `last_day(M) <= data_end − 30 days`, and `data_end` is at most `trusted_end` =
  2026-02-28. So the last publishable month is the one ending by **2026-01-29: December 2025**.
- January 2026 needs data up to March 2; February's 28 days miss by two days. The same rule holds locally.
- The mistake: I checked that the month after January was *in the cloud*, not that 30 days after it fit
  *inside the trusted range*. That is a two-line calculation that should have come before the decision.
- December 2025 looks healthy in the local raw zone (~0.8–0.9 GB/day, like January).
- The general rule for the window: a month is answerable for Q2/Q3 only if the month **and the 30 days after it**
  are inside both the cloud window and the trusted range.

## Consequences

- **What becomes easier:**
  - the cloud gold layer answers Q1 (Dec–Feb), Q2/Q3 (December 2025) and daily activity;
  - the serving export has non-empty tables for all four questions.
- **What becomes harder:** nothing in the code. The window became a range of months, not one month.
- **Risks we accept:**
  - The steady storage bill is ~\$2–3/month (raw on Glacier Instant Retrieval), still far below the \$7 kill
    switch and the \$10 budget (ADR-0033).
  - We would notice drift through the budget emails at 50% and 80%.
  - Q3 is one month only in the cloud; the multi-month view stays local.
- **When we would revisit this:**
  - if the free plan ends and the paid bill matters more than the demo;
  - if `trusted_end` moves (a later `trusted_end` would let January and February publish too).

## How I'd explain this in an interview

"My response-time metric only publishes a month once every issue has had 30 days to get a reply. Otherwise late
replies would be cut off and the medians would look too good. The cloud first kept only January, so nothing could
be published there. My first fix added February, and it was still empty: 30 days after January runs past the end of
my trusted data. So the cloud keeps December to February. That costs a couple of dollars a month, and I chose it
over loosening the statistic. The lesson was to do the boundary arithmetic before the decision, not after the run."
