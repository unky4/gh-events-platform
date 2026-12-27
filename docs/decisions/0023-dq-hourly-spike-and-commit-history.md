# 0023. DQ after Break it: an upper limit for hourly volume, and changed days from Iceberg's commit history

- **Status:** Accepted
- **Date:** 2026-12-27
- **Module:** 6
- **Supersedes in part:** [0022](0022-data-quality-strategy.md), the hourly volume rule and how the nightly reconciliation picks its days

## Context

Break it (Module 6) tested ADR-0022's own challenge scenarios, and two of its claims were false:
- **"A 10× spike: volume warns."** A 10× hour of genuinely new events (2015-02-03T15: 319,290 vs usual 30,554) raised
  nothing. The hourly rule only had a lower side, and one hour at 10× moves the day total only to 1.5×, under the 2×
  limit.
- **"Someone deletes part of a silver day: that night R2 finds the gap."** A `DELETE` of half of silver 2015-01-05T10
  on the dev lake was missed by the nightly run. The nightly run took its days from Dagster's event log, and a manual
  delete isn't a Dagster event. Only the weekly full sweep would have found it, up to 7 days later.

## Options considered

### Hourly spike
- **Upper limit at 10× usual.** In the backtest (2015–2025) it adds ~0.3 alerts a year.
- **Leave it to the daily rule.** One hour can never move a day past 2× unless it is ~25× usual.

### Which days the nightly run rechecks
- **A. Iceberg's commit history.** Every commit records the data files it added and deleted, with their partition
  (`day(created_at)`). Days touched by any commit since the last check are rechecked, whoever made the commit.
  Metadata only; snapshots expire after 7 days, so the history stays small.
- **B. A full sweep every night.** Simplest. Cost on the full lake not measured yet.
- **C. Keep the weekly sweep for this case** and correct the ADR to "found within 7 days".

## Decision

- Hourly volume warns **below 10% or above 10×** of usual (warn only, as before).
- **A.** The nightly run rechecks the union of: days with a Dagster materialisation since its last run, days touched by
  any Iceberg commit to bronze `events`, silver `events` or silver `events_quarantine` since its last run, and days not
  yet settled. The weekly full sweep stays as the backstop.

## Consequences

- What becomes easier: a manual delete, a maintenance bug or any out-of-band write is rechecked the same night.
  Verified on the dev lake: delete → nightly run (1 day checked, 1 hour mismatch) → one forced rebuild → next nightly
  24 hours `ok`.
- What becomes harder: the nightly run now reads Iceberg metadata tables (`all_entries`, `snapshots`) of three tables.
- Risks we accept (and how we'd notice them going wrong):
  - Bronze's quarantine table is unpartitioned, so a manual edit to it alone isn't seen until the weekly sweep. It
    normally changes in the same batch as bronze `events`.
  - If snapshots were expired before the nightly run reads them (retention < 1 day), the change would wait for the
    weekly sweep. Retention is 7 days.
  - Raw files deleted by hand don't touch Iceberg; they're found by `gh-ingest` (lost) and `scrub`, as before.
- When we would revisit this: if `all_entries` becomes slow on the full lake (measure on the first prod run), filter
  by snapshot id per table instead of joining.

## How I'd explain this in an interview

I tested the DQ design's own claims by injecting faults, and two were wrong: a 10× hour slipped through because the
rule only looked down, and a manual delete was missed because the nightly check trusted the orchestrator's log of what
changed. The fix for the second was to ask the table format instead: Iceberg's commit history records every change,
whoever made it, so the nightly check now covers writes that bypass the pipeline.
