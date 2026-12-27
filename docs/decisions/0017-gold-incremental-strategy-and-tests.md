# 0017. Gold incremental strategy (2-day lookback + explicit backfills) and dbt tests

- **Status:** Accepted. "Finding what changed" for Dagster runs superseded by [0021](0021-gold-reprocesses-changed-silver-days.md)
- **Date:** 2026-12-26
- **Module:** 4

## Context

- Rebuilding gold from all of silver (billions of events) on every hourly run is not affordable. Incremental
  models process only new or changed data.
- dbt incremental strategies on Spark + Iceberg: `append`, `insert_overwrite` (replace whole partitions),
  `merge` on a `unique_key`, and `microbatch` (dbt 1.9+, support on Spark to be verified).
- How silver changes (ADR-0013): whole days are published, deterministically. **No late data**: 0 of 21.0M
  events fell outside their file's hour, so an event never arrives in a later file. Old silver days change only
  when *we* republish them (a contract fix, a rebuild).
- The industry default for "what changed" is a **lookback window**: reprocess the last N days on every run.
  Changes older than the window happen rarely and on purpose, and are handled by a targeted backfill.
- dbt tests come in two kinds: **data tests** on real tables after each build, and **unit tests** that check a
  model's logic on made-up input rows, run in CI. Tests see the rows that exist, never rows that are missing.

## Options considered

### Finding what changed
- **A. Watermark** (`created_at > max(created_at)` in the target): loses gaps and republished days. Ruled out (M1).
- **B. Lookback window** of N days + explicit backfills for known changes: simple, standard, blind to an old
  republish that nobody backfills.
- **C. State-driven**: gold stores silver's `_bronze_input_hash` per day and rebuilds days whose hash changed.
  Catches everything, but needs more machinery in every model.

### Window anchor
- Wall-clock "now − N days" vs **the target's latest day − N days**. Anchored on wall-clock time, a backfill
  of 2016 data would never fall inside the window.

## Decision

**B: a lookback window of N = 2 days**, anchored on the target table's latest day, with explicit backfills for
anything older. C's idea is kept as a *check*, not as the main mechanism (Module 6).

- The window covers days still being written: today and yesterday (bronze only settles after its lateness window).
- **The first build of each model is a full build** (dbt's normal first run of an incremental model). Because the
  window is anchored on the target's latest day, an in-order backfill (as the pipeline runs now) is also picked up.
- **Backfill:** `dbt build --vars '{start_day: …, end_day: …}'` reprocesses an explicit date range;
  `--full-refresh` rebuilds a model from scratch.

Per kind of table:
| Table kind | Strategy | Unit of work |
|---|---|---|
| Day-grain facts (`fct_ai_signals`, `fct_repo_daily_activity`) | `insert_overwrite`, partitioned by day | the days in the window, replaced whole |
| Accumulating snapshots (`fct_issues`, `fct_pull_requests`) | `merge` on the grain key, milestones combined with `least` / `greatest` / "ever true" | issues / PRs with events in the window |
| Dimensions, marts | full `table` rebuild, daily, from compact intermediate tables | everything (cheap: small inputs) |
| `fct_events` | view | nothing to build |

The accumulating snapshots are partitioned by month of `opened_at`, so a merge rewrites mostly recent files.

**Tests** (severity: grain, SCD2 and reconciliation are `error` and fail the run; statistical checks `warn`):
- Grain: `unique` + `not_null` on every table's key (multi-column keys with
  `dbt_utils.unique_combination_of_columns`).
- SCD2: no overlapping `[valid_from, valid_to)` per id; exactly one `is_current` row per id.
- Relationships: every fact's `repo_id` / `actor_id` exists in its dimension.
- `accepted_values` on event types (the 16 contract types) and AI signal types.
- Reconciliation: events per day in gold (`fct_events`, `fct_repo_daily_activity` sums) = silver.
- **Unit tests** (dbt 1.8+) for the logic: a repo renamed mid-period → two versions, each fact joins the right
  one; an issue answered by its own author, by a bot, then by a human; a late first reply merging into an old row.
- Cost: on big tables, data tests run on the incremental window (`where` config); full-table runs weekly.

### Challenge scenarios (and what happens)
- **Hourly run, an event for yesterday arrives today.** Can't happen at the source (no lateness measured), but
  if silver republishes yesterday, yesterday is inside the 2-day window and is replaced.
- **Silver day 2019-03-14 is republished after a contract fix.** Outside the window: gold stays stale until
  someone runs a backfill for that date. Mitigation: the Module 6 check compares silver's input hash per day
  with the hash gold was built from, and alerts on mismatch.
- **The same window is run twice.** Day facts: same partitions replaced with the same rows. Snapshots:
  `least(x, x) = x`. Identical tables.
- **A republished day has *fewer* comments than before** (a duplicate removed). The day facts are replaced;
  the issue's `first_response_at` can't move later by merge. Covered by the backfill rule: a known correction
  is backfilled with `--full-refresh` on the affected snapshot model.
- **A relationship breaks** (a fact's `repo_id` missing in `dim_repo`, e.g. dimensions built before the newest
  day). The test fails the run; the daily dimension rebuild runs after the facts.

## Consequences

- What becomes easier: one rule for routine runs, one command for backfills; every model is safe to re-run.
- What becomes harder: corrections to old data are a manual step until the Module 6 check exists.
- Risks we accept (and how we'd notice them going wrong):
  - **A forgotten backfill leaves gold silently stale.** Noticed by the hash comparison check (Module 6) and the
    silver↔gold reconciliation test (only inside the window until the weekly full run).
  - Merge-based snapshots can't undo a milestone when input rows disappear; needs a full refresh, by design.
- When we would revisit this:
  - If republishing old silver days becomes routine → state-driven (C) as the main mechanism.
  - If dbt `microbatch` is supported on dbt-spark + Iceberg → it could replace the hand-written window filter.

## How I'd explain this in an interview

Gold is incremental: every run reprocesses a two-day lookback window, which covers the days still being written,
because we measured that the source has no late data. Day-level facts replace whole partitions, and the
accumulating snapshots merge milestones with min and max, so re-runs are idempotent. Older corrections are
deliberate, so they're handled by an explicit backfill, and a hash comparison against silver catches a backfill
someone forgot. Tests guard the grain, the SCD2 versions and the row counts, and unit tests check the logic on fixtures.

## Implementation notes (Build, 2026-12-26)

- The window start is computed at compile time (`run_query` on the target), so silver is read with a literal day
  filter and Iceberg prunes partitions. A routine run has no upper bound: one dev run with no range caught up every
  newer silver day at once (rest of March 2024, 2025-04, 2025-10, 2026-01). That's the intended backfill behaviour.
- **Idempotence verified:** the same range (2025-04-16 → 2026-01-14, including merges into the issue and PR snapshots)
  run twice gave identical row-hash fingerprints for all 9 materialised tables.
- `dbt_utils` is not used: one small generic test (`unique_combination`) covers multi-column grain keys, which saves a package dependency.
- Big-fact data tests can be limited with `--vars '{test_from_day: …}'`; the reconciliation test checks the latest
  window, or every day with `full_tests: true`.
- `int_event_type_daily` stores silver's `_bronze_input_hash` per day: the input for the Module 6 staleness check.
- 3 dbt unit tests: renames (including the same-second tie), the issue response rules, a late reply merging into an old issue.
