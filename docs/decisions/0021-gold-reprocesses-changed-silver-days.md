# 0021. Gold reprocesses the silver days that changed (orchestrator-driven range)

- **Status:** Accepted
- **Date:** 2026-12-27
- **Module:** 5
- **Supersedes in part:** [0017](0017-gold-incremental-strategy-and-tests.md), "Finding what changed", for runs started by Dagster

## Context

- ADR-0017 picks gold's input days with a **2-day lookback anchored on the target's latest day**. It accepted one
  risk: an old silver day that changes is missed unless someone backfills it. The assumption was that old days only
  change when *we* republish them on purpose.
- **Break it (Module 5) showed a second, routine way to get there.** One corrupt raw hour (2015-01-04T07) blocked
  bronze 01-04, so silver 01-04 and 01-05 waited, but 01-06 and 01-07 built. Gold ran and its latest day became
  01-07. After the quarantine, 01-04 and 01-05 published, but they were outside the window (01-06…01-07).
  **Gold had no rows for those two days, and nothing failed.** The silver↔gold reconciliation test checks the same
  window, so it passed. An explicit gold range run fixed it: `fct_repo_daily_activity` 502,308 → 727,227 rows.
- Under Dagster, out-of-order days are normal: any day blocked for more than ~2 days (a bad file, a source outage, a
  backfill of an older range) leaves a permanent hole.
- Dagster already records which silver days materialised, when, and whether anything changed: the `silver_day` step
  writes `outcome=unchanged` when the input hash matches (ADR-0013). That is the information we need.

## Options considered

### Option A — the orchestrator passes the changed days to dbt
- How it works: before `dbt build`, the gold step reads silver materialisations recorded since gold last
  materialised, keeps those whose outcome isn't `unchanged`, and passes their span as `start_day`/`end_day`.
  With no changed days, dbt's own lookback applies, as before.
- Pros: catches out-of-order days and republished old days. Reuses state that already exists, and the dbt models
  don't change.
- Cons: one contiguous range, so two far-apart changed days reprocess everything between them. Gold's correctness now
  depends on Dagster's event log. A run outside Dagster (the CLI) still uses the lookback.

### Option B — widen the lookback (e.g. 7 days)
- One line. But every run reprocesses 7 days, and a day blocked for longer still falls through. It moves the hole
  rather than closing it.

### Option C — keep ADR-0017 and rely on the Module 6 check
- Honest, but the hole stays silent until Module 6 exists, and a manual backfill is needed every time.

## Decision

**A.** A routine gold run reprocesses **the span of silver days that changed since gold last ran**, taken from
Dagster's event log. It falls back to the 2-day lookback when nothing changed. An explicit `start_day`/`end_day`
(backfill) or `full_refresh` in the run config still wins.

- "Since gold last ran" = the **oldest** of the selected models' latest materialisations. A model that failed last
  time gets the changes it missed.
- A silver day **counts as changed unless** its step said `outcome=unchanged`. An adopted day has no outcome, so it
  counts (safe side).
- Never-built models are left out: their first build is a full build anyway (ADR-0017).
- This relies on the `spark` pool (ADR-0019): silver never materialises while a gold run is reading, so no change
  can slip between the read and gold's materialisation.
- The silver↔gold reconciliation test checks **the run's range** when one is given, so it covers the days just built.

## Consequences

- What becomes easier: recovery after a blocked day needs no manual gold step. A deliberate republish of an old
  silver day through Dagster reaches gold too, which closes ADR-0017's main risk for orchestrated runs.
- What becomes harder: the range is invisible in dbt alone. It's logged at the start of each gold run.
- Risks we accept (and how we'd notice them going wrong):
  - **Wide spans:** repairing 2016-03-01 while live data arrives makes one run reprocess 2016 → today. Rare; noticed
    as a long gold run (the 60-min attempt timeout alerts). Mitigation if it happens: run the old range as an explicit
    backfill first.
  - **Lost event log:** if Dagster's storage is reset, the next run falls back to the lookback, and the Module 6
    hash check is the safety net.
  - CLI runs (`gh-pipeline`, plain `dbt build`) keep the ADR-0017 behaviour.
- When we would revisit this:
  - If wide spans become common → run several dbt invocations, one per contiguous range, or move to dbt
    `microbatch` with per-day batches.
  - Module 6: the hash comparison check (silver input hash vs the hash gold was built from) audits this mechanism.

## How I'd explain this in an interview

Our gold layer used a two-day lookback window, which is the industry default. A failure test showed that when a day
is blocked and the days after it build first, the late day lands outside the window and gold silently skips it.
Since the orchestrator already records which silver days changed, gold now asks it for exactly those days and
reprocesses that range. It falls back to the lookback when nothing changed. That turns a silent hole into
something handled automatically, with no change to the dbt models.
