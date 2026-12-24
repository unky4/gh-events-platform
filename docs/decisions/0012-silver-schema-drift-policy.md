# 0012. Silver schema-drift policy: versioned mappings, contract + baseline, tiered audit

- **Status:** Accepted
- **Date:** 2026-12-24
- **Module:** 3

## Context

The same fact lives in different places in different eras. Profiled on 8 sample hours (2015, 2018, 2020,
2024, Apr 2025, Oct 2025, Jan 2026, Jun 2026):

- **Push:** `commits`, `size`, `distinct_size` vanish between Apr and Oct 2025 (`repository_id` added 2024).
- **PullRequest:** `pull_request` shrinks from 48 to 5 fields (`id, number, url, head, base`) in the same window;
  new actions `labeled`, `assigned`, and from 2026 a separate `merged` action (no `merged_at`).
- **Issues / IssueComment:** `author_association` gone by Oct 2025; IssuesEvent gains `labeled`/`assigned`
  actions where only opened/closed/reopened existed (a third of 2025-10 IssuesEvents are `labeled`).
- **Create:** only additive (`full_ref`).
- Changes roll out gradually, on dates we don't know exactly.
- Separate from drift, **coverage loss**: in the 2025-10-15 15:00 sample, PR `closed` fell from 8,461 to 433
  and there is no `merged` action at all, so merges appear to be **missing**, not moved (one hour; to confirm on
  full days).

Bronze keeps the full payload (ADR-0008), so nothing is lost at that layer. The risk in silver is **silent
degradation**: a field moves, extraction returns NULL, the pipeline stays green.

## Options considered

### Era mapping
- **COALESCE chain per column**: simple, but a fall-through looks like a legitimate NULL; no signal on change.
- **Versioned mappings detected by shape**: more code, each era testable, rows matching no shape are visible.
- **Leave era logic to gold/analysts**: ten definitions of "merged".

### Where "expected" comes from
- **Hand-written contract**: explicit, reviewable; noisy over 1,000+ nested paths.
- **Learned baseline** (keys seen in the last N days): no upkeep; normalises deviance (a vanished field stops
  being reported after N days).
- **Hybrid**: contract for what silver uses, baseline for the rest.

### What a failed check does
- **Warn and always publish**: a real bug reaches gold before anyone reads the warning.
- **Block on everything**: a harmless new source key stops the pipeline; leads to alert fatigue.
- **Tiered**: invariants block, drift publishes and alerts.

## Decision

**1. Versioned mappings, per type, detected by row shape.**
- Each in-scope type has ordered, mutually exclusive shape rules (key presence, not dates), each mapping one
  payload version into the same silver columns, plus a final `unknown` bucket. `_mapping_version` records which.
- A row in `unknown` is **kept** (envelope columns filled, payload columns NULL) and counted. Never dropped.
- A new version only when a field **we extract** moves, vanishes or changes meaning. The **action vocabulary** is
  part of the shape.
- Derived values record their provenance (e.g. `merged_at_source` = `payload` | `event_time`).
- Initial versions: Push v1/v2, PullRequest v1/v2, Issues v1/v2, IssueComment v1/v2, Create v1.

**2. Expected = hybrid.**
- A **contract file** in the repo lists, per type and version, the extracted paths with JSON types, the known
  event types and the known actions of the five in-scope types.
- A **baseline** of all other payload paths observed per type over the previous 30 days, kept as a daily profile.

**3. Tiered audit, on the WAP branch before publishing (ADR-0013).**

| Tier | Checks | On failure |
|---|---|---|
| **Invariant** (our bug) | `events` rows + duplicates dropped + silver-quarantined rows = bronze rows for the day; `event_id` unique per table; every per-type row has a parent in `events`; per-type row count = `events` rows of that type | **Block**: `main` keeps the previous state, the run fails loudly |
| **Drift** (source changed) | unknown event type; unknown action; rows in `unknown`; contract path missing or with a different JSON type; null-rate jump on an extracted column | **Publish marked data, alert**; severity scales with the share affected |
| **Info** | new/vanished non-contract paths vs baseline | record only |

- A type mismatch on an extracted field never becomes a silent NULL: the row's shape fails the contract, so it
  goes to `unknown` (or is flagged) and is counted. A later mapping version plus a day re-run repairs it from bronze.
- Rows that cannot be keyed (`event_id` not an integer) go to a silver quarantine table with file and line.
- All results go to an **audit table** (day, table, check, key, count, severity, run id), not only to logs; it
  feeds Module 6 monitoring and the source-health panel.

**4. Coverage loss is not drift.** Silver loads what exists, faithfully. Gaps surface in aggregates: per type
*and* action per day DQ checks (Module 6) and a gold coverage table declaring per metric which periods are
measurable, so metrics show "not measurable", never 0.

## Consequences

- What becomes easier: every era's logic is a small tested unit; source changes become visible counts.
- What becomes harder: ~9 mappings with fixtures; a contract file to maintain; a daily key profile to compute.
- Risks we accept (and how we'd notice them going wrong):
  - The baseline normalises deviance for non-contract paths. Bronze keeps them, so the risk is learning late.
  - Shape rules can overlap or miss a case; tests on one fixture per version, plus the `unknown` count.
  - The Oct 2025 merge gap is from one sample hour; confirm on full days before writing the coverage table.
- When we would revisit this: the source changes shape again (add a version); the contract becomes too large
  to maintain by hand.

## How I'd explain this in an interview

Each event type has versioned mappings chosen by the shape of the payload, not by date, with an `unknown` bucket
that keeps and counts anything that matches no version. A contract covers the fields we actually use, and a
30-day baseline covers everything else. Checks that mean "our code is wrong" block publishing; checks that mean
"the source changed" publish marked data and alert. I also kept drift apart from coverage loss: when merges
vanished from the feed, no mapping could fix it, so the gap is declared and shown instead of reported as zero.
