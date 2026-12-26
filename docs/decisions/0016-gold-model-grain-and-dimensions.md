# 0016. Gold model: grain of every table, SCD2 dimensions, and the metric definitions for Q1–Q3

- **Status:** Accepted
- **Date:** 2026-12-26
- **Module:** 4

## Context

- Q1 (AI activity per month × tool × event type), Q2 (per repo × month, median time from issue opened to first
  non-author response, any responder / human only) and Q3 (Q2 human-only before vs after a repo's first AI
  signal, vs repos with none) are defined in `docs/requirements.md`.
- **Grain** (what one row is) must be declared for every table. Mixed grain gives plausible, wrong numbers:
  putting an issue's response time on every comment row weights busy issues by their comment count and drops
  issues with no comments.
- **Names change; ids don't.** Measured on 2015 silver: 436,020 of 14.0M repo ids appear under more than one
  name; 764,904 names belong to more than one repo id (deleted and recreated); 73,074 of 4.3M actors under
  more than one login; 9,223 logins on more than one actor id; 7,355 repos have interleaved names (e.g.
  `kubernetes_copy` for one hour in the middle of `GoogleCloudPlatform/kubernetes`).
- Silver keeps names only in `events`; per-type tables carry `repo_id`, `actor_id` (ADR-0011). Payload user
  objects carry GitHub's own `type` (`User` / `Bot` / `Organization`); the envelope `actor` doesn't.
- `dbt snapshot` records the *current state* of a table each time it runs, stamped with the run time. Our name
  history is already in the events, so a snapshot would date renames by when we ran, collapse an 11-year
  backfill to one version per repo, and couldn't be reproduced by a rebuild.

## Options considered

### Name history
- **SCD Type 1:** current name only. Simple; history shows today's name for every period.
- **SCD Type 2:** one row per name version (`valid_from`, `valid_to`, `is_current`); facts join to the version
  valid at their time. Built from observations with the gaps-and-islands pattern.
- **Type 2 + a current-name column** on every version: both "as it was" and "as it is now" without a second join.

### `fct_events`
- **View** over silver `events` (silver already has this grain) vs a **table** (a copy: disk, build time, and
  a second source of truth that can drift).

### Which issues count in Q2
- Only issues whose `opened` event we observed (clean denominator) vs any issue seen, using `issue_created_at`
  from comment events (more issues, but unanswered issues opened during a source gap are invisible, which
  biases the denominator towards answered issues).

### Bot rule for "human only"
- `[bot]` login suffix only vs suffix **or** GitHub's `user.type = 'Bot'`.

## Decision

All facts reference dimensions by **`repo_id` / `actor_id`, never by name**.

| Table | Kind | Grain (one row =) | Built as |
|---|---|---|---|
| `dim_repo` | SCD2 dimension | one name version of one repo | table, daily |
| `dim_actor` | SCD2 dimension | one login version of one actor; `is_bot` | table, daily |
| `dim_date` | dimension | one calendar day | table |
| `dim_ai_tool` | seed (CSV in git) | one AI tool × signal pattern | seed |
| `fct_events` | transaction | one event | **view** over silver `events` |
| `fct_ai_signals` | transaction | one event × AI signal × tool | incremental, day partitions |
| `fct_repo_daily_activity` | periodic snapshot, **sparse** | one repo × day with ≥ 1 event | incremental, day partitions |
| `fct_issues` | accumulating snapshot | one issue (not a PR) | incremental merge on `issue_id` |
| `fct_pull_requests` | accumulating snapshot | one pull request | incremental merge on `pr_id` |
| `mart_q1_ai_monthly` | aggregate | month × tool × event type | table, daily |
| `mart_q2_issue_response_monthly` | aggregate | repo × month | table, daily |
| `mart_q3_repo_month` | aggregate | repo × month | table, daily |

**Dimensions: SCD Type 2 plus `current_repo_name` / `current_actor_login` on every row.**
- Versions come from events: per repo, ordered by time, a new version starts when the name differs from the
  previous observation (`LAG()`). `valid_from` = first time seen under that name; `valid_to` = the next
  version's `valid_from` (exclusive), NULL for the current one. A fact joins with
  `created_at >= valid_from AND (created_at < valid_to OR valid_to IS NULL)`.
- To keep the build cheap, observations are first compacted to one row per (id, name, day) with first/last
  time seen. Only ids with more than one name need the window logic (3% of repos in 2015).
- Known approximations, stated in the docs: `valid_from` is "first seen", not the true rename time; a name that
  flips away and back *within one day* is resolved at day precision.
- `dim_actor.is_bot` (Type 1, not versioned) = login ends in `[bot]` **or** the account was ever seen with
  `user.type = 'Bot'`.

**Accumulating snapshots hold only milestones that merge idempotently** (earliest/latest time, "ever true"):
re-merging the same day gives the same row. Counts are computed from the transaction facts, not stored here.
- `fct_issues`: `issue_id`, `repo_id`, `issue_number`, `author_id`, `opened_at`, `has_opened_event`,
  `first_seen_at`, `first_response_at` / `first_responder_id` (first comment by anyone other than the author),
  `first_human_response_at` / `first_human_responder_id`, `first_closed_at`. Comments on PRs excluded.
  A comment is "bot" if, **on that event**, its author's `type = 'Bot'` or login ends in `[bot]`. That's fixed
  per event, so rebuilds give the same answer even if `dim_actor` learns more later.
- `fct_pull_requests`: `pr_id`, `repo_id`, `pr_number`, `author_id`, `opened_at`, `merged_at` +
  `merged_at_source` (payload vs 2026 `merged` action, ADR-0011), `first_closed_at`, `is_merged`, `head_ref`.
  NULL `merged_at` after mid-2025 is coverage loss, flagged by the coverage table, never read as "not merged".

**Metric definitions (the marts are the published answer, one definition per metric):**
- **Q1** `mart_q1_ai_monthly`: events and distinct repos with a signal, per month × tool × event type, plus
  the denominators (all events, all active repos) for the same month × event type. Signals and patterns come
  from the `dim_ai_tool` seed; signal availability per era is documented (trailers until Oct 2025).
- **Q2** `mart_q2_issue_response_monthly`, by the month of `opened_at`: only issues with `has_opened_event`.
  Columns: issues opened, answered (any / human), and the median time to response where **unanswered issues
  count as "not yet"** (infinitely late). If half or more are unanswered, the median is NULL with a reason, not
  a number. **Right-censoring:** a month is published only if all its issues had ≥ 30 days to get a reply
  before the end of trusted data. Analysts who want another filter build it from `fct_issues`, which keeps
  every observed issue with its flags.
- **Q3** `mart_q3_repo_month`: Q2 human-only per repo × month, plus `first_ai_month` (from `fct_ai_signals`)
  and months since adoption. The difference-in-differences analysis runs on this table.

### Challenge scenarios (and what happens)
- **A repo is renamed in March; a star from February.** It joins to the February version and shows the old
  name; `current_repo_name` shows today's name on the same row. Counts per `repo_id` are unaffected.
- **A name is reused by a new repo** (`JonathonSonesen/PrivacyChanges_Public`, two ids). Two separate
  dimension rows with different `repo_id`s; joining on id can't merge them.
- **An issue gets its first reply two years after it was opened.** The comment's day merges into the issue's
  row: `first_response_at = least(old, new)`. Re-running that day changes nothing.
- **A comment arrives for an issue whose `opened` event fell into a source gap.** `fct_issues` gets a row with
  `has_opened_event = false` and `opened_at` from `issue_created_at`; it is excluded from the published Q2
  median and kept for analysts.
- **An issue opened on 25 Feb 2026, the end of trusted data.** Its month fails the 30-day rule and isn't published.

## Consequences

- What becomes easier: every table has a one-sentence grain and a test on its key; names never corrupt
  counts; Q1–Q3 become simple queries on small marts.
- What becomes harder: SCD2 joins need a time condition; the dimensions are rebuilt daily (not hourly), so a
  rename shows up the next day.
- Risks we accept (and how we'd notice them going wrong):
  - Early-era bots on ordinary accounts count as humans (`[bot]` suffix is 0% in 2015), so the Q2 human-only
    trend partly measures bot *detection*. Documented caveat; a known-bot list could be added to the seed.
  - Q1 is a lower bound by construction (invisible AI use).
  - Medians per repo × month are noisy for small repos; Q3 analysis must weight or filter by issue count.
- When we would revisit this:
  - If the dashboard needs names within the hour → incremental dimensions.
  - If an LLM classification of comments is added (out of scope now) → a new attribute in `fct_issues`.

## How I'd explain this in an interview

Every gold table has a declared grain: events, AI signals per event, repo-days, and one row per issue and per
PR as accumulating snapshots whose milestones merge idempotently. Repos and users get renamed and names get
reused, so facts reference stable ids, and the dimensions are SCD2 built from the events themselves, not with
dbt snapshot, so a rebuild reproduces the same history. The marts publish one agreed definition per metric:
unanswered issues stay in the denominator, and months too recent to judge aren't published.

## Implementation notes (Build, 2026-12-26)

- **SCD2 key is `(id, version)`, not `(id, valid_from)`.** Real data: repo 771755654 was renamed within the same second
  (`Managed-API/test-repository` → `updated-test-repository`, both 2024-03-13 22:23:43). Event times have one-second
  precision, so ties are broken by the first event id and the versions are numbered. A zero-length version
  (`valid_from = valid_to`) never matches a fact (`created_at < valid_to`). 35 of 7.99M dev versions have zero length.
- **Events without a repo or actor** (2 ForkEvents on 2026-01-14 with a NULL repo: degraded source) are left out of the
  dimensions and `fct_repo_daily_activity`, kept in `fct_events`, `fct_ai_signals` and `int_event_type_daily`.
- `fct_repo_daily_activity.n_prs_merged` is NULL when merge status is unknown: closed PRs without merge info and no
  `merged` action that repo-day (the late-2025 gap).
- Q1 mart has rollups `tool = 'any'` and `event_type = 'all'`, so shares across tools don't double-count.
- Q2 median = the ⌈n/2⌉-th smallest response time with unanswered issues last (lower median); NULL with a reason
  when that position is unanswered.
- **What the marts show on the dev sample** (partial months, so illustration only): visible AI signals were 0.28% of
  events in April 2025 and 2.5% in October 2025 (codex branches alone: 39k events on 2025-10-15). In 2015, ~40% of
  issues got a reply in the data. The issue-heaviest "repo" (`No-CQRT/GooGuns`, ~8,900 issues a month, 0 replies) is
  automated: the Q3 analysis must filter or weight repos by activity.
- Seen in `dim_repo` for kubernetes: `GoogleCloudPlatform/kubernetes` → `…_copy` (one hour, 2015-02-19) → back, as
  measured in Module 4 Explore. The flip-back is resolved at day precision, as stated above.
