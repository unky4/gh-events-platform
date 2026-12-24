# 0011. Silver schema: a common events table plus per-type tables

- **Status:** Accepted
- **Date:** 2026-12-24
- **Module:** 3

## Context

Bronze answers "what did the source send?": a typed envelope and the payload as a JSON string (ADR-0008).
Silver answers "what does it mean?": one row per real event, typed named columns, one meaning per column in
every era. Silver conforms **facts** (when was this PR merged); **interpretation** for a question (what counts
as a response, who is a bot, who is an AI adopter) belongs to gold (Module 4), because it changes with the
analysis and silver must serve any question.

Facts (one 2024 hour, 304,768 events):
- 15 event types; payloads have 1 (Watch) to 482 (PR review comment) leaf fields; **1,033 distinct leaf
  paths in total**. An average row could fill 69 of them, so a wide table would be ~93% NULL.
- PullRequest's 458 paths are mostly repeated nested objects (`pull_request.user.*`, `base.repo.*`, ...).
- ADR-0001 needs payload detail only for Push, PullRequest, Create, Issues and IssueComment; envelope level
  for all types (Q1 denominators, source health).
- Push commits are a list; the Q1 AI signal (`Co-Authored-By:` trailers) lives in each commit message.

## Options considered

### Option A: one wide table (every payload field a column)
- Pros: one table, no joins. NULLs are nearly free in Parquet, so storage is not the issue.
- Cons: ~1,033 columns; `action` means different things per type in one column; every new source field
  anywhere is a schema change to the central table; nobody can tell which columns apply to which type.

### Option B: common `events` table + per-type tables (+ child tables for lists we need)
- Pros: small, clearly named tables; drift in one type touches one table and its code.
- Cons: more tables and code; queries combining envelope and payload need shared columns or a join.

### Option C: envelope + a few extracted columns, payload kept as JSON
- Pros: fastest to build, nothing "missing".
- Cons: analysts are back to `json_extract` and era knowledge in every query.

## Decision

**Option B.**

| Table | Grain | Purpose |
|---|---|---|
| `silver.events` | one row per event, **all types** | envelope; counts, Q1 denominators, source health |
| `silver.push_events` | one row per push | ref, head/before sha, commit counts (NULL from v2) |
| `silver.push_commits` | one row per (event_id, commit sha) | commit message (Q1 trailers), distinct flag |
| `silver.pull_request_events` | one row per PR event | action, PR id/number, head/base ref (AI branch prefixes), title/body (v1), merged, merged_at + its source, timestamps |
| `silver.create_events` | one row per create event | ref, ref_type (AI branch prefixes) |
| `silver.issues_events` | one row per issues event | action, issue id/number, issue author, timestamps (Q2 denominator) |
| `silver.issue_comment_events` | one row per comment event | comment id/author/author type, issue id/number/author, is-pull-request flag (Q2 responses) |

Rules:
- **Every per-type table copies** `event_id`, `created_at`, `repo_id`, `actor_id`, so date filters prune
  partitions without a join. Names (`repo_name`, `actor_login`) stay only in `events` ("the name at that
  moment"); gold's dimensions resolve renames (stable key vs mutable attribute, Module 0).
- **Every table carries deterministic lineage**: `_source_hour`, `_source_sha256`, `_source_line` (ADR-0010),
  and per-type tables `_mapping_version` (ADR-0012). No processing timestamps in rows (ADR-0013).
- **Every table is partitioned by `day(created_at)`**, like bronze, so "day D" is the same partition everywhere.
- `event_id` is cast to BIGINT (digits in all 11 years of samples). Typed columns use the naming rules from
  Module 0 (`_id`, `_at`, `is_`).
- **Data minimisation:** commit author names/emails and comment bodies are not copied into silver (no question
  needs them; bronze keeps them). The exact column lists are fixed by the mapping contract during Build.
- Other types (Watch, Fork, Delete, Release, ...) live only in `events`. A new question that needs their
  payload adds a table and backfills it from bronze.

## Consequences

- What becomes easier: each question reads small typed tables; drift is contained per type; any table can be
  rebuilt from bronze.
- What becomes harder: seven tables to build, test and publish together (ADR-0013 covers consistency).
- Risks we accept (and how we'd notice them going wrong):
  - `push_commits` stops filling when the source dropped `commits` (between Apr and Oct 2025): era-dependent
    coverage, surfaced by DQ and a gold coverage table, not hidden.
  - A field we left out may be needed later: bronze has it, so the cost is a backfill, not lost data.
- When we would revisit this: a new question needs another type's payload; or engines support Iceberg v3
  VARIANT well enough to make option C attractive for the long tail.

## How I'd explain this in an interview

Silver has one typed table for every event's envelope and per-type tables for the five types our questions
use, plus a commit table because commit messages carry the AI signal. A single wide table would have been
over a thousand mostly empty columns with mixed meanings. Every table shares the event id, timestamp and the
ids we filter on, and is partitioned by event day, so a day is one unit everywhere.
