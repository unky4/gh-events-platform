# 0008. Bronze schema, schema drift and raw→bronze reconciliation

- **Status:** Accepted; the ledger as planner superseded by [0009](0009-bronze-on-pyspark.md); `_source_line` column added by [0010](0010-bronze-source-line-number.md)
- **Date:** 2026-12-23
- **Module:** 2

## Context

Bronze (ADR-0006, ADR-0007) is the raw events made queryable, and nothing more: same events, same meaning,
duplicates and odd values included. Cleaning, deduplication and payload parsing are silver's job (Module 3).

Facts:
- The envelope (`id`, `type`, `actor`, `repo`, `org`, `public`, `created_at`) is **identical from 2015 to 2026**.
  `id` arrives as a string of digits; `actor.id` and `repo.id` arrive as JSON numbers. `org` is often absent.
- The payload is polymorphic (one shape per event type) and drifts (PushEvent lost `commits` in Oct 2025;
  PullRequestEvent's `pull_request` went from 48 fields to 5).
- Typed nested objects (STRUCTs) store each subfield as its own Parquet column: measured, a typed `repo_name`
  made a distinct-repo query 3.4× faster than extracting the name from JSON.
- A reader with a fixed column list **silently ignores keys it doesn't know**. A new source field would
  vanish from bronze with no error (a red line: silently dropping data).
- Raw hours change state over time: they land out of order (backfill and live), can be republished (new SHA-256),
  and can be quarantined and restored (ADR-0003). The raw manifest records a SHA-256 per `done` hour.

## Options considered

### Columns
- **A. Typed envelope + payload as JSON string + lineage columns.**
- **B. Whole raw line as one JSON string + lineage**: never breaks, but every query parses JSON again.
- **C. Everything flattened**: hundreds of sparse columns, and every upstream drift breaks bronze.

### Unknown fields
- **Fail on any unknown key**: noticed instantly, but a harmless additive change stops the hourly pipeline.
- **Rescue column + alert**: unknown keys are kept in a JSON column on the same row; the pipeline keeps running.
- **Also keep the full raw line**: roughly doubles bronze; overkill while raw exists.

### Which hours to (re)build
- **Watermark** ("last hour loaded"): misses gaps, republished hours and out-of-order landing.
- **Reconciliation**: compare what raw has with what bronze has, hour by hour, and process the differences.

### Where bronze's per-hour state lives
- A lineage column `_source_sha256` on every row (self-describing, but a scan to read the state).
- A bronze ledger with one record per hour (instant to read, but a second source of state).

## Decision

**Columns (option A):**

| Column | Type | Note |
|---|---|---|
| `id` | string | Kept as the source sends it; casting is silver's job, where a failure is a test failure, not lost data |
| `type` | string | |
| `created_at` | timestamp (UTC) | Partition source: `day(created_at)` (ADR-0007) |
| `public` | boolean | |
| `actor`, `repo`, `org` | STRUCTs of the known subfields | `actor.id`, `repo.id`, `org.id` as BIGINT (numbers in the source); `org` NULL when absent |
| `payload` | string (JSON) | Polymorphic and drifting; parsed per type in silver |
| `_rescued` | string (JSON), NULL if empty | Any key not in the typed schema, at top level or inside actor/repo/org |
| `_source_hour` | timestamp | Which raw file the row came from. Unit of idempotent re-runs |
| `_source_sha256` | string | SHA-256 of that raw file, from the raw manifest |
| `_ingested_at` | timestamp | When bronze wrote the row (processing time) |

**Schema drift:** additive changes (new keys) are **rescued, counted per hour and alerted on**; the pipeline
keeps running, and a human promotes the field to a typed column later (Iceberg schema evolution) and fills
old rows from `_rescued` or raw. Rows that cannot be typed (e.g. `created_at` missing or unparseable) are
never dropped: they go to a quarantine table with the reason (designed in Module 3).

**Re-runs** replace by `_source_hour`: delete that hour's rows and add the new ones in one commit. Never
overwrite a whole partition, which would delete rows other hours put there.

**Which hours to build: per-hour reconciliation keyed on SHA-256.**

| Raw manifest | Bronze | Action |
|---|---|---|
| `done`, sha X | hour absent | build the hour |
| `done`, sha X | built from sha X | nothing |
| `done`, sha Y | built from sha X | rebuild (replace by `_source_hour`) |
| `missing` / `lost` / `corrupt` | has rows | keep bronze, flag it; a human decides |

**State: both.** The `_source_sha256` column is the truth; a small bronze ledger (hour, sha, snapshot id,
row count) is a cache for fast planning that can always be rebuilt from
`SELECT DISTINCT _source_hour, _source_sha256`. If they disagree, the ledger is rebuilt, never the table.

## Consequences

- What becomes easier:
  - Envelope questions (Q1 denominators, source health, volume per type) never touch the payload.
  - Upstream drift cannot silently lose data, and does not stop the pipeline.
  - Any bronze row can be traced to its raw file and checksum; re-runs and republished hours converge automatically.
- What becomes harder:
  - Payload queries still parse JSON until silver exists.
  - Bronze needs its own state (the ledger) and a reconciliation step, like ingestion has.
  - The bronze job must compare every key against the typed schema to fill `_rescued`.
- Risks we accept (and how we'd notice them going wrong):
  - `id` as a string is a little bigger and slower. Rarely filtered on in bronze; dedup in silver will use it.
  - The rescued-row count is only logged until Module 6 adds a proper check, so a new field could go
    unnoticed until someone reads the logs.
  - A quarantined raw hour leaves its old rows in bronze. Visible as a flag in the reconciliation report.
- When we would revisit this:
  - Engine support for Iceberg v3 VARIANT matures → reconsider `payload` (and `_rescued`) as VARIANT.
  - Reading the state from the table becomes fast enough to drop the ledger.

## How I'd explain this in an interview

Bronze types only what's been stable for eleven years, the event envelope, and keeps the drifting payload as
JSON for silver to parse. Unknown fields go to a rescue column with an alert instead of silently vanishing.
Each row carries the raw file's hour and checksum, so bronze is rebuilt by comparing raw and bronze hour by
hour rather than trusting a watermark, which catches gaps, republished files and re-runs.
