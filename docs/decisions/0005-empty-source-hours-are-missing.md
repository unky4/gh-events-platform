# 0005. Empty source files are treated as missing hours

- **Status:** Accepted
- **Date:** 2026-12-23
- **Module:** 1 (found during the first full backfill, decided at the start of Module 2)
- **Refines:** ADR-0002's validation rule "line count > 0"

## Context

ADR-0002 rejects a download whose decompressed content has no lines, and ADR-0003 retries rejected
downloads as transfer problems. In the full backfill, `2016-01-28T01` failed on every run: GH Archive
serves it as `200` with a **20-byte, valid, empty gzip** (Content-Length matches, CRC passes, last
modified 2018). It is complete and correct as a file; the hour simply has no events. Retrying cannot
help, and leaving it `failed` makes every backfill exit with an error code (which an orchestrator
would read as a failed run in Module 5).

## Options considered

### Option A — keep `failed`
- Cons: retried 5× per run forever; every run reports failure.

### Option B — new status `empty`, land the 20-byte file in raw as evidence
- Pros: raw keeps exactly what the source served.
- Cons: one more status; downstream must handle zero-event files.

### Option C — treat as `missing` (not landed, re-checked weekly)
- Pros: no new status. To downstream it is the same fact as a 404: no events for this hour.
  The weekly re-check picks it up if GH Archive ever republishes the hour.
- Cons: the record no longer says "the source answered 200"; only `last_error` tells empty and 404 apart.

## Decision

Option C. An empty hour and a missing hour mean the same thing for analysis (no events), so one
status is enough. `last_error` records "source served an empty file (valid gzip, 0 lines)" so the
two causes stay distinguishable. A truncated or corrupt download is still a transfer problem and is retried.

## Consequences

- What becomes easier: backfills exit cleanly; the hour is re-checked automatically.
- What becomes harder: telling empty from 404 requires reading `last_error`.
- Risks we accept: a bug that makes us read real files as empty would show up as `missing`. We would
  notice as an unusual number of `missing` hours with the "empty file" reason in `gh-ingest status`.
  Empty hours also count toward the circuit breaker (ADR-0004), whose canary would catch a systematic bug.
- When we would revisit this: if downstream needs to distinguish "source said empty" from "source said nothing".

## How I'd explain this in an interview

One archive hour is published as a valid but empty file. Since it's complete, retrying is pointless,
so we treat it like a missing hour: nothing lands in raw, the reason is recorded, and it's re-checked weekly.
