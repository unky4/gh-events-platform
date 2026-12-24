# 0010. Bronze records the raw line number of every row

- **Status:** Accepted
- **Date:** 2026-12-24
- **Module:** 3 (amends [0008](0008-bronze-schema-and-raw-to-bronze-reconciliation.md))

## Context

ADR-0008 gave bronze three lineage columns: `_source_hour`, `_source_sha256`, `_ingested_at`. They say which raw
file a row came from, but not where in the file. Module 3 needs that position twice:

- **Dedup in silver (ADR-0013)** keeps one copy per `event_id` and must pick the same copy on every re-run, or
  reprocessing a day does not give identical output. Measured on 4 bronze days of March 2024 (21.0M rows):
  14 duplicate rows, all exact copies inside the same hourly file, a few dozen lines apart (event `36497197579`
  sits on raw lines 31066, 31083 and 31112 of `2024-03-13-5.json.gz`). Without a position, copies from one file
  are indistinguishable, and there is no stable order.
- **Quarantine** must say *where* a bad line is ("file and line number"). The quarantine table keeps the line
  text but not its position.

The full bronze build has not started (it waits for the raw backfill), so only the 4 test days need rebuilding.

## Options considered

### Option A: add `_source_line` to bronze and its quarantine table
- How it works: the 1-based line number in the decompressed raw file, as `zcat file | sed -n '<n>p'` would show it.
- Pros: a stable, unique order for dedup; exact pointers for quarantine and debugging; standard lineage
  (Kafka topic/partition/offset, Auto Loader's file metadata play the same role).
- Cons: Spark's text source has no line numbers, so the parser must compute them per file and a test must prove
  they match `zcat`; a change to an accepted decision.

### Option B: leave bronze alone, tie-break dedup on a hash of the row's content
- Pros: no bronze change; deterministic.
- Cons: no line numbers for quarantine; can't point at the exact copy when debugging.

## Decision

**Option A.** Add `_source_line BIGINT` (1-based line in the decompressed raw file) to `bronze.events` and
`bronze.events_quarantine`. Together, `(_source_hour, _source_line)` uniquely identifies every raw line.
Iceberg adds the column as a metadata-only change; the 4 existing test days are rebuilt from raw.

Implementation note: Spark may pack several small raw files into one partition, so the number must be computed
per file (e.g. ordering by read position within `_source_file`), never per partition. A test compares the
numbers with `zcat | sed -n` on a fixture with blank and invalid lines.

## Consequences

- What becomes easier: deterministic dedup in silver; quarantine rows point at an exact line; any silver row
  can be traced to one raw line.
- What becomes harder: slightly more parser code and one more column (cheap: sequential numbers compress well).
- Risks we accept (and how we'd notice them going wrong): a wrong numbering scheme (e.g. per partition) would
  look plausible. The `zcat` comparison test, plus "no two bronze rows share `(_source_hour, _source_line)`",
  catches it.
- When we would revisit this: never expected; it is plain lineage.

## How I'd explain this in an interview

Every bronze row records the exact raw file and line it came from. That gave silver's dedup a deterministic
tie-break (the source really does repeat events, about 1 in 1.5 million) and let quarantine point at the exact
bad line. I changed it before the full backfill, when the cost was rebuilding four test days.
