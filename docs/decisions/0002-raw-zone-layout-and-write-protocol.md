# 0002. Raw zone: key layout and write protocol

- **Status:** Accepted; the "line count > 0" rule is refined by [0005](0005-empty-source-hours-are-missing.md)
- **Date:** 2026-12-21
- **Module:** 1

## Context

ADR-0001 keeps all raw history as GH Archive's original hourly files: on the local HDD for the
backfill, and in a cloud bucket for the live feed and one healthy month. The same code must write to both.
The raw zone is immutable: files are written once and never edited or deleted in place.

- **Files:** one gzipped NDJSON file per hour, `https://data.gharchive.org/YYYY-MM-DD-H.json.gz`
  (hour not zero-padded). ~9 MB/hour in 2015, ~100–130 MB/hour for busy 2024 hours. ~105k hours for 2015–2026.
- **Partial writes look valid.** A download takes 1–30 s and can be killed at any point. The gzip header
  is in the first bytes, the CRC32 and size at the end, so a truncated file still looks like gzip and
  can be streamed for thousands of lines before failing. "The file exists" is not proof it is complete.
- **Object storage has no folders and no rename.** Keys are flat strings, listed by prefix in alphabetical
  order. An upload is all-or-nothing, and by default it silently overwrites an existing key. Local
  `rename` also silently overwrites.
- **Runs repeat and overlap.** Re-runs, resumed backfills and at-least-once schedulers mean the same
  hour can be written more than once, possibly at the same moment.
- **The source publishes no expected checksum or line count**, only `Content-Length` in the HTTP response.

## Options considered

### Key layout

#### Option A — Flat: `raw/gharchive/2024-03-14-5.json.gz`
- How it works: GH Archive's file name directly under one prefix.
- Pros: simplest.
- Cons: ~105k files under one prefix. The unpadded hour sorts wrongly (`-10` before `-2`). No structure an engine can use.

#### Option B — Date hierarchy: `raw/gharchive/2024/03/14/05.json.gz`
- How it works: year/month/day prefixes.
- Pros: clean prefixes per day and month. Easy to browse.
- Cons: the path means nothing to a query engine. The source's original file name is lost.

#### Option C — Hive-style partitions: `raw/gharchive/date=2024-03-14/hour=05/2024-03-14-5.json.gz`
- How it works: `key=value` path segments, which DuckDB, Spark and BigQuery read as columns.
- Pros: partition pruning (a filter on `date` reads only that prefix). Zero-padding sorts correctly. The original file name is kept.
- Cons: longer paths. Only pays off if an engine reads the convention.

### Write protocol

#### Option A — Write directly to the final path
- Rejected: a killed download leaves a truncated file under the final name, which looks complete (red line).

#### Option B — Temp file → validate → rename/upload (overwrite allowed)
- Pros: no partial file ever appears under the final name.
- Cons: a re-run silently replaces an existing raw file. Usually the bytes are the same, but a changed
  source file would mutate raw unnoticed.

#### Option C — Temp file → validate → write-once (refuse to overwrite)
- How it works: as B, but the final write fails if the key exists. Locally `os.link(temp, final)`; in GCS an upload with `ifGenerationMatch=0`.
- Pros: immutability is enforced by the storage, not only intended by the code. Overlapping runs cannot overwrite each other.
- Cons: an "already exists" error needs its own handling path. Two implementations behind one storage interface.

## Decision

**Key layout (C):** `raw/gharchive/date=YYYY-MM-DD/hour=HH/<original GH Archive file name>`.
Hive-style so engines can read the date and hour as columns, zero-padded so prefix listings sort
correctly, and the original file name kept so every file can be matched to its source URL. The key is
computed from the hour alone, never from the ingestion time, so a re-run targets the same key.

**Write protocol (C):**
1. Download to a temp file on the same filesystem as the destination (locally), or to a local temp file before a single upload (cloud).
2. Validate: bytes received = `Content-Length`; decompress fully to the end (gzip CRC check); line count > 0.
3. Write once to the final key; never overwrite.
4. Record `bytes`, `line_count` and `sha256` in the manifest (ADR-0003). They are evidence for later volume checks, restore verification and re-run comparison, not checks against the source.

**If the final file already exists** (found before downloading, or as an "already exists" error):
re-validate the existing file. If it is valid, write the missing record without downloading. If it is invalid, mark
it `corrupt`, keep the file and alert a human. Raw files are never deleted or replaced automatically.

## Consequences

- What becomes easier:
  - Kill-and-rerun at any point is safe: the final path only ever holds a validated file.
  - Overlapping runs cannot produce two copies or a broken copy.
  - Engines can prune by date/hour directly on raw files.
- What becomes harder:
  - Write-once needs two implementations (local link, GCS precondition) behind one storage interface.
  - Full decompression costs CPU (~300 MB/s of output per core).
- Risks we accept (and how we'd notice them going wrong):
  - **Republished source files are not detected.** `done` hours are never downloaded again. There is no evidence GH Archive republishes files.
    Noticed only if a restore after loss produces a different `sha256` than the one recorded.
  - Validation proves the file is complete gzip, not that every line is valid JSON. Bad lines are caught at parsing (Module 3) and quarantined, not dropped.
- When we would revisit this:
  - Evidence that GH Archive republishes or corrects files (add a periodic HEAD check comparing `Content-Length` for `done` hours).
  - A second source is added (the `raw/<source>/` prefix already allows it).

## How I'd explain this in an interview

Using Hive-style partitions to store that data, we keep the raw files on a local disk and in a cloud bucket.
Engines can read the partitions as columns, and so engines skip partitions a query doesn't need. To build the storage
we first download the file as a temp file, then validate it, rename, and refuse to ever overwrite. We need validation
because half downloaded files can be viewed as complete, which is false. Also, we only write once so that re-runs and
overlapping runs cannot change raw. Periodic checks are done to check the health of the status of the files
and also our manifest which makes the system self-healing. The accepted risk is that if GH Archive republishes
a file, we won't detect it.
