# 0003. Ingestion state, retries and run planning

- **Status:** Accepted; circuit-breaker rule superseded by [0004](0004-circuit-breaker-canary-probe.md)
- **Date:** 2026-12-21
- **Module:** 1

## Context

ADR-0002 defines how one hour's file is written safely. This ADR decides how the ingester knows
which hours are done, what it does when a download fails, and which hours a run works on.

- **Scale:** ~105k hours for 2015–2026, plus one new hour per hour live.
- **Same code, two environments (ADR-0001):** local backfill on the HDD, and an hourly serverless job in
  the cloud. Serverless containers have temporary disks, so nothing written to local disk survives a cloud run.
  No always-on server. Each environment has its own raw zone, so each has its own state.
- **Runs repeat and overlap:** resumed backfills, catch-up after downtime, and schedulers that run
  jobs at least once (not exactly once).
- **Failures are of different kinds:**
  - Transient: timeouts, connection resets, `5xx`, `429`. A retry a few seconds later may succeed.
  - `404` means three different things: not published yet (live), genuinely missing (e.g. `2020-06-10-15`), or a bug in our URL.
- **Publishing:** hour H appeared at H+1:05 UTC in all 13 hours measured in Module 0 (small sample).
- **Throughput (measured 2026-12-21, busy 2024 hours):** one stream ~30 MB/s, four parallel streams ~75 MB/s
  (close to the 854 Mbit/s line). GH Archive is a free, community-run service.

## Options considered

### State tracking

#### Option A — High-water mark (store only the last successful hour)
- Pros: one value, trivial.
- Cons: squeezes a set of hours into one number. A missing hour either blocks progress forever or is skipped
  without trace. Hours that finish out of order (parallel workers) and backfills behind the live feed are invisible.

#### Option B — Derive state from listing the raw files
- Pros: nothing to keep in sync. Atomic writes (ADR-0002) mean "file exists" = valid.
- Cons: only knows done vs not there. Cannot tell `missing` (404) from `failed` or "never tried", and keeps no error or attempt history.

#### Option C — One SQLite/DuckDB file
- Pros: real transactions, instant SQL queries, one file.
- Cons: locally excellent, but in the cloud it must be downloaded and uploaded on every run. Overlapping
  runs lose each other's updates unless guarded by a conditional write (optimistic concurrency). A second code path for the cloud.

#### Option D — One small JSON manifest record per hour, in the same storage as the data
- Pros: identical locally and in the cloud. Each run writes only its own hours, so concurrent writes cannot conflict. DuckDB can query all records as one table.
- Cons: ~105k small files (small-files problem). Reading all state is slower than one query. No transactions across hours.

#### Also rejected
- **Database server:** needs an always-on server (ruled out by ADR-0001) or a cloud dependency for local runs.
- **One append-only JSON log:** fine locally, but object storage cannot append. An append becomes download → add → upload, with the same lost-update problem as C.

### 404 grace period (how long after the expected publish time a 404 still means "late")
- **Tight (2 h):** fast detection, false `missing` on a slow day.
- **Medium (~6 h):** absorbs most delays, real gaps flagged the same day.
- **Loose (24 h+):** almost never wrong, gaps seen a day late.

### Concurrency
- **Sequential:** ~44 h for the 4.8 TB backfill.
- **Small fixed worker pool:** total speed grows until the line is full (~4 streams).
- **Unbounded:** no faster than a small pool, risks rate limiting or blocking, impolite.

## Decision

**State: Option D**, so that only configuration differs between local and cloud.

- One record per hour at `manifest/gharchive/date=YYYY-MM-DD/hour=HH.json`, written atomically.
  The manifest is kept **outside `raw/`**, because records change (e.g. `failed` → `done`) and raw is immutable.
- Fields: `hour`, `status`, `last_error`, `attempts`, `bytes`, `line_count`, `sha256`, `ingested_at`, `last_checked_at`.
- Statuses:

| Status | Meaning |
|---|---|
| `done` | File is in the raw zone and passed validation |
| `failed` | Transient errors on every attempt this run; retried on the next run |
| `not_yet_available` | `404` within the grace period; tried again on the next run |
| `missing` | `404` past the grace period; re-checked weekly |
| `corrupt` | A file exists at the final key but fails validation; kept, human alerted |
| `lost` | Record says `done` but the file is gone; re-downloaded and `sha256` compared |

**The files are the source of truth** for "do we have this hour?". The manifest is derived state
(history and reasons) and can always be rebuilt from the files. When they disagree, the manifest is
corrected to match the files, never the other way round.

**Per-hour procedure** `ingest_hour(hour, now)`:
1. If the final file exists: re-validate it and write or repair the record (ADR-0002). No download.
2. Otherwise download and write it as in ADR-0002, then write the record.

**Retry and error policy:**

| Situation | Action | Status |
|---|---|---|
| Timeout, connection reset, `5xx`, `429` | Exponential backoff with jitter, ~5 attempts (respect `Retry-After`) | `done`, or `failed` + error |
| `404`, `now` < hour start + 1:05 + 6 h | No retries this run | `not_yet_available` |
| `404`, past that point | No retries | `missing`, re-checked weekly via `last_checked_at` |
| Many consecutive `404`s on hours past the grace period (e.g. 24) | Stop the run and alert (circuit breaker), probably our bug | nothing written |

`now` is passed in, not read from the clock inside the function, so the grace-period rule can be tested.

**Reconciliation:**
- **Existence check, every run:** list the raw zone and compare with `done` records. A `done` record with no file becomes `lost`.
- **Integrity scrub, monthly or on demand:** re-hash files and compare with `sha256` (~9 h for 4.8 TB on the HDD).

**Concurrency:** a bounded worker pool, **2 workers by default** (`--workers` to change), and a
User-Agent naming the project. Chosen to be polite to GH Archive. The backfill takes ~1 day and can be split across
several runs because it is resumable. Overlapping runs are **safe but not optimised**: write-once plus
repair keeps them correct, so there are no locks; a rare wasted download is accepted.

**Planning (live vs backfill):** one `ingest_hour`, two planners. Backfill: every not-`done` hour in
`--start`…`--end`. Live: every not-`done` hour from the environment's configured start up to the latest
expected hour. Catch-up after downtime needs no extra code.

## Consequences

- What becomes easier:
  - Kill and re-run at any point. Every hour converges to `done`, `missing` or a flagged status (self-healing).
  - A report of hours that genuinely don't exist (`missing`) and why others failed.
  - Local and cloud share all code; only the storage root and settings differ.
- What becomes harder:
  - Reading state means reading ~105k small files locally.
  - More statuses to handle and test.
- Risks we accept (and how we'd notice them going wrong):
  - The 6 h grace period is based on 13 samples. A late hour gets a false `missing`, which the weekly re-check corrects.
  - The circuit-breaker threshold (24) is a guess. A real day-long gap would stop the run and need a human to confirm it.
  - Overlapping runs can download the same hour twice. Wasted bandwidth only.
  - An hour that fails on every run is retried forever. Visible through a growing `attempts` count.
- When we would revisit this:
  - Reading the manifest takes more than a few seconds → add a periodic single-file snapshot (compaction).
  - An orchestrator (Module 5) can track per-hour run state → decide whether it replaces or complements the manifest.
  - GH Archive starts rate limiting us, or publishing times change.

## How I'd explain this in an interview

The raw files are the source of truth for which hours we have. The manifest is derived state that can always be
rebuilt from them, so when they disagree the manifest is corrected, which makes the system self-healing. We store our
manifest in small JSON files for each hour, the same as we do for our data. This way it is identical between local and
cloud and each run writes its own file, but lots of small files might be slower to read. All failures are retried with
a jitter, up to 5 attempts per run, then flagged failed and retried on the next run, except 404 errors, which get their
own treatment. A 404 can mean the hour is not published yet or is genuinely missing, so during a 6-hour grace period
after the expected publish time we flag it as not available yet, and as missing after that. Every run we check whether
records labeled as done actually have the file. A monthly health check also re-reads all files and checks for
corruption, monthly because re-reading 4.8 TB takes about 9 hours of disk time. Backfill is done by 2 workers to be
polite, and overlapping runs are safe but not optimised.
