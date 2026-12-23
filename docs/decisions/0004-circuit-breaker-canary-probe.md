# 0004. Circuit breaker: confirm source gaps with a canary probe

- **Status:** Accepted
- **Date:** 2026-12-23
- **Module:** 1 (found during the first full backfill, decided at the start of Module 2)
- **Supersedes:** the circuit-breaker rule of ADR-0003 (the rest of ADR-0003 stands)

## Context

ADR-0003 stops a run after 24 consecutive hours past the grace period return `404`, because that
pattern usually means *our* bug (e.g. a wrong URL format), not a real gap. It named the risk:
"a real day-long gap would stop the run and need a human to confirm it."

That happened in the first full backfill (2026-12-21 → 22). After ~16 h and 2015-01-01 → 2020-08-21
landed, the run stopped. HEAD requests confirmed that GH Archive really has no files for
**2020-08-21 09:00 → 2020-08-23 15:00 UTC (55 hours)**. Other gaps found in the same run: 22 h
(2019-09-12/13), 10 h (2020-06-10), and several of 1–2 h.

Re-running alone does not fix it: recorded `missing` hours are skipped, so the remaining 30 gap hours
trip the breaker again. And after the weekly re-check of `missing` hours, every full-range backfill
would trip on this gap once more (alert fatigue).

## Options considered

### Option A — re-run and change nothing
- Pros: no code, follows ADR-0003.
- Cons: needs a human after every trip, and it trips again on each weekly re-check of a known gap.

### Option B — canary probe when the breaker trips
- How it works: at the threshold, send a HEAD request for an hour known to exist (the newest `done`
  hour seen in the run, else 2015-01-01T00). `200` → URL format and network work, so the gap is
  real: log a warning, reset the count, continue. Anything else (`404`, other status, no answer) → stop.
- Pros: answers the breaker's real question ("is the source missing these hours, or are we asking
  wrong?") with one cheap request. No human needed.
- Cons: the canary proves the URL pattern for one hour only; a bug that breaks just some hours
  would not be caught by it.

### Option C — raise the threshold (e.g. 72)
- Cons: only moves the problem (a 4-day gap trips it), and a real bug wastes more requests before stopping.

### Option D — known-gaps allowlist (committed file)
- Pros: explicit and auditable; every gap has a human sign-off.
- Cons: the first run into a new gap still stops, and every new gap needs a manual edit.

## Decision

Option B. This is an unattended, single-person project: I want the pipeline to run without human
involvement. In a real team setting I might choose D, because an auditable, signed-off list of gaps
is valuable there; for this project the canary answers the same question automatically.

Every run also logs each gap as a range (`source gap: first → last (n hours)`), including runs that
stop on the breaker, so gaps are visible without reading per-hour lines.

## Consequences

- What becomes easier:
  - Full backfills run through real multi-day gaps unattended.
  - Gap ranges appear in the run log, ready to feed Module 6's source-health checks.
- What becomes harder:
  - One more network call path to test (the probe is injected; tests never hit the live source).
- Risks we accept (and how we'd notice them going wrong):
  - A bug affecting only some hours (e.g. one date format edge case) passes the canary. We would
    notice as unexpectedly long `missing` ranges in the gap log or in `gh-ingest status`.
  - If the canary hour is ever removed from GH Archive, every long gap stops the run. Visible as a
    breaker error naming the canary URL.
- When we would revisit this:
  - The project gets an on-call team or SLA → reconsider D (human sign-off per gap).
  - Gaps start appearing that the canary wrongly approves.

## How I'd explain this in an interview

The breaker stops runs when many hours in a row return 404, because that usually means we're building
URLs wrong. But real multi-day source gaps exist, so before stopping it probes one hour we know exists:
if that works, the gap is real and the run continues; if not, it's our bug and we stop.
