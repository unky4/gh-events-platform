# 0020. Failure policy: classify, retry transient errors, time out hangs, alert by email

- **Status:** Accepted
- **Date:** 2026-12-27
- **Module:** 5

## Context

- **Retries already exist inside ingestion** (ADR-0003): exponential backoff with jitter, ~5 attempts per run,
  `Retry-After` honoured. A 404 within the grace period means `not_yet_available`, and after it `missing`.
- Spark steps fail differently: out of memory, a disk hiccup, a locked SQLite catalog, a hung job.
- Retry layers multiply. 5 in-step × 3 orchestrator retries × a re-firing sensor = up to 45 requests for one dead hour.
- **Silent failures are the main risk:** a hung job that never errors, or a scheduler that isn't running (the PC
  was off). Neither produces a failure to alert on.
- Typical durations: a raw hour takes seconds to ~1 min, bronze+silver for a day ~2–3 min (silver ~1.5 min of
  that), a dbt run a few minutes on a short window.
- Red line (module 5): **no retry and no alert**. Either one alone is survivable.
- Industry practice: Slack webhooks + PagerDuty for on-call, and email for low-urgency notices. This is a personal
  project, so nobody is paged at night.

## Options considered

### Retry
- **A. Retry everything N times.** Simple, but a corrupt file is retried pointlessly and delays the alert.
- **B. Classify first:** transient → retry with backoff. Not ready → not a failure. Permanent → fail fast and alert.

### Alert channel
- **C. Email (SMTP)** via Dagster's built-in email-on-run-failure sensor. Familiar and searchable. Needs SMTP
  credentials (e.g. a Gmail app password). Slower to notice. Can land in spam.
- **D. Push notification** (ntfy.sh webhook): seconds to the phone, no account. But the topic name is the only
  protection, and it's a third-party service.
- **E. Slack/Discord webhook**: the industry norm for teams. Needs a workspace, which is pointless for one person.

## Decision

**B + C: classify failures, retry only transient ones, time out hangs, alert by email, plus freshness checks.**

| Class | Examples | Action |
|---|---|---|
| **Transient** | 5xx, connection reset, OOM, `database is locked`, Iceberg commit conflict | In-step retries (ADR-0003, ingestion only) + asset retry policy: **3 retries, exponential backoff 5 → 10 → 20 min** |
| **Not ready** | 404 before H+1:05 + grace (ADR-0003) | **Not a failure.** No materialisation; the next sensor tick tries again |
| **Permanent** | Corrupt gzip, contract break, drift beyond policy (ADR-0012) | Raised as a non-retryable failure. **No retry, alert straight away.** Data goes to quarantine as today |

- **Timeouts** (Dagster run monitoring, ~3–5× normal): raw hour **20 min**, bronze+silver day **30 min**, dbt
  run **60 min**. A timed-out run counts as transient (it's retried, then alerts).
- **Failure alerts:** an email-on-run-failure sensor fires **after the final retry**, not on every attempt (to
  avoid alert fatigue). The email gives the asset, partition, error class, run link and a suggested command
  (e.g. `gh-ingest scrub`). Every alert is also appended to a local log file (`logs/alerts.log`).
- **Freshness checks** (they catch failures nothing reports):
  - newest terminal `raw_hour` older than **3 h**;
  - newest `silver_day` older than **36 h**;
  - gold older than **48 h**.

  A failed check sends the same kind of email. After the PC was off, they fire once on wake and clear as catch-up
  completes, and the email says that the PC may have been off.
- **Secrets:** SMTP host, user, app password and recipient come from `.env` (git-ignored). `.env.example` lists the
  names only. The email address never appears in the repo.

### Challenge scenarios (and what happens)
- **GH Archive returns 503 for an hour.** In-step retries handle seconds-long blips. If it persists, the asset
  retries at +5, +10 and +20 min, then one email. The hour stays non-terminal, and the sensor tries again on later ticks.
- **A raw file is a corrupt gzip.** It's permanent, so there's no retry and the email arrives within minutes. The
  day waits (ADR-0019) until the hour is re-downloaded or quarantined.
- **Spark hangs on a silver day.** After 30 min the run is cancelled, then retried (up to 3×), then an email. The
  `spark` pool is freed, so other work continues.
- **The Dagster daemon wasn't running for a day** (not started after reboot). No runs means no failure emails. The
  freshness check fires when the daemon comes back. Accepted gap: nothing can alert while nothing runs locally.
  That's the cloud's job (Module 7).
- **SMTP credentials expire.** Sending the alert fails, so it's logged to `logs/alerts.log` and visible in the
  Dagster UI as a failed sensor tick. Break-it checks that this path works.

## Consequences

- What becomes easier: real failures reach a person, retries absorb transient ones, and hangs no longer block the queue.
- What becomes harder: error classes must be mapped to exceptions in the wrappers. A wrong class means either
  pointless retries or missed retries.
- Risks we accept (and how we'd notice them going wrong):
  - **No alerts while the PC is off.** By design (ADR-0001). The cloud live pipeline covers it later.
  - **Email latency or spam folder.** Acceptable for a personal project. Revisit if an alert is ever missed.
  - **Retry storms against the source** if classes are wrong. Bounded: ADR-0003's in-step limit × 3 asset retries
    × at most 48 hours per sensor tick.
- When we would revisit this: a team or on-call setup (move to Slack/PagerDuty), or cloud monitoring in Module 7
  (cloud-native alerting on job failures).

## How I'd explain this in an interview

I classify failures before deciding what to do. Transient errors get a few retries with exponential backoff.
"Not published yet" isn't a failure at all. Permanent errors, like a corrupt file, fail fast with no retry and alert
immediately. Timeouts turn hangs into failures, and an email goes out only after the final retry, to avoid alert
fatigue. Freshness checks catch the failures that never raise an error, like a scheduler that isn't running.

## Implementation notes (Build, 2026-12-27)

- **Timeouts are per attempt** (a watchdog cancels Spark jobs or terminates dbt; the error counts as transient).
  Dagster's own `dagster/max_runtime` is per run and includes the retries' waits, so it is set as a safety net at
  4 × the attempt budget + 35 min (raw 115 min, day 155 min, dbt 275 min).
- Retry waits happen inside the run, so a retried Spark step holds the `spark` pool while it waits. Accepted: the
  pool serialises Spark work anyway.
- **"Missing at source" asks the canary first** (ADR-0004, per hour): if the known-good hour doesn't answer 200,
  the 404 is treated as transient (probably our bug), not recorded as a gap.
- A weekly re-check of a missing hour that finds it still missing records nothing, so its days don't rebuild every week.
- Alerts: `src/gh_events/orchestration/alerts.py` (log first, then SMTP; a failed send is logged, never raised).
  Seen working in the dev run: a run interrupted by a restart produced its alert in `logs/alerts.log`.
