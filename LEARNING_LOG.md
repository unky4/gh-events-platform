# Learning Log

The AI reads this at the start of every session and updates it at the end.

## Current position

- **Module:** 0 — Scoping and data exploration ✅ **complete** (Explore → Propose → Challenge → Decide → Build → Break it → Reflect)
- **Last session:** 2026-12-20
- **Next step:** Start **Module 1 — Ingestion and the raw zone** (Explore and discuss phase).
  Read the Module 1 sections of the curriculum and teacher notes first.

## Background

- Coming from academia (PhD + postdoc, ~5 years of research, mostly data science on CSV files).
  Built GridCast, a Python/Postgres/FastAPI forecasting project with idempotent ingestion, Alembic
  migrations, CI and Docker.
- Comfortable with: Python, SQL, Postgres, Docker, GitHub Actions, pytest.
- New to: object storage, table formats, warehouses, dbt, orchestrators, Terraform, streaming.
- **Goal:** a junior *cloud* data engineering role (building pipelines, not only maintaining them).
  The project should offset the hiring manager's "will they stay?" risk. That means distinctive (not
  NYC-taxi), screenable by LLM/ATS (industry terms in README/ADRs), economical in code and
  specific in reasoning.

## Facts measured in Module 0 (2026-12-20)

Reusable profiler: `scripts/profile_gharchive.py` (`sizes` via HEAD, `profile` streams hours). Throwaway scripts kept out of the repo.

- Files: one gzipped NDJSON per hour, `https://data.gharchive.org/YYYY-MM-DD-H.json.gz`.
  Hour H is published at **H+1:05 UTC** (Last-Modified, checked over 13 hours).
- Envelope (`id` string, `type`, `actor`, `repo`, `org`, `payload`, `public`, `created_at`) is
  **identical from 2015 to 2026**. The payload shape varies by type and over time.
- `2020-06-10-15` → **404** (a missing hour exists).
- Size (288 HEAD-request samples, ±30%): ~9 MB/h in 2015 → **~98 MB/h in 2024 (peak)** → 80 in 2025.
  **Full 2015–2026 history ≈ 4.8 TB compressed**, gzip ratio 5–7.5×, so ≈ 30 TB uncompressed.
- Memory: loading a 526 MB hour fully into a Python list → 1.4 GB RAM. Streaming it → 14 MB.
  gunzip ≈ 300 MB/s per core. gzip is not splittable, so parallelise across files.
- Schema drift: PushEvent lost `commits`/`size`/`distinct_size` (Oct 2025). PullRequestEvent's
  `pull_request` went from 48 fields to 5 (no `merged_at`, `title`, `body`). 2026 PR events have a
  separate `merged` action. `author_association` is gone from issues and comments in 2026. New types
  appear over time (`PullRequestReviewEvent` 0 in 2020, present by 2024).
- **Source degradation, several stages** (1 hour per month sampled):
  mid-2025 total volume about −40%. **Mar–Aug 2026: all non-push types fall ~99%** while pushes stay
  normal (totals look fine!). Oct 2026 onward: pushes gone, ~3–9k events/h.
  Sources: gharchive issue #326, Snowflake GitHub dataset notice. The cause is unconfirmed (GitHub vs collector).
  Live GitHub `/events` API still returns PushEvents, but its 300 latest events span ~6 days.
- Break it (2026-12-20):
  - **No duplicate ids** within 5 sampled hours, nor across 4 neighbouring-hour pairs (2015/2020/2024/2026).
    This is not proof, since the samples were quiet hours. Uniqueness will still be enforced at load.
  - **100% of events fall inside their file's hour** (minute 0–59) in all 6 files. Files are grouped by
    event time. The teacher notes predicted otherwise; the data wins.
  - **`[bot]`-suffix bot share is 0% in 2015**, 7% in 2020, 24% in 2024, 37% in 2025. Bot detection is era-dependent.
- 65% of IssueCommentEvents are on PRs (the `issue.pull_request` key is present).
- Bots are 16–37% of events. AI signals are visible: AI bot actors (claude[bot], cursor[bot],
  chatgpt-codex-connector[bot]…), AI branch prefixes (`claude/`, `codex/`, `copilot/`), commit
  trailers (`Co-Authored-By: Claude`, 0.5% of commits in Sep 2025), PR-body mentions.
- Prices (third-party 2026 summaries; **verify on the official rate card before spending**):
  GCS Standard ~$0.020/GB-month (EU cheap regions), Archive ~$0.0012 (+$0.05/GB retrieval).
  BigQuery on-demand ~$6.25/TiB scanned, 1 TiB/month free.
- Local resources: SSD 1.3 TB free. **HDD: ~10 TB can be freed.** Internet 854 Mbps
  (4.8 TB ≈ 12.5 h at full line speed).

## Decisions (accepted in ADR-0001 and docs/requirements.md, 2026-12-20)

- **Questions:**
  - Q1: visible AI-agent activity per month, by tool and event type (lower bound)
  - Q2: per repo per month, median time from issue opened to first non-author response (any responder / human-only)
  - Q3: association between a repo's AI adoption and its human-only response time (before vs after, vs non-adopters)
- **Freshness:** hourly. The cloud pipeline runs **live** on the real feed and shows a source-health
  panel. Analytics run on backfilled healthy history. Replay is used as a testing tool (e.g. 2024-scale hours).
  The reason for hourly is the portfolio, not the questions (monthly metrics). Say so honestly in the ADR.
- **History:** Events-API era from **2015**. Pre-2015 is a possible stretch goal. Reason: schema
  evolution is already shown within 2015–2026. Analysis ends at **~end of Feb 2026** (to be confirmed with full-day counts).
- **Storage (option B):** all raw history local (HDD). Cloud holds the live feed, one healthy month of raw
  (Jan or Feb 2026, ~50 GB) to prove real volume, and the small serving tables. Same code; only config differs.
- **Budget:** ≤ $10/month cloud. Budget alert plus hard caps (BigQuery maximum bytes billed) before first use.
- **Event types:** land **all** types in raw. Envelope level for all types (Q1 denominators, source health).
  Payload detail for Push, PullRequest, Create (AI signals), Issues and IssueComment (Q2).

## Concepts understood

- M0 — envelope + polymorphic payload (semi-structured event data)
- M0 — stable key (`repo.id`) vs mutable attribute (`repo.name`). Renames and reused names. SCD Type 1 vs Type 2 (rows with valid_from/valid_to)
- M0 — ELT; raw/bronze zone is immutable; reprocess from raw
- M0 — star schema: fact table + dimensions (intro only)
- M0 — naming by meaning (`_id`, `_at`, `is_`), types live in the schema; cast and test at the boundary
- M0 — querying files in place with DuckDB; NULL often means "not applicable" in polymorphic payloads
- M0 — data profiling over time; upstream schema drift / broken data contract; additive vs breaking changes
- M0 — volume checks catch "silent" failures; per-type checks catch what total-volume checks miss
- M0 — streaming / constant-memory processing; gzip not splittable; network/disk is the bottleneck, not CPU
- M0 — production pipelines run in the cloud, not on laptops (bandwidth, reliability, egress, security, reproducibility)
- M0 — cost model: storage (predictable) vs queries (bill shock); columnar + partitioning reduce scans; alert ≠ cap
- M0 — good analytical question = metric + grain + slices + time window; questions drive the model
- M0 — attributes at the most detailed level, several named metrics on top; enrichment (e.g. LLM classification)
- M0 — association vs causation, difference-in-differences; lower-bound measurement; survivorship bias / censoring
- M0 — freshness / latency, SLA vs SLO; daily vs hourly micro-batch vs streaming; small-files problem
- M0 — logical date vs wall-clock time; live vs backfill vs replay are the same code with different hour sources
- M0 — serving layer; a public dashboard must not query the warehouse directly (cost)
- M0 — data minimisation (GDPR) as a counterweight to "keep everything"
- M0 — count vs count distinct; exact distinct needs memory proportional to distinct values (≈84 B/id in Python); HyperLogLog; let engines spill to disk
- M0 — natural key vs surrogate key; random/auto-increment keys hide duplicates and break idempotent re-runs; deterministic (hash) keys work
- M0 — profiling can falsify but not prove uniqueness → profile, then enforce at load, then test the whole table
- M0 — event time vs processing time; late-arriving data

## Open questions

- **Bot detection before the `[bot]` convention:** Q2's "human only" variant will count early-era bots as humans, so the trend partly measures detection, not behaviour. Needs a heuristic or a documented caveat (data modelling module).
- **Late-arriving events:** what happens to an event created at 15:59 that the collector sees after the file is written (~16:05)? Kept back or lost? "Hour H complete" may not be fully true.

- Exact end of trusted data per event type, and is the mid-2025 ~40% drop real or a weekend/sampling artefact? (Measure full days, Module 1 or Module 6.)
- Cause of the 2026 degradation (GitHub feed vs GH Archive collector), still unconfirmed.
- Which healthy month goes to the cloud (Jan vs Feb 2026)?
- How to resolve name lookups that are ambiguous over time (reused repo names), for the data modelling module.
- How to define Q1 consistently across eras when the visible AI signals change (trailers until Oct 2025, branches until pushes vanish).
- Are serverless hourly runs actually within free tiers? Verify current prices before Module 7.
- Which orchestrator, given the "no 24/7 server" constraint (Module 5).

## Mistakes and lessons

- Proposed −1 for missing values → sentinel values silently corrupt aggregates. Use NULL plus a reason column.
- Used `closed_at` for time-to-merge → closed ≠ merged (2,540 of 9,593 closed PRs were not merged). Define metrics precisely.
- Said both "bot comments shouldn't count" and "should count" → resolved by storing the responder type and publishing both metrics. Q3 uses human-only, because otherwise it is true by construction.
- Listed push fields (branch, message) for an issues question → map fields to the question, not from memory.
- Thought of IssuesEvent only as a link → it is the denominator. Without it, unanswered issues vanish (survivorship bias).
- Mixed compressed (70 GB/month) and in-memory sizes → Python objects ≈ 2.7× the raw JSON, which is ≈ 7× the gz.
- Estimated Python memory from C-sized ints (<1 MB per hour) → actually 22 MB per hour, 16 GB per month. Measure object overhead.
- Proposed replacing the distinct-id set with a counter → it would lose the duplicate check (count ≠ count distinct).
- Proposed generating our own unique key → it hides duplicates and breaks re-runs unless the key is deterministic.
- Predicted a 5-minute shift of the file window → confused processing time (publication) with event time (file contents).
- Interview answers: say "GH Archive" not "GitHub" publishes, and "degraded, cause unknown", not "GitHub stopped". Add the mitigation, not only the compromise (cloud proof month, trusted window enforced by DQ).
- Tutor correction: initially pushed "replay" too hard. Revised to a live pipeline + health panel + historical analytics once the live-feed size (~4 MB/h) showed live is cheap.

## Reflection (Module 0)

- **Surprised by:** cloud storage cost (~$1,150/yr for full history), and that the whole archive is "only" ~5 TB compressed.
- **At 100× scale:** cloud storage is required. Also (tutor addition): distributed processing, splittable
  formats (gzip isn't), stricter partitioning and query caps, and the distinct-id profiling would need an engine.
  Streaming needs a stream source, not just budget.
- **Interview practice:** solid on hourly vs daily. History-window and local+cloud answers need the
  mitigation half (trusted window via DQ checks; cloud month proves real volume, same code).

## Known compromises

<!-- Amber-flag decisions accepted on purpose, with ADR number and when to revisit -->
- None yet (no ADR written).

## Session history

| Date | Module | Phase | Summary |
|---|---|---|---|
| 2026-12-20 | 0 | Explore → Decide | All 7 topics. Profiled samples across 2015–2026, sized history (~4.8 TB), priced cloud, discovered the multi-stage 2026 source degradation, chose tentative questions (AI adoption, issue responsiveness, their association), hourly live + health panel, 2015→Feb 2026 analysis, local+cloud option B, $10/month. Proposed, challenged (windows: ingestion vs trusted; environment parity; catch-up), then wrote and accepted requirements.md and ADR-0001. Built `scripts/profile_gharchive.py`; Break it (no dup ids, files grouped by event time, era-dependent bot detection); Reflect. **Module 0 complete.** |
