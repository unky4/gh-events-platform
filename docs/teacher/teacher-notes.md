# Teacher Notes

> ⚠️ **SPOILERS. Learner: please don't read this until you've finished a module.**
> This file is for the AI tutor. It holds the problems you'll meet, the reference
> choices, and the red lines that keep the architecture sound.

**How the AI uses this file** (see `AGENTS.md` §3):
- **Reference**: a sound default. The learner doesn't have to match it.
- **Acceptable alternatives**: also green. Accept them and discuss trade-offs.
- **🟡 Amber flags**: works but fragile, costly or non-standard. Probe; allow only with the risk named in the ADR.
- **🔴 Red lines**: never implement. Lead the learner back.
- **Questions to ask**: Socratic prompts for the Discuss and Challenge phases.
- **Break it**: exercises for the Break-it phase. The learner predicts the outcome first.

**Freshness warning:** written December 2026. Verify versions, features and prices
before stating them as fact.

---

## Global red lines (apply to every module)

🔴 **Non-idempotent writes.** Any step that produces a different end state when re-run
(e.g. blind `INSERT`/append on retry). Every step must be safe to re-run.

🔴 **Mutating the raw zone.** Raw files are written once and never edited or deleted in place.
Reprocessing reads raw again; it never "fixes" raw.

🔴 **Using the BigQuery public GH Archive dataset as the source.** It skips all the
engineering this project exists to demonstrate, and full scans can blow the free query quota.
It is fine as a *reconciliation check* on a small sample.

🔴 **Secrets in the repo**, in code, or in committed config.

🔴 **Loading whole multi-hundred-MB files into memory** (e.g. `json.load` on the whole file,
or reading a month into a pandas DataFrame). Stream line by line or use an engine that does.

🔴 **Cloud resources without a budget alert / query cap** set up first.

🔴 **Silently dropping data.** Unparseable records, unknown event types or unknown fields
must be quarantined/recorded, never discarded without trace.

---

## Facts about the source (verify during Module 0)

- Files: `https://data.gharchive.org/YYYY-MM-DD-H.json.gz`. Hour is **not zero-padded** (`0`..`23`). UTC.
- Each file is gzipped **newline-delimited JSON**: one event per line.
- Envelope fields: `id` (string), `type`, `actor` {id, login, ...}, `repo` {id, name, url},
  `org` (optional), `payload` (shape depends on `type`), `public`, `created_at`.
- **15+ event types** (PushEvent, PullRequestEvent, IssuesEvent, WatchEvent = star, ForkEvent,
  CreateEvent, DeleteEvent, IssueCommentEvent, ReleaseEvent, etc.).
- **Pre-2015 data came from the older Timeline API with a different schema.** A classic scope decision.
- Payload shapes have changed over the years. GitHub has changed what the Events API includes
  in payloads more than once; the learner should discover this through profiling, not be told.
- Things the learner should *discover* (don't announce them; set up exercises that reveal them):
  - Some hours may be missing or have unusual sizes → the pipeline must distinguish
    "not available" from "failed"
  - `created_at` of events in a file doesn't always fall strictly inside that file's hour
  - Duplicate event ids may occur; dedup must be checked, not assumed
  - `repo.name` and `actor.login` change over time, while `repo.id` / `actor.id` are stable → SCD2
  - A large share of activity comes from bots → a natural dimension attribute
  - File sizes vary a lot by year: recent hours are much bigger than 2015

---

## Module 0 — Scoping and data exploration

**Problems to surface**
- Tool-first thinking ("I'll use Spark") before knowing the data size or questions.
- No concrete questions → no way to judge the data model later.
- No volume estimate → can't reason about cost, engine choice or partitioning.

**Reference**
- 3–5 questions, e.g.: which repos are gaining momentum (stars/forks/new contributors per week);
  PR time-to-merge by org/repo; bot vs human share of activity; new-contributor retention;
  release cadence.
- Freshness: data for hour H queryable within ~2 hours of H ending.
- Scope: Events-API era only (2015+), focus event types driven by the questions
  (likely Push, PullRequest, Issues, IssueComment, Watch, Fork, Release, Create), but land **all** types in bronze.
- History: full design that *can* do 2015→now; actually backfill a window that fits the budget
  (e.g. last 3–12 months in the cloud; more locally if disk allows). Benchmark one month locally and extrapolate.

**Acceptable alternatives**: different questions; a smaller history window; including pre-2015 as a stretch goal with an explicit schema-mapping ADR.

**🟡 Amber**: "all history, all types, everything" without a budget estimate; questions so vague they don't constrain the model.

**Teaching note:** the learner has no prior DE experience. Explore the data *with* them first
(topics 1–4 in the curriculum), suggest example questions and freshness options with costs,
and only then ask them to choose. Don't ask for requirements before they've seen the data and the numbers.

**Questions to ask (after the exploration, not before)**
- "If a hiring manager asked what this platform is *for*, what would you say in one sentence?"
- "How many bytes is one hour? One month? Full history? What does that cost to store in the cloud?"
- "What does 'fresh enough' mean for your questions? Is hourly even necessary?"
- "Which event types do your questions actually need? What do you do with the rest?"

**Break it / explore**
- Download 2015-01-01-15, a mid-2020 hour and a recent hour. Compare sizes, event type counts and the payload of the same event type across years.
- Count distinct `id`s vs rows in a few files.
- Plot `created_at` minus file hour for a recent file.

---

## Module 1 — Ingestion and the raw zone

**Problems to surface**
- Partial downloads leaving corrupt files that look complete.
- Re-running a backfill re-downloads everything, or worse, duplicates data.
- Can't tell "hour doesn't exist on the server" (404) from "network failed" (timeout/5xx).
- No record of what's been ingested → can't resume, can't report gaps.
- Hammering the source with unbounded concurrency.

**Reference**
- **Download to a temp path, validate, then atomically move/rename** into the raw zone
  (or write the object in a single PUT). Validation: gzip integrity + line count + non-zero size.
- **Deterministic keys**: `raw/gharchive/date=YYYY-MM-DD/hour=HH/YYYY-MM-DD-H.json.gz`
  (zero-padded in the partition path for sorting; original name preserved).
- **State/manifest table** (e.g. a small DuckDB/SQLite/Postgres table, or JSON manifest per day):
  hour, status (`pending|done|missing|failed`), bytes, line count, checksum, attempts, last error, ingested_at.
  Re-runs skip `done`; retry `failed`; re-check `missing` occasionally.
- **Classify errors**: 404 → `missing` (not retried aggressively); timeouts/5xx → retry with exponential backoff + jitter, then `failed`.
- **Bounded concurrency** (e.g. a small worker pool), polite User-Agent.
- **Storage abstraction** (fsspec / obstore or similar) so local filesystem → cloud object storage is a config change.
- Code is a CLI: `ingest --start 2024-01-01T00 --end 2024-01-31T23`.

**Acceptable alternatives**: state derived purely from listing the raw zone (fine locally, but discuss listing cost at scale and where failure info lives); an orchestrator's partition status as the state (OK once Module 5 exists, but needs something before that).

**🟡 Amber**: no checksum/line-count validation; unbounded concurrency; state stored only in logs.

**🔴 Red lines**: writing directly to the final path while downloading; appending to a combined file; overwriting raw with "cleaned" data.

**Questions to ask**
- "The process is killed mid-download of hour 14. What's on disk? What does the next run do?"
- "How does your code know the difference between 'GitHub had an outage that hour' and 'my wifi dropped'?"
- "If you re-run January tomorrow, how many bytes get downloaded?"
- "Why zero-pad the hour in your key but not in the URL?"

**Break it**
- Kill the backfill randomly 3 times; verify the final state equals a clean run (compare checksums).
- Simulate a truncated gzip (cut a file in half) — is it detected?
- Mock a 404 and a 503 — different statuses?
- Run two backfills of overlapping ranges at the same time — what happens? (Leads to locking/claiming discussion.)

---

## Module 2 — Storage layout and table formats

**Problems to surface**
- JSON is expensive to query repeatedly; every query re-parses everything.
- Over-partitioning → the small-files problem (thousands of tiny files, slow planning, many requests = cost).
- Under-partitioning → full scans.
- Plain Parquet folders have no atomic commits: a failed write leaves half a partition visible.

**Reference**
- **Bronze = Parquet in Apache Iceberg**, one row per event: envelope columns typed, `payload` kept as a JSON string,
  plus lineage columns `_source_file`, `_source_hour`, `_ingested_at`.
- **Partition by event date (day)**, derived from `created_at` (Iceberg hidden partitioning `day(created_at)`).
  Not by hour (24× more partitions, small files for older years) and never by repo/actor.
- **Target file size ~128 MB–1 GB**; plan for compaction.
- **Catalog**: locally a SQL catalog (PyIceberg `SqlCatalog` on SQLite) — later a cloud catalog.
- Why Iceberg as reference: atomic commits, schema evolution, partition evolution, time travel,
  MERGE support across engines; broad cloud support (e.g. BigQuery/BigLake and Cloudflare R2 Data Catalog have Iceberg support — verify current state).

**Acceptable alternatives**: Delta Lake (via delta-rs) — equally green, discuss ecosystem differences; partition by file hour's date instead of `created_at` date *if* the learner understands the consequence for queries and late events (good discussion).

**🟡 Amber**: plain Parquet folders without a table format (OK as a stepping stone, must explain the atomicity problem); partitioning by hour; partition by `type` *in addition to* day (sometimes OK, check file sizes).

**🔴 Red lines**: partitioning by a high-cardinality column (repo, actor); one file per event or per tiny batch with no compaction plan; keeping JSON as the only queryable format.

**Questions to ask**
- "How many files would one year produce with your scheme? How big would each be?"
- "Your write job dies after writing 3 of 5 files for a day. What do readers see — with plain Parquet? With Iceberg?"
- "An event with `created_at` 23:59:58 lands in the next day's file. Which partition does it go to, and does that matter?"
- "Why keep `payload` as a string in bronze rather than flattening it now?"

**Break it**
- Write a day with hourly partitions vs daily; compare file counts and query time for a month.
- Kill a write midway: inspect what a reader sees in plain Parquet vs Iceberg.
- Use time travel to read the table before a bad write; roll back.

---

## Module 3 — Bronze → silver: parsing, schema evolution, dedup

**Problems to surface**
- Polymorphic payloads: one generic wide table with hundreds of nullable columns vs per-type tables.
- Schema drift across years: fields added, removed, renamed; types changing.
- Duplicates (from source or from re-runs).
- Late/out-of-window events.
- Choosing an engine that fits: this is tens-of-GB-per-month data, not petabytes.

**Reference**
- **Engine: DuckDB** (single node, columnar, reads gzipped NDJSON and writes Parquet, very fast for this size).
  Process one day (or hour) per unit of work → naturally parallel and idempotent.
- **Silver tables**:
  - `silver.events`: typed envelope for *all* events (event_id, event_type, created_at, actor_id, actor_login,
    repo_id, repo_name, org_id, org_login, is_public, + lineage columns).
  - Per-type tables for in-scope types, flattening the useful payload fields:
    `silver.push_events` (ref, head, size/distinct_size if present...), `silver.pull_request_events`
    (action, pr number, pr id, state, merged, merged_at, created_at, closed_at, additions, deletions,
    base repo...), `silver.issues_events`, `silver.watch_events`, `silver.fork_events`, `silver.release_events`...
  - Fields that vary by era are nullable, and the schema-drift policy is documented.
- **Dedup key: `event_id`**. Within a day: `QUALIFY row_number() OVER (PARTITION BY event_id ORDER BY _ingested_at DESC) = 1`.
  Across reruns: **overwrite the partition** (idempotent replace of day D) *or* `MERGE` on event_id.
  Reference: **partition overwrite per day**: simplest correct idempotent pattern.
- **Late events**: because partitions are by `created_at` date, processing file-hours for day D can touch day D−1.
  Reference handling: when processing day D, also reprocess a **lookback window** (e.g. D−1), or MERGE by event_id.
  The learner must pick one and justify it.
- **Schema drift policy**:
  - Bronze keeps the full raw payload, so nothing is ever lost.
  - Silver extracts known fields explicitly (no blind schema inference on every run).
  - A drift detector compares the observed set of payload keys per event type against an expected list
    → unknown keys are reported (warning), unknown event types are routed to a quarantine/`other` table.
  - Pre-2015 (if ever in scope) gets its own mapping, not mixed logic.

**Acceptable alternatives**: Polars; Spark (accept if the learner explains why — e.g. wanting Spark on the CV — and acknowledges it's overkill at this size; amber if they claim it's *needed*); one wide silver table with a `payload_json` column plus a few extracted columns (amber-to-green depending on justification).

**🟡 Amber**: relying on automatic schema inference per file (types flip between files); dedup only "because duplicates shouldn't happen"; processing the whole history in a single job (no unit of work).

**🔴 Red lines**: pandas over large ranges (memory); dropping records that fail to parse; dedup by full-row hash when the id exists (wrong grain); non-idempotent appends.

**Questions to ask**
- "What is the natural unit of work? What happens if one unit fails?"
- "If GitHub adds a field tomorrow, what does your pipeline do? If they remove one?"
- "Same event appears in two files. Where in your pipeline does that get resolved, and what guarantees it?"
- "Why not infer the schema from the data each time?"
- "How big is one day of data? Does it fit in memory? Does it need to?"

**Break it**
- Inject a duplicate event into a fixture → silver has one copy.
- Re-run a day 3 times → identical row counts and checksums.
- Add an unknown field and an unknown event type to a fixture → reported, not lost, no crash.
- Feed one malformed JSON line → quarantined with the file and line number.

---

## Module 4 — Data modelling and dbt

**Problems to surface**
- Mixing grains in one table.
- Joining on names that change (repo renames!) gives wrong history.
- Full rebuilds getting slow/expensive as data grows → incremental models.
- No tests → silent errors in marts.

**Reference**
- **dbt-core with dbt-duckdb locally** (later the cloud adapter).
- Layers: `staging` (1:1 with silver, renames/casts) → `intermediate` → `marts`.
- **Dimensions**
  - `dim_repo`: **SCD Type 2** keyed by `repo_id`; tracks `repo_name` (and owner) changes over time,
    with `valid_from`, `valid_to`, `is_current`. Built from observed (repo_id, repo_name, first_seen, last_seen) in events.
  - `dim_actor`: SCD2 on `actor_login` keyed by `actor_id`; `is_bot` attribute (heuristic: `[bot]` suffix, known bot list; document limitations).
  - `dim_date` (and optionally `dim_hour`), `dim_event_type`.
- **Facts**
  - `fct_events`: transaction fact, grain = one event.
  - `fct_repo_daily_activity`: periodic snapshot, grain = repo × day (stars, forks, pushes, PRs opened/merged, distinct contributors).
  - `fct_pull_requests`: **accumulating snapshot**, grain = one PR; milestones opened_at, first_review/comment (if available), merged_at/closed_at; time-to-merge.
- **Incremental models** on facts with a lookback window matching the late-data policy from Module 3; `unique_key` = grain key.
- Tests: `unique` + `not_null` on grain keys, `relationships` facts→dims, accepted values on event types, row-count reconciliations.
- Note: SCD2 here is built from *event observations*, so dbt `snapshot` (which captures the state of a table each time it runs) is not quite right. Discuss why — a great learning moment.

**Acceptable alternatives**: SQLMesh instead of dbt (green, but dbt is far more common in job ads — mention it); One Big Table marts on top of the star schema (fine as an additional layer).

**🟡 Amber**: SCD Type 1 for repo names (loses history — acceptable only if the questions don't need it, stated in the ADR); facts without a declared grain; everything materialised as full-refresh tables at large history.

**🔴 Red lines**: joining facts to dimensions on `repo_name` / `actor_login` instead of stable ids; marts with unknown or mixed grain.

**Questions to ask**
- "What is one row of this table? Say it in one sentence."
- "A repo was renamed in March. A star from February — under which name should it appear? Under which name does your model put it?"
- "Why is `dbt snapshot` the wrong tool for building `dim_repo` here?"
- "Your incremental model runs hourly. An event for yesterday arrives today. Does it land in the fact?"

**Break it**
- Fixture with a repo renamed mid-period → dim has 2 versions; fact rows join to the right one by time.
- Insert a late event → appears after the next incremental run.
- Break a relationship on purpose → a test fails.

---

## Module 5 — Orchestration

**Problems to surface**
- Cron scripts: no dependencies, no retries, no visibility, no backfill story.
- Hourly ingestion vs daily transforms: mapping between partition granularities.
- Backfills competing with the live schedule.

**Reference**
- **Dagster**, asset-based: assets for raw hour files, bronze, silver, dbt models (via the dagster-dbt integration).
  **Hourly partitions** for ingestion, **daily partitions** for bronze/silver, with a partition mapping between them.
- Schedule/sensor: hourly ingestion; daily-partition materialisation once all 24 hours are done (or on a cadence with the lookback).
- Retries with backoff on ingestion; alert after final failure (e.g. a Slack/email/webhook, or just a failed-run log for local).
- Backfills run through Dagster's partition backfill, with a concurrency limit.
- Runs locally with Docker Compose.
- Why Dagster as reference: partitions + assets map almost 1:1 onto hourly files and daily tables, and backfills are first-class.

**Acceptable alternatives**: **Airflow** — green; it appears in more job ads. Use data-interval/logical-date semantics properly and `catchup` for backfills. Prefect is green too. If the learner chooses Airflow for CV reasons, that's a legitimate reason — say so.

**🟡 Amber**: GitHub Actions cron as the orchestrator (fine for GridCast, weak here — no partitions/backfill model); one giant task that does everything.

**🔴 Red lines**: tasks that depend on "now" instead of the scheduled partition/logical date (makes backfills wrong); no retry *and* no alert.

**Questions to ask**
- "Your daily silver job runs at 01:00, but hour 23 is still downloading. What happens?"
- "You backfill 2024 while the hourly schedule is running. What could collide?"
- "Why is `datetime.now()` inside a task a bug?"
- "Task-based vs asset-based: what does each one think the 'thing' is?"

**Break it**
- Make hour 07 fail permanently → downstream day doesn't build; alert fires; fixing and re-running recovers.
- Backfill a week with concurrency 2 → check ordering and results.

---

## Module 6 — Data quality and observability

**Problems to surface**
- Pipelines "succeed" while producing garbage.
- Checking only at the end → hard to find where it broke.
- Too many blocking checks → pipeline always red; too few → silent failure.

**Reference**
- **Ingest**: file validation (gzip ok, line count), missing-hours report.
- **Bronze/silver**: schema checks; `event_id` uniqueness; not-null on envelope; **reconciliation** — silver count per hour = raw line count − quarantined − duplicates.
- **Marts**: dbt tests; freshness (`max(created_at)` vs now); **volume anomaly** — events/hour vs trailing median (e.g. flag outside ±50%, tuned on real history).
- **Blocking vs warning**: integrity/uniqueness/reconciliation failures block; volume anomalies and drift warn.
- Run metadata table: run id, partition, rows in/out, duration, status → also feeds the README "results".
- Tools: dbt tests + a few custom Python/SQL checks are enough. Great Expectations / Soda are acceptable.

**🟡 Amber**: only dbt tests at the very end; thresholds picked without looking at real variance.

**🔴 Red lines**: no reconciliation between raw and silver at all.

**Questions to ask**
- "What's the difference between a check that should stop the pipeline and one that should just tell you?"
- "GitHub had a quiet hour with 40% fewer events. Is that a bug?"
- "How would you prove silver contains every event from raw?"

**Break it**
- Inject: duplicate ids, null `created_at`, a truncated file, a missing hour, a 10× volume spike → each caught at the intended layer with the intended severity.

---

## Module 7 — Cloud and infrastructure as code

**Problems to surface**
- Surprise bills (full-table scans, egress, forgotten resources).
- Click-ops infrastructure nobody can recreate.
- Over-privileged credentials.
- Rewriting everything for the cloud because local code hard-coded paths.

**Reference (GCP, cost-lean)**
- **Object storage**: GCS bucket for raw + Iceberg data (lifecycle rule: raw → colder storage class after N days).
- **Warehouse/query**: BigQuery reading the Iceberg tables (BigLake/external Iceberg) *or* loading marts into native BigQuery tables. Verify current Iceberg support and pricing.
  **Mandatory**: per-query maximum-bytes-billed cap and a project budget alert. BigQuery on-demand has a monthly free query allowance (verify amount).
- **Compute**: Cloud Run jobs (containerised pipeline steps) triggered by the orchestrator, or the orchestrator on a small VM. Discuss: a 24/7 VM costs money; serverless jobs cost per run.
- **Terraform** (or OpenTofu) with remote state in a bucket; separate service accounts for ingest (write raw), transform (read raw, write lake), read-only (analytics); no user keys in CI — use workload identity federation for GitHub Actions.
- Backfill only the scoped window in the cloud.

**Acceptable alternatives**
- **Cloudflare R2** for storage (generous free tier, zero egress — verify current terms) + DuckDB compute (e.g. on GitHub Actions or a small VM) + R2 Data Catalog for Iceberg. Very cheap; less "enterprise" on a CV than BigQuery/Snowflake. Green.
- AWS (S3 + Athena/Glue) — green, watch costs.
- Snowflake trial / Databricks free edition — green for learning, but trials expire; discuss what happens after.
- MotherDuck — green.

**🟡 Amber**: a 24/7 VM for something that runs a few minutes per hour; reading cloud storage from a different cloud (egress); no lifecycle rules.

**🔴 Red lines**: no budget alert/query cap; service-account keys committed or long-lived keys in CI; resources created by hand with no IaC; public buckets.

**Questions to ask**
- "What's the most expensive thing that could happen by accident this month? How do you make it impossible?"
- "Which identity can delete the raw zone? Should any?"
- "What changes in your code between local and cloud? If it's more than config, why?"

**Break it**
- `terraform destroy` + `apply` → platform comes back; backfill a day; same results as local.
- Run a deliberately unfiltered query → stopped by the bytes cap.

---

## Module 8 — CI/CD and testing

**Reference**
- GitHub Actions on PR: `ruff`, `pytest` (unit + integration with fixtures, no network), `dbt build` against a tiny fixture dataset in DuckDB, `terraform fmt -check` + `validate` (+ `plan` on main with OIDC auth).
- Branch protection on `main`; PRs per module; squash merge.
- Separate dev/prod targets (dbt targets, Terraform workspaces or folders).

**🟡 Amber**: tests that hit the live GH Archive in CI; no fixture dataset for dbt.

**🔴 Red lines**: cloud credentials as long-lived secrets when OIDC is available (amber if OIDC truly isn't possible); deploying to prod from a laptop as the only path.

**Questions to ask**
- "What's the smallest dataset that still exercises every model and edge case?"
- "What should CI never do?"

---

## Module 9 — Streaming (optional)

**Reference**
- Source: **Wikimedia EventStreams `recentchange`** (server-sent events, simple, high-volume, public). Bluesky Jetstream (WebSocket JSON) is an equally good alternative.
- Consumer in Python → micro-batches (e.g. every 1–5 minutes or N events) → Iceberg table, **dedup by event id/meta id**, idempotent batch commits.
- Store the stream offset/position (Wikimedia supports resuming from a position; Jetstream supports a cursor — verify) in the same transaction or with idempotent replay.
- Windowed aggregates (edits per wiki per 5 min) with event-time semantics and a watermark for late events.
- Broker (Redpanda/Kafka locally) is **optional**: valuable on the CV, but discuss when it's justified (decoupling, replay, multiple consumers).

**🟡 Amber**: writing one file per event; processing-time windows when the question is about event time.

**🔴 Red lines**: committing the offset before the data is durably written (data loss); no dedup with at-least-once delivery.

**Questions to ask**
- "The consumer crashes after writing a batch but before saving the offset. What happens on restart?"
- "An edit made at 10:04 arrives at 10:09. Which 5-minute window does it belong to?"

**Break it**
- Kill the consumer at random points 5 times → no gaps, no duplicates (prove with counts by id).

---

## Module 10 — Serving and the write-up

**Reference**
- README: one-paragraph pitch → architecture diagram → "Key decisions" (5–8 bullets linking ADRs) → results (data volume, run times, DQ stats) → costs → limitations → how to run.
- A small dashboard (Streamlit/Evidence/Metabase, or a notebook) answering the Module 0 questions.
- Limitations stated honestly (bot heuristic, history window, what isn't real-time).

**Questions to ask**
- "What's the one decision you're proudest of, and what's the one you'd change?"
- "Explain the platform in 60 seconds to a non-technical recruiter. Now in 3 minutes to a senior DE."
