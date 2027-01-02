# Learning Log

The AI reads this at the start of every session and updates it at the end.

## Current position

- **Module 8 (CI/CD and testing): complete 2027-01-01.** ADR-0036…0039. Merged to `main` through PRs #1, #2, #5, #6
  (ruleset: no bypass, 8 required checks, merge commits only). Prod runs SHA-pinned images deployed by CI through
  GitHub OIDC (`gh-events-ci-deploy`); schedules ENABLED. Local `infra/platform/terraform.tfvars` pins the live SHA
  (update it after each merge, or laptop plans show the task definitions as drift).
  - **Process from now on:** one branch per module, merged on GitHub through a PR (merge commit), not a local
    `git merge --no-ff`. Direct pushes to `main` are rejected.
  - **Open (optional):** Node 20 action bumps (`actions/*@v4` → newer majors), ARM images, a 4th test shard if PR
    checks pass ~10 min, pin third-party actions to a SHA if a contributor joins.
- **Module 9 (streaming): skipped 2027-01-02** (learner's choice, after a costed discussion). No GitHub stream exists:
  GH Archive is hourly files, and the live `/events` API returns only 300 events spanning ~6 days. A real stream means
  another source (measured: Wikimedia ~42 ev/s, Jetstream ~490 ev/s all / 48 posts-only), which is off-domain for Q1–Q3
  and out of scope in requirements.md. 24/7 Fargate ≈ $14/month (over the $10 ceiling); Lambda with resume ≈ $0;
  local only = $0. Interview line: streaming here would be résumé-driven architecture, since the source is hourly
  and the questions are monthly.
- **Module 10 (serving and the write-up): started 2027-01-02, phase Explore.** Branch `m10-serving`.
  `docs/costs.md` (M7 carry-over) on/after 2027-01-05, goes in this module's PR.
  - **Decided 2027-01-02:**
    - Story: *trustworthy numbers* on two fronts: the source fails (DQ, trusted window, drift) and the pipeline
      fails (idempotency, proven with Break-it evidence, not adjectives). README section "How the numbers stay right".
    - README ADRs: 0002, 0004, 0012, 0013, 0022/0023, 0031, 0038.
    - **ADR-0040:** Evidence static site on GitHub Pages, built daily by a read-only OIDC role over `serving/`.
      Health page daily, not hourly. `health_hourly` and `health_type_hourly` exported even when DQ blocks Q1–Q3.
      Volume verdicts persisted in `dq.volume_hourly`.
  - **Built 2027-01-02 (uncommitted, branch `m10-serving`):**
    - Evidence turned out to be server-only now (static generator = "Legacy Evidence") → ADR-0040 amended to
      **Quarto** before any code.
    - `dq/health.py` + `cloud.export_health`: `dq.volume_hourly` (the cloud never ran volume checks before: found
      while building), `health_hourly`, `health_type_hourly` (dbt `int_event_type_hourly`), exported even when the
      gate blocks. Hours clamped to `GH_EVENTS_SINCE`; unrecorded recent hours are `pending`, not `absent`.
    - `infra/platform/dashboard.tf`: `gh-dashboard` OIDC role, read `serving/` only (plan: 2 to add).
    - `dashboard/`: Quarto site (overview, health, Q1–Q3), `fetch_serving.py`, own `requirements.txt`;
      `.github/workflows/dashboard.yml` (PR: render without data; main: fetch, render, Pages).
    - Two Quarto+Plotly traps fixed: cells show every expression (each `fig.update_*` redrew the chart), and charts
      drawn while the dashboard is still hidden measure text as 0 px (legend overlap) → draw once text is measurable.
    - Tests: health unit + Spark export test; cloud/dq/orchestration 77 passed; fixture dbt build 61/61.
    - Dev preview used real serving tables + health built from the real manifests (health_type_hourly pending the
      first daily run after deploy). Live volume = **2.5% of the healthy level**; hourly check says 0 warnings.
  - Learned: finding the breakage was EDA; the DE part is turning it into unattended checks and outputs that can't
    silently use bad data. One grain per table. Monitoring alerts, dashboards inform. Gating health behind DQ hides
    the bad news.
- **Module 7: complete 2027-01-01** (merged `--no-ff`), except the costs.md carry-over below.
- **AWS account:** new sign-up type (Builder ID, projects, no root user), **free plan**: $100 credits, 6 months, AWS
  cannot charge. Region fixed to `eu-west-2`. ⏰ **Decide upgrade-or-leave before ~mid-June 2027** (plan ends ~end
  of June 2027; then 90 days before deletion).
- **Last session:** 2027-01-02 (M9 skipped; M10 started)
- **Built 2026-12-30:** Terraform 1.17.3 + AWS provider 6.75 (`~/.local/bin`, plugin cache `~/.terraform.d`).
  `infra/bootstrap` applied (state bucket, $10 budget before credits, $7 SNS kill-switch trigger, email confirmed);
  `infra/data` applied (data bucket, write-once raw policy tested, Glue dbs bronze/silver/gold/dq). Glue spike PASS
  except views (unsupported → ephemeral, as planned); see ADR-0030 Verification.
- **Built 2026-12-30 (cont.):** code runs on S3: `S3Storage` (boto3, conditional PUT) + `open_storage(root)`; Bronze/Silver
  accept `s3://` roots (checkpoints in S3); `GH_CATALOG_TYPE=glue` (Glue + S3FileIO, S3A mapped to `s3://`; jars:
  iceberg-aws-bundle 1.11.0 + hadoop-aws 3.4.2 + s3-transfer-manager 2.44.4, SDK full bundle excluded). Ingest tests run
  on local and moto S3 (94 pass, 8 local-only). Full suite 191 passed. Live smoke on the real bucket: S3A read,
  streaming checkpoint on S3 (rerun skips seen files), Iceberg on Glue: PASS (cleaned up). dbt `cloud` → Glue, `dbt debug` OK.
  Warehouse prefix is `lakehouse/` (code layout), not `lake/`. `infra/platform` applied (33 resources): IAM roles per
  ADR-0032, ECS cluster + 2 task defs (placeholder GHCR images), schedules **DISABLED**, default VPC + SG + S3 gateway
  endpoint, log groups 14 d, log-flood alarm, guard Lambda (kill switch + 15-min sweeper), job-failure alerts.
  Kill switch tested with schedules enabled → disabled both; Terraform state re-synced with `-refresh-only`.
- **Built 2026-12-30 (cont. 2):** `cloud_window.py` (healthy month 2026-01 + 60 live days: backfill refused outside,
  live `--since` clamped, retention keeps the healthy month: ADR-0033 amended in place before first use);
  `gh-cloud-daily` (`cloud.py`: pipeline → gold plan from commit history → dbt → DQ → serving export with LATEST
  pointer, blocked on failure → retention → freshness); `Dockerfile` (targets raw/lake, jars pre-fetched); GitHub
  Actions `images.yml` (GHCR with GITHUB_TOKEN). Full suite 206 passed / 8 skipped. Canary-count ingest test pinned to
  1 worker (completion-order race exposed by slower S3).
- **Built and run 2026-12-30/31 (commits 61a9f0f … 8eceb1d on `m7-cloud`, pushed; repo public, GHCR images public):**
  - **First cloud runs:**
    - raw ingest of the healthy months by manual `aws ecs run-task`;
    - bronze + silver backfill at ~6–7 min per healthy day;
    - `gh-cloud-daily` end to end: gold 46/46 on Glue, DQ reconcile OK, all four serving tables exported.
  - **Cloud window is now Dec 2025 – Feb 2026 + 60 live days (ADR-0035, corrected once):**
    - Q1 covers 3 months;
    - Q2/Q3 publish December 2025 (186,718 repo-months, 864k issues);
    - January cannot publish: 30 days after it runs past `trusted_end` (2026-02-28).
  - **Fixes from the first runs:**
    - shuffle partitions back to the Spark default;
    - dbt folder owned by `app`;
    - `stop_spark()` ends the JVM before dbt;
    - `fct_ai_signals` test key `(event_id, day)`.
    - ADR-0031 has a "Measured" section.
  - **Schedules ENABLED 2026-12-31 12:37 UTC** (`schedules_enabled = true` in the git-ignored
    `infra/platform/terraform.tfvars`): hourly at :07; daily 02:30 UTC on Spot. Job-failure and cost alert emails
    confirmed.
  - **Credits used so far: ~$3.70** (backfills + test runs). Bucket ~150 GB (204 GB on 2027-01-01: Iceberg snapshots/versions; check in costs.md).
- **Break it done 2027-01-01 04:03–06:15 UTC (unattended, see "Break it (Module 7)")**: all passed; one real finding
  (local-mode Spark never retries a task → one S3 connection reset kills a run; **fixed 2027-01-01**: `local[N,4]`).
  Learner: re-confirm the job-alert email (SNS topic recreated → PendingConfirmation).
- **Reflect done 2027-01-01.** Learner chose not to wait for cost data: **move on to Module 8**.
  - ⏰ **Carry-over (Module 7 done criterion still open): write `docs/costs.md` on/after 2027-01-05**, during
    Module 8: actual daily/monthly bill from Cost Explorer (hourly + daily tasks, S3 storage, requests), and why the
    bucket is 204 GB (old Iceberg snapshots? serving run folders?) vs ~150 GB expected.
  - **Prod local pipeline:** check `GH_archive/logs/pipeline-20261227-1233.log`; then prod gold (catalog V0→V1
    upgrade, back up first, ask the learner), Dagster `adopt`, measure the weekly DQ sweep / `all_entries` cost.
- **Pace (since 2026-12-24):** learner asked to move faster. Agent drafts proposals/ADRs from choices made in
  discussion; learner reviews. Challenge scenarios are folded into the ADRs.
- **Working agreement (since 2026-12-21):** the agent writes all implementation code; the learner owns the
  discussion, decisions, ADRs and interview explanations. Deliberate deviation from AGENTS.md §4, chosen by the learner.

## Break it (Module 8, 2027-01-01, run by the agent)

1. **Broken SQL** (missing comma in `dim_date`, PR #3): `gold` red (PARSE_SYNTAX_ERROR, 2 nodes skipped), merge
   state BLOCKED. Closed unmerged.
2. **Wrong answer that still builds** (`stg_events.day` shifted by one hour, PR #4): 58 of 59 dbt nodes passed,
   including every generic test and the silver↔gold reconciliation. **Only** `fixture_events_dedup_and_day_boundary`
   failed (4 rows). BLOCKED. Without the fixture assertions this PR would have been green. Closed unmerged.
3. **Kill switch, then deploy:** guard Lambda invoked with an SNS-shaped event at 17:26 UTC (no task running) →
   both schedules DISABLED. This PR's merge deploys through CI; expected: schedules stay DISABLED (`ignore_changes`),
   then `scripts/resume_schedules.py --enable` turns them back on. **Result (PR #5, `37751b0`):** the CI plan
   reported `aws_scheduler_schedule.* has changed` (drift seen) but the apply changed only the task definitions
   (rev 6); both schedules stayed DISABLED. Resumed with the script at 17:35 UTC. Off 17:26–17:35, so no hourly run
   (:07) was missed.

## Reflect (Module 8, 2027-01-01)

- **Surprised by:** the Maven Central refusal reported as "module not found". Lesson: error messages can be wrong
  about the cause; check raw evidence (timing, the same request elsewhere, one re-run) before changing code, and
  add retries for transient failures.
- **At 100× scale (learner: approvals, CI time; agent filled in the rest):** 1–2 required reviewers + CODEOWNERS;
  dbt slim CI (`state:modified+` with deferral to prod) and a merge queue; an AWS account per environment with the
  same image SHA promoted; data contracts + a sampled volume fixture; plan role on PRs, apply behind a GitHub
  Environment with required reviewers, IAM permissions boundary.
- **Interview answer:** right structure and honest ("checks don't mean it never breaks", rollback, then a test for
  what broke). Missing: specifics. Improved version uses one number (58/59 in Break it), one story, and the terms:
  protected branch, fixture lake, value assertions, OIDC, rollback, **regression test**.
- **Concepts learned in M8:** test pyramid for data; flaky tests; PR checks vs deploy on main; fixture as code;
  volume vs semantic checks; immutable artifacts (SHA tags); GitOps apply; OIDC vs long-lived keys, immutable OIDC
  subjects; defence in depth; ownership boundaries (ops owns schedule state); race conditions and state locks;
  reproducible builds; rulesets, merge methods, staging rot.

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

## Facts measured in Module 1 (2026-12-21)

- Download speed from GH Archive: **one stream ~30 MB/s, four streams ~75 MB/s** (near the 854 Mbit/s line).
  2 workers ≈ 50–55 MB/s → full 4.8 TB backfill ≈ 24–27 h, resumable across sessions.
- **Missing hours: `2020-06-10` 12:00–21:00 is a 10-hour gap** (all 404), not just hour 15.
- **Pilot (March 2024, 744 h) to `/media/Storage_HDD/Post_Doc/GH_archive/`:** all `done`, 64 GB, 159.5M events
  (median 213k/hour). Took 80 min = **~14 MB/s**: the HDD is mounted via `ntfs-3g` (FUSE) and writes only
  ~28.6 MB/s with fsync; each file is also read back for validation (~4 s per 131 MB). Full history at this rate ≈ 4 days.
  Options: validate while streaming (code), kernel `ntfs3` driver (system change), or accept.
- **`2024-03-12T23` has 104k events**, about half its neighbours and the same hour on other days (180–257k).
  The file is complete (Content-Length + CRC passed), so it is a **partial hour at the source**. Lesson:
  a *complete file* is not a *complete hour*. Ingestion keeps it as-is; Module 6 volume checks should flag such hours.
- Hard links work on the SSD and HDD (NTFS via FUSE, `fuseblk`), so local write-once via `os.link` is possible.
- Break it results:
  - kill -9 ×3 during a 2024 backfill → raw and manifest **byte-identical** to a clean run. Found **orphaned
    `.part` temp files (478 MB)** because `finally` does not run on kill -9 → fixed with a stale-temp sweep (mtime > 2 h).
  - A raw file truncated in place is invisible to backfill/status (they trust `done` and existence); only
    `scrub` catches it → `corrupt`. Added `gh-ingest quarantine` (move, never delete; mark `lost`; restore verified by SHA-256).
  - Two overlapping backfills (6 shared-range hours) → 9 correct files, **10 downloads not 12**: check-first
    skips hours the other run already landed; only hours in flight at the same moment are downloaded twice.

## Facts measured in Module 2 (2026-12-23)

- **First full backfill** (2026-12-21→22, ~16 h) landed 2015-01-01 → 2020-08-21 (+ March 2024 pilot), ~935 GB, then the circuit breaker
  stopped it. Cause: a real **55-hour source gap, 2020-08-21T09 → 2020-08-23T15** (HEAD-verified). Other gaps: 22 h (2019-09-12/13),
  10 h (2020-06-10), several 1–2 h. Fixed by ADR-0004 (canary probe); restart 2026-12-23 04:40, 54,787 hours due, canary passed on the real gap.
- **`2016-01-28T01` is a 20-byte valid, empty gzip** at the source (200, last modified 2018) → ADR-0005: treated as `missing`.
- One 2024 hour (304,768 events): **json.gz 132 MB, Parquet zstd 96 MB**; queries **1.6 s (JSON) vs 3–55 ms (Parquet)**.
  `payload` = **88%** of Parquet bytes; `type` 0.09 MB (≈15 distinct values, dictionary encoding).
- `repo` as JSON 4.65 MB vs typed `repo_name` 2.48 MB / `repo_id` 0.93 MB; distinct-repo query 47 → 14 → 6 ms. 87,702 distinct repos in one hour.
- **Small files** (same hour split into N files, local SSD): `count by type` 3 ms (1 file) → 839 ms (10,000 files of 20 KB); total size 96 → 197 MB.
  One 96 MB file was *slower* for heavy scans than 10–100 files (too few row groups → idle cores).
- DuckDB 2.0.1 in `.venv` (API change: relations have no `fetchone()`). DuckDB can **write** Iceberg only via a REST catalog on object storage;
  it reads local Iceberg. Machine: 62 GB RAM, 12 cores.

## Build results (Module 2, 2026-12-23)

- `gh-bronze` CLI (build / status / maintain / rebuild-ledger) in `src/gh_events/bronze/`; 17 new offline tests (90 total).
- PyIceberg 0.12: transactions, overwrite/delete by filter, **native conflict validation** (tested scenario 2), expire_snapshots ✅;
  no compaction, no orphan removal, **no streaming into partitioned tables** → size-batched appends (ADR-0007 notes).
  Needs `pyiceberg-core` for `day()` writes. `write.target-file-size-bytes` is measured in **Arrow** bytes → set to 5 GB for ~512 MB Parquet.
- Parser: DuckDB `json_transform` (one parse per line), 18 s → **7 s per 2024 hour**. Every raw line is accounted for (rows + quarantine = manifest line count).
- First real days: 2024-03-14 (6.2M rows) and 03-15 (4.9M): **~260 s/day, 4 files of 422–520 MB each, peak RAM 17 GB**.
  Flushing *after* crossing the batch limit produced tiny leftover files → flush *before* exceeding.
- **Done when:** one-day query read 4 files (its partition only); **0.02 s bronze vs 46.6 s raw json.gz**.
- Envelope subkeys profiled: `actor.display_login` appears from 2016 (NULL in 2015). Full build estimate: ~2,200 "2024-day equivalents" × 260 s ≈ 6–7 days.

## Build results (Module 4, 2026-12-26)

- dbt-core 1.12.8 + dbt-spark 1.11.1 (session mode), `pyproject` extra `gold`; dbt v2 (Fusion) skipped: Spark adapter preview, Spark 3.0 only.
- Feasibility: views need the Iceberg JDBC catalog at **schema V1** (adds `iceberg_type` column); tested on a copy.
- 25 models (7 staging views, 4 intermediate, 5 facts, 3 dims, 3 marts + fct_events view), 1 seed (`ai_tools`, 21 patterns),
  28 data tests, 3 unit tests: all pass. 4 days of 2024 ≈ 3.6 min, 90 days of 2015 ≈ 7.7 min (pipeline running alongside).
- **Idempotent:** same range run twice → identical row-hash fingerprints for all 9 tables (incl. issue/PR merges).
- Real-data findings: a repo renamed **within one second** (key → `(id, version)`, ties by event id); **2 ForkEvents with NULL repo**
  on 2026-01-14; kubernetes `_copy` flip visible in `dim_repo`; spam-like repo with ~8,900 issues/month and 0 replies (Q3 must filter).
- Dev-sample illustration (partial months): AI signals 0.28% of events in Apr 2025 → 2.5% in Oct 2025 (codex branches dominate);
  ~40% of 2015 issues got a reply in the data; bots answered ~8% of answered issues in March 2024.

## Facts measured in Module 3 (2026-12-24)

- **Payload width** (2024-03-14T15, 304,768 events): 15 types, 1 (Watch) to 482 (PR review comment) leaf fields,
  **1,033 distinct leaf paths**; a row fills ~69 on average → a wide table would be ~93% NULL.
- **Payload shapes over 8 sample hours (2015 → 2026-06):** nearly all breaking changes happened **between Apr and
  Oct 2025**: Push lost `commits/size/distinct_size`; PR `pull_request` 48 → 5 fields + new actions
  (`labeled`, `assigned`, `merged` from 2026); `author_association` gone from issues/comments **by Oct 2025**
  (M0 note said 2026: corrected). IssuesEvent gained `labeled/assigned` (⅓ of 2025-10 IssuesEvents). Create: only `full_ref` added.
- **Coverage loss, not drift:** 2025-10-15T15 has PR `closed` 433 (vs 8,461 in Apr 2025) and **no `merged` action** →
  merges appear missing in late 2025 (one hour; confirm on full days).
- **Source duplicates exist:** 4 bronze days (21.0M rows) have 14 extra rows, all exact copies within the same raw
  file, lines tens apart (event `36497197579` 3× on lines 31066/31083/31112 of 2024-03-13-5). ~1 in 1.5M. Verified in raw.
- **No lateness:** 0 of 21.0M rows outside their file's hour (offsets 0–3,599 s). Files are grouped by event time.
- Bronze lacked a raw line number (→ ADR-0010).

## Decisions (Module 7, ADR-0024…0028 accepted 2026-12-29)

- **Cloud: Azure**, serverless only, UK South. Job-ad count (ItJobsWatch UK DE, 6 mo to 28 Dec 2026): Azure 40.7%,
  AWS 28.3%, GCP 13.8%, Databricks 21.3%. Learner's point: mention counts overstate the gap ("Azure or similar"
  counts only for Azure); ordering holds, so Azure stays.
- **Catalog (superseded by ADR-0029, 2026-12-29): filesystem catalog on ADLS Gen2.** Spike: SQL Server fails
  (`ADD COLUMN` on V1 upgrade; hardcoded `LIMIT 1` in namespace-exists). Upstream #10068 open since 2024; JDBC catalog
  only "guaranteed" on SQLite/Postgres, so no new issue (learner asked: only file if it's a real bug). Postgres
  ≥ $4.90/mo rejected. Filesystem catalog: no views/rename/ns-properties → dbt staging + fct_events ephemeral in cloud.
- *Original choice:* **Iceberg JDBC on the Azure SQL free offer.** Key insight: only daily jobs touch the catalog (raw writes
  files + manifest), so ~31k of 100k free vCore-s/month. Freshness requirement unchanged. Spike SQL Server first;
  fallback = filesystem catalog. DuckDB reads exported serving files.
- **Compute:** two cron Container Apps jobs (`raw-hourly`, `lake-daily`), timeouts < interval = no overlap; Dagster
  local only (amends ADR-0018 for cloud). Gold range from silver's Iceberg commit history. Images on GHCR.
- **IAM:** a managed identity per job, container-scoped roles, shared-key + SQL password auth disabled; raw =
  soft delete + versioning 14 days (option B; C/WORM named as the move for multi-team or compliance).
- **Cost:** learner's rule is "never above $10", not "$0". Azure PAYG has no spending limit, so: fast per-resource caps
  (job timeouts, SQL free-amount metric → pause mode, cloud-window guard, Log Analytics daily cap) + $10 budget
  with a kill switch at $6 actual (cost data lags up to a day). Expected bill ~$2–4.
- **Terraform:** bootstrap / data (`prevent_destroy`) / platform stacks; azurerm backend with Entra auth.

## Decisions (Module 6, ADR-0022 accepted 2026-12-27)

- **Volume anomalies (warn only), option A**, from a backtest on 2015–2025 manifest line counts: baseline = same hour-of-week,
  median of previous 4 weeks (night = 0.61× peak hour, Sunday = 0.67× Wednesday, so fixed % vs previous hour is noise).
  Hourly <10% of usual → warn (~15/yr; finds 1-event hours in 2015, 478 vs 153,903 on 2025-10-14; 155 hours in 2025).
  Daily outside −50%/2× → warn (~4 days/yr). Long-term check vs last year's level for slow decline (trailing baseline
  stopped flagging the 2026 slide after 49 days). ±40% hourly would be ~300 alerts/yr; robust z |z|>4 ~520/yr.
- **Block vs warn rule:** block when our data is wrong (reconciliation, uniqueness, null keys above a small share);
  quarantine bad rows; warn when the source is unusual (volume, drift, freshness); missing hours report, never block.
- **Post-publish reconciliation mismatch:** mark the hour untrusted → rebuild the day from raw once → still mismatched
  = code bug → email, no retry loop.
- **dbt severities:** error on keys/not-null keys/relationships (skips downstream), warn on drifting values, ranges,
  freshness. No full WAP for gold (known compromise: a failed model is already live; rebuilt in minutes, few readers).
- **Freshness:** live mode only; warn newest hour > 2 h, email > 6 h.
- **Run metadata, option B:** keep per-layer records (manifest, bronze ledger, silver runs/audit) + one per-hour
  reconciliation table joining them; row counts attached to Dagster materialisations. Lineage = Dagster graph + dbt docs.

## Decisions (Module 5, discussed 2026-12-26/27; ADR-0018…0020 Proposed)

- Asset-based orchestration. **Dagster OSS**, native (`dagster dev`), not Docker for now; SQLite instance storage on SSD.
- Our state (manifest, Iceberg, silver run log) stays the truth; orchestrator = run history. Adopt existing partitions
  with runless materialisations — **no 5-day re-run** (learner's constraint).
- Hourly `raw_hour` (terminal = landed or missing), daily bronze/silver dependency-driven (all 24 hours terminal),
  gold = unpartitioned dbt assets using the lookback. State-driven raw sensor, no clock schedules (PC not 24/7).
- Pools: spark=1, ingest=4. Retries 3× exp backoff for transient only; timeouts; **email alerts** (SMTP via .env) + freshness checks.
- "No always-on server" clarified: about the local PC only (requirements.md, ADR-0001 clarification).

## Decisions (Module 4, in discussion 2026-12-26; ADRs not yet written)

- **Measured (2015, silver):** 436,020 of 14.0M repo_ids seen under >1 name; 764,904 names used by >1 repo_id
  (deleted + recreated); 73,074 of 4.3M actors under >1 login; 9,223 logins on >1 actor_id; 7,355 repos with
  interleaved names (e.g. `kubernetes_copy` for one hour). → join on ids only; SCD2 (if chosen) via gaps-and-islands.
- **dbt engine: B, dbt-spark (session mode)** writing Iceberg gold in the same catalog. Reason: fewer engines and
  moving parts beat start-up time; businesses run dbt on the engine that serves their lakehouse. Risks for the ADR:
  session mode is local-only (adapter changes in M7); SQLite catalog lock contention with the running pipeline.
  **Pending feasibility check** (dbt-spark 1.11 + Spark 4.1 + Iceberg 1.11, one table in our catalog).
- **Incremental: lookback window N = 2 days** for routine runs + explicit date-range backfills for known
  re-publishes (industry pattern). Full history loaded once by a full build. Daily facts: `insert_overwrite` by day;
  issue/PR accumulating snapshots: `merge` with idempotent milestones (least/greatest/ever-true; changed from
  "recompute from full history" in ADR drafting: avoids scanning all comments per run); dims + marts: daily full
  rebuild from compact intermediates. Risk: a forgotten backfill → silent staleness; mitigation: M6 check of silver input hashes vs gold.
- **Tests:** dbt data tests (grain unique/not_null, SCD2 no-overlap + one current, silver↔gold reconciliation = error;
  statistical = warn; window-limited on big facts, full weekly) + dbt unit tests on fixtures (rename case) in CI.
- **Marts draft:** dim_repo, dim_actor, dim_date, seed dim_ai_tool; fct_events (view), fct_ai_signals (event × signal),
  fct_issues + fct_pull_requests (accumulating), fct_repo_daily_activity (sparse periodic), mart_q1/q2/q3.
  Learner: fct_events = **view** over silver; bot = `[bot]` suffix **or** GitHub `user.type = 'Bot'`;
  fct_issues keeps **all** issues with flags, analysts filter (agent added: the published mart_q2 still needs one
  agreed definition). SCD choice: learner didn't know → agent recommended SCD2 + current name column (pending).
  Right-censoring: publish only months whose issues had ≥ 30 days to get a reply.

## Decisions (Module 3: ADR-0010…0014, accepted 2026-12-24)

- **0010:** bronze + quarantine get `_source_line` (1-based line in the decompressed file; per file, not per partition).
- **0011:** silver = `events` (all types) + `push_events`, `push_commits`, `pull_request_events`, `create_events`,
  `issues_events`, `issue_comment_events`. Per-type tables copy `event_id`, `created_at`, `repo_id`, `actor_id`;
  names only in `events`; deterministic lineage; all `day(created_at)`; `event_id` BIGINT; no author emails/comment bodies.
- **0012:** per-type payload versions detected by row shape (ordered rules, `unknown` bucket kept + counted,
  `_mapping_version`, provenance like `merged_at_source`); new version only when an extracted field changes; action
  vocabulary is part of the shape. Hybrid expectations: contract for extracted paths/types/actions, 30-day baseline for
  the rest. Tiered audit on the WAP branch: invariants block, drift publishes marked data + alerts, info recorded;
  audit table. Coverage loss surfaced by DQ + gold coverage table (NULL with reason, never 0).
- **0013:** dedup on `event_id`, survivor `ORDER BY _source_hour, _source_line`; duplicates and conflicting copies counted.
  Unit = bronze day; day replace per table via WAP, `events` published last; staleness via `_bronze_input_hash`
  (hash of the day's `(hour, sha)` set) on every row; pure rows + append-only run log. Accepted risk: no cross-table atomicity.
- **0014:** PySpark for silver (one engine, CV), oversized and said so; revisit for the cloud live path (DuckDB + REST catalog).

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

## Decisions (Module 1: ADR-0002, ADR-0003, 2026-12-21)

- **Raw layout:** `raw/gharchive/date=YYYY-MM-DD/hour=HH/<original file name>` (Hive-style, zero-padded, key from the hour only).
- **Write protocol:** temp file → Content-Length + full gzip decompression + line count > 0 → **write-once**
  (`os.link` locally, `ifGenerationMatch=0` in GCS) → record bytes, line count, SHA-256.
- **State:** one JSON manifest record per hour under `manifest/` (outside `raw/`, because records change).
  Statuses done / failed / not_yet_available / missing / corrupt / lost. **Files are the source of truth;** the manifest is derived.
- **Retries:** backoff with full jitter, 5 attempts per run → `failed`; 404 within H+1:05+6 h → `not_yet_available`,
  after → `missing` (re-checked weekly); circuit breaker at 24 consecutive old 404s.
- **Reconciliation:** existence check every run (`lost`), integrity scrub monthly / on demand.
- **Concurrency:** 2 workers by default, safe-not-optimised under overlap (no locks).
- **Planning:** one `ingest_hour(hour, now)`, two planners (backfill range, live up to latest expected hour).

## Decisions (Module 2, proposed + challenged 2026-12-23; ADRs not yet written)

- ADR-0004 (accepted): circuit breaker probes a canary hour before stopping; gaps logged as ranges.
- ADR-0005 (accepted): empty source file → `missing` (not landed, re-checked weekly).
- **Cloud provider stays open** (was never decided; only GCP prices used as examples). Table format chosen cloud-neutrally.
  Before Module 7: count AWS/Azure/GCP in ~20 junior DE job ads in the target market.
- **File format:** Parquet. **Table format:** Apache Iceberg (most engine/cloud-neutral).
- **Catalog:** PyIceberg + SQLite catalog locally; managed serverless catalog in the cloud (Module 7); never an always-on self-hosted service.
- **Partitioning:** `day(created_at)` hidden partitioning. Lateness window N in the settled-day rule (2 h placeholder, measure in Break it).
- **Files:** 512 MB target. Backfill writes whole days per commit; live writes hours (one function, different planners).
- **Compaction:** state-driven, settled days (all hours `done` or `missing`, incl. lateness window) + fallback after 7 days; no sort;
  replace exact files with conflict validation, abort on any other conflict.
- **Retention:** snapshots 7 days; orphans older than 3 days removed; explicit expiry after planned full rebuilds (disk: ~12 TB peak otherwise).
- **Bronze columns:** typed envelope (`id` string, `type`, `created_at`, `public`, actor/repo/org STRUCTs), `payload` JSON string,
  `_rescued` JSON for unknown keys (+ per-hour count to alert on), lineage `_source_hour`, `_source_sha256`, `_ingested_at`.
- **Re-runs:** replace by `_source_hour`, never whole partitions. **Raw→bronze:** per-hour reconciliation on SHA-256;
  `_source_sha256` column is the truth, a bronze ledger is a rebuildable cache; quarantined raw never wipes bronze.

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
- M1 — partial/torn writes; atomicity; why "file exists" ≠ done (Hadoop `_SUCCESS` markers)
- M1 — transactions (BEGIN/COMMIT/ROLLBACK) and their file-system equivalent: atomic rename on the same filesystem
- M1 — ELT vs ETL test: "can I rebuild everything downstream from what I kept?"; raw files vs raw tables; APIs can't replay history
- M1 — high-water mark/watermark and why it loses gaps; manifest/state table; derived state vs source of truth
- M1 — transient vs permanent errors; exponential backoff + jitter; thundering herd; Retry-After; grace period; circuit breaker
- M1 — object storage: keys and prefixes, no folders, no append, no rename; lexicographic sorting needs zero-padding
- M1 — Hive-style partitioning and partition pruning; provenance (keep the source file name)
- M1 — bounded worker pool; I/O-bound vs CPU-bound; politeness / rate limiting
- M1 — incremental load vs backfill; live = backfill of the recent gap; injecting `now` for testability
- M1 — lost update; optimistic concurrency (conditional writes); append-only log; Delta Lake log + checkpoint; YAGNI
- M1 — write-once storage; reconciliation; eventual consistency / self-healing; at-least-once execution
- M1 — existence check vs integrity scrub; bit rot; quarantine instead of delete
- M1 — `finally` only covers graceful exits (kill -9, power loss, OOM); stale-file sweep by mtime
- M1 — at hourly cadence, "slow" is "broken" (runs overlap, costs exceed cap)
- M2 — canary probe / health check to disambiguate an alarm; alert fatigue
- M2 — OLTP vs OLAP (workload); data lake vs warehouse (where data lives, schema-on-read vs -write); lakehouse; medallion (raw/bronze/silver/gold); Kafka is optional transport for streams
- M2 — row vs columnar; column pruning; dictionary/RLE encoding; row groups + min/max statistics (predicate pushdown); cardinality
- M2 — partitioning + partition pruning vs file sizing (two knobs; partition caps max file size); small-files problem; parallelism needs enough row groups
- M2 — compaction, write amplification, clustering/sort order, snapshot expiration, orphan files
- M2 — file format vs table format; snapshots, atomic pointer swap (compare-and-swap), time travel, schema & partition evolution, hidden partitioning
- M2 — catalogs (SQL, REST, managed); Hive Metastore history; "catalog wars"
- M2 — rescued-data column; additive vs breaking drift policy; lost update on naive retry ("re-read and re-decide"); conflict validation
- M2 — event-time vs ingestion-time partitioning per layer; lateness window; layer-to-layer reconciliation instead of watermarks
- M3 — silver conforms facts, gold interprets ("would two analysts disagree?"); star schema belongs in gold; medallion names aren't a standard
- M3 — wide vs per-type vs JSON-kept tables; NULLs are cheap in Parquet, the cost is meaning and churn; child tables for arrays (different grain)
- M3 — versioned mappings detected by shape, not date; `unknown` bucket; provenance of derived values
- M3 — schema drift (correctness) vs coverage loss (completeness); absence only shows up in aggregates; NULL-with-reason, not 0
- M3 — dedup on the business key, not full-row hash; deterministic tie-break; at-least-once + downstream dedup
- M3 — unit of work = partition whose contents contain all copies; partition overwrite vs hour replace vs MERGE (ghost rows); dbt `insert_overwrite`/`microbatch`/`merge`
- M3 — pure deterministic rows + run log; checksum-verifiable re-runs
- M3 — contract vs baseline (normalisation of deviance); WAP audit step; invariants block, drift alerts; alert fatigue
- M3 — engine choice: format/catalog support and number of engines to operate beat raw speed
- M4 — grain first; mixed grain gives plausible wrong numbers; facts vs dimensions
- M4 — transaction / periodic snapshot (dense vs sparse) / accumulating snapshot (rows update)
- M4 — names vs ids (splits and merges); SCD1 vs SCD2 (+ current-name column); gaps and islands; why not dbt snapshot
- M4 — dbt: models, ref() DAG, materialisations, adapters, staging/intermediate/marts; dbt v1 vs v2 (Fusion)
- M4 — incremental strategies (append, insert_overwrite, merge, microbatch); lookback window + explicit backfills; watermark trap
- M4 — data tests vs unit tests; severity; tests can't see missing rows; right-censoring

## Open questions

- **Bot detection before the `[bot]` convention:** Q2's "human only" variant will count early-era bots as humans, so the trend partly measures detection, not behaviour. Needs a heuristic or a documented caveat (data modelling module).
- ~~Late-arriving events~~ **Partly answered (M3):** 0 of 21M events fall outside their file's hour, so a late event never
  appears in a later file. Either it doesn't happen or it's lost at the source (coverage, invisible to us).
- Late-2025 PR merge gap **confirmed on 2025-10-15 (full day)**; still find the exact Apr–Oct 2025 shape-change date and when
  `merged` actions start (for the gold coverage table).
- ~~Silver has no table maintenance yet~~ **Done (2026-12-25):** `gh-silver maintain` (expiry, orphans, log-table
  compaction). The dry run on the real lake found 12 files per run-log append (one per core): fixed with `coalesce(1)`.
- ~~Snowflake/Databricks in the job-ad count~~ Databricks 21.3% of UK DE ads; Snowflake not in the top 30 (M7).

- Exact end of trusted data per event type, and is the mid-2025 ~40% drop real or a weekend/sampling artefact? (Measure full days, Module 1 or Module 6.)
- Cause of the 2026 degradation (GitHub feed vs GH Archive collector), still unconfirmed.
- Which healthy month goes to the cloud (Jan vs Feb 2026)?
- Are there more multi-hour gaps like 2020-06-10 12–21? The first full backfill's `gh-ingest status` will list them.
- ~~Orchestrator run state vs our manifest~~ **Answered (M5):** complement; our state is the truth (ADR-0018).
- How to resolve name lookups that are ambiguous over time (reused repo names), for the data modelling module.
- How to define Q1 consistently across eras when the visible AI signals change (trailers until Oct 2025, branches until pushes vanish).
- ~~Serverless hourly runs within free tiers?~~ **Answered (M7):** yes, ~130k of 180k free vCPU-s (UK South prices 2026-12-28, ADR-0025/0027).
- Which orchestrator (Module 5). **Clarified 2026-12-27:** "no always-on server" is about the local PC only; an always-on cloud service is fine within $10/month (requirements.md, ADR-0001 clarification).
- ~~Which cloud~~ **Answered (M7):** Azure (remote-UK job ads), ADR-0024.
- Verify at build: PyIceberg version — overwrite-by-filter, transactions, compaction/rewrite, expire_snapshots, orphan removal; memory per day write.
- Measure lateness: how often/how far `created_at` falls outside its file's hour (sets N).
- Bronze HDD space: raw ~4.8 TB + bronze (~3.5 TB est.) on ~10 TB free; HDD write speed via ntfs-3g (~15 MB/s) will make a full bronze build slow.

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

## Mistakes and lessons (Module 1)

- Proposed keeping `.gz` files only as temp files and loading straight into a database → conflicts with the
  immutable raw zone (ELT): reprocessing would mean re-downloading 4.8 TB from a degrading source.
- Proposed a single "last successful hour" → a watermark hides gaps (missing hours, out-of-order completion).
- Thought a rename onto an existing file would fail → on Linux it silently overwrites; hence write-once (`os.link`).
- Thought checksum and line count could be checked against the source → GH Archive publishes neither; only
  Content-Length is a real check. Checksum and line count are evidence for later.
- Called 503 a "connection reset" → 503 is an HTTP answer from the server; a reset has no HTTP status at all.
- Proposed versioning by renaming/deleting raw files → still mutation; write-once + loud flag is simpler.
- Predicted `_tmp/` would be empty after kill -9 → `finally` does not run; orphaned temp files leak disk.
- Predicted 12 downloads for overlapping runs → check-first limits waste to hours in flight at the same moment (10).
- Reflection: "it would just be slow at 100×" → at hourly cadence slow means overlapping runs and blown budgets.
- Interview wording: "GH Archive", not "GitHub"; the raw zone is files in a bucket, not a database or cluster.

## Build results, second round: PySpark (Module 2, 2026-12-23, ADR-0009)

- Learner reopened the engine choice mid-Build ("we never said no to Spark"; "standard problems must have standard tools").
  Feasibility check, then ADR-0009: PySpark 4.1 + Iceberg 1.11, JDBC catalog on the same SQLite file, Structured Streaming
  `availableNow` + checkpoint finds new raw files, rescue column kept. PyIceberg build committed first (history shows the journey).
- `gh-bronze` = build / rebuild / status / maintain; 14 offline Spark tests (87 total). Ledger, planner, batching, Arrow ×10
  workaround and hand-written compaction/orphan code are gone; maintenance = Iceberg procedures + our settled-day rule.
- **Replacing hours:** `overwrite(filter)` refused (whole-file only; day files mix source hours) → one `MERGE` = skewed join on
  24 keys (OOM, then 460 s) → **Write-Audit-Publish on a branch** (delete + append on branch, `fast_forward` main: atomic).
- **Speed:** ~180–280 s per day, i.e. *not* faster than PyIceberg; both are bound by the FUSE HDD (~130 s to write 2 GB) and gzip
  being unsplittable (24 tasks / 12 cores). The 133 s feasibility number came from a simpler job. Corrected in ADR-0009.
- Files ~350–540 MB with `advisory-partition-size` = 3 × 512 MB. Row counts match the PyIceberg build exactly.
- Gotchas met: Python worker version (`PYSPARK_PYTHON`), process time zone, stale catalog cache with `foreachBatch`,
  `maxFileAge` default (7 days relative to newest file), scripts named `profile.py`/`bisect.py` shadowing the stdlib.

## Break it (Module 2, 2026-12-23/24)

1. **Kill a write midway.** Plain Parquet overwrite: old 5.9M rows deleted at the start, new files in `_temporary`;
   after the kill Spark found no data, DuckDB `*/*.parquet` 0 files, recursive `**` read 3.28M rows (partial), and mid-write a
   reader crashed on a half-written file. Iceberg rebuild killed at 178 s: `main` still 5,908,803 rows; leftover branch
   held a committed DELETE (proof that WAP hid a half state); 4 orphan files. Re-run fixed both. Learner predicted right.
2. **Fat-finger `DELETE WHERE created_at >= '2024-03-13'`.** Metadata-only: files stayed, `main` 0 rows; time travel showed
   all 4 days; `rollback_to_snapshot` restored them. With snapshots expired first: 60 files deleted, rollback impossible →
   **rebuilt from raw** (956 s, counts match). Time travel is not a backup; immutable raw is. Downstream stays wrong after a
   rollback → lineage. Learner predicted right.
3. **Hourly vs daily partitions, March 2024 (159.5M rows, ~54 GB).** Daily 156 files (median 506 MB), hourly 745 (median
   68 MB; one per hour thanks to hash distribution, not the "thousands" the tutor predicted). Same answers. DuckDB on local
   SSD: one-hour query 0.01 s both (daily opened 4 files vs 1, min/max stats skip the rest); one day ~equal; month
   0.16 vs 0.22 s warm, 0.28 vs 0.50 s first run. The hourly copy took 41 min. Lesson: at this scale on local disk the
   grain barely matters for reads; costs are file count, write time and per-file overhead, which grow with scale and with
   object stores (~10–50 ms per file open). Daily (ADR-0007) holds.
4. **Compaction commits during a WAP write.** `fast_forward` fails: `Cannot fast-forward: main is not an ancestor of
   bronze_write`. Compaction kept, readers saw the old complete day, quarantine untouched, plain re-run succeeded.
   Fails even when the two jobs touch different days (fast-forward has no rebase, unlike a normal Iceberg commit's
   retry with conflict validation). Now raised as `BatchFailed` with an actionable message; regression test added (88 tests).

**Bugs Break it found and fixed (not yet committed):**
- **Rebuild of 4 days filled the OS disk** (Spark scratch in `/tmp`, all 96 hours in one batch, leftovers of killed runs).
  → rebuild runs one batch per day; Spark scratch defaults to `./data/spark-tmp` on the SSD (`--spark-tmp`).
- **Out of memory on day 10 of the month build.** Not a leak and not the data (day 10 alone: 183 s). Heap after a full GC
  sat at ~8.5 GiB of 16 GiB: the previous day's cached parse, released only asynchronously by `unpersist()`. → cache on
  local disk (`DISK_ONLY`) and `unpersist(blocking=True)`: heap after a day 0.12 GiB, same speed. Would have hit the full build.

## Mistakes and lessons (Module 2)

- Mental model mixed up terms: lake ≠ OLTP, lake ≠ row-oriented; Kafka isn't a mandatory stage. Lake/warehouse = where data lives; OLTP/OLAP = workload.
- Said `type` compresses because it's "a category, not a string" → it *is* a string; the difference is **cardinality** (+ JSON parsing for `repo`).
- Thought file size could be set independently of partitioning → a file can't span partitions, so the partition caps the file size.
- Said month partitions make "too big" files → the writer splits them; the real costs are pruning (a day query reads a month) and rewrite size.
- Thought Parquet vs Iceberg were alternatives → file format vs table format, different layers.
- Didn't see that a fixed typed schema silently drops new fields → rescue column + alert (red line: silent data loss).
- Didn't see the lost update in a naive compaction retry → replace exact files, re-read and re-decide on conflict.
- Tutor mistake: treated GCP as decided; it never was (only price examples in ADR-0001). Learner caught it.
- Tutor mistake: Spark was never laid out as an option in Explore, and the tooling landscape for compaction etc. wasn't shown. Learner caught it.
- Tutor mistake: claimed "Spark is 2× faster" from a feasibility job that was simpler than the real one. Re-measured; corrected in ADR-0009.
- Tutor mistake: let Spark spill to `/tmp` on the nearly full OS disk, and reported "exit code 0" that was grep's, not the job's.
  Learner caught the disk choice. Heavy temp data now goes on the SSD; real exit codes are captured.
- Tutor mistake: predicted "a few thousand" hourly files; hash distribution gave one per hour (745). The measurement corrected it.

## Build results (Module 3, 2026-12-24)

- **ADR-0010:** `_source_line` from `monotonically_increasing_id` minus each file's first position (no shuffle of raw text);
  contiguity checked per batch (`BatchFailed` otherwise). 4 test days rebuilt: 21,006,896 rows, all `(hour, line)` unique;
  event `36497197579` on lines 31066/31083/31112, as `zcat | grep -n`.
- **Silver** `src/gh_events/silver/`: `contract.toml` (16 known types; `DiscussionEvent` new in Oct 2025), `transform`, `audit`,
  `build`, `gh-silver build|status`. 103 tests (11 silver). Shared Spark fixture moved to `tests/conftest.py`.
- **Speed:** first version ~340 s/day (03-16, 3.9M rows). Profiled: window dedup over all rows 89 s, second full read for dup
  stats 44 s, payload-path profile 50 s. Fix: find losing copies from 3 narrow columns (pruned read) + broadcast anti-join;
  1-in-10 deterministic sample for the path baseline → **~217 s/day, output byte-identical** (row-hash fingerprints, 7 tables).
  Full history ≈ bronze's ~6 days.
- **Era check (9 days, 6 eras):** versions match the profile (Issues/Comments v2 in 2015, v1 2018–Apr 2025, v2 from Oct 2025;
  PR/Push v2 from Oct 2025); 0 drift alerts except **5 IssueCommentEvents with an empty payload `{}`** (2024-03-14) → `unknown`, kept.
  **Merge gap confirmed on a full day:** 2025-10-15 has 11,253 PR `closed`, 0 merges, 0 `merged` actions.
- **Duplicates by era:** 0 (2015, 2018), 183 (2020-03-11, ~1 in 12.6k), 1–8/day (2024), 14 (2025-04), 132 (2025-10). All exact copies
  in the same file, median 40–300 lines apart; 0 cross-file, 0 conflicting.
- Implementation note in ADR-0013: publish = `overwrite(day filter)` per table (a day is a whole partition), audit on the
  DataFrames before writing; no WAP branch needed for silver.

## Build results (Module 5, 2026-12-27)

- `src/gh_events/orchestration/` (assets, gold, sensors, reconcile, alerts, resources), `orchestration/orchestrate.sh`,
  `orchestration/dagster.yaml`. 18 new tests (automation conditions, raw error classes, sensor planning, reconcile,
  alerts, timeouts); full suite 126 passed.
- Dev run: adopt (48 hours) → sensor downloaded day 3 live (2 at a time) → bronze 1–3 → silver 1 (only needed bronze
  1–2), then 2, 3 → all 26 dbt nodes. CLI backfill of 2 days ran through the queue.
- Found and fixed while building: Dagster-type-hint vs `from __future__ import annotations`; dbt sources need one
  asset per silver table; seeds/dim_date never selected (no silver input) → "never built" trigger; dbt unit tests
  fail on a fresh lakehouse → CI only; **Spark progress bar in dbt's stdout made dagster-dbt drop 7 of 12
  materialisations silently**; SQLite instance can't wipe partitions → observations; manifest scan 100 s → reconcile
  is a scheduled job, not a sensor; ingest pool 2 (ADR-0003), not 4.

## Build results (Module 6, 2026-12-27)

- `src/gh_events/dq/` (volume rules, per-hour reconciliation, `gh-dq volume | reconcile | report`),
  `orchestration/dq.py` (asset `dq/reconciliation_hourly`, nightly + weekly schedules, `dq_repairs` sensor), volume
  checks on `raw_hour` / `bronze_day`, bronze quarantine-share block, rescued-field warning, silver `force` config,
  `alerts.warn` (log only), dbt `event_type` accepted_values → warn, `orchestrate.sh <env> dq [full]`.
- 33 new tests; full suite 159 passed. Dev lake: 240 hours ok, 0 cross-day duplicates, gold current, ~30 s.
- Found while building: ADR-0022's first draft contradicted ADR-0020 on freshness (2 h/6 h on daily gold) and put
  null-key quarantine in silver (bronze already does it) → corrected in the ADR. Earlier ADRs had deferred five
  checks to "Module 6": three built here (gold hash staleness, rescued fields, cross-day ids), two placed elsewhere.
  Day equation was skipped when unlanded hours existed (pending hours hold no rows) → fixed. Dagster: `from
  __future__ import annotations` breaks config inference again (M5 lesson); `EventLogEntry` has no `storage_id`.
- Backtests: long-term rule at 50% → ~2 days/yr (2021: 15, 2025: 6), enters 2026-04-30; real bronze quarantine
  rate 0 lines in 1,364 days, so the 0.1% / ≥10-line block can't fire on healthy data.

## Break it (Module 7, 2027-01-01; run unattended by the agent, reported as 3 Q&A)

Run 04:03–06:15 UTC on the live AWS platform while the learner slept (authorised 2026-12-31). Before: the first
scheduled daily (02:30, Spot) passed in 33 min (gold range 46/46, reconciliation 50 ok / 22 pending, 4 tables
exported, retention no-op); all 14 overnight hourly ingests `done: 1`.
| Exercise | Predicted | Happened |
|---|---|---|
| 2015 backfill in the cloud (stand-in for the "bytes cap") | exit 2, nothing written | exit 2 in 50 s: "outside the cloud window … History stays local (ADR-0001)"; no `date=2015-01-01` prefix |
| `terraform destroy` + `apply` of `infra/platform` | 33 resources out and back; data/catalog untouched; schedules ENABLED; job-alert email Pending; old logs gone | exactly that: destroy 17 s, apply 30 s; only the security-group id changed; S3 15,271 objects / 204 GB and all Glue tables identical; `plan` clean |
| Daily run on the recreated platform | exit 0 | exit 0 in 33 min (Spot); gold 46/46; export OK |
| Backfill a day = local (2026-01-15) | same counts | local raw: 24 hours with identical SHA-256 to the cloud's, 3,419,124 events, **3,419,122 distinct ids**; cloud silver **3,419,122** rows, 0 quarantined. (Local silver only reaches 2022-05: prod backfill still running, so raw was the comparison) |
| `gh-pipeline` rerun | no-op | 0 bronze batches, 0 silver days, exit 0 (idempotent) |
| Hung task (`sleep 3000`) | sweeper stops it within ~35 min, alert fires | stopped at 30 min (sweep at 04:36: `stopped: [id]`), reason "gh-events sweeper: ran past its timeout", exit 137; 2 messages on the job-alert topic (undelivered: email pending) |
| Two `gh-cloud-daily` at once | one commit wins per table, loser retries or fails cleanly; no dups | **Round 1:** one failed: *not* a conflict, an S3 `Connection reset` reading an old bronze file (see finding). **Round 2:** both exit 0; one ingested bronze hour 04, the other saw nothing to do; gold builds overlapped 10 min, both 46/46, no commit errors logged (Iceberg retried silently); afterwards silver 2026-01-15 unchanged, 2027-01-01 bronze = silver = 54,401 distinct, `fct_ai_signals` and `fct_issues` keys unique, all 4 serving `LATEST` on the same complete run |
| Kill switch with 2 real tasks (fake SNS budget message) | schedules DISABLED, tasks stopped within a minute | Lambda 2 s: both schedules DISABLED, both tasks stopping at once, STOPPED 53 s later (`sleep` as PID 1 ignores SIGTERM → ECS stop timeout); `terraform apply` re-enabled, `plan` clean |
- **Finding 1 (real weakness): local-mode Spark never retries a task.** `local[4]` means `spark.task.maxFailures=1`,
  so one transient S3 error mid-read fails the whole daily run. Nothing is corrupted (the run dies before committing;
  the next run redoes it), but a run is lost. **Fixed (learner's OK):** `build_session` turns any `local[N]` into
  `local[N,4]` (the `[threads,maxFailures]` form; 4 = a cluster's default), dbt profiles `local[4,4]` / `local[6,4]`.
  Test: every task fails its first attempt → job still succeeds (plain `local[2]` aborts). Not re-run in the cloud:
  the mechanism is Spark's own, proven locally; the next real S3 blip will show it in the logs (`Lost task … retry`).
- **Finding 2: Fargate quota = 6 vCPU for Spot and 6 for on-demand** (new account). A lake task is 4 vCPU, so only
  one Spot lake task runs at a time: a second is refused ("limit on the number of vCPUs"). Accidental guardrail
  against overlap and runaway cost; second writer ran on on-demand.
- Minor: the kill-switch reply shows `"trigger": [null]` for a hand-made SNS message (no subject): cosmetic.
- Cost of the exercise ≈ **$0.45** (≈ 3.4 lake-task hours, half on Spot, plus tiny raw tasks and S3 requests).

## Break it (Module 6, 2026-12-27; run by the agent, reported as 3 Q&A)

Break lake `data/break-m6` (manifest 2015-01-01…02-04, raw 02-02…04, ~620 MB); faults in hours of 2015-02-03.
| Fault | Caught where | Severity |
|---|---|---|
| Source repeats 200 events (T05) | silver dedup: 200 dropped, in audit; reconciliation day equation explains them | info (ok) |
| 5 null `created_at` (T07) | bronze quarantine, rest published; R1 raw = bronze + q | quarantine |
| 50 null `created_at` (T08) | bronze batch blocked (50/20,581 > 0.1%); reconciliation shows T08 `stale` | block |
| Raw file truncated on disk (T10) | bronze blocked; `gh-ingest scrub`: "truncated gzip" | block |
| Hour missing at source (T12) | `missing_at_source`, day built, hourly volume skipped | report |
| **10× hour spike, new ids (T15)** | **not caught**: hourly rule has no upper side; day only 1.5× (< 2×) | — |
| Fat-fingered delete of half of silver 2015-01-05T10 (dev lake, Dagster) | **nightly missed it** (no Dagster event); full sweep → 1 hour mismatch → sensor → 1 forced rebuild → next nightly 24 ok | mismatch → repair |
- Bugs found and fixed: `tableExists` crashes on the V0 prod catalog for a missing table (view lookup) → `table_exists`;
  day recount after a full sweep failed (overwrite-by-filter can't split a file) → MERGE on `hour`; a day gap flagged
  all 24 hours → only hours with dropped > 0; truncated raw gave Spark's generic error → clear BatchFailed + fix command.
  4 regression tests. (Also: my injection script's `str.splitlines()` split on U+2028 inside JSON: the pipeline's
  `\n`-only counting is the right one.)
- **Decided → ADR-0023:** hourly upper limit 10× (T15 now warns: 1045% of usual); nightly days also from Iceberg's
  commit history (`all_entries` × `snapshots`): rerun on the dev lake found the manual delete the same night.

## Break it (Module 5, 2026-12-27; run by the agent, reported as 3 Q&A)

Dev lake extended to 2015-01-01…07; a corrupt file planted at 2015-01-04T07 before the sensor reached it.
- **Hour 07 fails permanently:** one run, no retries, alert in `logs/alerts.log` within seconds (error + fix command).
  Never re-requested (corrupt = needs a human). Bronze 04 not built; silver 04 and 05 blocked (both read bronze 04);
  silver 06/07 built. No partial day. Fix = `gh-ingest quarantine` → sensor re-downloaded at the next tick (4 min) →
  bronze 04 → silver 03 (re-check, unchanged), 04, 05 → gold. No manual step in Dagster.
- **Backfill a week (CLI, through the queue):** 15 Spark runs, zero overlap; automation re-checks (priority 0) went
  before remaining backfill days (priority −1); every silver re-check `unchanged`; silver byte-identical.
- **Finding: gold had silently skipped 01-04 and 01-05.** Those days were built after 01-06/07 (they were blocked),
  and gold's 2-day lookback is anchored on gold's newest day, so they fell outside it. The dbt silver↔gold
  reconciliation test checks only the window, so it passed. The explicit gold range run fixed it (727,227 rows vs
  502,308 = exactly days 04+05 missing). ADR-0017's "forgotten backfill" risk, but triggered by a normal recovery.
  **Fixed (learner chose option A → ADR-0021):** the gold step reads the silver days that changed since gold last ran
  from Dagster's event log and passes their span to dbt; the reconciliation test checks that range. Re-run of the same
  failure (corrupt 2015-01-08T05, silver 01-10 built first): gold ran on 01-10, then by itself on 01-08…01-09; all 10
  days reconcile silver = gold. 4 new unit tests (22 orchestration tests pass).
- **Raw throughput:** one Dagster run per hour ≈ 5 hours/min (process start per run): fine live and for catch-up,
  not for history (CLI).

 2026-12-26; run by the agent, reported as 3 Q&A)

Fixture: 3 days (2024-03-14..16) of silver, repos with `repo_id % 200 = 0` plus 131839854, copied to `breakit_silver`
(95,606 events, 9,540 repos), gold written to `breakit_gold` via `GH_DBT_SCHEMA` / `GH_DBT_SILVER_SCHEMA`. 57/57 pass.
1. **Rename:** braver/Sass → SublimeText/Sass (2024-03-16 13:12:56) → 2 versions. Point-in-time join: 5 events → v1,
   63 → v2; whole fixture 95,606 events match exactly one version, 0 name mismatches. Joining on the current name
   instead silently drops the 5 pre-rename events.
2. **Late events:** injected a reply on 03-16 (inside the 2-day window) and one on 03-14 (outside). Plain incremental run:
   the first merged into an issue opened 03-14; the second was silently missed **with 57/57 passing**. The
   `full_tests` reconciliation failed on 03-14 only; a one-day backfill fixed it and left the other issue's later reply
   intact (least/greatest merge).
3. **Broken relationship:** deleting only v1 of the renamed repo passed `relationships` (repo_id still exists) and was
   caught by `scd2_valid` (version gap). Deleting all versions of a repo failed both.
- Found along the way: the dev catalog copy went stale (prod prunes old metadata) → `dev-refresh` now re-points
  bronze/silver and keeps dev gold. A new schema's first `build` fails the incremental unit test → `run --empty` first.

## Break it (Module 3, 2026-12-24; run by the agent at the learner's request, no predictions)

- Teacher-notes exercises (duplicate, 3× re-run identical, unknown field/type, malformed line) are automated tests;
  real-data re-runs of 03-16 and 03-15 were byte-identical.
1. **Contract missing PR v2, real 2025-10-15:** published, 1 alert (error, 100% of PR rows `unknown`), all 231,091 PR rows kept
   in `events` and `pull_request_events` with NULL payload columns. No crash, no loss: fix the contract, re-run the day.
2. **kill -9 mid-run, real 2024-03-15:** killed during transform → nothing published. Killed right after `push_events`
   committed → a "half-published" day that is still **identical** (same input ⇒ same rows), 0 stale days. The stale-and-heal
   path for a *changed* input is covered by a test. A killed run writes no run-log row (`finally` doesn't run on kill -9, as M1).
   Tutor slip: first two kill attempts used `setsid`, which forked; two untracked runs kept going until found and killed.
- Not tested: two concurrent silver runs on the same day (both stray runs died before publishing).

## Mistakes and lessons (Module 4)

- Didn't know what Q2 was any more → restate context. Answered "one issue" correctly for its grain.
- Said "the analyst can filter it as he wants" → right for `fct_issues` (keep every issue + flags), wrong for the
  published mart: one agreed definition per metric, or two analysts publish different numbers.
- Asked whether businesses pick simplicity or cost → simplicity (people cost more than compute) at small/medium scale;
  production runs dbt on the engine that already serves the lakehouse.
- Tutor: changed the snapshot design from "recompute touched issues from full history" to idempotent least/greatest merges
  while drafting the ADR (flagged in review). Started an unbounded `--full-refresh` on dev (all 2015–16) and stopped it:
  dev builds always take a date range.
- Tutor: first draft used `(id, valid_from)` as the SCD2 key; a same-second rename in real data broke it.

## Mistakes and lessons (Module 3)

- Answered "NULL" for 2026 `merged_at` → it's derivable from the `merged` event's `created_at`; NULL only when truly unknown.
- Picked "leave era logic to gold" → mixed up conforming facts (silver) with interpreting for a question (gold).
- Proposed dedup order "by raw line number" → right idea, but bronze had no such column (→ ADR-0010). Check the data exists.
- Tutor: overstated "dbt does MERGE" → dbt's default is view/table; merge is only the default *incremental* strategy on most warehouses.
- Tutor: M0 "no duplicate ids" held for 5 quiet hours only; 4 full days showed real source duplicates.

## Mistakes and lessons (Module 7)

- **Agent: assumed the filesystem catalog would travel.** It is only safe on storage with atomic rename (ADLS, HDFS,
  local disk). S3 has none, so the switch to AWS forced a catalog change (Glue). Lesson: when a design rests on a
  storage guarantee, name the guarantee in the ADR so a provider change flags it.
- **Agent: cost estimate ignored growth.** ADR-0027 priced a static 50 GB + 80 GB; with live data the lake grows
  ~36 GB/month. ADR-0033 adds a 60-day cloud retention for bronze/silver.

- **Picked a catalog backend without checking the support matrix** (agent). ADR-0024 chose SQL Server for Iceberg's
  JDBC catalog; the spike showed it's unsupported (known issue #10068). The spike-first rule caught it at $0 and
  20 minutes, but reading the issue tracker first would have caught it in two. Lesson: check supported backends
  before choosing; spike anything less tested.
- **First catalog cost estimate assumed every hourly run touches the catalog** (agent). Only daily jobs do. Lesson:
  map who actually calls a resource before costing it.
- **Agent: ADR-0035 promised Q2/Q3 from January + February without doing the censoring arithmetic.** January needs
  data up to March 2, but `trusted_end` is February 28, so the first fix published nothing (one wasted month-backfill
  run, ~$1). Corrected in place: December 2025 added. Lesson: before a decision that promises an output, compute the
  boundary (the month + 30 days must fit inside both the cloud window and the trusted range).
- **"Works locally" hid four cloud-only failures:**
  - a hardcoded `shuffle_partitions=16` (OOM at 8 GB);
  - a root-owned dbt folder in the image (dbt exits 1 silently);
  - `spark.stop()` not freeing the JVM (two 6 GB drivers in 8 GB);
  - all found on the first real runs, each fixed in one commit.
  - Lesson: a container's user, memory limit and process tree are part of the design; the first cloud run is a
    test, not a formality.
- **GitHub event ids are not unique over time.** Two id series run side by side, and an id returns about two months
  later on a different event (423 pairs, Dec 2025 / Feb 2026). It was found by the `unique_combination` test on the
  first gold build that held both months. Silver dedups per day and the only join also matches on `day`, so no data
  was wrong. Lesson: a natural key is an assumption to test, and its scope (here: per day) belongs in the grain.

## Mistakes and lessons (Module 5)

- Assumed managed Dagster was ~$10/month → hosted orchestrators charge per run/asset (Dagster+ ≈ $70/mo for us,
  MWAA ≈ $350); "free" open source still costs a server or your time.
- Didn't know Docker vs Docker Compose, or why a webhook → explained; chose email (no webhook needed).
- Tutor: gold's lookback was anchored on its newest day; out-of-order recovery left days 04/05 out, and the
  reconciliation test used the same window, so it passed → ADR-0021. A test that shares the logic's window shares its
  blind spot.
- Tutor: Spark's progress bar in dbt stdout silently dropped 7 of 12 materialisations; adopted hours with no bronze
  day never triggered; seeds never selected. All caught on the dev e2e run, not by unit tests.

## Reflection (Module 7)

- **Surprised:** how much broke only in the cloud although code and config were kept identical. Lesson: parity of
  *code* ≠ parity of *runtime*: file ownership (uid 10001), a hard 8 GB memory cap, a network filesystem that drops
  connections, the credential chain, account quotas. A prod-like local run (`docker run --memory 8g --user 10001`,
  same image) would have caught 3 of the 5 before AWS.
- **100× (≈20 TB, ~all history in the cloud):** learner said "don't know" → explained: compute breaks first
  (single-node local Spark on Fargate tops out at 16 vCPU / 120 GB) → distributed Spark (EMR Serverless / Glue jobs /
  Databricks) on the *same* Iceberg tables and Glue catalog, because storage and compute are decoupled; an
  orchestrator with per-day partitions and parallel backfills; table maintenance as its own job; S3 lifecycle tiers
  for raw; one writer per table (commit conflicts become real); Athena/Redshift for serving. Ingestion unchanged.
- **Interview (explained by the agent):** "why scheduled Fargate tasks": batch workload (20 s hourly, ~30 min
  daily, $10/month) → options (always-on cluster idle ~97%, EMR Serverless/Databricks built for scale we don't have,
  Fargate per-second) → same container as local, 33 Terraform resources, destroy+apply 47 s with data untouched →
  trade-off: single node, local mode didn't retry tasks (found in Break it, fixed) → guardrails (budget → kill switch,
  sweeper) → revisit when a day no longer fits one node; only compute moves.

## Reflection (Module 6)

1. **Surprise:** learner: nothing in particular. (Agent's note: the module's own claims were the weak spot: two ADR
   challenge scenarios were false until tested, same lesson as M5.)
2. **100x:** learner didn't know; given: hours don't grow, rows per hour do. Count from Iceberg metadata (per-file
   record counts, min/max) + write-time ledgers instead of a weekly full scan; windowed or HyperLogLog duplicate checks;
   learned anomaly detection per metric (Elementary/Soda/Monte Carlo) with ownership routing; Slack/PagerDuty on-call;
   WAP on gold and hour-level repairs; OpenLineage + DataHub/Marquez with column lineage. Unchanged: block vs warn
   rule, reconcile against immutable raw, mark → one rebuild → human.
3. **Interview:** learner asked for an example (given in session; see ADR-0022/0023 interview sections).

## Reflection (Module 5)

1. **Surprise:** the cost of managed orchestration.
2. **100x:** learner: managed Dagster. Added: Dagster+ bills per materialisation, so at 100x Hybrid/self-hosted on
   Kubernetes can win; Postgres instead of SQLite; batch raw hours per run (5 h/min process overhead); cluster Spark
   (EMR Serverless/Databricks) instead of pool=1 on one PC; dbt microbatch or day-partitioned gold instead of one
   range; Slack/PagerDuty + per-asset freshness SLAs; a code location per team + branch deployments.
3. **Interview:** learner asked for an example. Given: asset-based Dagster (hourly raw, daily bronze/silver, dbt
   gold after silver); our state stays the truth, Dagster adopts it; transient vs permanent failures with email; the
   planted-corruption test found gold silently skipping late days, fixed by passing the changed silver range; lesson:
   a test that checks the same window as the logic can't catch its blind spot.

## Reflection (Module 4)

1. **Surprise:** joining on names fails silently. No error, just wrong numbers.
2. **100x:** dbt on a cluster/warehouse (same models, new profile); reconcile only days whose input hash changed instead
   of full scans; incremental SCD2 (only ids with new observations); merges pruned to touched partitions + compaction.
   (Learner named the engine; agent filled in the rest.)
3. **Interview (SCD2):** learner: "don't lose previous data, let the analyst decide". Strengthened: names change *and are
   reused* (765k reused in 2015), so facts join on ids and point-in-time to the name valid then; current name on every
   row avoids self-joins; cost = harder joins, and a same-second rename forced key (id, version).

## Reflection (Module 3)

- **Surprised by:** how hard silver is; expected it to be easy after bronze, but far more can go wrong (drift, duplicates,
  coverage gaps all land here).
- **At 100× scale:** learner: Spark already; move to the cloud. Tutor additions: cluster; ~600M rows/day still fine for the
  narrow-column dedup; JSON parsing becomes the main cost (parse once per type, Iceberg VARIANT); fold the audit's passes;
  the cross-table consistency gap matters more → catalog with multi-table commits.
- **Interview (30 s):** learner: silver cleans and dedups for general purposes, fixes data issues, not business questions.
  Polished: one clean typed row per real event; dedup on event id (source repeats 1 in 12k–1.5M by era); versioned
  shape-detected mappings conform 11 years of drift; unknowns kept and alerted; re-runs byte-identical; no business logic (gold).

## Reflection (Module 2)

- **Surprised by:** how many things can go wrong (most handled by tools); how much partitioning matters; that partitioning
  can *evolve* (Iceberg partition evolution: metadata-only, old files keep the old spec, hidden partitioning plans across both).
  Tutor addition: the problems we actually hit were tool *defaults* wrong for us (maxFileAge, async unpersist, /tmp, overwrite).
- **At 100× scale:** learner: Spark scales; catalog → the recommended one; hourly partitions; cheaper periodic checks.
  Tutor corrections/additions: cluster not local mode, gzip unsplittable → split/splittable raw; Iceberg is built for this;
  REST catalog (Polaris/Glue/Unity/Nessie/Lakekeeper); big days don't make big files (pruning + rewrite size are the
  reasons), minutes = small files again → hourly + sort order; writer becomes continuous micro-batches, WAP fast-forward
  conflicts become routine → retries or normal commits with conflict validation; reconciliation is already metadata-only,
  cost is in compaction/expiry (separate service, partial progress); row sampling belongs to DQ (Module 5).
- **Interview (30 s):** learner asked for an example: immutable raw → Iceberg bronze via PySpark, daily partitions + 512 MB
  files (hourly measured: 5× files, no gain); atomic branch publish proven by a kill midway; time travel isn't a backup,
  raw is. To practise in own words.

## Reflection (Module 1)

- **Surprised by:** how many failure points and small details a "simple download" has.
- **At 100× scale:** learner: concurrency would need optimisation; split the scrub into rolling weekend slices.
  Tutor addition: manifest reads (10M small files) and full raw listings per run become the bottleneck →
  snapshot/state store and inventory reports; claiming/leases across many workers; per-source config.
- **Interview (30 s):** immutable Hive-partitioned raw zone; temp → validate → write-once so crashes leave no partial
  files and re-runs can't change raw; per-hour manifest but files are the truth → self-healing; proven by
  kill -9 ×3 giving a byte-identical result.

## Reflection (Module 0)

- **Surprised by:** cloud storage cost (~$1,150/yr for full history), and that the whole archive is "only" ~5 TB compressed.
- **At 100× scale:** cloud storage is required. Also (tutor addition): distributed processing, splittable
  formats (gzip isn't), stricter partitioning and query caps, and the distinct-id profiling would need an engine.
  Streaming needs a stream source, not just budget.
- **Interview practice:** solid on hourly vs daily. History-window and local+cloud answers need the
  mitigation half (trusted window via DQ checks; cloud month proves real volume, same code).

## Known compromises

<!-- Amber-flag decisions accepted on purpose, with ADR number and when to revisit -->
- None. Module 1 choices were all green (reference or acceptable alternatives). The per-hour JSON manifest's
  small-files cost is a named trade-off in ADR-0003 (revisit if reading state takes more than a few seconds).

## Session history

| Date | Module | Phase | Summary |
|---|---|---|---|
| 2026-12-20 | 0 | Explore → Decide | All 7 topics. Profiled samples across 2015–2026, sized history (~4.8 TB), priced cloud, discovered the multi-stage 2026 source degradation, chose tentative questions (AI adoption, issue responsiveness, their association), hourly live + health panel, 2015→Feb 2026 analysis, local+cloud option B, $10/month. Proposed, challenged (windows: ingestion vs trusted; environment parity; catch-up), then wrote and accepted requirements.md and ADR-0001. Built `scripts/profile_gharchive.py`; Break it (no dup ids, files grouped by event time, era-dependent bot detection); Reflect. **Module 0 complete.** |
| 2026-12-21 | 1 | Explore → Reflect | Six topics (partial writes/atomicity, state tracking, error classes/retries, key layout, concurrency with measured throughput, live vs backfill). Proposed, challenged (crash between land and record, overlapping runs, lost files), wrote ADR-0002 and ADR-0003. Learner chose to have the agent write all code: `gh-ingest` CLI (backfill/live/status/scrub/quarantine), 67 offline tests. Break it: kill -9 ×3 byte-identical; fixed temp-file leakage; added quarantine; overlap gave 10 downloads for 9 hours. Found the 10-hour 2020-06-10 gap. **Module 1 complete.** |
| 2026-12-23 | 2 | Explore → Build | Fixed the backfill stop (55-h real gap → ADR-0004 canary probe; empty hour → ADR-0005), restarted full backfill. Five topics with measurements (JSON vs Parquet, flattening, small files). Kept cloud open. Proposed Parquet + Iceberg + SQLite catalog, `day(created_at)`, 512 MB, day writes, state-driven compaction, 7-day retention, typed envelope + JSON payload. Challenge added rescue column, exact-file compaction, lateness window, SHA-keyed raw→bronze reconciliation. Decided ADR-0006/7/8; built bronze with PyIceberg + DuckDB (committed), then reopened the engine: ADR-0009 PySpark + streaming checkpoints; rewrote bronze, WAP branch publish, re-measured (disk-bound, not faster). |
| 2026-12-24 | 2 | Break it → Reflect | Four experiments (kill midway, fat-finger delete + time travel + recovery from raw, hourly vs daily on March 2024, WAP vs concurrent compaction). Found and fixed the OS-disk spill and the cached-parse OOM; conflict → `BatchFailed` + test. Cleaned up 124 GB of throwaway data. Reflect done. **Module 2 complete.** |
| 2026-12-24 | 3 | Explore → Decide | Branch `m3-silver`. Seven topics with measurements: silver's purpose, table shape (1,033 payload paths), era drift over 8 sample hours (breaking changes Apr–Oct 2025; late-2025 merges missing = coverage), dedup (14 real source duplicates in 21M), no lateness (0 of 21M), engine, drift detection. Learner asked for a faster pace: agent drafted ADR-0010…0014 with Challenge folded in (incl. no cross-table atomicity → `_bronze_input_hash`); learner accepted all. Build: `_source_line` in bronze; silver package + `gh-silver`; 103 tests; 340 → 217 s/day after profiling, byte-identical; era check on 9 days (0 drift except 5 empty payloads; merge gap confirmed on a full day). Break it run by the agent (contract missing PR v2; kill -9 mid-publish). Reflect. **Module 3 complete.** |
| 2026-12-25 | 3 | (post-module) | Backfill finished (54,529 done, 257 missing at source, 1 failed: empty gzip 2016-01-28T01). Added silver maintenance, metadata-file cleanup, and `gh-pipeline run`: silver follows bronze day by day in one process. Full build started 05:45 UTC (log `logs/pipeline-20261225-0545.log` on the HDD); first silver day after 16 min. |
| 2026-12-26 | 4 | Explore → Build | Branch `m4-modelling`. Learner asked for compact replies, fewer questions, unchanged curriculum. Seven topics (grain, fact types, renames measured on 2015: 436k renamed repos / 765k reused names, dbt, incremental, tests, marts). Chose dbt-spark (simplicity over start-up cost), 2-day lookback + backfills, fct_events view, bot = suffix or type Bot, SCD2 + current name (agent recommendation). Feasibility check passed (catalog V1 needed for views). ADR-0015…0017 accepted. Built 25 models, 31 tests on dev; idempotent re-run; Q1–Q3 answerable. Committed. Break it on a 3-day fixture (rename, late events, broken relationship); dev-refresh fixed; static dbt docs for lineage. Reflect. **Module 4 complete** (prod gold carried over). |
| 2026-12-27 | 5 | Explore → Reflect | Branch `m5-orchestration`. Eight topics; chose asset-based Dagster, dependency-driven bronze/silver + lookback gold, adopt existing state, email alerts, native (no Docker); clarified "no always-on" = local PC only. ADR-0018…0020 accepted, built `gh_events.orchestration` (sensor, automation, reconcile/adopt, pools, retries, timeouts, alerts), e2e on dev. Break it: corrupt hour → blocked day, alert, auto-recovery; week backfill serial + unchanged silver; found gold skipping late days → ADR-0021 (changed silver range), verified. Reflect. **Module 5 complete.** |
| 2026-12-27 | 6 | Explore → Reflect | Restarted prod pipeline after a one-off Spark LZ4 shuffle error (lake path move ruled out: Iceberg absolute paths). Four topics; backtested volume rules on 2015–2025 manifest counts (±40% → 300 alerts/yr; same hour-of-week ratios → ~20/yr). ADR-0022 (block vs warn, per-hour reconciliation table, repair loop); corrected at build against ADR-0020 and bronze quarantine; built `gh_events.dq`, Dagster checks/schedules/repair sensor, 3 deferred checks. Break it on a break lake: 5 of 7 caught; 4 bugs fixed; hourly spike + manual delete missed → ADR-0023 (10× upper limit, Iceberg commit history). 163 tests. Reflect. **Module 6 complete.** |
| 2026-12-28 | 7 | Explore → Decide (drafted) | Branch `m7-cloud`. Six topics: Azure (UK ads; learner questioned mention-count stats), catalog on Azure SQL free offer (my first estimate wrongly assumed hourly catalog access; only daily jobs touch it → $0), cron Container Apps jobs + Dagster local, managed identities + soft delete (B), engineered cost cap (learner: rule is ≤$10, not $0; PAYG has no spending limit → fast per-resource caps + $6 kill switch), Terraform bootstrap/data/platform. Live UK South prices from the Azure Retail Prices API. ADR-0024…0028 drafted, Proposed. |
| 2026-12-29/30 | 7 | Decide → Build | ADR-0024…0029 accepted (Azure); SQL Server catalog spike failed → filesystem catalog (0029). Azure sign-up failed → AWS free plan; ADR-0030…0034 accepted. Terraform bootstrap/data/platform applied (budget before credits, kill switch, write-once raw, Glue dbs, Fargate jobs, guard Lambda, alerts). Code on S3 + Glue (S3Storage, glue catalog, cloud window, `gh-cloud-daily`), images on GHCR via Actions. Committed and pushed. |
| 2026-12-30/31 | 7 | Build (first cloud runs) | Healthy-month ingest + lake backfill on Fargate. Four cloud-only failures fixed (OOM partitions, root-owned dbt dir, JVM not freed before dbt, event-id reuse in a test key). Q2/Q3 empty → ADR-0035 (Jan–Feb), wrong by 2 days → corrected to Dec 2025–Feb 2026; Q2/Q3 now publish December 2025. Full daily job green except freshness. Schedules enabled. ~$3.70 of credits used. Break it scheduled unattended for 2027-01-01 04:00. |
| 2027-01-01 | 7 | Break it | Unattended Break it (04:03–06:15 UTC): window guard, platform destroy+apply (33/33, data untouched), day 2026-01-15 = local raw, idempotent rerun, sweeper, two writers, kill switch; all as predicted. Found: local-mode Spark has no task retries; Fargate 6-vCPU quota. ~$0.45. |
| 2027-01-01 | 7 | Reflect | Task-retry fix (`local[N,4]`, tested red/green) committed + pushed. Reflect: cloud-only failures = runtime parity, not code parity; 100× and interview answers explained by the agent. Left: costs.md after a few days, then merge. |
