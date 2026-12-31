# 0031. Cloud compute: scheduled Fargate tasks (daily on Spot); Dagster stays the local orchestrator

- **Status:** Accepted
- **Date:** 2026-12-29
- **Module:** 7
- **Supersedes:** [0025](0025-cloud-compute-cron-container-jobs.md). The design is unchanged: two dumb cron jobs over
  idempotent, state-driven steps, and gold's range from silver's commit history. Only the AWS mapping is new.
  It still amends ADR-0018 for the cloud only.

## Context

- **The two jobs are the same as ADR-0025:**
  - `raw-hourly`: download one file, verify it, upload it.
  - `lake-daily`: bronze → silver → gold (dbt, over the silver days that changed since gold's last commit) → DQ →
    serving export.
- **AWS building blocks:**
  - **ECS on Fargate** runs a container with no servers to manage and bills per second (1-minute minimum).
  - **EventBridge Scheduler** starts it on a cron schedule. The first 14M invocations a month are free.
  - **Fargate Spot** runs the same task on spare capacity, typically up to 70% cheaper. AWS may stop it with a
    2-minute warning.
- **Prices** (London, AWS price list, 2026-12-29): Fargate $0.04656/vCPU-hour and $0.00511/GB-hour (ARM about 20%
  less); a public IPv4 address $0.005/hour while a task runs.
- **There's no free compute allowance like Azure's.** Every task-minute is paid (from the credits while on the free
  plan).
- **ECS has no maximum-run-time setting.** Container Apps had a job timeout; on ECS a hung task runs, and bills,
  until something stops it.
- **The NAT gateway trap:** the textbook layout (tasks in private subnets behind a NAT gateway) costs about
  $0.05/hour, **~$35/month, for the gateway alone**. Tasks in a public subnet with a public IP and no inbound rules
  cost cents.

## Options considered

### Compute for `raw-hourly`
- **A. Fargate** (0.25 vCPU / 0.5 GB, ~1.5 min per run): ~$0.35/month including the public IP. Same mechanism
  as the daily job.
- **B. Lambda:** free (inside the always-free 400k GB-seconds), but a second packaging and deployment path, and a
  15-minute hard limit.

### Capacity for `lake-daily` (4 vCPU / 8 GB, ~30 min assumed until measured)
- **On-demand:** ~$3.40/month.
- **Spot:** ~$1/month. An interruption just kills an idempotent run, and the next run resumes from our own state.

### Timeouts
- **A. In the container:** `timeout --kill-after=60s <limit> <command>` wraps the entrypoint. A sweeper Lambda,
  every 15 min, stops any task older than its limit (a backstop if the wrapper itself fails).
- **B. AWS Batch on Fargate:** native job timeouts and retries, but three more resources (compute environment,
  queue, job definition) for two jobs.

## Decision

- **Fargate for both jobs, scheduled by EventBridge Scheduler.** One ECS cluster, no services, nothing always on.
  - **`raw-hourly`:** `cron(7 * * * ? *)`, 0.25 vCPU / 0.5 GB, on-demand, **timeout 15 min**.
  - **`lake-daily`:** `cron(30 2 * * ? *)`, 4 vCPU / 8 GB, **Fargate Spot**, **timeout 90 min**.
  - If Spot has no capacity, the Scheduler retries for up to an hour; failing that, the next day catches up.
  - A manual backfill run uses on-demand, with the schedule disabled.
- **Timeouts: A** (the in-container `timeout` wrapper plus the sweeper Lambda). No retries beyond the next scheduled
  run. Timeouts stay shorter than intervals, so runs never overlap.
- **Network:** the default VPC (or a minimal one created by Terraform).
  - Tasks run in **public subnets with a public IP and a security group with no inbound rules**.
  - S3 traffic goes through an **S3 gateway endpoint**, which is free, unlike interface endpoints.
  - No NAT gateway.
- **Images: two targets from one Dockerfile**, published on GitHub Container Registry as public images with no
  secrets.
  - `raw` is slim Python.
  - `lake` adds the JRE, Spark and dbt.
  - The reason: Fargate caches nothing, so every run pulls its image. The hourly job shouldn't pull ~1.5 GB of
    Spark 720 times a month.
- **Alerts:** an EventBridge rule on "ECS task stopped with a non-zero exit code" sends an email through SNS.
  The freshness check inside `lake-daily` (newest raw hour older than 3 h) fails loudly.
- **Logs:** CloudWatch Logs with **14-day retention**, which stays inside the always-free 5 GB.
- **Locally nothing changes:** Dagster orchestrates history, backfills and lineage.

## Consequences

- **What becomes easier:** ~$1.50–4/month of compute, nothing always on. A dead or interrupted run is fixed by the
  next one.
- **What becomes harder:**
  - We own the timeout: the wrapper plus the sweeper, each with a test in Break it.
  - Two image targets.
  - No lineage UI in the cloud.
- **Risks we accept (and how we'd notice them going wrong):**
  - *A task with a public IP:* no inbound rule exists, so nothing can connect to it. Its outbound internet access
    is what it needs anyway (GH Archive, Glue's API).
  - *Spot interruptions on many days in a row:* the lake falls behind. We'd see failure emails. The fix is to
    switch the capacity provider to on-demand (+~$2.40/month).
  - *The 30-minute daily estimate is wrong:* we measure it during the month backfill and update `docs/costs.md`.
- **When we would revisit this:**
  - more than two jobs or real fan-out → Step Functions or an orchestrator;
  - frequent Spot interruptions → on-demand;
  - ARM images for a further ~20% saving once the build pipeline exists (Module 8).

## Measured (first cloud runs, 2026-12-30/31)

- **`raw-hourly`:** one degraded December 2026 hour (~4.5k lines, 3.6 MB) takes **17 s**. A healthy-month bulk ingest
  (1 vCPU / 2 GB override, 8 workers) does ~500 hours per 14-minute chunk: a month in 2 chunks, ~30 min.
  - The sweeper's 20-minute limit is why bulk ingests run as 14-minute chunks. Each chunk resumes from the
    manifests.
- **`lake-daily` backfill** (on-demand, `gh-pipeline` with 85-minute runs): **~6–7 min per healthy day**
  (~3.5M events) for bronze + silver. A month is ~3.5–4 h in 3 runs, ~$1.
- **`gh-cloud-daily` with nothing new in bronze/silver:**
  - ~10 min of pipeline checks and maintenance;
  - gold **15–21 min** (full build of 61 days: 15.5 min; one month's range: 21 min);
  - DQ ~2 min, export ~1.5 min.
  - **About 25–40 min in all**, inside the 90-minute timeout. That's ~$0.10–0.15 on-demand per run, a third of
    that on Spot.
- **Four first-run failures, none of which could show up locally:**
  1. Java out of memory in silver: `shuffle_partitions=16` was hardcoded in the daily job. Fixed by using Spark's
     default (200) as locally.
  2. dbt exited 1 with no output: the image's dbt folder was root-owned and the job runs as a non-root user.
     Fixed with `COPY --chown`.
  3. dbt's Spark was killed mid-build: `spark.stop()` leaves the JVM and its heap alive, so two 6 GB drivers
     shared 8 GB. `stop_spark()` now also ends the gateway JVM.
  4. A uniqueness test on `fct_ai_signals` failed: GitHub event ids repeat about two months apart. Fixed in the
     test key `(event_id, day)`. The data was fine.
- **Schedules enabled 2026-12-31 12:37 UTC.** The first scheduled daily run on Spot is 2027-01-01 02:30 UTC.

## How I'd explain this in an interview

"Two scheduled Fargate tasks: a tiny hourly ingest and a daily Spark job on Spot. Every step is idempotent and
resumes from its own state, so a Spot interruption or a missed run costs nothing but a delay. I avoided the NAT
gateway trap, which would have cost more than the whole platform: the tasks run in public subnets with no inbound
access, and S3 goes through a free gateway endpoint. ECS has no task timeout, so I added one in the container,
with a sweeper as a backstop."
