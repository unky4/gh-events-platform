# Architecture Decision Records

Each significant design decision gets a short record: context, options, decision,
consequences. Copy `0000-template.md` to `NNNN-short-title.md`.

A decision is never edited after it's accepted. To change it, write a new ADR that
supersedes it, and mark the old one `Superseded by NNNN`.

## Index

| # | Title | Status | Module |
|---|---|---|---|
| [0001](0001-scope.md) | Scope: history window, event types, freshness and where the platform runs | Accepted | 0 |
| [0002](0002-raw-zone-layout-and-write-protocol.md) | Raw zone: key layout and write protocol | Accepted (empty-file rule refined by 0005) | 1 |
| [0003](0003-ingestion-state-retries-and-planning.md) | Ingestion state, retries and run planning | Accepted (breaker rule superseded by 0004) | 1 |
| [0004](0004-circuit-breaker-canary-probe.md) | Circuit breaker: confirm source gaps with a canary probe | Accepted | 1→2 |
| [0005](0005-empty-source-hours-are-missing.md) | Empty source files are treated as missing hours | Accepted | 1→2 |
| [0006](0006-bronze-file-format-table-format-and-catalog.md) | Bronze storage: Parquet, Apache Iceberg, SQLite catalog locally | Accepted (writer superseded by 0009) | 2 |
| [0007](0007-bronze-partitioning-file-sizing-and-compaction.md) | Bronze partitioning, file sizing and table maintenance | Accepted (impl. notes superseded by 0009) | 2 |
| [0008](0008-bronze-schema-and-raw-to-bronze-reconciliation.md) | Bronze schema, schema drift and raw→bronze reconciliation | Accepted (ledger superseded by 0009; amended by 0010) | 2 |
| [0009](0009-bronze-on-pyspark.md) | Bronze is written with PySpark; new raw files found with streaming checkpoints | Accepted (file discovery under Dagster: 0019) | 2 |
| [0010](0010-bronze-source-line-number.md) | Bronze records the raw line number of every row | Accepted | 3 |
| [0011](0011-silver-schema.md) | Silver schema: a common events table plus per-type tables | Accepted | 3 |
| [0012](0012-silver-schema-drift-policy.md) | Silver schema-drift policy: versioned mappings, contract + baseline, tiered audit | Accepted | 3 |
| [0013](0013-silver-dedup-and-day-replace.md) | Silver dedup and re-runs: dedup on event_id, replace whole days | Accepted | 3 |
| [0014](0014-silver-on-pyspark.md) | Silver is built with PySpark | Accepted | 3 |
| [0015](0015-gold-on-dbt-spark.md) | Gold is built with dbt on Spark (session mode), into the same Iceberg catalog | Accepted | 4 |
| [0016](0016-gold-model-grain-and-dimensions.md) | Gold model: grain of every table, SCD2 dimensions, metric definitions for Q1–Q3 | Accepted | 4 |
| [0017](0017-gold-incremental-strategy-and-tests.md) | Gold incremental strategy (2-day lookback + explicit backfills) and dbt tests | Accepted (change detection under Dagster: 0021) | 4 |
| [0018](0018-orchestration-with-dagster.md) | Orchestration with Dagster (OSS, native, local); our own state stays the source of truth | Accepted | 5 |
| [0019](0019-orchestration-partitions-automation-backfills.md) | Orchestration graph: hourly raw, daily bronze/silver, dependency-driven automation, backfills | Accepted | 5 |
| [0020](0020-orchestration-failure-and-alert-policy.md) | Failure policy: classify, retry transient errors, time out hangs, alert by email | Accepted | 5 |
| [0021](0021-gold-reprocesses-changed-silver-days.md) | Gold reprocesses the silver days that changed (orchestrator-driven range) | Accepted | 5 |
| [0022](0022-data-quality-strategy.md) | Data quality: block when our data is wrong, warn when the source is unusual; nightly per-hour reconciliation | Accepted | 6 |
| [0023](0023-dq-hourly-spike-and-commit-history.md) | DQ after Break it: hourly upper limit (10×); nightly days from Iceberg commit history | Accepted | 6 |
| [0024](0024-cloud-provider-storage-catalog.md) | Cloud: Azure serverless; ADLS Gen2, Iceberg JDBC catalog on the Azure SQL free offer (daily-only access), DuckDB reads | Superseded by 0030 | 7 |
| [0025](0025-cloud-compute-cron-container-jobs.md) | Cloud compute: scheduled Container Apps jobs; Dagster stays local (amends 0018 for the cloud) | Superseded by 0031 | 7 |
| [0026](0026-cloud-identity-and-access.md) | Cloud identity: one managed identity per job, least-privilege scopes, no keys, soft delete + versioning on raw | Superseded by 0032 | 7 |
| [0027](0027-cloud-cost-guardrails.md) | Cost guardrails: fast per-resource caps + $10 budget with a $6 kill switch | Superseded by 0033 | 7 |
| [0028](0028-terraform-layout-and-state.md) | Terraform: bootstrap / data (prevent_destroy) / platform stacks, remote state in Azure | Superseded by 0034 | 7 |
| [0029](0029-cloud-catalog-filesystem.md) | Cloud catalog: Iceberg filesystem catalog on ADLS Gen2 after the SQL Server spike failed (apache/iceberg#10068) | Superseded by 0030 | 7 |
| [0030](0030-cloud-aws-storage-catalog.md) | Cloud: AWS serverless (London); S3, Iceberg on the Glue Data Catalog, DuckDB reads (supersedes 0024, 0029) | Accepted | 7 |
| [0031](0031-cloud-compute-fargate-scheduled-tasks.md) | Cloud compute: scheduled Fargate tasks, daily on Spot, no NAT gateway (supersedes 0025) | Accepted | 7 |
| [0032](0032-cloud-identity-iam.md) | Cloud identity: one IAM role per job, least privilege by action and prefix, write-once raw (supersedes 0026) | Accepted | 7 |
| [0033](0033-cloud-cost-guardrails-aws.md) | Cost guardrails on AWS: free plan, fast caps, $10 budget with a $7 kill switch, cloud retention (supersedes 0027) | Accepted | 7 |
| [0034](0034-terraform-on-aws.md) | Terraform on AWS: same three stacks, S3 backend with native locking, budget in bootstrap (supersedes 0028) | Accepted | 7 |
| [0035](0035-cloud-healthy-window.md) | The cloud keeps Dec 2025–Feb 2026 (not one healthy month), so Q2/Q3 can be answered there; corrected 2026-12-31 (supersedes part of 0001, 0033) | Accepted | 7 |
| [0036](0036-ci-checks-on-every-pr.md) | CI: every PR runs lint, tests, dbt on a fixture, Terraform checks and an image build; PRs deploy nothing | Accepted | 8 |
| [0037](0037-ci-fixture-dataset.md) | CI fixture: a tiny committed raw hour run through the real pipeline (ingest → bronze → silver → dbt) | Accepted | 8 |
| [0038](0038-deployment-immutable-images-ci-apply-oidc.md) | Deployment: immutable `:<sha>` images, CI applies on merge with GitHub OIDC; schedule state belongs to ops (supersedes part of 0031, 0034) | Accepted | 8 |
| [0039](0039-branch-protection-and-environments.md) | `main` ruleset (PR + green CI, no bypass, merge commits); AWS is the only cloud environment | Accepted | 8 |
| [0040](0040-dashboard-static-site-daily.md) | Dashboard: static Quarto site on GitHub Pages, built daily from the serving tables by a read-only OIDC role; health page daily | Accepted | 10 |
