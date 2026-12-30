# 0029. Cloud catalog: Iceberg filesystem ("Hadoop") catalog on ADLS Gen2, after the SQL Server spike failed

- **Status:** Superseded by [0030](0030-cloud-aws-storage-catalog.md) (Azure sign-up failed; moved to AWS)
- **Date:** 2026-12-29
- **Module:** 7
- **Supersedes:** the catalog part of ADR-0024 (the JDBC catalog on the Azure SQL free offer). The rest of 0024 stands.

## Context

- ADR-0024 chose Iceberg's JDBC catalog on an Azure SQL free-offer database and required a spike first.
- **Spike** (2026-12-29, SQL Server 2022 in Docker, Iceberg 1.11.0, Spark 4.1):
  - **Pass:** table create, append, day-replace overwrite, reads, `snapshots`/`all_entries`, 4 concurrent commits,
    `expire_snapshots`, create-table-as-select and create-or-replace (dbt-spark style), views.
  - **Fail:** (1) the catalog-table upgrade to `V1` emits `ALTER TABLE … ADD COLUMN`, which SQL Server rejects
    (workaround: add the column ourselves); (2) **the namespace-exists query hardcodes `LIMIT 1`**, which SQL Server
    doesn't support. It runs inside `CREATE NAMESPACE IF NOT EXISTS` (our code), list tables (every dbt run), rename
    and namespace properties. No workaround without patching Iceberg.
- **Upstream:** [apache/iceberg#10068](https://github.com/apache/iceberg/issues/10068), open since March 2024,
  reports both failures. A maintainer: *"JDBC Catalog is 'guaranteed' to work with SQLite and PostgreSQL."* SQL
  Server is an unsupported backend, not a new bug, so we filed no new issue.
- Postgres, the supported backend, costs at least $4.26/month for storage alone (32 GB × $0.133, UK South), even with
  compute stopped.
- **Filesystem catalog, same spike, local:** everything passes except **views, table rename and namespace
  properties** (unsupported by design). Our Python code uses none of these; dbt uses views for the 7 staging
  models and `fct_events`.

## Options considered

### Option A — Filesystem ("Hadoop") catalog on ADLS Gen2
- How it works: each table's current metadata pointer is a file in the lake. A commit writes new metadata and
  atomically renames it into place. ADLS Gen2 with hierarchical namespace has atomic rename.
- Pros: $0, no server, nothing to wake or pause; one guardrail less (no database).
- Cons: the Iceberg community calls it "not for production". Safe only with **one writer at a time**. No views,
  renames or multi-table transactions.

### Option B — Postgres Flexible Server (B1ms), stopped except during the daily job
- Pros: a real JDBC catalog on a supported backend; views work; same mechanism as local.
- Cons: ≈ $4.90/month (storage minimum + ~1 h/day of compute), half the budget; the expected bill goes from
  ~$3 to ~$8, so the $6 kill switch needs retuning. Start/stop automation, and Azure **auto-restarts a stopped
  server after 7 days**, a hidden cost.

### Option C — Patch Iceberg for SQL Server (rewrite `LIMIT` → `TOP`)
- Cons: we'd maintain a fork of core infrastructure for one dialect. Rejected.

## Decision

**A.** In the cloud the Iceberg catalog is `type=hadoop`, warehouse `abfss://lake@<account>.dfs.core.windows.net/warehouse`.

- **Single writer, guaranteed by construction:** only `lake-daily` writes Iceberg tables, its steps run in sequence,
  and its timeout (90 min) is shorter than its interval (24 h) (ADR-0025). A manual backfill execution runs only
  with the schedule disabled (runbook step).
- **dbt in the cloud target:** staging models and `fct_events` are `ephemeral` instead of `view`, so dbt inlines them
  as sub-queries. Local stays `view`, through a target-dependent config. Consumers in the cloud read the exported
  serving files (ADR-0024), never `fct_events` directly.
- **Local is unchanged:** the SQLite JDBC catalog with `V1` and views. Local and cloud differ by configuration only.
- **No Azure SQL database:** it leaves ADR-0026 (catalog user) and ADR-0027 (free-amount metric alert → pause).
  Those sections are void, and the stateful `data` stack (ADR-0028) holds only the storage account.
- **Still to verify:** (1) a full `dbt build` on a filesystem-catalog dev lake, locally; (2) atomic-rename commits
  on real ADLS, in a small cloud test after the guardrails exist.

## Verification (2026-12-29, local, filesystem catalog)

- `gh-pipeline run` on two healthy days (2026-01-14/15, 6.9M events) with a 6 GB driver, as in the 8 GiB cloud
  job: bronze, silver and maintenance pass; ~16 min while sharing the CPU with the prod backfill.
  It found two bugs, both fixed: a relative lake path is an invalid `file://` URI; and a run on an **empty lake** read
  bronze and silver before creating them (the first cloud run would have crashed).
- `dbt build --exclude resource_type:unit_test` on the `cloud` target: **46/46 pass** (models, seeds, data tests).
- dbt **unit tests can't run on the `cloud` target**: inputs that are ephemeral models have no table for dbt to read
  column types from. They run on the local target only (CI, ADR-0017), which was the plan anyway.
- The full pytest suite passes with both catalogs (166/166, `GH_CATALOG_TYPE=jdbc` and `=hadoop`).
- Still open: atomic-rename commits on real ADLS (cloud test after the guardrails exist).

## Consequences

- **What becomes easier:** fewer resources, $0 catalog, no database to wake, pause or guard.
- **What becomes harder:** two catalog types to keep in mind (local JDBC, cloud filesystem); the dbt view →
  ephemeral switch per target; no ad-hoc views in the cloud.
- **Risks we accept (and how we'd notice them going wrong):**
  - *Two writers at once* (e.g. a manual run during the scheduled one) could corrupt a table's metadata pointer.
    Guarded by the runbook rule and the timeout. We'd notice through a commit failure, or a table pointing at
    missing metadata. Iceberg's older metadata files stay, so the table can be rolled back to a previous pointer.
  - *The filesystem catalog is deprecated or removed upstream:* we'd move to a REST catalog or Postgres (Option B).
- **When we would revisit this:** more than one writer, a need for views or multi-table transactions in the cloud,
  more budget (B), or when Iceberg's JDBC catalog supports SQL Server (#10068).

## How I'd explain this in an interview

"I planned the Iceberg catalog on Azure SQL's free tier, but a 20-minute spike showed Iceberg's JDBC catalog only
supports SQLite and Postgres; a known upstream issue. Postgres would have cost half my budget, so I used Iceberg's
filesystem catalog on ADLS. It's safe there because ADLS has atomic rename and my design guarantees a single writer."
