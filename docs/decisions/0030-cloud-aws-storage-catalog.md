# 0030. Cloud: AWS (serverless, London); S3 storage, Iceberg on the Glue Data Catalog, DuckDB for reads

- **Status:** Accepted
- **Date:** 2026-12-29
- **Module:** 7
- **Supersedes:** [0024](0024-cloud-provider-storage-catalog.md) (Azure, ADLS, the JDBC catalog) and
  [0029](0029-cloud-catalog-filesystem.md) (the filesystem catalog on ADLS).

## Context

- **Azure was blocked:** the pay-as-you-go sign-up failed twice after the £1 card check ("error creating your
  account"). An incognito window didn't help. Going through support is not worth it for a learning project.
- **The next hiring signal is AWS:** about 28% of UK data engineering ads and 29% of remote/hybrid ones
  (ItJobsWatch, 6 months to 28 Dec 2026), against GCP at about 14% (ADR-0024).
- **The account is AWS's newer sign-up type** (AWS Builder ID login, no root user, resources grouped in "projects"):
  - **Free plan:** $100 of credits for 6 months, and **AWS cannot charge the account at all** until it is upgraded
    to the Paid plan. The plan ends after 6 months (or when the credits run out). After that you have 90 days to
    upgrade before the account and its data are deleted.
  - **Region fixed by country:** a UK contact address means **Europe (London), `eu-west-2`**.
  - **Services allowed on the free plan include everything we need:** S3, Glue, ECS (Fargate), EventBridge,
    Lambda, ECR, CloudWatch, Budgets.
- **What stays the same as ADR-0024:** the catalog is touched only by the daily job, DuckDB reads exported serving
  files, and the code moves to the cloud by configuration only.
- **S3 has no atomic rename.** Iceberg's filesystem catalog (ADR-0029) depends on one to commit safely, so it is
  **not safe on S3**: two commits can silently overwrite each other. The Iceberg docs say the same.
- Prices: London, from AWS's public price list, 2026-12-29.
  - **S3 Standard:** $0.024/GB-month.
  - **S3 Glacier Instant Retrieval:** $0.005/GB-month (90-day minimum).
  - **S3 requests:** PUT/LIST $0.0053 per 1,000; GET $0.0042 per 10,000.
  - **Glue Data Catalog:** the first 1M objects stored and 1M requests per month are free. After that,
    $1 per 100k objects and $1 per 1M requests.
- **Measured sizes** (the dev lake, two healthy January 2026 days): raw ~0.9 GB/day, bronze + silver ~1.2 GB/day.
  A month of live data is about **27 GB raw + 36 GB lake**.

## Options considered (catalog)

### Option A — AWS Glue Data Catalog
- How it works: the managed, serverless catalog. Iceberg's `GlueCatalog` commits with an optimistic check on the
  table's metadata pointer.
- Pros: $0 at our size, a real transactional catalog, nothing to run. It's the standard catalog on AWS: Athena,
  EMR and Glue jobs all read it, so it's strong CV signal.
- Cons: a third catalog in our story (SQLite locally, Glue in the cloud). Iceberg **views** on Glue are not
  confirmed. Not a problem, because the cloud dbt target already makes those models ephemeral (ADR-0029).

### Option B — S3 Tables (managed Iceberg tables)
- Pros: AWS runs compaction and snapshot expiry for us.
- Cons: per-object monitoring and compaction fees. It duplicates our own maintenance step (Module 2). Newer and
  less portable.

### Option C — Filesystem catalog on S3
- Not safe: S3 has no atomic rename (see Context). Rejected.

## Decision

- **AWS**, serverless only, region **`eu-west-2` (London)**. The ≤ $10/month ceiling is enforced by ADR-0033.
- **Storage:** one data bucket with prefixes `raw/`, `manifest/`, `lakehouse/` (Iceberg warehouse + streaming checkpoints) and `serving/`. Terraform state goes in
  its own bucket (ADR-0034).
  - We use one bucket because IAM policies can scope to a prefix as tightly as Azure scoped to a container
    (ADR-0032).
  - Block Public Access is on, and objects are encrypted by default (SSE-S3).
- **Catalog: A, the Glue Data Catalog**, with warehouse `s3://<data-bucket>/lakehouse/warehouse` and Iceberg's
  `S3FileIO`.
  - The cloud dbt target keeps staging and `fct_events` **ephemeral** (ADR-0029's mechanism), so we don't depend
    on views.
  - The single-writer rule stays as a design rule, but it is **no longer what keeps tables safe**: Glue's commit
    check is.
- **Reads:** DuckDB over the exported serving files (unchanged).
- **The rule from ADR-0024 stays:** nothing hourly and no dashboard visitor touches the catalog.
- **Spike first, after the budget exists (ADR-0033):** prove `GlueCatalog` from our Spark session.
  - Create, append, day-replace overwrite, read.
  - `snapshots`/`all_entries`, `expire_snapshots`.
  - Two concurrent commits: one must fail cleanly and retry.
  - dbt-style create-table-as-select / create-or-replace.
  - Also note whether views work.
  - If the spike fails, fall back to S3 Tables (B) in a new ADR.

## Verification (2026-12-30, Glue spike on the real account)

Iceberg 1.11.0 `GlueCatalog` + `S3FileIO` from our Spark 4.1 session, in a temporary database (dropped afterwards;
no files left under the warehouse).

- **Pass:**
  - `CREATE NAMESPACE IF NOT EXISTS` on a Terraform-made database; create a partitioned table.
  - Append, day-replace (dynamic overwrite), read back.
  - `snapshots` and `all_entries` (the ADR-0023 mechanism).
  - **4 concurrent appends** all committed.
  - **2 concurrent overwrites of the same day:** exactly one writer's data won, nothing lost or mixed. Glue's
    commit check serialised them.
  - `expire_snapshots`, `rewrite_data_files`, CTAS and `CREATE OR REPLACE TABLE AS` (dbt-spark style), namespace
    properties, `DROP TABLE … PURGE`.
- **Views: not supported** by `GlueCatalog` ("Creating a view is not supported by catalog"). As planned, the cloud
  dbt target keeps staging and `fct_events` ephemeral.
- Rename failed only because of the spike's own syntax (a catalog prefix on the target name); our code never renames.
- The data stack's write-once rule was also tested:
  - a plain `PutObject` under `raw/` → AccessDenied;
  - with `If-None-Match: *` → written;
  - the same key again → PreconditionFailed.

## Consequences

- **What becomes easier:** a managed catalog at $0 (better than both Azure options). No catalog database to wake,
  pause or guard.
- **What becomes harder:**
  - Credentials come from IAM, not a file path, so local checks against the cloud need `aws login`.
  - Three catalog types exist in the code (`jdbc` locally, `hadoop` only for local experiments, `glue` in the cloud).
- **Risks we accept:**
  - **Storage grows ~$1/month every month** (each month adds ~27 GB raw and ~36 GB lake). It's fine for the
    first months. It needs a cloud **retention** decision (how many months of lake the cloud keeps) before about
    month 4, recorded in Open questions.
  - **The free plan ends ~end of June 2027.** We must decide to upgrade (with ADR-0033's guardrails) or move off
    within 90 days, or AWS deletes the account. There's a reminder in the learning log.
- **When we would revisit this:** if the Glue spike fails; if Azure sign-up works later and the UK signal matters
  more than the rework; if we need hourly lake tables.

## How I'd explain this in an interview

"I designed for Azure first, but the sign-up failed, so I moved the same design to AWS. Most of it carried over,
because I'd kept it serverless and configuration-driven. One thing didn't carry over: Iceberg's filesystem catalog
is only safe on storage with atomic rename, which S3 doesn't have, so I used the Glue Data Catalog. It's managed,
transactional and free at my size."
