# 0024. Cloud: Azure, serverless only; ADLS Gen2 storage, Iceberg JDBC catalog on the Azure SQL free offer, DuckDB for reads

- **Status:** Superseded by [0030](0030-cloud-aws-storage-catalog.md) (Azure sign-up failed; moved to AWS)
- **Date:** 2026-12-29
- **Module:** 7

## Context

- ADR-0001 puts the **live hourly pipeline, one healthy month of raw (~50 GB) and small serving tables** in the cloud,
  with **≤ $10/month as a hard ceiling** and "one codebase, only configuration differs".
- **Target job market: remote UK.** ItJobsWatch, UK permanent data engineering ads, 6 months to 28 Dec 2026
  (1,785 ads): **Azure 40.7%, AWS 28.3%, GCP 13.8%**, Databricks 21.3%. Remote/hybrid ads: Azure 46%, AWS 29%.
  These count *mentions*: "Azure or similar" counts only for Azure, so the gap between clouds in the ads a candidate
  can credibly apply to is smaller than it looks. The ordering does not change.
- All three clouds fit the budget at our scale if everything is serverless. They differ in how easily the ceiling
  becomes a hard cap: GCP has BigQuery's maximum bytes billed; Azure pay-as-you-go has **no spending limit** (ADR-0027).
- Locally the Iceberg catalog is a SQLite file (JDBC catalog). All Iceberg access goes through Spark's catalog
  config (`src/gh_events/bronze/spark.py`), so the catalog is swapped by configuration.
- **Who touches the catalog:** only the daily jobs (bronze, silver, gold, DQ). Raw ingest is hourly but writes files
  and the JSON manifest, never the catalog (ADR-0019).
- Prices (Azure Retail Prices API, UK South, 2026-12-28): ADLS Gen2 hot $0.019/GB-month, cool $0.011/GB-month;
  Azure SQL serverless General Purpose $0.652/vCore-hour; the Azure SQL free offer gives 100,000 vCore-seconds and
  32 GB per database per month, with a fixed 15-minute auto-pause delay and a minimum of 0.5 vCore while online.

## Options considered

### Cloud provider
- **Azure:** the strongest UK hiring signal. Its "proper" data stack (Fabric capacity, Databricks clusters) starts
  well above $10/month, so we must stay serverless and build the cost cap ourselves.
- **GCP:** the cheapest and easiest to hard-cap (BigQuery bytes cap, free query allowance); ~1 in 7 UK ads.
- **AWS:** in the middle on both.

### Query engine for reads
- **Synapse serverless SQL:** not retired, but Microsoft steers new work to Fabric, and it doesn't read Iceberg natively.
- **Fabric warehouse:** paid capacity, far over budget.
- **DuckDB:** $0, reads Iceberg and Parquet from ADLS. The dashboard only needs small exported tables anyway.

### Iceberg catalog
- **A. Filesystem ("Hadoop") catalog on ADLS Gen2:** $0 and no server. It's safe only thanks to ADLS's atomic rename
  and a single writer. The Iceberg community calls it "not for production"; no multi-table transactions.
- **B. JDBC catalog on the Azure SQL free offer:** a real transactional catalog, the same mechanism as local.
  Cost depends on how often it wakes: each wake ≈ work + 15 min × 0.5 vCore.
  - Hourly wakes: ~432k vCore-s/month → ~$60/month (UK price), or paused from about day 7.
  - **Daily wakes only: ~1,000 vCore-s/day ≈ 31k vCore-s/month → $0** (about a third of the free amount).
- **C. A REST catalog (Lakekeeper/Polaris) on Container Apps + Postgres:** Postgres alone is ~$13+/month. Over budget.

## Decision

- **Azure**, serverless only, region **UK South**. The ≤ $10/month ceiling is enforced by ADR-0027.
- **Storage:** one ADLS Gen2 account (hierarchical namespace) with separate containers for `raw`, `manifest`,
  `lake` and `serving`. Terraform state lives in its own storage account (ADR-0028).
- **Catalog: B**, the Iceberg JDBC catalog on an Azure SQL free-offer database, with Entra ID login (no SQL password).
- **Rule: nothing hourly and no dashboard visitor may touch the catalog.** Only the daily job does. The dashboard
  reads files that the daily job exports to `serving` (DuckDB can't read a JDBC catalog anyway).
- **Reads:** DuckDB over the exported serving files.
- **Spike first:** before any other build, prove the Iceberg JDBC catalog on SQL Server: create a table, append,
  overwrite a partition, read, and two concurrent commits. If it fails, fall back to A and record that in a new ADR.

## Consequences

- **What becomes easier:** the code moves with configuration only (catalog URI, `abfss://` warehouse path, storage
  backend). A real transactional catalog costs $0.
- **What becomes harder:** we build the cost cap ourselves (ADR-0027). "Daily-only catalog access" is a rule the code
  must keep: a later feature that reads the catalog hourly would silently use up the free amount.
- **Risks we accept:**
  - SQL Server is a less-tested backend for Iceberg's JDBC catalog. The spike tests it, and a fallback exists.
  - The free offer has no SLA. We'd notice from the `free_amount_remaining` metric and job failures.
  - The cloud is the less common choice for a $10 budget. We named the trade-off: more care in exchange for the UK signal.
- **When we would revisit this:** if the spike fails; if we need hourly lake tables (the catalog would then need a
  paid tier or option A); if the target market changes.

## How I'd explain this in an interview

"I targeted the UK market, where Azure leads data engineering ads, so I built on Azure but kept it fully
serverless to stay under $10 a month. Iceberg's catalog runs on Azure SQL's free tier. Its cost is driven by how often
it wakes, so I made catalog access a daily-only rule, and it costs nothing."
