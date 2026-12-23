# 0006. Bronze storage: Parquet files, Apache Iceberg tables, SQLite catalog locally

- **Status:** Accepted; writer and catalog implementation superseded by [0009](0009-bronze-on-pyspark.md)
- **Date:** 2026-12-23
- **Module:** 2

## Context

The raw zone (ADR-0002) holds one gzipped NDJSON file per hour: ~4.8 TB compressed for 2015–2026.
Querying it directly means decompressing and parsing every byte for every query. Measured on one
2024 hour (304,768 events): **132 MB as json.gz, ~1.6 s per query whatever the query asks.** For a
month (744 hours) that is ~20 minutes of decompress-and-parse per query, every time.

We need a bronze layer: the same events, stored once in a form that is cheap to query many times.
Constraints:
- Local engine: DuckDB (2.0.1). Writer: Python. Machine: 62 GB RAM, 12 cores, raw on an HDD.
- **The cloud provider is not chosen yet** (Module 7). The choice here must work on AWS, GCP and Azure.
- Cloud budget ≤ $10/month (ADR-0001). No always-on services.
- Writers can overlap (ADR-0003 allows overlapping runs), so commits must be safe under concurrency.

## Options considered

### File format
- **Parquet**: columnar; read by every engine (DuckDB, Spark, BigQuery, Snowflake, Athena, Fabric).
  Measured on the same hour: **96 MB, queries 3–55 ms** instead of ~1.6 s, because a query reads only
  the columns it needs (`type` is 0.09 MB of the file; `payload` is 88%).
- **ORC**: columnar, but a thin ecosystem today (no native DuckDB reader).
- **Avro**: row-based, made for row-at-a-time messaging (e.g. Kafka). No column pruning.
- **Keep JSON only**: every query pays the full parse. Ruled out.

### Table format
- **Plain Parquet folders**: no atomic commits. A write that dies after 3 of 5 files leaves readers
  seeing 3/5 of a day, and a re-run duplicates or deletes data. Fine as a stepping stone only.
- **Apache Iceberg**: atomic commits (snapshots + compare-and-swap of the current-snapshot pointer),
  time travel, schema and partition evolution, hidden partitioning, row-level deletes/MERGE.
  Native managed tables on AWS (S3 Tables) and GCP (BigQuery Lakehouse); Azure Fabric converts to and from it.
- **Delta Lake**: same core guarantees, very mature, strongest with Databricks/Spark and native in Azure Fabric.
  Less universal outside the Databricks/Azure world.
- **DuckLake** (1.0, April 2026): metadata in a SQL database; simple, but young, and a shared catalog in
  the cloud would need a hosted database (cost) or a vendor.

### Catalog (where the current-snapshot pointer lives)
- **A. PyIceberg + SQL catalog in one SQLite file**: no services to run. DuckDB reads the tables.
- **B. Local "mini-cloud"** (S3-compatible store + REST catalog in Docker): DuckDB could also write,
  but two services to run, on an HDD mounted through FUSE.

## Decision

- **File format: Parquet**, because it is columnar (measured 1.6 s → 3–55 ms per hour) and every engine
  reads it. ORC has a thin ecosystem, Avro is for row-at-a-time messaging, and JSON forces every query
  to decompress and parse everything.
- **Table format: Apache Iceberg.** Plain Parquet has no atomic commits. Iceberg and Delta both solve
  that; Iceberg is the most engine- and cloud-neutral, which matters because our cloud is not chosen yet.
- **Catalog: PyIceberg with a SQLite catalog locally (A).** In Module 7, a **managed, serverless** Iceberg
  catalog of the chosen cloud (pay per use). **Never** a self-hosted catalog on an always-on machine,
  neither locally nor in the cloud. Moving catalogs means registering existing metadata, not rewriting data.

## Consequences

- What becomes easier:
  - Queries read only the columns they need; one hour went from ~1.6 s to milliseconds.
  - Writes are all-or-nothing; failed writes leave only invisible orphan files.
  - Time travel and rollback after a bad write; schema evolution when the source adds fields.
  - The same tables can later be read by cloud engines without conversion.
- What becomes harder:
  - More moving parts than plain files: metadata files, snapshots, a catalog file to keep with the table.
  - Locally, **writes go through PyIceberg (Python), not DuckDB SQL** (DuckDB 2.0 writes Iceberg only
    through a REST catalog on object storage). Silver/gold writes will need PyIceberg too, or a decision
    in Modules 3–4.
  - Maintenance jobs are needed: compaction, snapshot expiry, orphan cleanup (ADR-0007).
- Risks we accept (and how we'd notice them going wrong):
  - PyIceberg may not support every operation we need (overwrite by filter, transactions, compaction,
    snapshot expiry). To be verified at the start of Build; a gap would show up immediately as a missing API.
  - The SQLite catalog file is a single point of failure locally. If lost, tables can be re-registered
    from their latest metadata file. It is backed up with the project, not with raw.
  - The tool landscape changes quickly (Iceberg vs Delta convergence). The concepts carry over; the data
    files are Parquet either way.
- When we would revisit this:
  - The chosen cloud (Module 7) strongly favours Delta (e.g. Azure Fabric or Databricks) → new ADR.
  - DuckDB gains local Iceberg writes, making PyIceberg unnecessary.

## How I'd explain this in an interview

Raw JSON costs a full decompress-and-parse on every query, so bronze stores the events once as Parquet,
which is columnar: one hour went from 1.6 seconds to a few milliseconds per query. On top of the Parquet
files I use Apache Iceberg, so every write is an atomic commit and a crashed job never leaves half a day
visible. I chose Iceberg over Delta because it's the most cloud-neutral, and my cloud wasn't chosen yet.
