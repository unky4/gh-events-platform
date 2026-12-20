# Curriculum

Eleven modules. Modules 0–6 run **entirely on your laptop** (free). Module 7 moves to the
cloud. Each module follows the loop in `AGENTS.md`: Discuss → Propose → Challenge →
Decide (ADR) → Build → Break it → Reflect.

Rough time per module: 1–2 weeks part-time. Don't rush Modules 1–4: they are the core
of almost every DE interview.

---

## Module 0 — Scoping and data exploration

**Learning goals**
- Get a feel for the raw data before designing anything.
- Estimate volume and cost from real measurements.
- Learn why real teams start from requirements (questions, freshness, budget), not tools,
  and what typical requirements look like.

**Suggested topic order (explore first, decide later)**
1. What GH Archive is and what one raw event looks like (download a file together, look at it)
2. Event types and how payloads differ (and change across years)
3. How big the data is: measure a few hours from different years, extrapolate to a month / full history
4. What that costs: local disk, cloud storage, query costs, with real numbers
5. What analytical questions this data could answer (the AI suggests examples, the learner picks and shapes them)
6. Freshness: what "hourly" vs "daily" really costs in money and complexity
7. Scope: how much history and which event types

**Deliverables (produced together at the end of the discussion, not upfront)**
- Exploration script/notebook used in topics 1–3
- A volume and cost estimate with real numbers
- `docs/requirements.md`: the chosen questions, freshness target, budget, history scope
- ADR-0001: scope

**Learner does:** chooses the questions, freshness and scope, and can explain why.
**Agent may write:** the exploration and profiling scripts (walked through together), and drafts
of the documents from the discussion, for the learner to edit.

**Done when:** you can state, with numbers, how big the data is, what you'll build, and what you won't.

---

## Module 1 — Ingestion and the raw zone

**Learning goals**
- Idempotency, resumability, checkpointing / state tracking
- Backfill vs incremental loads
- Immutable raw zone; object-storage key design
- Retries, backoff, handling missing or empty source files

**Deliverables**
- Ingestion code that downloads hourly files into a raw zone, for any date range
- A way to know which hours are done, failed or missing (manifest/state)
- Tests with fixtures, including failure cases
- ADR(s): raw zone layout and key naming; state tracking approach

**Learner writes:** the idempotency/state logic, key naming, retry policy.
**Agent may write:** CLI, HTTP client boilerplate, test fixtures.

**Done when:** you can kill the backfill at any point, rerun it, and end with exactly one
correct copy of every available hour, plus a list of hours that genuinely don't exist.

---

## Module 2 — Storage layout and table formats

**Learning goals**
- Row vs columnar formats; why Parquet
- Partitioning and its trade-offs; the small-files problem; file sizing; compaction
- What a table format (Iceberg/Delta) adds: atomic commits, schema evolution, time travel, MERGE
- Catalogs

**Deliverables**
- A bronze table (raw events, minimally parsed) in a table format
- Partitioning and file-size choices backed by measurements
- ADR(s): file format, table format, partition scheme, catalog

**Learner writes:** partitioning and write logic. **Agent may write:** catalog setup config.

**Done when:** you can explain how a query for "all events on 2024-03-05" avoids reading other days,
and why your files are the size they are.

---

## Module 3 — Bronze → silver: parsing, schema evolution, dedup

**Learning goals**
- Medallion architecture (bronze/silver/gold) and why layers exist
- Parsing nested, polymorphic JSON; schema-on-read vs schema-on-write; data contracts
- Schema drift and evolution over 10+ years of data
- Deduplication; event time vs processing time; late data
- Choosing a compute engine for the data size

**Deliverables**
- Silver tables: a typed common event table + per-type tables for the event types in scope
- Dedup and late-data handling that's idempotent
- Handling for unknown/changed fields that doesn't silently drop data
- ADR(s): compute engine; silver schema; dedup key and strategy; schema drift policy

**Learner writes:** parsing/flattening logic, dedup/MERGE logic, drift policy.
**Agent may write:** type mappings boilerplate, fixtures for odd records.

**Done when:** reprocessing any day produces identical silver output, and a new unknown field
in the source is detected and reported, not silently lost or crashing the pipeline.

---

## Module 4 — Data modelling and dbt

**Learning goals**
- Dimensional modelling (Kimball): facts, dimensions, grain, conformed dimensions
- Slowly changing dimensions (Type 1 vs Type 2): repos and users get renamed
- Fact types: transaction, periodic snapshot, accumulating snapshot
- dbt: models, sources, refs, incremental models, tests, docs, snapshots

**Deliverables**
- A dbt project: staging → intermediate → marts
- `dim_repo`, `dim_actor` (SCD2), `dim_date`, at least one transaction fact, one periodic
  snapshot (e.g. daily repo activity) and one accumulating snapshot (e.g. PR lifecycle)
- Marts that answer the Module 0 questions
- ADR(s): grain of each fact; SCD strategy; incremental strategy

**Learner writes:** all model SQL, grain decisions, SCD logic. **Agent may write:** `dbt_project.yml`, profiles, docs stubs.

**Done when:** every mart has a stated grain, tests pass, and the Module 0 questions are answerable with simple queries.

---

## Module 5 — Orchestration

**Learning goals**
- DAGs, dependencies, scheduling, partitions
- Retries, timeouts, alerting, SLAs
- Backfills through the orchestrator
- Task-based vs asset-based orchestration

**Deliverables**
- The whole pipeline (ingest → bronze → silver → dbt) running in an orchestrator, locally
- Hourly schedule plus a documented backfill procedure
- ADR(s): orchestrator choice; partitioning in the orchestrator; failure/alert policy

**Learner writes:** the graph design, partition mapping, retry policy. **Agent may write:** project scaffolding, Docker setup.

**Done when:** you can backfill a week through the UI/CLI, a failed hour is retried and
then alerts, and downstream steps wait correctly.

---

## Module 6 — Data quality and observability

**Learning goals**
- Types of checks: schema, uniqueness, completeness, freshness, volume anomalies, referential integrity
- Where to check (ingest vs transform vs serve); blocking vs warning checks
- Reconciliation against the source
- Lineage and run metadata

**Deliverables**
- Checks at each layer; volume and freshness monitoring
- A reconciliation: events per hour in silver vs raw
- ADR(s): DQ strategy; what blocks the pipeline vs what warns

**Learner writes:** the rules and thresholds. **Agent may write:** wiring and reporting.

**Done when:** you can inject five kinds of bad data and the pipeline catches each one in the right place.

---

## Module 7 — Cloud and infrastructure as code

**Learning goals**
- Object storage, warehouse/query engine, compute options in the cloud
- Terraform: state, modules, plan/apply; IAM and least privilege; service accounts
- Cost controls: budgets, query caps, lifecycle rules
- Moving local → cloud without rewriting everything (abstractions you hopefully built earlier)

**Deliverables**
- Terraform for all cloud resources
- The pipeline running in the cloud on a scoped history window
- Budget alerts and query caps in place **before** any data is loaded
- `docs/costs.md`: actual monthly cost with breakdown
- ADR(s): cloud provider/services; compute model; IAM design; cost guardrails

**Learner writes:** resource design, IAM policy. **Agent may write:** Terraform syntax after the design is agreed.

**Done when:** `terraform destroy` + `apply` recreates the platform, and the monthly bill is known and small.

---

## Module 8 — CI/CD and testing

**Learning goals**
- Test pyramid for data: unit, integration, data tests
- CI for data projects: lint, tests, `dbt build` on fixtures, `terraform plan`
- Environments (dev/prod), deployment

**Deliverables**
- GitHub Actions running on every PR
- Branch protection on `main`

**Learner writes:** test cases. **Agent may write:** workflow YAML.

**Done when:** a PR that breaks a model or a test can't be merged.

---

## Module 9 — Streaming (optional)

**Learning goals**
- Event streams, consumers, offsets, delivery guarantees (at-least-once vs exactly-once)
- Event time, watermarks, windowing, late events
- Micro-batching into a lakehouse table

**Deliverables**
- A consumer for a live public stream (Wikimedia recent changes, or Bluesky Jetstream)
- Landing into the lakehouse with correct dedup; a windowed aggregate
- ADR(s): source; broker or not; delivery guarantee; sink strategy

**Done when:** you can restart the consumer and lose nothing and double-count nothing (and can prove it).

---

## Module 10 — Serving and the write-up

**Learning goals**
- Presenting technical work for recruiters and interviewers
- Communicating trade-offs and limitations honestly

**Deliverables**
- README with an architecture diagram, key decisions (linked to ADRs), results, costs, limitations
- A small dashboard or set of example queries answering the Module 0 questions
- A 5-minute walkthrough script for interviews

**Done when:** someone who has never seen the project understands it in 2 minutes from the README.
