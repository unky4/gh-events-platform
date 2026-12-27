# GH Events Platform

A batch (and optionally streaming) data platform built on [GH Archive](https://www.gharchive.org/),
the public record of every GitHub event since 2011.

> 🚧 Work in progress. This README becomes the portfolio front page at the end:
> architecture diagram, design decisions, results, costs and limitations.

## What it does (target)

- Ingests hourly GH Archive files with resumable, idempotent backfills
- Lands raw data immutably, then builds typed, deduplicated lakehouse tables
- Models the data into facts and dimensions (including SCD Type 2 for renamed repos and users)
- Runs on a schedule with an orchestrator, data quality checks and alerting
- Is provisioned with infrastructure as code, on a budget of a few dollars a month

## How this repo was built

This project was built as a guided learning project: each component was discussed,
designed and documented before being implemented.

- `docs/decisions/` — Architecture Decision Records: every major choice, the options
  considered and the trade-offs
- `docs/curriculum.md` — the module plan
- `LEARNING_LOG.md` — progress and lessons learned
- `AGENTS.md` — the rules the AI assistant followed (teaching, not solving)

## Architecture

_Diagram goes here after Module 3._

## Running locally

```bash
python -m venv .venv && .venv/bin/pip install -e '.[dev]'
.venv/bin/pytest                                   # tests use fixtures, never the network

export GH_EVENTS_ROOT=/path/to/lake                # default: ./data/lake (git-ignored)
gh-ingest backfill --start 2024-03-14T00 --end 2024-03-14T23   # resumable, idempotent
gh-ingest live --since 2026-12-01T00               # every due hour up to the latest published one
gh-ingest status                                   # hours per status; lists missing/failed/corrupt/lost
gh-ingest scrub --start 2024-03-01T00 --end 2024-03-31T23      # re-hash files against the manifest
```

Ingestion design: [ADR-0002](docs/decisions/0002-raw-zone-layout-and-write-protocol.md) (raw zone layout,
write-once protocol) and [ADR-0003](docs/decisions/0003-ingestion-state-retries-and-planning.md) (manifest,
retries, planning).

## Orchestration (Dagster, local)

The whole chain runs in [Dagster](https://dagster.io/) as assets: hourly `raw_hour` partitions → daily `bronze_day`
→ daily `silver/*` tables → the dbt gold models
([ADR-0018](docs/decisions/0018-orchestration-with-dagster.md), [ADR-0019](docs/decisions/0019-orchestration-partitions-automation-backfills.md),
[ADR-0020](docs/decisions/0020-orchestration-failure-and-alert-policy.md)).

```bash
.venv/bin/pip install -e '.[dev,gold,orchestration]'
cp .env.example .env                                # optional: SMTP settings for alert emails
orchestration/orchestrate.sh prod adopt             # once: record what the lake already holds (no re-run)
orchestration/orchestrate.sh prod                   # web UI on http://localhost:3000 + daemon, while the PC is on
```

- **No clock schedules for data.** A sensor reads the raw manifest every 10 min and requests every past hour that
  isn't terminal (landed, or confirmed missing at source), oldest first. Live runs and catch-up after the PC was off
  are the same mechanism.
- **Dependency-driven days.** A bronze day builds when all 24 of its hours are terminal, a silver day when bronze
  D-1…D+1 are built (stray events at day edges, ADR-0008), and gold (dbt) after silver changes, using its 2-day lookback.
- **Our state is the truth.** The manifest, Iceberg tables and silver run log stay authoritative. Dagster keeps run
  history, and an hourly reconcile job mirrors runs made with the CLIs.
- **Failures:** transient errors are retried 3× (5 → 10 → 20 min), permanent ones (corrupt file, contract break)
  fail at once, hung attempts are cancelled after 30 min (60 for dbt). After the final retry an alert goes to
  `<root>/logs/alerts.log` and by email. Freshness alerts fire when raw (3 h), silver (36 h) or gold (48 h) goes stale.
- **Concurrency:** pool `spark` = 1 (bronze, silver, dbt and reconcile never overlap: one SQLite catalog, one HDD),
  pool `ingest` = 2 (polite to the source, ADR-0003).

### Backfill procedure

With the orchestrator running:

```bash
orchestration/orchestrate.sh prod backfill 2017-03-01 2017-03-07   # bronze + silver, one run per day, queued
orchestration/orchestrate.sh prod gold 2017-03-01 2017-03-07       # when those are done: dbt once over the range
```

Backfill runs have priority −1, so live runs go first; with `spark` = 1 they run one at a time. The days must be
terminal in raw first (the sensor downloads missing hours on its own). Gold's routine lookback only covers the
newest days, so a backfill of older days needs the explicit `gold` range (ADR-0017). Expect a short extra silver run
per backfilled day: day D is re-checked after bronze D+1 is rebuilt (unchanged input → no rewrite).

## Licence and data attribution

Data from GH Archive (www.gharchive.org), used under CC-BY-4.0.
