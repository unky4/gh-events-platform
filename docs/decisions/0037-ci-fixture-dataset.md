# 0037. CI fixture: a tiny committed raw hour run through the real pipeline (ingest → bronze → silver → dbt)

- **Status:** Accepted (2027-01-01)
- **Date:** 2027-01-01
- **Module:** 8

## Context

- `dbt build` in CI (ADR-0036) needs input: 7 silver tables feed 21 models and their tests. The real lake (204 GB
  on S3, or the HDD locally) is not reachable from CI, not reproducible and far too big.
- Gold runs on **Spark SQL + Iceberg** (ADR-0015), not on a portable SQL dialect.
- Silver's schema evolves under a versioned contract (ADR-0012). A fixture that copies silver's columns by hand can
  fall behind it.

## Options considered

### Option A — the real pipeline on a tiny raw fixture
- How it works: a small GH Archive-shaped `.json.gz` hour is committed under `tests/fixtures/`. CI runs our own
  raw → bronze → silver steps on it into a throwaway local lakehouse (SQLite catalog), then `dbt build`.
- Pros: silver *produces* the fixture tables, so they can't drift from silver's schema. The whole chain is tested
  together.
- Cons: the slowest option (Spark starts for silver and for dbt, maybe 5–8 minutes).

### Option B — silver-shaped fixture files loaded straight into Iceberg
- Pros: faster, and dbt is tested on its own.
- Cons: someone adds a column to silver, the fixture doesn't have it, and CI stays green while prod breaks. Preventing
  that needs an extra schema contract test, which is one more thing to maintain and one more thing that can fail.

### Option C — DuckDB in CI
- Pros: very fast, no Java.
- Cons: a new tool, and a different SQL dialect (dates, `explode`, arrays). CI would test SQL that prod never runs:
  green builds that give false confidence. Rejected.

## Decision

Option A. The fixture is **one raw hour of a few hundred events**, under 1 MB, built from real event payload shapes
plus **hand-made edge-case rows** with synthetic logins and repo names. Each edge case is there for a reason, and
has a test that checks it:

- a bot account → excluded by `int_bot_accounts`;
- a commit and a PR matching the `ai_tools` seed → appear in `fct_ai_signals`;
- a renamed repo and an actor who changed login → the SCD2 dimensions;
- an issue answered, and one never answered → Q2 response time and right-censoring;
- a duplicated event → dedup (ADR-0013);
- events either side of midnight UTC → the day boundary.

Building proves the models **run**; the assertions prove they're **right**. A changed bot rule that lets
`dependabot[bot]` through must turn CI red, so the fixture gets dbt tests or dbt unit tests that name these rows.

A tiny test fixture isn't "raw data" in the sense of AGENTS.md §8: `data/` stays git-ignored, and the fixture is
test input, like any other test data.

## Consequences

- **What becomes easier:** schema drift between silver and gold is caught by construction. The edge-case list doubles
  as documentation of what the platform is known to handle.
- **What becomes harder:** CI time (needs the caches from ADR-0036). A new model or edge case means a fixture row plus
  an assertion.
- **Risks we accept:** the fixture is a frozen sample, so CI can't see GitHub changing its payloads. That's DQ's job
  in prod (ADR-0012, 0022): *CI tests our code against known data; DQ tests real data against our assumptions.*
- **When we would revisit this:** if the CI time becomes a problem (run dbt on a cached silver fixture built by the
  pipeline job, i.e. split A into two jobs); if `dbt-spark` unit tests prove reliable (move fine-grained logic checks
  there).

## Implementation notes (Build, 2027-01-01)

- **The fixture is code, not a binary file:** `tests/fixtures/gold/events.py` holds the events, with a comment on
  each case. `build_lake.py` gzips them into raw hours with manifest records, as ingest would, so a diff of the
  fixture is reviewable and no real GitHub data is committed. Four hours: 2024-03-14 10:00 (v1 payloads);
  2025-12-31 23:00 and 2026-01-01 00:00 (v2); 2026-02-10 12:00 (v2; it sets Q2's horizon, so December publishes and
  January is right-censored). 18 lines → 17 events.
- **Assertions:** five singular dbt tests in `dbt/tests/fixture/`, enabled only by `--vars '{fixture: true}'`. Each
  is a symmetric difference against the expected rows: AI signals, issue responses (bot vs human), the published
  Q2 months, the SCD2 versions and bot flags, dedup and the day boundary.
- **Proven to catch a break:** with the `[bot]` login rule removed from `is_bot`, dim_actor still built and its
  generic tests passed, but `fixture_dimensions` failed.
- **dbt unit tests do work on `dbt-spark`** (three already existed). dbt runs a unit test before its model, and a
  unit test of an incremental model reads the model's table, which a fresh lake doesn't have. So CI runs
  `dbt build --exclude-resource-type unit_test`, then `dbt test --resource-type unit_test`.
- **Measured locally:** about 3 minutes for the whole chain (pipeline + 54 dbt nodes + 3 unit tests), with a 2 GB
  driver and 2 shuffle partitions (`GH_DBT_DRIVER_MEMORY`, `GH_DBT_SHUFFLE_PARTITIONS`; prod defaults unchanged).

## How I'd explain this in an interview

"CI builds a tiny lake from one committed raw hour by running my real ingest, bronze and silver code, then runs the
whole dbt project on it. Because silver produces the fixture tables, they can't drift from silver's schema. The hour
is hand-picked: a bot, an AI-tool commit, a renamed repo, a duplicate, midnight edge cases, and each has a test.
Building proves the models run; the assertions prove they're right."
