# Gold layer (dbt)

The gold layer is a dbt project that runs on Spark (dbt-spark, session mode) and writes Iceberg tables into the same catalog as
bronze and silver. Design: [ADR-0015](../docs/decisions/0015-gold-on-dbt-spark.md) (engine),
[ADR-0016](../docs/decisions/0016-gold-model-grain-and-dimensions.md) (grain, SCD2, metric definitions),
[ADR-0017](../docs/decisions/0017-gold-incremental-strategy-and-tests.md) (incremental strategy, tests).

```
pip install -e ".[gold]"
dbt/gold.sh dev-refresh                       # copy the real catalog into data/dev-lakehouse (dev gold on the SSD)
dbt/gold.sh dev build --vars '{start_day: 2024-03-13, end_day: 2024-03-16}'   # backfill a date range
dbt/gold.sh dev build                         # routine run: 2-day lookback anchored on each table's latest day
dbt/gold.sh dev test --select "test_type:unit"
dbt/gold.sh prod build                        # the real lakehouse
```

`gold.sh` sets the lakehouse path and the Spark scratch directory, which goes on the SSD, never `/tmp`. It also turns off dbt's usage tracking.

## Layers

| Layer | Materialisation | Contents |
|---|---|---|
| `staging/` | views | one per silver table: column selection, `day`, no logic |
| `intermediate/` | incremental, day partitions | compact observations: names per id per day, bot accounts, events per type per day |
| `marts/` | facts incremental, dims and marts daily tables | the star schema and the Q1–Q3 marts |

## Tables and their grain

| Table | One row = |
|---|---|
| `fct_events` (view) | one event |
| `fct_ai_signals` | one event × AI signal type × tool |
| `fct_repo_daily_activity` | one repo × day with at least one event (sparse) |
| `fct_issues` | one issue (not a PR), accumulating snapshot |
| `fct_pull_requests` | one pull request, accumulating snapshot |
| `dim_repo`, `dim_actor` | one name version of one repo / actor (SCD2: `version`, `valid_from`, `valid_to`, `is_current`, current name) |
| `dim_date` | one calendar day |
| `mart_q1_ai_monthly` | month × tool × event type (with `any` / `all` rollups) |
| `mart_q2_issue_response_monthly` | repo × month of opening |
| `mart_q3_repo_month` | repo × month |

Facts join dimensions on ids only, never on names. To join a fact to the name version that was valid at the time:
`f.repo_id = d.repo_id and f.created_at >= d.valid_from and (f.created_at < d.valid_to or d.valid_to is null)`.

## Tests

- Data tests (`dbt build`): grain keys, SCD2 validity, relationships to dimensions, accepted values, and a
  silver↔gold reconciliation of events per day. On the big facts they can be limited with `--vars '{test_from_day: …}'`;
  `--vars '{full_tests: true}'` reconciles every day.
- Unit tests (`models/marts/_unit_tests.yml`): renames, including a rename within the same second; the issue response
  rules (author, bot, human, PR comments, missing `opened` event); a late reply merging into an old issue.

## First build in a new schema

The incremental unit test needs the target table to exist, so a brand-new schema fails its first `build`.
Create empty tables first: `./gold.sh dev run --empty --vars '{start_day: …, end_day: …}'`, then `build`.

## Scratch runs and fixtures

`GH_DBT_SCHEMA` (default `gold`) and `GH_DBT_SILVER_SCHEMA` (default `silver`) point a run at other schemas,
e.g. a small copy of silver in `breakit_silver` written to `breakit_gold`, without touching dev gold.
The dev catalog reads prod's bronze/silver metadata, which prod prunes after each commit:
run `./gold.sh dev-refresh` when dev fails with "Failed to open input stream … metadata.json".

## Viewing the structure (lineage)

`./gold.sh dev docs generate --static` writes `target/static_index.html`: one file, open it in a browser.
It shows every model, its columns, tests and SQL; the graph icon (bottom right) shows the lineage DAG
from silver sources through staging and intermediate to the marts. `./gold.sh dev docs serve` does the same
on http://localhost:8080.
