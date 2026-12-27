# 0022. Data quality strategy: what blocks, what warns, and a per-hour reconciliation

- **Status:** Accepted; superseded in part by [0023](0023-dq-hourly-spike-and-commit-history.md) (hourly upper limit, nightly day selection)
- **Date:** 2026-12-27
- **Module:** 6

## Context

- **A green run is not correct data.** Dagster reports success when no exception is raised. A deleted file, a
  transform that silently drops a type, or a stale bronze hour all finish green.
- **Checks we already have, at write time:**
  - ingest: gzip and size validation, retries, quarantine of the hour, missing-hours handling (ADR-0002…0005)
  - bronze: rows per file = the manifest's `line_count`, blocking (ADR-0010); invalid JSON lines quarantined; SHA-keyed staleness (ADR-0008)
  - silver: tiered audit (ADR-0012); invariants block (rows add up to bronze's, unique ids, per-type tables match `events`), drift warns or errors; dedup counts (ADR-0013)
  - gold: 31 dbt tests, all at the default severity `error`
- **Gaps:**
  - nothing re-checks the data *after* it is published
  - no volume or freshness monitoring
  - no single place to answer "is hour X complete?"
  - no written rule for which checks block
- **Facts from the backtest** (manifest line counts, every hour 2015–2025):
  - *Natural variation:* the quietest hour of the day has 0.61× the busiest hour's median. Sunday has 0.67× Wednesday's.
  - *Alert counts per year* against "the same hour-of-week, median of the previous 4 weeks":

    | Rule | Alerts per year |
    |---|---|
    | hourly, outside ±40% | ~300 |
    | hourly, <30% or >3× | ~40 |
    | **hourly, <10%** | **~15** |
    | **daily, <50% or >2×** | **~4 days** |
    | robust z-score, \|z\|>4 | ~520 |

  - *Real incidents the hourly <10% rule finds:* hours with 1 event (2015-01/02); 478 vs 153,903 (2025-10-14 05h); 489 vs 147,097 (2024-08-14 23h); 155 hours in 2025.
  - *Slow decline:* in 2026 the volume fell from ~150k to ~3.6k events/hour (Sep–Dec). The daily rule flagged it from 2026-08-18 for 49 days. After that the 4-week baseline had caught up and the alerts stopped.

## Options considered

### Volume rule
- **A. Ratio to the same hour-of-week (4-week median), two tiers, plus a long-term check.** Easy to explain. The thresholds come from the backtest.
- **B. Robust z-score (median and MAD).** More "statistical". In the backtest it raised more alerts (~520/yr), not fewer.
- **C. Anomaly-detection tooling** (Prophet, Elementary, Monte Carlo). Built for thousands of tables. Overkill for one source.

### Run metadata
- **A. One shared `runs` table written by every layer.** The textbook answer, but it rewrites logging in three layers.
- **B. Keep each layer's records, plus one per-hour reconciliation table that joins them.** No new logging code in the layers. The table feeds the health panel and the README.
- **C. Dagster's run history only.** Easiest, but it isn't our source of truth (ADR-0018) and can't be joined with the data.

### dbt in gold
- **Full write–audit–publish:** build marts into a staging branch, test there, then publish. Readers never see a failing model.
- **dbt severities only:** an `error` test skips everything downstream. The failing model itself is already live.

## Decision

**The rule: block when our data is wrong; quarantine bad rows; warn when the source is unusual.** A block stops
the partition and everything downstream of it (stale but correct beats fresh but wrong). A gap at the source never
blocks.

| Check | Where | Severity |
|---|---|---|
| Damaged gzip or wrong size | ingest | retry, then quarantine the hour (exists) |
| Bronze rows + bronze quarantine ≠ raw `line_count` | bronze write | **block** (exists) |
| Invalid JSON line | bronze write | quarantine the row (exists) |
| Silver rows don't add up to bronze's; `event_id` not unique | silver write | **block** (exists) |
| Missing or uncastable `id`, `type` or `created_at` | bronze write | quarantine the row (exists: bronze parsing already does this, so silver never sees such a row); **block** the batch if an hour's quarantined lines exceed 0.1% and number at least 10 (a parsing bug, not the source). Measured at build: **0 quarantined lines** in every bronze batch and silver day built so far (2015-01-01 → 2018-08, 1,364 days) |
| Source changed shape | silver write | warn or error by share affected (exists) |
| **Hourly volume** below 10% of usual | raw hour (manifest `line_count`) | warn |
| **Daily volume** below 50% or above 2× of usual | bronze day | warn |
| **Long-term volume:** day below 50% of the median day in the 4 weeks around the same date one year earlier | bronze day | warn, **once when a day enters the state and once when it leaves it**, not every day. Backtest: ~2 days/yr in 2016–2025 (15 days in 2021, 6 in 2025); in 2026 it holds from 2026-04-30 on, which a daily alert would repeat 100+ times. At 70% it would be ~12 days/yr; at 30% it misses 2021 and starts only in Aug 2026 |
| **Reconciliation** mismatch (below) | nightly job | mark untrusted → rebuild once → email |
| **Freshness** | sensor (exists, ADR-0020) | unchanged: email when the newest terminal raw hour is more than 3 h old, the newest silver day more than 36 h, gold more than 48 h. Skipped for fixed history (`GH_ORCH_END` set). *Corrected at build: the first draft proposed 2 h / 6 h on gold, which contradicted ADR-0020 and can't be met by daily gold partitions* |
| dbt: unique, not-null on keys, relationships | gold | `error` (skips downstream marts) |
| dbt: accepted values on fields the **source** controls (`int_event_type_daily.event_type`) | gold | `warn` (a new event type is drift). Accepted values on fields *our* SQL derives (`signal_type`, `merged_at_source`) stay `error`: a wrong value is our bug |
| Missing hours (`missing` at the source) | reconciliation table | report, never block (ADR-0005) |

- **"Usual"** is the median of the same hour-of-week over the previous 4 weeks. Days use the same weekday. With
  fewer than 3 of those 4 values present (start of history, a gap), there is no baseline and the check is skipped.
  It is not counted as a pass.
- **Per-hour reconciliation (option B of run metadata).** A nightly Dagster job writes `dq.reconciliation_hourly`,
  an Iceberg table with one row per hour holding `raw_status`, `raw_sha256`, `raw_lines`, `bronze_rows`,
  `bronze_quarantined`, `silver_rows`, `silver_quarantined`, `dropped` (copies removed by dedup), `status`,
  `detail` (why), `rebuild_attempts` and `checked_at`. It checks two equations:
  - **R1 (raw → bronze, exact):** `raw_lines = bronze_rows + bronze_quarantined`, and bronze's `_source_sha256` = the manifest's SHA.
  - **R2 (bronze → silver):** `dropped = bronze_rows − silver_rows − silver_quarantined` must be ≥ 0 for every hour. Per silver day (rows grouped by `created_at`, as silver builds them), bronze − silver − silver quarantine must equal the day's `duplicates dropped` in `silver.audit`. Silver's SHA for the hour must equal raw's. Silver counts by `_source_hour` of the surviving copy. Dedup is per day (ADR-0013), so an exact per-hour count of dropped copies would need a window over bronze, and the day sum gives the same guarantee for far less work.
  - **`status`** is one of: `ok`, `missing_at_source`, `pending` (raw not landed yet and nothing built: normal), `stale` (SHA differs, or a layer isn't built yet: the existing staleness logic will rebuild it), `mismatch` (counts don't add up), `untrusted_after_rebuild`.
- **Mismatch handling:**
  1. Mark the hour `mismatch`.
  2. Request one rebuild of that bronze or silver day through Dagster. Gold follows through ADR-0021.
  3. Re-check the next night. If it still mismatches, set `untrusted_after_rebuild`, send an email (ADR-0020), and stop retrying.
- **Cost:** each night re-checks only hours whose inputs changed since the last check (manifest records,
  bronze/silver snapshot ids), plus a **weekly full sweep**. The sweep reads only the lineage columns, grouped by
  `_source_hour`. Its run time is measured at build.
- **Run metadata:** each layer keeps its own records (manifest, bronze ledger, `silver.runs`/`audit`). The bronze
  and silver steps attach row counts to their Dagster materialisations, so they show in the UI. Lineage is the
  Dagster asset graph plus dbt docs.
- **Mechanics:** checks on a partition are Dagster **asset checks**. Blocking checks use `blocking=True`, so
  downstream assets don't run. Warnings are non-blocking checks that also go to the alert log. Freshness is the
  existing ADR-0020 sensor, off for fixed history.

### Also checked here (promised to Module 6 by earlier ADRs)
- **Gold built from an older silver day** (ADR-0017, ADR-0021's safety net): `int_event_type_daily` stores silver's
  input hash per day. Every reconciliation compares it with silver's current hash and warns with the `gold` command
  to run. A day gold never built counts too.
- **Rescued unknown fields** (ADR-0008, until now only logged): `bronze_day` records the count and warns.
- **Event ids on more than one day** (ADR-0013): the weekly full sweep counts them and warns (source drift).
- Not here: per type × action daily coverage and the gold coverage table (ADR-0012) belong with the health panel
  (Module 10). Dagster's view vs the lake's state (ADR-0018) is already compared by the hourly `reconcile_job`.

### Build notes
- Volume runs on the manifest's `line_count` (exactly raw = bronze + quarantine by R1), so it needs no Spark:
  `gh-dq volume --day D` prints the verdicts. Checked on real days: 2025-10-14 has hours of ~500 events against a
  usual ~155,000; 2026-04-30 is where the long-term state is entered.
- A repair forces silver (`force=True`): deleted silver rows leave silver's input hash unchanged, so the normal
  staleness logic would skip the day.
- First run on the dev lake (2015-01-01 → 10): 240 hours `ok`, 0 cross-day duplicates, gold current, ~30 s.

### Challenge scenarios (and what happens)
- **A raw hour is re-downloaded with a new SHA, bronze not yet rebuilt:** counts may still match, but the SHA
  differs → `stale`, not `mismatch`. The existing SHA reconciliation (ADR-0008) rebuilds it. No email.
- **Someone deletes part of a silver day by mistake:** that night R2 finds the gap → `mismatch` → one rebuild
  from bronze → `ok`. Iceberg snapshot history shows when the rows went missing.
- **A transform bug drops every ReleaseEvent:** the silver write-time invariant (rows add up) blocks the publish.
  If a bug got past it, R2 would catch it that night, and because the rebuild uses the same code it would end in
  `untrusted_after_rebuild` and an email, not a retry loop.
- **A truncated raw file:** gzip validation fails → retries → the hour is quarantined → that bronze day is blocked
  (seen in the Module 5 break-it).
- **A missing hour at the source:** `missing_at_source` in the table and on the health panel. The day still builds.
- **A 10× spike** (a bot storm, or the source replaying an hour): volume warns and the data is published. A replay
  would also show as `duplicates dropped` in the silver audit.
- **Freshness during the historical rebuild:** off, because `GH_ORCH_END` fixes the history. Otherwise it would
  be red for days and teach us to ignore it.

## Consequences

- What becomes easier: "is 2019 complete?" is one query. The health panel and the README results read the same
  table. A deletion or a stale hour is found within a day even when no run touches it.
- What becomes harder: one more nightly job and one more table to maintain. The warning thresholds need
  re-tuning when the source changes regime.
- Risks we accept (and how we'd notice them going wrong):
  - **No full WAP on gold** (known compromise): a mart that fails an `error` test is already live until it is
    fixed. Its downstream marts are skipped. Accepted because gold rebuilds from silver in minutes and has few
    readers. Revisit if the dashboard gets real users.
  - **R2 is exact per day, not per hour:** a copy dropped in one hour and an extra row in another hour of the same
    day would cancel out. This needs two bugs at once, and R1 plus the write-time invariants still hold.
  - **Warnings can be ignored.** About 20 a year by design. If they become noise, raise the thresholds here, with
    a new backtest, rather than muting them.
- When we would revisit this: many more sources (move to a shared `runs` table or a DQ tool such as Soda or
  Elementary), real dashboard users (WAP on gold), or a weekly sweep that takes longer than an hour.

## How I'd explain this in an interview

Checks that mean our own data is wrong, like counts that don't add up or duplicate keys, block the pipeline, so
downstream tables stay stale but correct. Checks that mean the source is unusual, like volume drops or schema
drift, only warn, because GitHub having a quiet hour isn't a bug. Every night a per-hour reconciliation recounts
raw → bronze → silver from the published tables, and a mismatch is rebuilt once from immutable raw, then sent to a
human if it persists. I set the volume thresholds by backtesting ten years of hourly counts: ±40% would have meant
300 alerts a year, so I compare each hour with the same hour-of-week and alert at levels that fire about 20 times a
year.
