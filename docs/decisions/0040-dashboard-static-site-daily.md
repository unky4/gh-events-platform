# 0040. Dashboard: a static Quarto site on GitHub Pages, built daily from the serving tables; the health page is daily too

- **Status:** Accepted (2027-01-02)
- **Date:** 2027-01-02
- **Module:** 10

## Context

- `requirements.md` asks for a small public dashboard with two parts:
  - **analytics:** Q1–Q3 over the trusted window;
  - **source health:** events per hour per type, with degraded hours flagged.
- **Visitors must generate no query cost.** The dashboard reads small pre-aggregated tables, never the lake.
- **The back half already exists.** After gold and DQ pass, the daily job exports four small Parquet tables to
  `serving/<table>/run=<id>/` and then writes a one-object `LATEST` pointer, so a reader never sees half an export
  (ADR-0022, `cloud.py`). The data bucket blocks all public access (ADR-0030).
- The budget is ≤ $10/month (ADR-0033). No credentials are long-lived: CI reaches AWS only through GitHub OIDC
  (ADR-0038).
- **Nothing in the data changes faster than daily.** Gold and the serving tables are rebuilt once a day; the
  published Q1–Q3 months don't change at all.
- Facts checked on 2027-01-02:
  - Streamlit Community Cloud apps sleep after 12 hours without traffic; it can't be configured and there's no paid tier
    to stop it.
  - GitHub Pages is free: sites up to 1 GB, a soft bandwidth cap of ~100 GB/month, no billing.
  - **Evidence (the first choice) no longer builds static sites.** Its current version renders pages on a server
    (`evidence serve`, querying a warehouse at runtime) or on its hosted service with logins. It has no local Parquet
    or DuckDB source. The static generator survives only as "Legacy Evidence" (npm, last release 2026-02).
  - Quarto is active (v1.11.10, 2026-12-21), open source (Posit), renders to static HTML, and has official GitHub
    Pages actions. Observable Framework's last release was 2026-04.

## Options considered

### The dashboard

- **A. A static site on GitHub Pages, built by a GitHub Action.**
  - How it works: the Action reads the serving files (OIDC, read-only role), renders the pages with the data baked
    in, and publishes a static website.
  - Pros: $0. Opens instantly, no login. No keys anywhere. A million visits cost nothing and never touch AWS. Pages
    live in git and go through PRs and CI like the dbt models.
  - Cons: data is frozen at build time.
  - **Which tool builds it:**
    - **Legacy Evidence** (SQL + Markdown): frozen by its vendor, Node dependencies will rot.
    - **Quarto dashboard** (Markdown + Python cells, run at render time; DuckDB reads the Parquet, Plotly draws
      interactive charts): active, Python end to end, no Node. No ad-hoc queries in the browser, only hover, zoom
      and toggles.
    - **Observable Framework** (Markdown + JavaScript, DuckDB in the browser): the most flexible, but JavaScript-heavy
      and its releases have slowed.
- **B. Streamlit Community Cloud.**
  - How it works: a Python app, hosted free, reads S3 on each visit.
  - Pros: Python (familiar), live on each visit.
  - Cons: **sleeps after 12 h idle**, so a recruiter's first click lands on a wake-up screen and a wait. It needs a
    long-lived AWS key stored in Streamlit, or a public serving prefix, which undoes ADR-0038's no-keys rule. Very
    common in portfolios.
- **C. Charts rendered by CI as images in the README.**
  - Pros: nearly nothing to build.
  - Cons: static pictures, not a dashboard.
- **Ruled out:** a BI server (Metabase, Superset) or a warehouse dashboard (e.g. Databricks). Both need always-on
  compute, and on a warehouse every viewer's click runs a billed query.

### How live the health page is

- **A. Daily.** The daily job exports one more serving table (health); the site builds once a day.
  - Up to ~1 day behind. One data path, no new moving parts.
- **B. Hourly for volume and freshness, daily for the rest.** The Action also builds hourly and reads the recent
  per-hour manifest files.
  - Freshness and volume ~1 h behind. Free Actions minutes, ~$0.10–0.40/month of S3 reads.
  - Cons: a second data path that reads operational files directly, bypassing the serving layer; another IAM scope.
    GitHub's scheduled workflows are best-effort (late or skipped at busy times), and they're disabled after 60 days
    without repo activity, so the page could freeze silently.

## Decision

- **Dashboard: A, built with Quarto.** A Quarto dashboard, rendered by a GitHub Actions workflow and published to
  GitHub Pages. Python reads the serving Parquet with DuckDB; Plotly charts carry their data into the page.
  - The workflow assumes a **new read-only OIDC role** that can read only `serving/` (the `LATEST` pointers and the
    runs they name). It follows ADR-0032's one-role-per-job rule.
  - It runs **daily on a schedule after the daily job**, and on every merge to `main` that changes the dashboard.
    It publishes from `main` only.
- **Health page: daily (A).** The daily job exports two new serving tables, each with one grain and the same
  `LATEST` pointer as the others:
  - `health_hourly`, one row per source hour: raw status, lines, landed-at and lag (manifest); reconciliation status
    (`dq.reconciliation_hourly`); volume verdict and baseline; whether the hour is trusted (ADR-0035);
  - `health_type_hourly`, one row per hour × event type: event counts from silver.
  - They cover every hour the cloud holds, the healthy window **and** the live days, so healthy and degraded appear
    side by side (~3,600 hours, ~58k rows).
  - **Health is exported even when the DQ gate blocks the Q1–Q3 export.** It describes the pipeline, and it stays
    true when the data is bad. Gating it would freeze the page on the last good day and hide the bad news it exists
    to show. Q1–Q3 stay gated.
  - **Volume verdicts are persisted** in a new `dq.volume_hourly` table, computed by the daily job. Found while
    building: the volume checks ran only in local Dagster, so **the cloud had no volume check at all**. This closes
    that gap.
  - **Volume is also shown as a % of the healthy-window level** for the same hour of the week. The hourly check
    compares against the previous 4 weeks, which are degraded too, so the live feed reads as "ok": normalisation of
    deviance (Module 3).
- **Every page shows "data as of" and "site built at"**, plus the newest hour in the lake, so a stale page never
  looks fresh.

## Consequences

- **What becomes easier:**
  - a public link for the README and CV that opens instantly;
  - zero running cost, and no way for visitors to spend money;
  - dashboard changes are reviewed like code.
- **What becomes harder:**
  - the page is at best a day old;
  - a new tool (Quarto) to keep working in CI;
  - the charts are what the pages draw: a visitor can't write their own query.
- **Risks we accept (and how we'd notice them going wrong):**
  - **A frozen page.** A missed schedule or a failed build leaves yesterday's site up. Mitigations: the "site built
    at" stamp is visible; a failed workflow emails the repo owner; a serving export the DQ gate blocked keeps the last
    good data (by design).
  - **The tool changes under us** (it happened once already, with Evidence). The pages are SQL over Parquet plus a
    few Plotly calls, so moving them to another tool is small.
  - **Someone hammers the page.** GitHub may throttle above ~100 GB/month. It can't bill.
  - **Health built from a broken run.** It is exported without the DQ gate, so if the daily job fails before the
    export, the page keeps yesterday's health. The "data as of" stamp shows it.
- **When we would revisit this:**
  - if someone needs health under an hour old → option B, added without changing A;
  - if the dashboard needs per-user data or logins → a hosted BI tool with a read replica, not the lake.

## How I'd explain this in an interview

The dashboard is a static website built once a day from a handful of small, pre-aggregated tables, so viewing it costs
nothing and can't touch the data platform. I chose daily over hourly because nothing in the data changes faster than
daily, and the real hourly health check is the pipeline's own freshness alert. Monitoring alerts people; dashboards
inform them.
