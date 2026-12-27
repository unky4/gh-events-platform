# Requirements

- **Status:** Accepted. Output of the Module 0 discussion, 2026-12-20
- **Related:** [ADR-0001 Scope](decisions/0001-scope.md)

## Purpose

> The purpose is to build an ELT based platform where we ingest GitHub's public event archive. Then use it to answer
> questions on how visible AI-agent activity on GitHub has grown, and whether its adoption is associated with faster
> responses to raised issues.

## Business questions

All metrics are keyed on stable ids (`repo_id`, `actor_id`), never on names, which change.

### Q1. How has visible AI-agent activity grown?

- **Metric:** share of events, and share of active repos, that carry a visible AI signal.
- **Grain:** month × AI tool × event type.
- **AI signals:** AI bot as the actor (e.g. `claude[bot]`, `cursor[bot]`), AI branch prefix
  (`claude/`, `codex/`, `copilot/`…), AI commit trailer (`Co-Authored-By: Claude`…), AI mention in a PR description.
- **Window:** ~2023 → end of trusted data.
- **Caveats:** a **lower bound**. AI used locally without a signature is invisible. The available
  signals change by era (commit messages disappear Oct 2025; pushes disappear in late 2026), so the
  definition must be documented per era.

### Q2. How quickly do issues get a response?

- **Metric:** median time from issue opened to first comment by someone other than the issue author.
  Published in two variants: **any responder** and **human only** (bot accounts excluded).
- **Grain:** repo × month.
- **Window:** 2015 → end of trusted data.
- **Caveats:**
  - Only real issues count. Comments on pull requests (the `issue.pull_request` key, ~65% of IssueCommentEvents) are excluded.
  - Unanswered issues stay in the denominator. The "opened" events are needed, otherwise survivorship bias.
  - "Maintainer" responses are only identifiable while `author_association` exists (gone in 2026).
  - "Human" means "not a bot account". A human writing with AI help counts as human.

### Q3. Is AI-agent adoption associated with faster human responses?

- **Metric:** Q2's human-only response time before vs. after a repo's first visible AI signal,
  compared with similar repos that never showed one (difference-in-differences style).
- **Grain:** repo × month (Q1 and Q2 must share it).
- **Window:** AI era within the trusted window.
- **Caveats:** association, not causation: selection (adopting repos differ), time trends,
  invisible AI use. Uses human-only responses, because counting bot replies would make the answer true by construction.
- **Role note:** the platform makes Q3 answerable; the statistical analysis itself is a light demo, not the product.

## Data windows

| Window | Range | Meaning |
|---|---|---|
| **Ingestion** | 2015-01-01 → live | Every hour is landed in raw, healthy or not |
| **Trusted analysis** | 2015-01-01 → ~2026-02-28 (to confirm with full-day profiling) | Metrics are published only for trusted hours. Outside it they show as NULL/"untrusted" |

Trust is decided per hour by data quality checks (volume **and** per-event-type counts). A
total-volume check alone misses the Mar–Aug 2026 break, when pushes stayed normal and all other types fell ~99%.

## Freshness

- **Target:** hour H is queryable by **~H+1:15 UTC**. GH Archive publishes hour H at ~H+1:05.
- **Mode:** hourly micro-batch, running **live** in the cloud on the real feed. Missed hours are caught up automatically.
- The monthly metrics only need daily. Hourly is chosen to match the source (one file = one run) and to catch source breakage within an hour (see ADR-0001).

## Consumers

- A small public dashboard (Module 10):
  - **Analytics:** Q1–Q3 over the trusted window.
  - **Source health panel:** live events per hour per type, with degraded hours flagged.
- The dashboard reads small pre-aggregated tables, never the raw or detailed tables, so visitors generate no query cost.

## Budget and resources

- **Cloud:** ≤ **$10/month**, hard ceiling. A budget alert is in place before the first resource is
  created. **Hard caps enforce the limit:** BigQuery maximum bytes billed. Alerts only notify.
- **Local:** ~10 TB HDD for raw history (full 2015–2026 ≈ 4.8 TB compressed) and the historical backfill. ~1.3 TB SSD for working data.
- **No always-on local machine.** The learner's PC is not turned into a 24/7 server: local runs happen while it is
  on, and the pipeline catches up from its state after the PC was off. *(Clarified 2026-12-27: this constraint was
  always about the local machine. An always-on cloud service is acceptable if it stays within the cloud budget.)*

## Out of scope

- Pre-2015 data: older schema. A possible stretch goal.
- Repo language or other enrichment from other GitHub APIs.
- Streaming / sub-hour freshness.
- Causal claims about AI.
- LLM classification of comment text (possible later; the raw comment text is kept, which allows it).
