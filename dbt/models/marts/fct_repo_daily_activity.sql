{{ config(materialized='incremental', incremental_strategy='insert_overwrite', partition_by=['day']) }}
-- Periodic snapshot, SPARSE: one row per repo × day with at least one event (ADR-0016).
-- A missing row means no activity that day. Events without a repo (degraded 2026 data) are not counted here. n_distinct_actors is not additive across days.
-- n_prs_merged is NULL when merge status is unknown (closed PRs without merge info and no `merged` action:
-- the late-2025 coverage gap), never 0.
with ev as (
    select repo_id, day,
           count(*) as n_events,
           count_if(event_type = 'PushEvent') as n_pushes,
           count_if(event_type = 'WatchEvent') as n_stars,
           count_if(event_type = 'ForkEvent') as n_forks,
           count_if(event_type = 'IssueCommentEvent') as n_issue_comments,
           count(distinct actor_id) as n_distinct_actors
    from {{ ref('stg_events') }}
    where repo_id is not null and {{ day_window('created_at') }}
    group by repo_id, day
),
pr as (
    select repo_id, day,
           count_if(action = 'opened') as n_prs_opened,
           count_if((action = 'closed' and is_merged) or action = 'merged') as n_merges_seen,
           count_if(action = 'closed' and is_merged is null) as n_closed_unknown,
           count_if(action = 'merged') as n_merged_actions
    from {{ ref('stg_pull_request_events') }}
    where {{ day_window('created_at') }}
    group by repo_id, day
),
iss as (
    select repo_id, day, count_if(action = 'opened') as n_issues_opened
    from {{ ref('stg_issues_events') }}
    where {{ day_window('created_at') }}
    group by repo_id, day
)
select
    ev.repo_id, ev.day, ev.n_events, ev.n_pushes, ev.n_stars, ev.n_forks, ev.n_issue_comments,
    coalesce(iss.n_issues_opened, 0) as n_issues_opened,
    coalesce(pr.n_prs_opened, 0) as n_prs_opened,
    case when pr.n_closed_unknown > 0 and pr.n_merged_actions = 0 then null
         else coalesce(pr.n_merges_seen, 0) end as n_prs_merged,
    ev.n_distinct_actors
from ev
left join pr on pr.repo_id = ev.repo_id and pr.day = ev.day
left join iss on iss.repo_id = ev.repo_id and iss.day = ev.day
