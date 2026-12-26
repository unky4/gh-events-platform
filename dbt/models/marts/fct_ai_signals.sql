{{ config(materialized='incremental', incremental_strategy='insert_overwrite', partition_by=['day']) }}
-- Transaction fact, one row per event × signal type × tool (ADR-0016, Q1). An event can carry several signals.
with tools as (
    select tool, signal_type, match, pattern from {{ ref('ai_tools') }}
),
actors as (
    select event_id, created_at, day, event_type, repo_id, actor_id, actor_login as value
    from {{ ref('stg_events') }} where {{ day_window('created_at') }}
),
branches as (
    select event_id, created_at, day, 'PushEvent' as event_type, repo_id, actor_id, branch as value
    from {{ ref('stg_push_events') }} where branch is not null and {{ day_window('created_at') }}
    union all
    select event_id, created_at, day, 'CreateEvent', repo_id, actor_id, ref
    from {{ ref('stg_create_events') }} where ref_type = 'branch' and {{ day_window('created_at') }}
    union all
    select event_id, created_at, day, 'PullRequestEvent', repo_id, actor_id, head_ref
    from {{ ref('stg_pull_request_events') }} where head_ref is not null and {{ day_window('created_at') }}
),
trailers as (
    select event_id, created_at, day, 'PushEvent' as event_type, repo_id, actor_id, message as value
    from {{ ref('stg_push_commits') }} where message is not null and {{ day_window('created_at') }}
),
bodies as (
    select event_id, created_at, day, 'PullRequestEvent' as event_type, repo_id, actor_id, body as value
    from {{ ref('stg_pull_request_events') }} where body is not null and {{ day_window('created_at') }}
),
matched as (
    {% for rel, kind in [('actors', 'actor'), ('branches', 'branch'), ('trailers', 'trailer'), ('bodies', 'pr_body')] %}
    select s.event_id, s.created_at, s.day, s.event_type, s.repo_id, s.actor_id, t.signal_type, t.tool
    from {{ rel }} s join tools t on t.signal_type = '{{ kind }}' and {{ ai_signal_match('s.value') }}
    {% if not loop.last %}union all{% endif %}
    {% endfor %}
)
select distinct event_id, created_at, day, event_type, repo_id, actor_id, signal_type, tool
from matched
