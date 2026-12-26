{{ config(materialized='incremental', incremental_strategy='merge', unique_key='issue_id',
          partition_by=['months(opened_at)']) }}
{#
  Accumulating snapshot: one row per issue (not a PR), ADR-0016.
  Only milestones that merge idempotently: earliest / latest time, "ever seen". A new day's events are
  combined with the existing row with least()/greatest(), so re-running a day changes nothing (ADR-0017).
  A response = a comment by someone other than the issue author. Bot = on that comment event, GitHub typed the
  author 'Bot' or the login ends in [bot].
#}
with issue_rows as (
    select issue_id, repo_id, issue_number, issue_author_id as author_id, issue_created_at, created_at as event_at,
           case when action = 'opened' then created_at end as opened_event_at,
           case when action = 'closed' then created_at end as closed_at,
           cast(null as struct<at: timestamp, by: bigint>) as response,
           cast(null as struct<at: timestamp, by: bigint>) as human_response
    from {{ ref('stg_issues_events') }}
    where not is_pull_request and issue_id is not null and {{ day_window('created_at', 'max(last_event_at)') }}
),
comment_rows as (
    select c.issue_id, c.repo_id, c.issue_number, c.issue_author_id as author_id, c.issue_created_at,
           c.created_at as event_at,
           cast(null as timestamp) as opened_event_at,
           cast(null as timestamp) as closed_at,
           case when c.comment_author_id <> c.issue_author_id
                then named_struct('at', c.created_at, 'by', c.comment_author_id) end as response,
           case when c.comment_author_id <> c.issue_author_id
                     and not {{ is_bot('e.actor_login', 'c.comment_author_type') }}
                then named_struct('at', c.created_at, 'by', c.comment_author_id) end as human_response
    from {{ ref('stg_issue_comment_events') }} c
    join {{ ref('stg_events') }} e on e.event_id = c.event_id and e.day = c.day
    where not c.is_pull_request and c.issue_id is not null
      and {{ day_window('c.created_at', 'max(last_event_at)') }}
      and {{ day_window('e.created_at', 'max(last_event_at)') }}
),
new_rows as (
    select issue_id,
           max(repo_id) as repo_id, max(issue_number) as issue_number, max(author_id) as author_id,
           min(opened_event_at) as opened_event_at, min(issue_created_at) as issue_created_at,
           min(event_at) as first_seen_at, max(event_at) as last_event_at,
           min(closed_at) as first_closed_at,
           min(response) as response, min(human_response) as human_response
    from (select * from issue_rows union all select * from comment_rows)
    group by issue_id
),
combined as (
{% if is_incremental() %}
    select n.issue_id,
           coalesce(o.repo_id, n.repo_id) as repo_id,
           coalesce(o.issue_number, n.issue_number) as issue_number,
           coalesce(o.author_id, n.author_id) as author_id,
           least(o.opened_event_at, n.opened_event_at) as opened_event_at,
           least(o.issue_created_at, n.issue_created_at) as issue_created_at,
           least(o.first_seen_at, n.first_seen_at) as first_seen_at,
           greatest(o.last_event_at, n.last_event_at) as last_event_at,
           least(o.first_closed_at, n.first_closed_at) as first_closed_at,
           least(case when o.first_response_at is not null
                      then named_struct('at', o.first_response_at, 'by', o.first_responder_id) end,
                 n.response) as response,
           least(case when o.first_human_response_at is not null
                      then named_struct('at', o.first_human_response_at, 'by', o.first_human_responder_id) end,
                 n.human_response) as human_response
    from new_rows n
    left join {{ this }} o on o.issue_id = n.issue_id
{% else %}
    select * from new_rows
{% endif %}
)
select
    issue_id, repo_id, issue_number, author_id,
    coalesce(opened_event_at, issue_created_at, first_seen_at) as opened_at,
    case when opened_event_at is not null then 'opened_event'
         when issue_created_at is not null then 'issue_created_at'
         else 'first_seen' end as opened_at_source,
    opened_event_at is not null as has_opened_event,
    opened_event_at, issue_created_at, first_seen_at, last_event_at,
    response.at as first_response_at, response.by as first_responder_id,
    human_response.at as first_human_response_at, human_response.by as first_human_responder_id,
    first_closed_at
from combined
