{{ config(materialized='incremental', incremental_strategy='merge', unique_key='pr_id',
          partition_by=['months(opened_at)']) }}
{#
  Accumulating snapshot: one row per pull request, ADR-0016. Milestones merge idempotently (see fct_issues).
  v2 payloads (from ~Oct 2025) lack created_at, closed_at and the author, so those come from the events'
  own times and actor. merged_at keeps its provenance (payload | event_time, ADR-0011). A NULL merged_at after
  mid-2025 is coverage loss, not "not merged".
#}
with new_rows as (
    select pr_id,
           max(repo_id) as repo_id,
           max(pr_number) as pr_number,
           max(coalesce(pr_author_id, case when action = 'opened' then actor_id end)) as author_id,
           min(case when action = 'opened' then created_at end) as opened_event_at,
           min(pr_created_at) as pr_created_at,
           min(created_at) as first_seen_at,
           max(created_at) as last_event_at,
           min(case when merged_at is not null then named_struct('at', merged_at, 'source', merged_at_source) end) as merged,
           min(least(closed_at, case when action = 'closed' then created_at end)) as first_closed_at,
           bool_or(coalesce(is_merged, false) or merged_at is not null) as is_merged,
           min(head_ref) as head_ref
    from {{ ref('stg_pull_request_events') }}
    where pr_id is not null and {{ day_window('created_at', 'max(last_event_at)') }}
    group by pr_id
),
combined as (
{% if is_incremental() %}
    select n.pr_id,
           coalesce(o.repo_id, n.repo_id) as repo_id,
           coalesce(o.pr_number, n.pr_number) as pr_number,
           coalesce(o.author_id, n.author_id) as author_id,
           least(o.opened_event_at, n.opened_event_at) as opened_event_at,
           least(o.pr_created_at, n.pr_created_at) as pr_created_at,
           least(o.first_seen_at, n.first_seen_at) as first_seen_at,
           greatest(o.last_event_at, n.last_event_at) as last_event_at,
           least(case when o.merged_at is not null
                      then named_struct('at', o.merged_at, 'source', o.merged_at_source) end, n.merged) as merged,
           least(o.first_closed_at, n.first_closed_at) as first_closed_at,
           coalesce(o.is_merged, false) or n.is_merged as is_merged,
           least(o.head_ref, n.head_ref) as head_ref
    from new_rows n
    left join {{ this }} o on o.pr_id = n.pr_id
{% else %}
    select * from new_rows
{% endif %}
)
select
    pr_id, repo_id, pr_number, author_id,
    coalesce(pr_created_at, opened_event_at, first_seen_at) as opened_at,
    opened_event_at is not null as has_opened_event,
    opened_event_at, pr_created_at, first_seen_at, last_event_at,
    merged.at as merged_at, merged.source as merged_at_source,
    first_closed_at, is_merged, head_ref
from combined
