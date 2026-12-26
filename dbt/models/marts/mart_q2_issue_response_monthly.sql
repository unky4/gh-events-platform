{#
  Q2: per repo × month of opening, time from issue opened to first non-author response (ADR-0016).
  - Only issues whose `opened` event we observed (clean denominator). Other filters: build from fct_issues.
  - Unanswered issues stay in the denominator as "infinitely late": the median is the ceil(n/2)-th smallest
    response time (lower median); if that position is unanswered (half or more unanswered), it is NULL with a reason.
  - Responses count only up to the end of trusted data (one fixed horizon).
  - Right-censoring: a month is published only if all its issues had response_censor_days to get a reply.
#}
with horizon as (
    select least(date'{{ var("trusted_end") }}', max(cast(last_event_at as date))) as data_end
    from {{ ref('fct_issues') }}
),
issues as (
    select i.repo_id, trunc(cast(i.opened_at as date), 'MM') as month,
           case when i.first_response_at >= i.opened_at and cast(i.first_response_at as date) <= h.data_end
                then (unix_timestamp(i.first_response_at) - unix_timestamp(i.opened_at)) / 3600.0 end as hours_any,
           case when i.first_human_response_at >= i.opened_at and cast(i.first_human_response_at as date) <= h.data_end
                then (unix_timestamp(i.first_human_response_at) - unix_timestamp(i.opened_at)) / 3600.0 end as hours_human
    from {{ ref('fct_issues') }} i cross join horizon h
    where i.has_opened_event
      and last_day(cast(i.opened_at as date)) <= date_sub(h.data_end, {{ var('response_censor_days') }})
),
ranked as (
    select *,
           count(*) over (partition by repo_id, month) as n,
           row_number() over (partition by repo_id, month order by hours_any asc nulls last) as rn_any,
           row_number() over (partition by repo_id, month order by hours_human asc nulls last) as rn_human
    from issues
)
select
    repo_id, month,
    max(n) as n_issues_opened,
    count(hours_any) as n_answered_any,
    count(hours_human) as n_answered_human,
    max(case when rn_any = ceil(n / 2.0) then hours_any end) as median_hours_any,
    max(case when rn_human = ceil(n / 2.0) then hours_human end) as median_hours_human,
    case when max(case when rn_any = ceil(n / 2.0) then hours_any end) is null
         then 'half or more unanswered' end as median_any_null_reason,
    case when max(case when rn_human = ceil(n / 2.0) then hours_human end) is null
         then 'half or more unanswered by a human' end as median_human_null_reason
from ranked
group by repo_id, month
