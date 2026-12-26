{#
  Q3: per repo × month, Q2's human-only response time with the repo's AI adoption (ADR-0016).
  first_ai_month = month of the repo's first visible AI signal (within trusted data). Association, not causation.
#}
with adoption as (
    select repo_id, trunc(min(day), 'MM') as first_ai_month
    from {{ ref('fct_ai_signals') }}
    where day <= date'{{ var("trusted_end") }}'
    group by repo_id
)
select
    q.repo_id, q.month,
    q.n_issues_opened, q.n_answered_human, q.median_hours_human, q.median_human_null_reason,
    a.first_ai_month,
    a.repo_id is not null as is_adopter,
    case when a.repo_id is not null then q.month >= a.first_ai_month end as is_post_adoption,
    case when a.repo_id is not null then cast(months_between(q.month, a.first_ai_month) as int) end as months_since_adoption
from {{ ref('mart_q2_issue_response_monthly') }} q
left join adoption a on a.repo_id = q.repo_id
