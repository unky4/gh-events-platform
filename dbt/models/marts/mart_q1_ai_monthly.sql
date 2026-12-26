{#
  Q1: visible AI-agent activity per month × tool × event type, with denominators (ADR-0016).
  Rollups: tool = 'any' (an event or repo counted once across tools), event_type = 'all'.
  A lower bound by construction; signal availability changes by era (see the ai_tools seed).
#}
with sig as (
    select trunc(day, 'MM') as month,
           coalesce(tool, 'any') as tool,
           coalesce(event_type, 'all') as event_type,
           count(distinct event_id) as n_signal_events,
           count(distinct repo_id) as n_signal_repos
    from {{ ref('fct_ai_signals') }}
    where day <= date'{{ var("trusted_end") }}'
    group by grouping sets ((trunc(day, 'MM'), tool, event_type), (trunc(day, 'MM'), tool),
                            (trunc(day, 'MM'), event_type), (trunc(day, 'MM')))
),
events_by_type as (
    select trunc(day, 'MM') as month, coalesce(event_type, 'all') as event_type, sum(n_events) as n_events
    from {{ ref('int_event_type_daily') }}
    where day <= date'{{ var("trusted_end") }}'
    group by grouping sets ((trunc(day, 'MM'), event_type), (trunc(day, 'MM')))
),
active_repos as (
    select trunc(day, 'MM') as month, count(distinct repo_id) as n_active_repos
    from {{ ref('fct_repo_daily_activity') }}
    where day <= date'{{ var("trusted_end") }}'
    group by trunc(day, 'MM')
)
select s.month, s.tool, s.event_type,
       s.n_signal_events, e.n_events, s.n_signal_events / e.n_events as share_of_events,
       s.n_signal_repos, r.n_active_repos, s.n_signal_repos / r.n_active_repos as share_of_active_repos
from sig s
join events_by_type e on e.month = s.month and e.event_type = s.event_type
join active_repos r on r.month = s.month
