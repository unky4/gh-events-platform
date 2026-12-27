-- depends_on: {{ ref('fct_repo_daily_activity') }}
{#
  Reconciliation (ADR-0017): events per day must agree between silver, int_event_type_daily and
  fct_repo_daily_activity (which leaves out events without a repo). Checks the run's range (start_day/end_day, ADR-0021) or else the latest lookback window, or every gold day with
  --vars '{full_tests: true}'.
  The silver side is read with a literal day range so Iceberg prunes partitions.
#}
{% set bounds_sql %}
  select min(day), max(day) from {{ ref('int_event_type_daily') }}
  {% if var('full_tests', false) %}
  {% elif var('start_day') is not none %}
  where day between date'{{ var("start_day") }}' and date'{{ var("end_day", var("start_day")) }}'
  {% else %}
  where day >= (select date_sub(max(day), {{ var('lookback_days') - 1 }}) from {{ ref('int_event_type_daily') }})
  {% endif %}
{% endset %}
{% if execute %}
  {% set row = run_query(bounds_sql).rows[0] %}
  {% set lo, hi = row[0], row[1] %}
{% else %}
  {% set lo, hi = none, none %}
{% endif %}
{% if lo is none %}
select 1 as no_rows where false
{% else %}
with gold_days as (
    select day, sum(n_events) as n_type_daily from {{ ref('int_event_type_daily') }}
    where day between date'{{ lo }}' and date'{{ hi }}' group by day
),
repo_daily as (
    select day, sum(n_events) as n_repo_daily from {{ ref('fct_repo_daily_activity') }}
    where day between date'{{ lo }}' and date'{{ hi }}' group by day
),
silver as (
    select cast(created_at as date) as day, count(*) as n_silver,
           count_if(repo_id is not null) as n_silver_with_repo from {{ source('silver', 'events') }}
    where created_at >= timestamp'{{ lo }}' and created_at < timestamp'{{ hi }}' + interval 1 day
    group by cast(created_at as date)
)
select g.day, g.n_type_daily, r.n_repo_daily, s.n_silver, s.n_silver_with_repo
from gold_days g
left join repo_daily r on r.day = g.day
left join silver s on s.day = g.day
where not (g.n_type_daily <=> s.n_silver) or not (r.n_repo_daily <=> s.n_silver_with_repo)
{% endif %}
