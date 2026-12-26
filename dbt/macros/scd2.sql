{#
  ADR-0016: SCD Type 2 versions built from observations, not from dbt snapshot.
  Input: one row per (id, name, day) with first/last time seen that day (an int_*_name_days model).
  A new version starts whenever the name differs from the previous observation (gaps and islands).
  Only ids seen under more than one name need the window logic; the rest are one version each.
  valid_from = first seen under that name; valid_to = next version's valid_from (exclusive), NULL when current.
  Event times have one-second precision, so ties (a rename within the same second, seen in real data) are broken
  by the first event id, and the key is (id, version), not (id, valid_from). A zero-length version
  (valid_from = valid_to) never matches a fact, because facts join with created_at < valid_to.
  Known approximation: a name that flips away and back within one day is resolved at day precision.
#}
{% macro scd2_from_daily_names(days_model, id_col, name_col) %}
with obs as (
    select {{ id_col }} as id, {{ name_col }} as name, first_seen_at, last_seen_at, first_event_id
    from {{ days_model }}
),
multi as (
    select id from obs group by id having count(distinct name) > 1
),
single_versions as (
    select o.id, max(o.name) as name, min(o.first_seen_at) as valid_from, max(o.last_seen_at) as last_seen_at,
           min(o.first_event_id) as first_event_id
    from obs o left anti join multi m on o.id = m.id
    group by o.id
),
ordered as (
    select o.*, lag(o.name) over (partition by o.id order by o.first_seen_at, o.first_event_id) as prev_name
    from obs o left semi join multi m on o.id = m.id
),
islands as (
    select *, sum(case when prev_name is null or prev_name <> name then 1 else 0 end)
                  over (partition by id order by first_seen_at, first_event_id rows unbounded preceding) as island
    from ordered
),
multi_versions as (
    select id, max(name) as name, min(first_seen_at) as valid_from, max(last_seen_at) as last_seen_at,
           min(first_event_id) as first_event_id
    from islands group by id, island
),
versions as (
    select id, name, valid_from, last_seen_at, first_event_id from single_versions
    union all
    select id, name, valid_from, last_seen_at, first_event_id from multi_versions
)
select
    id as {{ id_col }},
    row_number() over (partition by id order by valid_from, first_event_id) as version,
    name as {{ name_col }},
    valid_from,
    lead(valid_from) over (partition by id order by valid_from, first_event_id) as valid_to,
    lead(valid_from) over (partition by id order by valid_from, first_event_id) is null as is_current,
    max_by(name, struct(valid_from, first_event_id)) over (partition by id) as current_{{ name_col }},
    last_seen_at
from versions
{% endmacro %}
