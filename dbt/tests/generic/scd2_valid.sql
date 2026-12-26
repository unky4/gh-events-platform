{#
  SCD2 validity (ADR-0017): per id, versions (numbered 1..n) chain without gaps or overlaps (valid_to = next valid_from),
  valid_to never before valid_from, and exactly one current row, the last one.
#}
{% test scd2_valid(model, id_column) %}
with v as (
    select {{ id_column }} as id, version, valid_from, valid_to, is_current,
           row_number() over (partition by {{ id_column }} order by version) as expected_version,
           lead(valid_from) over (partition by {{ id_column }} order by version) as next_from,
           sum(case when is_current then 1 else 0 end) over (partition by {{ id_column }}) as n_current
    from {{ model }}
)
select * from v
where not (valid_to <=> next_from)
   or valid_to < valid_from
   or version <> expected_version
   or n_current <> 1
   or (is_current and next_from is not null)
{% endtest %}
