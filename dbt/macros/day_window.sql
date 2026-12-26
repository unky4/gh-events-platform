{#
  ADR-0017: which source rows an incremental run reads.
  - Backfill: --vars '{start_day: ..., end_day: ...}' reads exactly that date range (inclusive).
  - Incremental run: the last `lookback_days` days, anchored on the target's latest day (not wall-clock time),
    so an in-order backfill is picked up and a re-run replaces the same days.
  - First build / --full-refresh: everything.
  `anchor` is an expression over the target table that gives its latest day.
  The start is computed at compile time, so Iceberg prunes silver partitions with a literal.
#}
{% macro day_window(col, anchor='max(day)') -%}
  {%- if var('start_day') is not none -%}
    {{ col }} >= timestamp'{{ var("start_day") }}' and {{ col }} < timestamp'{{ var("end_day", var("start_day")) }}' + interval 1 day
  {%- elif is_incremental() -%}
    {%- set start = window_start(anchor) -%}
    {%- if start is none -%} true {%- else -%} {{ col }} >= timestamp'{{ start }}' {%- endif -%}
  {%- else -%}
    true
  {%- endif -%}
{%- endmacro %}

{% macro window_start(anchor) -%}
  {%- if not execute -%}{{ return(none) }}{%- endif -%}
  {%- set sql -%}
    select date_sub(cast({{ anchor }} as date), {{ var('lookback_days') - 1 }}) from {{ this }}
  {%- endset -%}
  {{ return(run_query(sql).columns[0].values()[0]) }}
{%- endmacro %}
