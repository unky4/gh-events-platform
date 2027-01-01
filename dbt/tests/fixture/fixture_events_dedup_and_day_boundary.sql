{{ config(enabled=var('fixture', false), tags=['fixture']) }}
-- 18 raw lines (event 1 twice) → 17 events; 23:59:59 stays on 2025-12-31, 00:00:00 starts 2026-01-01.
with actual as (
    select cast(event_id as bigint) as event_id, day from {{ ref('fct_events') }}
    where cast(event_id as bigint) in (1, 13, 14, 21)
    union all
    select -1, cast(null as date) from {{ ref('fct_events') }} having count(*) <> 17 or count(distinct event_id) <> 17
),
expected as (
    select * from values
        (1, date'2024-03-14'), (13, date'2025-12-31'), (14, date'2025-12-31'), (21, date'2026-01-01')
        as t(event_id, day)
)
(select 'unexpected' as problem, * from actual except select 'unexpected', * from expected)
union all
(select 'missing', * from expected except select 'missing', * from actual)
