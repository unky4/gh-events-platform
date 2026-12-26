{{ config(incremental_strategy='insert_overwrite', partition_by=['day']) }}
-- One row per actor_id × actor_login × day: the compact observations dim_actor is built from (ADR-0016).
select actor_id, actor_login, day, min(created_at) as first_seen_at, max(created_at) as last_seen_at,
       min(event_id) as first_event_id, count(*) as n_events
from {{ ref('stg_events') }}
where actor_id is not null and {{ day_window('created_at') }}
group by actor_id, actor_login, day
