{{ config(incremental_strategy='insert_overwrite', partition_by=['day']) }}
-- One row per day × raw file hour × event type: the dashboard's health page (ADR-0040), by the file the event came in,
-- so it lines up with dq.reconciliation_hourly. `day` is the event day (silver's partition): an event near midnight
-- can sit in another day than its file hour, so the grain keeps both and the dashboard sums over day.
select day, _source_hour as source_hour, event_type, count(*) as n_events
from {{ ref('stg_events') }}
where {{ day_window('created_at') }}
group by day, _source_hour, event_type
