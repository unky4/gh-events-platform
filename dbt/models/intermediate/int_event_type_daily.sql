{{ config(incremental_strategy='insert_overwrite', partition_by=['day']) }}
-- One row per day × event type: Q1 denominators and the silver↔gold reconciliation (ADR-0017).
select day, event_type, count(*) as n_events, max(_bronze_input_hash) as bronze_input_hash
from {{ ref('stg_events') }}
where {{ day_window('created_at') }}
group by day, event_type
