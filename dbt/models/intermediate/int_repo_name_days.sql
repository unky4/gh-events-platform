{{ config(incremental_strategy='insert_overwrite', partition_by=['day']) }}
-- One row per repo_id × repo_name × day: the compact observations dim_repo is built from (ADR-0016).
-- Events without a repo (seen in degraded 2026 data) can't describe a repo and are left out.
select repo_id, repo_name, day, min(created_at) as first_seen_at, max(created_at) as last_seen_at,
       min(event_id) as first_event_id, count(*) as n_events
from {{ ref('stg_events') }}
where repo_id is not null and {{ day_window('created_at') }}
group by repo_id, repo_name, day
