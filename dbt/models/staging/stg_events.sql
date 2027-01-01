-- One row per event (silver grain). Lineage kept for reconciliation (ADR-0017).
select
    event_id, event_type, created_at, cast(created_at + interval 1 hour as date) as day,
    actor_id, actor_login, repo_id, repo_name, org_id, org_login, is_public,
    _bronze_input_hash
from {{ source('silver', 'events') }}
