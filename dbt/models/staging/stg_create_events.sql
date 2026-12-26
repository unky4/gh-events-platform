-- One row per CreateEvent (repository, branch or tag created).
select event_id, created_at, cast(created_at as date) as day, repo_id, actor_id, ref, ref_type
from {{ source('silver', 'create_events') }}
