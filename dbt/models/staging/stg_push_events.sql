-- One row per PushEvent; branch = ref without the refs/heads/ prefix (NULL for tags).
select
    event_id, created_at, cast(created_at as date) as day, repo_id, actor_id,
    ref, case when ref like 'refs/heads/%' then substr(ref, 12) end as branch,
    commit_count, _mapping_version
from {{ source('silver', 'push_events') }}
