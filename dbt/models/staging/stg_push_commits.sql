-- One row per commit of a push (v1 payloads, until ~Sep 2025).
select event_id, created_at, cast(created_at as date) as day, repo_id, actor_id, commit_position, commit_sha, message
from {{ source('silver', 'push_commits') }}
