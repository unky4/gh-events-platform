-- One row per PullRequestEvent. v2 payloads (from ~Oct 2025) lack title, body, created_at, closed_at, author.
select
    event_id, created_at, cast(created_at as date) as day, repo_id, actor_id,
    action, pr_id, pr_number, head_ref, base_ref, body, pr_state, is_merged, merged_at, merged_at_source,
    pr_created_at, closed_at, pr_author_id, pr_author_type,
    _mapping_version
from {{ source('silver', 'pull_request_events') }}
