-- One row per IssuesEvent.
select
    event_id, created_at, cast(created_at as date) as day, repo_id, actor_id,
    action, issue_id, issue_number, issue_author_id, issue_author_type, issue_created_at, issue_closed_at,
    coalesce(is_pull_request, false) as is_pull_request,
    _mapping_version
from {{ source('silver', 'issues_events') }}
