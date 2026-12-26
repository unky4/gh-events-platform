-- One row per IssueCommentEvent; is_pull_request marks comments on PRs (~65%), which Q2 excludes.
select
    event_id, created_at, cast(created_at as date) as day, repo_id, actor_id,
    action, comment_id, comment_author_id, comment_author_type, comment_created_at,
    issue_id, issue_number, issue_author_id, issue_created_at,
    coalesce(is_pull_request, false) as is_pull_request,
    _mapping_version
from {{ source('silver', 'issue_comment_events') }}
