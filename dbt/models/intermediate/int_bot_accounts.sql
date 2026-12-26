{{ config(incremental_strategy='insert_overwrite', partition_by=['day']) }}
-- One row per day × account that GitHub typed 'Bot' in a payload user object (issue, comment or PR author).
with typed as (
    select day, issue_author_id as account_id, issue_author_type as user_type
    from {{ ref('stg_issues_events') }} where {{ day_window('created_at') }}
    union all
    select day, comment_author_id, comment_author_type
    from {{ ref('stg_issue_comment_events') }} where {{ day_window('created_at') }}
    union all
    select day, pr_author_id, pr_author_type
    from {{ ref('stg_pull_request_events') }} where {{ day_window('created_at') }}
)
select distinct day, account_id
from typed
where user_type = 'Bot' and account_id is not null
