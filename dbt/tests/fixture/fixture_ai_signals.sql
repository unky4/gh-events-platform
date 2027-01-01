{{ config(enabled=var('fixture', false), tags=['fixture']) }}
-- Every signal kind, in both payload shapes; event 21 carries two signals; dependabot/ and feature/ branches none.
with actual as (
    select cast(event_id as bigint) as event_id, signal_type, tool from {{ ref('fct_ai_signals') }}
),
expected as (
    select * from values
        (1, 'trailer', 'claude'),   -- v1 commit message: Co-Authored-By: Claude
        (2, 'pr_body', 'claude'),   -- v1 PR body: Generated with [Claude Code]
        (13, 'branch', 'claude'),   -- CreateEvent claude/fix-typo
        (21, 'actor', 'claude'),    -- claude[bot] pushes ...
        (21, 'branch', 'claude'),   -- ... to claude/fix-typo
        (24, 'branch', 'codex')     -- v2 PR head ref codex/add-tests
        as t(event_id, signal_type, tool)
)
(select 'unexpected' as problem, * from actual except select 'unexpected', * from expected)
union all
(select 'missing', * from expected except select 'missing', * from actual)
