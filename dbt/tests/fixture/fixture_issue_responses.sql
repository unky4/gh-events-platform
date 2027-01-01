{{ config(enabled=var('fixture', false), tags=['fixture']) }}
-- A bot's reply is a response but not a human response; a reply across midnight counts; an unanswered issue stays.
with actual as (
    select cast(issue_id as bigint) as issue_id, cast(first_responder_id as bigint) as responder,
           cast(first_human_responder_id as bigint) as human_responder
    from {{ ref('fct_issues') }}
),
expected as (
    select * from values
        (70001, 901, 104),     -- helper-bot[bot] at +1 min, dave at +25 min
        (70002, 104, 104),     -- opened 23:50, answered 00:10 next day
        (70003, null, null),   -- never answered
        (70004, 103, 103)      -- answered by carol under her new login
        as t(issue_id, responder, human_responder)
)
(select 'unexpected' as problem, * from actual except select 'unexpected', * from expected)
union all
(select 'missing', * from expected except select 'missing', * from actual)
