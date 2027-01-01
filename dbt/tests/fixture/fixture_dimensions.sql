{{ config(enabled=var('fixture', false), tags=['fixture']) }}
-- SCD2: a renamed repo and a renamed actor get a second version; bots are flagged by payload type or by login.
with actual as (
    select 'repo' as dim, cast(repo_id as bigint) as id, cast(version as int) as version, repo_name as name,
           is_current, cast(null as boolean) as is_bot
    from {{ ref('dim_repo') }}
    union all
    select 'actor', cast(actor_id as bigint), cast(version as int), actor_login, is_current, is_bot
    from {{ ref('dim_actor') }}
),
expected as (
    select * from values
        ('repo', 9001, 1, 'acme/widgets', false, cast(null as boolean)),
        ('repo', 9001, 2, 'acme/gadgets', true, null),
        ('repo', 9002, 1, 'octo/tools', true, null),
        ('actor', 101, 1, 'alice', true, false),
        ('actor', 102, 1, 'bob', true, false),
        ('actor', 103, 1, 'carol', false, false),
        ('actor', 103, 2, 'carol-new', true, false),
        ('actor', 104, 1, 'dave', true, false),
        ('actor', 105, 1, 'erin', true, false),
        ('actor', 106, 1, 'frank', true, false),
        ('actor', 900, 1, 'dependabot[bot]', true, true),
        ('actor', 901, 1, 'helper-bot[bot]', true, true),
        ('actor', 902, 1, 'claude[bot]', true, true)
        as t(dim, id, version, name, is_current, is_bot)
)
(select 'unexpected' as problem, * from actual except select 'unexpected', * from expected)
union all
(select 'missing', * from expected except select 'missing', * from actual)
