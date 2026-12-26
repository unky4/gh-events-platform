-- SCD Type 2: one row per login version of an actor, current login on every row, and is_bot (ADR-0016).
-- is_bot (not versioned): any login of the account ends in [bot], or GitHub ever typed it 'Bot' in a payload.
with versions as (
    {{ scd2_from_daily_names(ref('int_actor_login_days'), 'actor_id', 'actor_login') }}
),
typed_bots as (
    select distinct account_id from {{ ref('int_bot_accounts') }}
)
select v.*,
       bool_or({{ is_bot('v.actor_login') }}) over (partition by v.actor_id) or b.account_id is not null as is_bot
from versions v
left join typed_bots b on b.account_id = v.actor_id
